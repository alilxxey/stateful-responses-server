package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// writeJSON encodes v as the response body under status: the one success
// envelope this API writes, next to the error envelope errors.go owns.
// X-Content-Type-Options mirrors writeError's own header, since a client
// reading a 200 body has no more business guessing its content type than
// one reading a failure.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// assistantMessagesFor renders a turn's own output items into the
// chat.completions messages a follow-up turn's stored prefix is built from -
// the counterpart, on the output side, of the render openTurn already runs
// for input. RenderOptions carries no drop callbacks: every item here came
// out of the Accumulator, which only ever opens an assistant-role message, a
// function_call or a reasoning item, so none of RenderMessages' drop paths
// (an unrecognised role, an unrecognised item, a ghost call id) has anything
// to fire on.
func assistantMessagesFor(output []translate.Item) []translate.ChatMessage {
	if len(output) == 0 {
		return nil
	}
	history := make([]translate.HistoryItem, len(output))
	for i, item := range output {
		history[i] = translate.HistoryItem{Item: item}
	}
	return translate.RenderMessages(history, translate.RenderOptions{})
}

// failResponse builds the Response finishTurn persists for a turn whose
// upstream call never produced anything usable: the same request-echoing
// fields every other response carries (via t.Assemble), status failed, and
// an error object naming apiErr's own code and message, so a client that
// later retrieves this turn learns why it did not complete instead of
// AssembleResponse's own opaque default.
func failResponse(t *turn, apiErr *apiError) *translate.Response {
	opts := t.Assemble
	opts.Status = translate.StatusFailed
	opts.Error = &translate.ResponseError{Code: apiErr.code, Message: apiErr.message}
	return translate.AssembleResponse(opts)
}

// answerUpstreamFailure renders err as the OpenAI-shaped error a client of a
// failed create call receives, and, for a stored turn, schedules the same
// failure onto the row openTurn already opened in_progress: the two must
// never disagree about whether this turn succeeded, so both are built from
// the one apiError classification rather than from two independent reads of
// err. Scheduling happens on a context detached from the request's own
// cancellation, and is skipped outright for store:false, matching the
// success path's own "the store=false path touches no store call" rule.
func (s *Server) answerUpstreamFailure(ctx context.Context, w http.ResponseWriter, t *turn, err error) {
	apiErr := errorFromUpstream(err)
	if t.Req.Store {
		go s.finishTurn(context.WithoutCancel(ctx), t, failResponse(t, apiErr), nil, nil)
	}
	apiErr.write(w)
}

// translateCompletion turns respBody, the exact bytes Complete returned, into
// the Response object a client reads: unmarshal into the wire chunk shape,
// run it through the accumulator (TranslateCompletion), then assemble the
// outcome onto t's own request-echoing fields. A malformed body, or a chunk
// TranslateCompletion cannot make sense of, returns a plain error rather
// than a Response - the caller reports that as a failed call, never as a
// response whose fields were guessed at.
func (s *Server) translateCompletion(t *turn, respBody []byte) (*translate.Response, translate.CompletionResult, error) {
	var chunk translate.ChatChunk
	if err := json.Unmarshal(respBody, &chunk); err != nil {
		return nil, translate.CompletionResult{}, err
	}

	result, err := translate.TranslateCompletion(&chunk, translate.AccumulatorOptions{
		MintID:        ids.Mint,
		ReasoningMode: string(s.deps.Upstream.Options().ReasoningMode),
	})
	if err != nil {
		return nil, translate.CompletionResult{}, err
	}

	opts := t.Assemble
	opts.Output = result.Output
	opts.Usage = result.Usage
	opts.Status = result.Status
	opts.Incomplete = result.Incomplete
	return translate.AssembleResponse(opts), result, nil
}

// createSync serves a stream:false POST /v1/responses once decodeCreate and
// ownerFor have already accepted it: open the turn, send its rendered
// history upstream exactly once (internal/upstream.Complete owns retrying
// that call on its own), and turn whatever came back into the object a
// client reads. Every outcome field on that object - id aside, which
// openTurn already minted before the call ever went out - comes from what
// the upstream actually returned, never from req: a status, a usage count or
// an output array that merely restated the request would be indistinguishable
// from a call that was never made at all.
func (s *Server) createSync(w http.ResponseWriter, r *http.Request, ownerID, bearer string, req *createRequest) {
	ctx := r.Context()

	t, apiErr := s.openTurn(ctx, ownerID, bearer, req)
	if apiErr != nil {
		apiErr.write(w)
		return
	}

	if err := s.persistInput(ctx, t); err != nil {
		errorFromStore(err).write(w)
		return
	}

	chatReq, err := translate.BuildChatRequest(translate.BuildOptions{
		Request: req.Req, Messages: t.Messages, ToolsRaw: req.Req.ToolsRaw, Model: req.Req.Model, Stream: false,
	})
	if err != nil {
		s.log.Error("create sync: build chat request", slog.String("response_id", t.ID), slog.Any("error", err))
		errInternal().write(w)
		return
	}
	body, err := translate.MarshalChatRequest(chatReq)
	if err != nil {
		s.log.Error("create sync: marshal chat request", slog.String("response_id", t.ID), slog.Any("error", err))
		errInternal().write(w)
		return
	}

	respBody, upErr := s.deps.Upstream.Complete(ctx, upstream.ChatOptions{Bearer: t.Bearer, Body: body})
	if upErr != nil {
		s.answerUpstreamFailure(ctx, w, t, upErr)
		return
	}

	// Everything from here on is this service's own translation cost, timed
	// separately from the upstream round trip Complete just finished: the
	// call above is already reported through internal/upstream's own latency
	// callback, and folding a multi-second generation into this phase's own
	// histogram would make the "translate" series track upstream latency
	// rather than the JSON decode and accumulation this server actually pays
	// for.
	timer := obs.StartPhase(obs.PhaseTranslate, false)
	resp, result, tErr := s.translateCompletion(t, respBody)
	timer.Stop()
	if tErr != nil {
		s.answerUpstreamFailure(ctx, w, t, tErr)
		return
	}

	obs.ObserveCachedTokens(result.Usage.InputTokens, result.Usage.InputTokensDetails.CachedTokens)

	if t.Req.Store {
		go s.finishTurn(context.WithoutCancel(ctx), t, resp, result.Output, assistantMessagesFor(result.Output))
	}

	writeJSON(w, http.StatusOK, resp)
}
