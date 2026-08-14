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
// /v1/chat/completions messages a follow-up turn's stored prefix is built from -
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
// AssembleResponse's own opaque default. NewResponseError, not a raw struct
// literal: apiErr.code was classified against the wider HTTP envelope
// vocabulary, and ResponseError.Code has its own, narrower closed set - see
// that function's own doc comment for why the two must never be conflated.
func failResponse(t *turn, apiErr *apiError) *translate.Response {
	opts := t.Assemble
	opts.Status = translate.StatusFailed
	opts.Error = translate.NewResponseError(apiErr.code, apiErr.message)
	return translate.AssembleResponse(opts)
}

// failCreate renders err as the OpenAI-shaped error a client of a failed
// create call receives, and, for a stored turn, schedules the same failure
// onto the row openTurn already opened in_progress: the two must never
// disagree about whether this turn succeeded, so both are built from the one
// apiError classification rather than from two independent reads of err. Two
// distinct causes reach this, not one: err is either the upstream call
// itself failing (a classified *upstream.Error) or TranslateCompletion's own
// internal failure turning a well-formed reply into events (never a
// *upstream.Error - see errorFromUpstream's own doc comment on the
// distinction and why its fallback exists). "Upstream" would misname the
// second half, which is this service's own accumulator, not anything the
// call partner did. Scheduling happens on a context detached from the
// request's own cancellation (see schedulePersist), and is skipped outright
// for store:false, matching the success path's own "the store=false path
// touches no store call" rule.
func (s *Server) failCreate(ctx context.Context, w http.ResponseWriter, t *turn, err error) {
	apiErr := errorFromUpstream(err)
	if t.Req.Store {
		s.schedulePersist(ctx, func(dctx context.Context) {
			s.finishTurn(dctx, t, failResponse(t, apiErr), nil, nil)
		})
	}
	apiErr.write(w)
}

// translateCompletion turns respBody, the exact bytes Complete returned, into
// the Response object a client reads: decode into the wire chunk shape, run
// it through the accumulator (TranslateCompletion), then assemble the
// outcome onto t's own request-echoing fields.
//
// A body that is not even JSON at all decodes into a nil chunk rather than
// failing this call outright - chunk stays nil, and TranslateCompletion's own
// malformed-input guard (chunk == nil) treats that identically to a
// well-formed 2xx reply that carries no usable choice. Both are the same
// underlying fault from a client's point of view: the upstream answered 2xx
// and gave this service nothing to build a response from. Before this, the
// two diverged into different contracts - a 500 for one, a 200 with
// status:"failed" for the other - purely because one happened to be
// syntactically valid JSON and the other did not; that distinction is not
// something any client can act on; see failCreate's own note that reserves a
// real (propagated) error here for TranslateCompletion's OWN internal
// failure, a different and genuinely rarer fault than "the upstream sent
// garbage".
func (s *Server) translateCompletion(t *turn, respBody []byte) (*translate.Response, translate.CompletionResult, error) {
	var chunk *translate.ChatChunk
	var decoded translate.ChatChunk
	if err := json.Unmarshal(respBody, &decoded); err == nil {
		chunk = &decoded
	}

	result, err := translate.TranslateCompletion(chunk, translate.AccumulatorOptions{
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
	// opts.Model starts as t.Assemble's own copy of the client's requested
	// model (openTurn's only honest answer before any upstream call has
	// run); result.Model, when the upstream actually reported one, is what
	// the caller learns generated this specific reply - a gateway resolving
	// an alias or a model group answers with the concrete model underneath
	// it, and echoing the alias back instead would misrepresent what
	// actually ran. Left unchanged when the upstream reported nothing, the
	// ordinary case for a backend that omits the field entirely.
	if result.Model != "" {
		opts.Model = result.Model
	}
	resp := translate.AssembleResponse(opts)
	// Sealing runs on resp, never on result.Output: result.Output is the
	// exact slice this function's own caller goes on to persist as this
	// turn's stored history, and that copy must keep its plaintext
	// reasoning text regardless of what the wire response carries — see
	// sealReasoningOutput's own doc comment.
	resp = s.sealReasoningOutput(resp, t.OwnerID, t.Req.WantsReasoningEncryptedContent)
	return resp, result, nil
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
		s.failCreate(ctx, w, t, upErr)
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
		s.failCreate(ctx, w, t, tErr)
		return
	}

	obs.ObserveCachedTokens(result.Usage.InputTokens, result.Usage.InputTokensDetails.CachedTokens)

	// A completed or incomplete resp becomes a legal previous_response_id
	// the instant writeJSON below hands it to the client, so persisting it
	// must happen before that write, not after: see persistTurnOutcomeSync's
	// own doc comment for the race this closes. A failed resp (reached here
	// whenever translateCompletion's own malformed-input handling produced a
	// 200-that-says-failed body, never an HTTP-level error) is never
	// eligible as a parent either way, so nothing a client can legitimately
	// do next depends on when its own record lands, and it is persisted on
	// the fully detached path below instead.
	if t.Req.Store {
		if historyReplayable(resp.Status) {
			if err := s.persistTurnOutcomeSync(ctx, t, resp, result.Output); err != nil {
				s.log.Error("create sync: persist turn outcome", slog.String("response_id", t.ID), slog.Any("error", err))
				errorFromStore(err).write(w)
				return
			}
			assistantMessages := assistantMessagesFor(result.Output)
			s.schedulePersist(ctx, func(dctx context.Context) {
				if err := s.savePrefix(dctx, t, assistantMessages); err != nil {
					s.log.Error("create sync: save prefix", slog.String("response_id", t.ID), slog.Any("error", err))
				}
			})
		} else {
			s.schedulePersist(ctx, func(dctx context.Context) {
				s.finishTurn(dctx, t, resp, result.Output, assistantMessagesFor(result.Output))
			})
		}
	}

	writeJSON(w, http.StatusOK, resp)
}
