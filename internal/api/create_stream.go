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

// disconnectError is the response.error object stamped on a turn whose
// client went away before the stream reached its own terminator. It is
// never written to that client - by definition, nothing reaches it once
// disconnected - so its only reader is a later retrieve of the stored turn
// or an operator's own log; server_error is the closest member of the
// closed error-code enum, since nothing here is the caller's request being
// malformed, an auth failure or a missing resource, and this service does
// not invent a code of its own for the case (see errorFromUpstream's own
// doc comment on that rule).
var disconnectError = &translate.ResponseError{
	Code:    translate.CodeServerError,
	Message: "the client disconnected before the response completed",
}

// streamOutcome assembles the terminal Response object for one streaming
// turn: request-echoing fields from t.Assemble plus whatever the stream
// actually produced - status, error, output and usage - so a client that
// later retrieves this turn, and the next turn's own history render, both
// see exactly what happened rather than a status this file merely wishes
// had happened.
func streamOutcome(t *turn, status string, respErr *translate.ResponseError, output []translate.Item, usage *translate.Usage, incomplete *translate.IncompleteDetails) *translate.Response {
	opts := t.Assemble
	opts.Status = status
	opts.Error = respErr
	opts.Output = output
	opts.Usage = usage
	opts.Incomplete = incomplete
	return translate.AssembleResponse(opts)
}

// responseErrorFrom renders err through the same closed-vocabulary
// classification failCreate uses for the non-streaming path
// (errorFromUpstream), keeping only the two fields a stored ResponseError
// carries: code and message. err need not be an *upstream.Error - an
// internal accumulator failure or a local request-build failure both reach
// this too, and fall back to the same opaque server_error the non-streaming
// path already gives that class of failure (see errorFromUpstream's own
// doc comment on why that fallback is relied on, not merely guarded
// against).
func responseErrorFrom(err error) *translate.ResponseError {
	apiErr := errorFromUpstream(err)
	return &translate.ResponseError{Code: apiErr.code, Message: apiErr.message}
}

// createStreaming serves a stream:true POST /v1/responses once decodeCreate,
// ownerFor and createResponse's own gate acquisition have already accepted
// it. It owns the stream slot createResponse acquired on its behalf for the
// rest of this function's life (see the deferred Release below) and,
// through the same mechanism, owns every write to w from the moment the SSE
// headers go out until the terminator and the [DONE] sentinel have both
// been written or given up on.
//
// Sequencing follows one rule throughout: every write to the client goes
// through emit, and once emit has failed once, every later call is a
// guaranteed no-op. That is what keeps ClientDisconnectMidstreamTotal and
// its paired termination-reason counter firing exactly once per stream no
// matter how many further events this function still has queued up to try
// - a truncated upstream reply routinely leaves several closing events and
// a terminator still to send after the client is already gone - and it is
// what lets every call site below call emit unconditionally, on the happy
// path exactly as on a disconnected one, rather than threading a
// disconnected check through every branch by hand.
func (s *Server) createStreaming(w http.ResponseWriter, r *http.Request, ownerID, bearer string, req *createRequest) {
	// Freed only once this function returns, which is the instant the
	// stream has actually ended: everything below runs synchronously
	// against w, so there is no earlier point at which "the handler
	// returned" and "the stream ended" could come apart. Deferred first, so
	// it is the LAST deferred call to run (defer is LIFO) - after
	// emitter.Close below, never before it, which is what keeps a freed
	// slot from ever being reported while the stream's own terminator and
	// [DONE] frame are still in flight.
	defer s.deps.Streams.Release()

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

	emitter := s.NewEmitterFor(w, 0)
	// Registered before this function's first byte goes out, so it runs on
	// every exit path below, including one that forgets to emit a
	// terminator of its own: see Close's own doc comment for why a stream
	// that just stops is a hard error for a strict client. LIFO with the
	// Release above means this always finishes - synthesised terminator and
	// [DONE] both - before that slot is ever reported free.
	defer emitter.Close()

	skeleton := translate.Skeleton(t.Assemble)
	skeletonPayload := translate.ResponseSnapshotPayload{Response: skeleton}
	// The terminator Close synthesises for a path that forgets to emit one
	// of its own then carries a real in-progress snapshot of this response,
	// wrapped exactly like every other response-carrying event on this
	// stream, rather than Close's own bare error object.
	emitter.FallbackPayload = skeletonPayload

	seq := int64(0)
	next := func() int64 { seq++; return seq }

	disconnected := false
	emit := func(eventType string, payload any) bool {
		if disconnected {
			return false
		}
		if err := emitter.Emit(eventType, next(), payload); err != nil {
			disconnected = true
			obs.ClientDisconnectMidstreamTotal.Inc()
			obs.StreamTerminationsTotal.WithLabelValues(obs.TerminationClientDisconnect).Inc()
			return false
		}
		return true
	}

	// terminate is this function's one path to ending the turn: it builds
	// the outcome object, tries to deliver it as the stream's own
	// terminating event (through emit, so a client already gone sees
	// nothing further attempted), and - for a stored turn - schedules
	// finishTurn to persist exactly that object on a context stripped of
	// this request's own cancellation. That last part is what keeps a
	// client hanging up right here from also costing the turn its own
	// record: schedulePersist's context.WithoutCancel means the write below
	// still runs to completion, tracked by the same persistTracker shutdown
	// already drains, even though ctx itself may already be done.
	terminate := func(status string, respErr *translate.ResponseError, output []translate.Item, usage *translate.Usage, incomplete *translate.IncompleteDetails) {
		resp := streamOutcome(t, status, respErr, output, usage, incomplete)
		emit(translate.TerminalEventType(resp.Status), translate.ResponseSnapshotPayload{Response: resp})
		if t.Req.Store {
			assistantMessages := assistantMessagesFor(output)
			s.schedulePersist(ctx, func(dctx context.Context) {
				s.finishTurn(dctx, t, resp, output, assistantMessages)
			})
		}
	}

	// terminateFailed is terminate's shorthand for every failure path below
	// except a client disconnect (which carries no classifiable err at all,
	// only the fact that a write already failed): it always reports
	// StatusFailed, classified through responseErrorFrom.
	terminateFailed := func(err error, output []translate.Item, usage *translate.Usage) {
		terminate(translate.StatusFailed, responseErrorFrom(err), output, usage, nil)
	}

	// A Python SDK's own stream reader raises RuntimeError the instant its
	// first event is anything but response.created, so this is always the
	// very first frame written, before this function has even tried to
	// build the upstream request.
	if !emit(translate.EventResponseCreated, skeletonPayload) {
		return
	}
	if !emit(translate.EventResponseInProgress, skeletonPayload) {
		return
	}

	chatReq, err := translate.BuildChatRequest(translate.BuildOptions{
		Request: req.Req, Messages: t.Messages, ToolsRaw: req.Req.ToolsRaw, Model: req.Req.Model, Stream: true,
	})
	if err != nil {
		s.log.Error("create streaming: build chat request", slog.String("response_id", t.ID), slog.Any("error", err))
		terminateFailed(err, nil, nil)
		return
	}
	body, err := translate.MarshalChatRequest(chatReq)
	if err != nil {
		s.log.Error("create streaming: marshal chat request", slog.String("response_id", t.ID), slog.Any("error", err))
		terminateFailed(err, nil, nil)
		return
	}

	stream, upErr := s.deps.Upstream.Stream(ctx, upstream.ChatOptions{Bearer: t.Bearer, Body: body})
	if upErr != nil {
		// A failure before the first frame still owes the client its one
		// terminator: nothing has been produced, so output and usage are
		// both nil, the same shape failResponse's non-streaming sibling
		// uses for the identical case.
		terminateFailed(upErr, nil, nil)
		return
	}
	// Mandatory even once Next has already returned false on its own -
	// see Stream's own doc comment for the goroutine and the connection
	// this releases. Deferred here rather than only reached at the bottom
	// of the read loop below, so a disconnect that cuts the loop short
	// still abandons the upstream call instead of leaving it running for a
	// reply nothing downstream will ever forward.
	defer stream.Close()

	acc := translate.NewAccumulator(translate.AccumulatorOptions{
		MintID:        ids.Mint,
		ReasoningMode: string(s.deps.Upstream.Options().ReasoningMode),
		OnChunkCPU:    obs.ObserveChunkCPU,
	})

	// PhaseEmit necessarily includes the wait for the next upstream frame
	// here, unlike the non-streaming translate phase (which only starts
	// once Complete has already returned the whole body): a stream has no
	// single blocking call whose latency this could measure apart from one
	// that arrives a frame at a time, so there is no way to time "this
	// server's own cost" without also timing "how long the upstream took to
	// produce the next token" folded into the same number. The per-chunk
	// translation cost alone, independent of that wait, is what
	// obs.ChunkCPUSeconds already isolates through OnChunkCPU above.
	timer := obs.StartPhase(obs.PhaseEmit, true)
	var ingestErr error
readLoop:
	for stream.Next() {
		var decoded translate.ChatChunk
		var chunk *translate.ChatChunk
		if err := json.Unmarshal(stream.Data(), &decoded); err == nil {
			chunk = &decoded
		}
		events, err := acc.Ingest(chunk)
		for _, ev := range events {
			if !emit(ev.Type, ev.Payload) {
				break readLoop
			}
		}
		if err != nil {
			ingestErr = err
			break readLoop
		}
	}
	timer.Stop()

	// Close runs on every path out of the loop above - a clean [DONE], a
	// truncated or cancelled read, a disconnect, or acc's own internal
	// failure - because AssistantMessages (via assistantMessagesFor below)
	// refuses to render anything until it has: an item still open would
	// have its text or argument string only partway accumulated, and
	// persisting that as this turn's own history would silently truncate
	// what the model actually said, exactly the failure this whole
	// component exists to prevent.
	closingEvents, closeErr := acc.Close()
	if closeErr != nil {
		s.log.Error("create streaming: accumulator close", slog.String("response_id", t.ID), slog.Any("error", closeErr))
	}
	for _, ev := range closingEvents {
		if !emit(ev.Type, ev.Payload) {
			break
		}
	}

	outputItems := acc.Items()
	usage := acc.Usage()

	switch {
	case disconnected:
		// No classifiable err exists for this case - only the fact that a
		// write already failed - so this is the one terminate call that
		// does not go through terminateFailed.
		terminate(translate.StatusFailed, disconnectError, outputItems, usage, nil)
	case ingestErr != nil:
		terminateFailed(ingestErr, outputItems, usage)
	case stream.Err() != nil:
		// stream.Err() is non-nil for every ending other than the [DONE]
		// sentinel arriving - a truncated body, a cancelled or expired
		// context, an oversized frame - and none of those is a clean
		// finish regardless of what acc.FinishReason() happened to capture
		// before the stream broke: a StatusFromFinishReason("") that ran
		// anyway would read an empty finish reason as "the model stopped
		// normally" and report a truncated reply as StatusCompleted, the
		// exact clean-finish lie this function exists to rule out.
		terminateFailed(stream.Err(), outputItems, usage)
	default:
		status, incomplete := translate.StatusFromFinishReason(acc.FinishReason())
		terminate(status, nil, outputItems, usage, incomplete)
	}
}
