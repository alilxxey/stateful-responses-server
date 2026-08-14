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
//
// Sealing (sealReasoningOutput) runs on the RETURNED Response only, never
// on output itself: output is the same slice terminate's own caller goes
// on to persist as this turn's stored history (via persistTurnOutcomeSync
// or finishTurn), and that copy must keep its plaintext reasoning text
// regardless of what the wire response carries.
func (s *Server) streamOutcome(t *turn, status string, respErr *translate.ResponseError, output []translate.Item, usage *translate.Usage, incomplete *translate.IncompleteDetails) *translate.Response {
	opts := t.Assemble
	opts.Status = status
	opts.Error = respErr
	opts.Output = output
	opts.Usage = usage
	opts.Incomplete = incomplete
	resp := translate.AssembleResponse(opts)
	return s.sealReasoningOutput(resp, t.OwnerID, t.Req.WantsReasoningEncryptedContent)
}

// fallbackStreamPayload builds the payload Emitter.FallbackPayload carries
// for t's own stream: what Close synthesises as the terminator on a path
// that returns without ever emitting one of its own - a healthy connection
// whose own handler code forgot, or panicked, between opening the emitter
// and reaching this file's own terminal switch. It reports a genuinely
// failed snapshot, with a real error object, rather than the in-progress
// skeleton response.created/response.in_progress carry: Close always uses
// EventResponseFailed for whatever it synthesises, and a payload whose own
// status field still said "in_progress" under that event type would be
// exactly the self-contradictory, effectively unreadable frame this
// function exists to prevent - not because the wrapping is unreachable
// (Close's own Emit call marshals whatever this returns unconditionally,
// whether or not the write that follows ever lands), but because a client
// that DOES receive it deserves a status and an error object that agree
// with the event they arrived under. t.ID, t.Assemble's model and every
// other echoed field come through streamOutcome exactly as they would on
// any other terminator this file emits.
func (s *Server) fallbackStreamPayload(t *turn) translate.ResponseSnapshotPayload {
	return translate.ResponseSnapshotPayload{
		Response: s.streamOutcome(t, translate.StatusFailed, &translate.ResponseError{
			Code:    translate.CodeServerError,
			Message: "The server closed the stream before it completed.",
		}, nil, nil, nil),
	}
}

// responseErrorFrom renders err through the same closed-vocabulary
// classification failCreate uses for the non-streaming path
// (errorFromUpstream), keeping only the two fields a stored ResponseError
// carries: code and message. err need not be an *upstream.Error - an
// internal accumulator failure or a local request-build failure both reach
// this too, and fall back to the same opaque server_error the non-streaming
// path already gives that class of failure (see errorFromUpstream's own
// doc comment on why that fallback is relied on, not merely guarded
// against). translate.NewResponseError narrows apiErr's own HTTP-envelope
// code down to ResponseError's own closed set - see that function's own doc
// comment for why the two vocabularies must never be conflated.
func responseErrorFrom(err error) *translate.ResponseError {
	apiErr := errorFromUpstream(err)
	return translate.NewResponseError(apiErr.code, apiErr.message)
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

	// The upstream call is attempted BEFORE this handler writes a single
	// byte of the SSE response: nothing below this point has committed to
	// HTTP 200 yet, so a request-build failure or an upstream fault
	// discovered here answers with a real HTTP status, exactly like the
	// identical fault on the non-streaming path does - never an in-band
	// response.failed inside a stream this handler already promised was
	// starting. openai-python's own stream reader requires response.created
	// to be the first EVENT it ever sees, not the first thing this handler
	// does; attempting the call first satisfies that without ever emitting
	// anything at all for a request this server already knows cannot
	// proceed.
	chatReq, err := translate.BuildChatRequest(translate.BuildOptions{
		Request: req.Req, Messages: t.Messages, ToolsRaw: req.Req.ToolsRaw, Model: req.Req.Model, Stream: true,
	})
	if err != nil {
		s.log.Error("create streaming: build chat request", slog.String("response_id", t.ID), slog.Any("error", err))
		errInternal().write(w)
		return
	}
	body, err := translate.MarshalChatRequest(chatReq)
	if err != nil {
		s.log.Error("create streaming: marshal chat request", slog.String("response_id", t.ID), slog.Any("error", err))
		errInternal().write(w)
		return
	}

	stream, upErr := s.deps.Upstream.Stream(ctx, upstream.ChatOptions{Bearer: t.Bearer, Body: body})
	if upErr != nil {
		// The stream was never opened, so this is failCreate's job, shared
		// verbatim with createSync's own identical upstream-failure branch:
		// classify, schedule the failed outcome for a stored turn, and
		// answer with a real HTTP status - never a 200 this handler has not
		// actually earned yet.
		s.failCreate(ctx, w, t, upErr)
		return
	}
	// Mandatory even once Next has already returned false on its own - see
	// Stream's own doc comment for the goroutine and the connection this
	// releases.
	defer stream.Close()

	// 0, not a configured value: NewEmitterFor leaves WriteTimeout at the
	// emitter's own 30s default whenever writeTimeout is not positive, and
	// nothing in Deps names a per-stream write timeout of its own yet for
	// this to forward.
	emitter := s.NewEmitterFor(w, 0)

	skeleton := translate.Skeleton(t.Assemble)
	skeletonPayload := translate.ResponseSnapshotPayload{Response: skeleton}
	emitter.FallbackPayload = s.fallbackStreamPayload(t)

	seq := int64(0)
	next := func() int64 { seq++; return seq }

	disconnected := false
	// markDisconnected latches the stream as over, counts it exactly once
	// under the label a client hanging up owns, and logs it once: every
	// call site below - a mid-emit write failure and, on Close's own
	// return, a sentinel-only write failure - funnels through here so the
	// two can never disagree about what "disconnected" means or double-count
	// the same stream.
	markDisconnected := func(cause string, err error) {
		if disconnected {
			return
		}
		disconnected = true
		obs.ClientDisconnectMidstreamTotal.Inc()
		obs.StreamTerminationsTotal.WithLabelValues(obs.TerminationClientDisconnect).Inc()
		s.log.Info("create streaming: client disconnected",
			slog.String("response_id", t.ID), slog.String("cause", cause), slog.Any("error", err))
	}

	// emit is this function's only path to the client. A write failure -
	// Emitter.Err() non-nil once Emit returns an error - is the ordinary,
	// frequent, expected way a stream ends and is routed to
	// markDisconnected; anything else Emit can fail with (a payload that
	// will not marshal, a malformed frame) is this service's own defect,
	// never the caller's fault, and is logged as one rather than folded
	// into the disconnect count or written into a stored turn's own error
	// message as if the client were the one who left. Both branches return
	// false, so a caller never needs to ask which one fired to know it
	// should stop trying to deliver more.
	emit := func(eventType string, payload any) bool {
		if disconnected {
			return false
		}
		err := emitter.Emit(eventType, next(), payload)
		if err == nil {
			return true
		}
		if writeErr := emitter.Err(); writeErr != nil {
			markDisconnected("write", writeErr)
			return false
		}
		s.log.Error("create streaming: emit failed",
			slog.String("response_id", t.ID), slog.String("event", eventType), slog.Any("error", err))
		return false
	}

	// Registered once emit and markDisconnected both exist, so its own
	// error handling can reuse them, but still before this function's
	// first byte goes out: it runs on every exit path below, including one
	// that forgets to emit a terminator of its own (see Close's own doc
	// comment for why a stream that just stops is a hard error for a
	// strict client), and LIFO with the Release deferred above means it
	// always finishes - synthesised terminator and [DONE] both - before
	// that slot is ever reported free.
	//
	// Close's own returned error is the one signal this function would
	// otherwise have no way to see: every emit call above already routes
	// its own write failures through markDisconnected, but the very last
	// write this stream ever attempts - the [DONE] sentinel itself - runs
	// inside Close, after every call site above has already returned. A
	// client that received a real terminator and then vanished in the
	// instant before the sentinel went out is disconnected exactly as much
	// as one who vanished earlier; only markDisconnected's own idempotency
	// (the disconnected check at its top) keeps this from double-counting
	// a stream markDisconnected already recorded moments ago.
	defer func() {
		if err := emitter.Close(); err != nil {
			markDisconnected("sentinel", err)
		}
	}()

	// terminate is this function's one path to ending the turn: it builds
	// the outcome object and delivers it as the stream's own terminating
	// event (through emit, so a client already gone sees nothing further
	// attempted). A client acts on that event - and the [DONE] sentinel
	// Close writes right after it - never on this handler having merely
	// returned, so a completed or incomplete outcome must be durable BEFORE
	// either is written: see persistTurnOutcomeSync's own doc comment for
	// the race this closes. That write runs synchronously, right here, and
	// downgrades resp to a failure of its own if it fails, rather than ever
	// emitting "completed" or "incomplete" ahead of the row that makes it
	// true. A failed outcome (from the start, or downgraded by the write
	// above just failing) is never eligible as a later turn's own parent
	// either way, so nothing a client can legitimately do next depends on
	// when its own record lands - and, for a genuinely replayable outcome
	// whose core write above already landed, the same holds for the prefix
	// cache alone. Both stay on the detached, tracked, drained path:
	// schedulePersist's context.WithoutCancel means either still runs to
	// completion even though ctx itself may already be done.
	terminate := func(status string, respErr *translate.ResponseError, output []translate.Item, usage *translate.Usage, incomplete *translate.IncompleteDetails) {
		resp := s.streamOutcome(t, status, respErr, output, usage, incomplete)

		replayable := t.Req.Store && historyReplayable(resp.Status)
		persisted := false
		if replayable {
			if perr := s.persistTurnOutcomeSync(ctx, t, resp, output); perr != nil {
				s.log.Error("create streaming: persist turn outcome", slog.String("response_id", t.ID), slog.Any("error", perr))
				resp = s.streamOutcome(t, translate.StatusFailed, responseErrorFrom(perr), output, usage, nil)
			} else {
				persisted = true
			}
		}

		emit(translate.TerminalEventType(resp.Status), translate.ResponseSnapshotPayload{Response: resp})

		if !t.Req.Store {
			return
		}
		assistantMessages := assistantMessagesFor(output)
		switch {
		case persisted:
			// Only the prefix cache is left: an optimisation with a
			// documented fallback (resolveHistory's own rebuildFromPrefix
			// degrading to rebuildFromItems), so nothing about what a
			// client can legitimately do next depends on when, or whether,
			// it lands.
			s.schedulePersist(ctx, func(dctx context.Context) {
				if err := s.savePrefix(dctx, t, assistantMessages); err != nil {
					s.log.Error("create streaming: save prefix", slog.String("response_id", t.ID), slog.Any("error", err))
				}
			})
		case replayable:
			// persistTurnOutcomeSync already tried and failed for this
			// exact turn, above; retrying the same writes through
			// finishTurn here would risk a second attempt at the same item
			// rows under a different timestamp. The row stays exactly
			// where openTurn left it - in_progress - for the stale-response
			// reaper to retire.
		default:
			// This outcome was never eligible as a later turn's own parent
			// to begin with (a client disconnect, an ingest error, a broken
			// upstream stream): its own record is detached, best-effort
			// forensics, since no client request depends on when it lands.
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
	// very first frame written - now genuinely true of this handler's own
	// first WRITE, not merely the first event among ones it happens to
	// emit: the upstream call above already succeeded before either of
	// these two goes out.
	if !emit(translate.EventResponseCreated, skeletonPayload) {
		return
	}
	if !emit(translate.EventResponseInProgress, skeletonPayload) {
		return
	}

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
	// ingestErr and the check below are unreachable through any real
	// upstream content this loop can drive acc.Ingest with, and are kept
	// as defence-in-depth anyway, the same posture Accumulator.Close's own
	// doc comment takes for its identical, checked-but-unreachable guard.
	// The reason spans two other packages, not this one: Ingest returns a
	// non-nil error only when reasoningsplit.Splitter.Err() is set
	// (internal/reasoning/split.go), which only happens once Split is
	// called after Flush already ran; Flush's only caller is
	// Accumulator.Close (internal/translate/accumulator.go); and this loop
	// never calls Close - the statement right after it does, strictly
	// after every stream.Next() call above has already returned false. No
	// chunk this loop ever feeds Ingest can therefore reach that state.
	//
	// Every event acc produces, in this loop and in the closing batch
	// below, passes through sealStreamEvent before emit ever sees it: the
	// accumulator's own reasoning events carry real plaintext the instant
	// they are built, deltas included, so sealing only the terminal
	// response.completed snapshot (as create_sync.go's non-streaming
	// sibling does with sealReasoningOutput alone) would leave every one of
	// those earlier frames leaking the exact text a client asked this
	// service not to hand back. See sealStreamEvent's own doc comment for
	// which event families that covers and why response.output_item.done
	// is where the real token gets minted, not merely redacted.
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
			ev = s.sealStreamEvent(ev, ownerID, t.Req.WantsReasoningEncryptedContent)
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
		ev = s.sealStreamEvent(ev, ownerID, t.Req.WantsReasoningEncryptedContent)
		if !emit(ev.Type, ev.Payload) {
			break
		}
	}

	outputItems := acc.Items()
	usage := acc.Usage()

	// t.Assemble.Model is mutated here, in place, rather than threaded as a
	// parameter through terminate/streamOutcome: every streamOutcome call
	// before this point (response.created, response.in_progress, and any
	// fallback synthesised before the first upstream frame ever arrived)
	// genuinely has no better answer than the client's own requested model,
	// since nothing has been resolved yet at the time those fire - only
	// once the read loop above has actually run does acc.Model() have a
	// real answer to give, and every streamOutcome call from here on
	// (namely terminate's own, below) copies t.Assemble by value, so this
	// is the one place that answer needs to land.
	if m := acc.Model(); m != "" {
		t.Assemble.Model = m
	}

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
