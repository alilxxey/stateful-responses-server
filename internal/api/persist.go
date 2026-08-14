package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// turn is one request's own life, from the moment its identity is minted to
// the moment its output is durable. Req keeps the createRequest it was
// opened from, so a later step never has to re-derive a decision (Store,
// Stream, the parsed input items) the handler already made once. History
// and Messages are resolveHistory's and openTurn's own outputs, carried
// onward exactly as built rather than re-rendered by anything downstream —
// the same discipline resolvedHistory's own doc comment already states for
// Messages. Assemble is the translate.AssembleOptions a caller fills the
// outcome fields (Output, Usage, Status, Error, Incomplete) onto once the
// upstream call actually returns; everything openTurn already knows ahead
// of that call is set here, once, so nothing downstream has to re-derive
// it from Req a second time.
type turn struct {
	ID      string
	OwnerID string
	Bearer  string

	Req       *createRequest
	CreatedAt time.Time
	History   resolvedHistory
	Assemble  translate.AssembleOptions
	Messages  []translate.ChatMessage
}

// itemIDStampPrefix names the id prefix an item that arrived with no id of
// its own should be minted under, and reports whether this is a kind of
// item that gets one at all. item_reference is deliberately excluded: its
// own id field names the item it points AT, not its own identity (see
// translate.ItemReference's own doc comment), so an empty one is a broken
// pointer, not a missing identity — minting a fresh id for it would only
// replace one meaningless value with another, never repair what it points
// at.
func itemIDStampPrefix(item translate.Item) (string, bool) {
	switch {
	case item.Message != nil:
		return ids.PrefixMessage, true
	case item.FunctionCall != nil:
		return ids.PrefixFunctionCall, true
	case item.FunctionCallOutput != nil:
		return ids.PrefixFunctionCallOutput, true
	case item.Reasoning != nil:
		return ids.PrefixReasoning, true
	default:
		return "", false
	}
}

// stampItemIDs mints an id, in place, for every item in items that does not
// already carry one and is a kind itemIDStampPrefix covers. A real client
// routinely sends a message with no id at all — an SDK's own loose
// EasyInputMessage shape never carries one — and every item this service
// stores must be individually addressable afterward: by GetItem, by a
// later turn's own item_reference, or as the id a listing endpoint hands
// back. An item that reaches storage without one would be unreachable by
// every one of those paths for as long as the row exists.
func stampItemIDs(items []translate.Item) {
	for i := range items {
		if items[i].ID() != "" {
			continue
		}
		prefix, ok := itemIDStampPrefix(items[i])
		if !ok {
			continue
		}
		items[i].SetID(ids.Mint(prefix))
	}
}

// rowID resolves the identifier a stored row's own ID column gets, which is
// ALWAYS item.ID() when that is non-empty, for every kind except
// item_reference. This is not a free architectural choice: the official
// OpenAI SDKs' own cursor-following code reads the next "after" value
// straight off the last item in the page body, never off this envelope's
// own first_id/last_id fields - openai-node's own installed
// CursorPage.nextPageRequestOptions() (core/pagination.ts) builds it from
// `data[data.length - 1]?.id`, full stop, confirmed by reading that
// installed source directly rather than assumed. Whatever id an item
// displays IS the value a real client sends back as a cursor, for every
// item that can ever be the last one on a page, so the row storing it must
// resolve under that exact same value, through the same items.id column
// GetItem's own WHERE clause reads - a row id minted independent of the
// item's own displayed identity instead makes the first page work and
// every later one 404, verified directly against the real, installed Node
// SDK's own auto-pagination, not merely against a hand-built second
// request that only proves this layer agrees with itself.
//
// item_reference is the one kind this cannot apply to: its own ID() names
// the item it points AT, never a row of its own (translate.ItemReference's
// own doc comment says so directly), so reusing it as this row's key would
// give two unrelated rows - the reference's own row, and the target's own,
// original row - the same primary key material. A row id minted here
// instead is never handed to a caller as if it were the reference's own
// target - see newListEnvelope and listInputItems' own row-id stamping,
// both of which already treat this column as a storage detail distinct
// from the item's own identity where item_reference is concerned - so
// nothing a client reads back off the item itself changes. This does not
// reopen the SDK hazard the paragraph above describes: a client
// auto-paginating the SAME page that just wrote the reference reaches it
// fine, since the freshly-minted row id is what that page's own last_id
// and data[-1].id both carry for it. What stops resolving is a STALE
// cursor a client already held from an OLDER turn, obtained before a LATER
// turn ever replayed the same reference - the wall a same-page walk hits
// there instead, has_more still true with no further id to walk, is the
// identical truncation an unmodelled item already produces, and this
// build cannot avoid it without either rewriting a client-owned reference
// id or resolving item_reference to its target at read time, neither of
// which this layer does.
//
// A client-supplied id reused across two entirely separate turns on an
// ordinary item (not item_reference) is consequently NOT closed by this
// function: the row for the second turn reuses that id exactly as this
// function's own contract requires, and GetItem's "order by created_at
// desc limit 1" tie-break then resolves it to whichever turn is newest,
// exactly the shape the SDK compatibility requirement above forces this
// layer to accept. Closing that gap without breaking real-SDK
// auto-pagination would need detecting the reuse against already-stored
// content before ever minting a row for it - a cross-turn lookup this
// function deliberately does not perform, so that gap stays open rather
// than being closed at the cost of the guarantee this comment exists to
// state.
func rowID(item translate.Item) string {
	if item.Reference != nil {
		return ids.Mint(ids.PrefixItem)
	}
	if id := item.ID(); id != "" {
		return id
	}
	return ids.Mint(ids.PrefixItem)
}

// errDuplicateInputItemID marks a create request whose own input array
// gives the same displayed id to two distinct items. Once every row's own
// storage key is independent of what it displays (rowID, above), storage
// itself can no longer detect this on its own: two such items now write
// two perfectly good, undamaged rows under two unrelated keys, so there is
// no primary-key collision left for AppendItems to reject. The ambiguity
// this catches instead is what a client itself is left with afterward - two
// entries in its own reply that both claim the same id, with nothing in
// the response able to tell it which one a later reference to that id was
// ever meant to name - so this layer refuses to guess and rejects the
// request before anything is written.
var errDuplicateInputItemID = errors.New("api: two input items share one id")

// duplicateDisplayedItemID reports the first id two or more items in items
// share through their own displayed identity (Item.ID()), never through
// anything storage assigns. An item with no id of its own is skipped:
// every modelled kind but item_reference already has one by the time a
// request reaches here (stampItemIDs, run inside openTurn before
// persistInput ever calls this), so an empty ID() at this point names a
// kind stampItemIDs deliberately never mints for, and two such items
// sharing "" is not a claim that they are the same item at all - see
// itemIDStampPrefix's own doc comment for why item_reference and an
// unmodelled item are both left exactly as they arrived.
func duplicateDisplayedItemID(items []translate.Item) (string, bool) {
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		id := item.ID()
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			return id, true
		}
		seen[id] = struct{}{}
	}
	return "", false
}

// itemRows converts items into the batch store.ItemStore.AppendItems
// accepts, stamping every row with the same response id, owner id, origin
// and created-at. persistInput's own input write and finishTurn's own
// output write are the identical conversion, run at two different points
// in a turn's life; keeping it in one place is what stops the two from
// ever drifting into encoding an item differently depending on which side
// of the upstream call wrote it.
func itemRows(responseID, ownerID string, origin store.Origin, items []translate.Item, createdAt time.Time) ([]store.Item, error) {
	rows := make([]store.Item, len(items))
	for i, item := range items {
		stored, err := translate.ToStored(item)
		if err != nil {
			return nil, fmt.Errorf("api: encode item %d: %w", i, err)
		}
		rows[i] = store.Item{
			ID:         rowID(item),
			ResponseID: responseID,
			OwnerID:    ownerID,
			Origin:     origin,
			Seq:        int32(i),
			Type:       stored.Type,
			Role:       stored.Role,
			CallID:     stored.CallID,
			Payload:    stored.Payload,
			CreatedAt:  createdAt,
		}
	}
	return rows, nil
}

// openTurn mints this turn's own identity, resolves the history it builds
// on, and renders the message array both the upstream call and, once the
// turn finishes, savePrefix's own materialised blob are built from. When
// req.Store is true it also writes the response row up front, with
// StatusInProgress and no CompletedAt, before returning: a pod that dies
// before the upstream call ever finishes still leaves a reapable row
// behind instead of nothing at all. On the store:false path this writes
// nothing at all — the same contract store.Store's own package doc
// describes for that path holds here down to the last statement, not
// merely for the request as a whole.
//
// Whether Instructions renders at all is decided once, here, by
// historyEmpty below — not left to translate.AppendMessages' own internal
// strip-if-non-empty rule to decide alone. AppendMessages would reach the
// identical answer on its own (a follow-up turn's own instructions already
// live inside the parent prefix it builds on, so it strips a resend), but
// this file also has to answer a second question AppendMessages has no
// return value for at all: whether AssembleOptions.InstructionsApplied,
// the wire signal for what the client saw applied, should be true (see
// that field's own doc comment — computing "was the prefix empty" is
// explicitly this caller's job, not translate's). Deciding historyEmpty
// once and using it for both — gating what opts.Instructions carries into
// the render AND setting InstructionsApplied — means the two can never
// silently disagree with each other the way two independently written
// copies of "len(history.Messages) == 0" could.
func (s *Server) openTurn(ctx context.Context, ownerID, bearer string, req *createRequest) (*turn, *apiError) {
	id := ids.Mint(ids.PrefixResponse)
	createdAt := time.Now().UTC()

	history, err := s.resolveHistory(ctx, ownerID, req.Req.PreviousResponseID)
	if err != nil {
		return nil, errorFromStore(err)
	}

	stampItemIDs(req.InputItems)

	// Unsealing runs before InputItems is rendered into messages below, so
	// an echoed reasoning item's plaintext Content is back in place by the
	// time AppendMessages walks it — exactly the same shape a stored
	// reasoning item already has once history is rebuilt from items. An
	// item whose token does not open degrades on its own: RenderMessages
	// contributes nothing for a reasoning item with no Content, which is
	// what this item is left with UNLESS the client also sent real
	// plaintext Content of its own alongside the token that failed to open
	// — that plaintext is the client's own already-accepted input either
	// way, not something this unseal step ever introduces or removes; see
	// UnsealReasoning's own doc comment.
	translate.UnsealReasoning(req.InputItems, s.unsealOpen(ownerID), obs.ReasoningUnsealFailedTotal.Inc)

	historyItems := make([]translate.HistoryItem, len(req.InputItems))
	for i, item := range req.InputItems {
		historyItems[i] = translate.HistoryItem{ResponseID: id, Origin: int16(store.OriginInput), Seq: int32(i), Item: item}
	}

	// historyEmpty is exactly the fact AppendMessages would otherwise
	// compute internally to decide whether to strip Instructions; see this
	// function's own doc comment for why deciding it once, here, and
	// reusing it for both opts.Instructions and instructionsApplied is
	// what keeps the two from being able to drift apart.
	historyEmpty := len(history.Messages) == 0

	opts := translate.RenderOptions{
		OnUnknownRole: obs.CountUnknownRole,
		// OnUnknownItem is deliberately left unwired here: decodeCreate's
		// own ParseInput call (create.go) already counts every unmodelled
		// item in req.InputItems exactly once, at the moment it parses the
		// request's own JSON. That is the one true "arrival" this metric
		// means to track (see UnknownItemTypeTotal's own doc comment on
		// the rate comparison it exists for); this render walks the same
		// items again to build the outgoing prompt, and a second increment
		// here for the identical item on the identical request would only
		// double the count without a second arrival to justify it.
		OnUnknownCallID: obs.CountUnknownCallID,
	}
	if historyEmpty {
		opts.Instructions = req.Req.Instructions
	}
	messages := translate.AppendMessages(history.Messages, historyItems, opts)

	instructionsApplied := historyEmpty && req.Req.Instructions != nil

	t := &turn{
		ID:        id,
		OwnerID:   ownerID,
		Bearer:    bearer,
		Req:       req,
		CreatedAt: createdAt,
		History:   history,
		Messages:  messages,
		Assemble: translate.AssembleOptions{
			ID:                  id,
			CreatedAt:           createdAt,
			Model:               req.Req.Model,
			Request:             req.Req,
			InstructionsApplied: instructionsApplied,
			ToolsRaw:            req.Req.ToolsRaw,
			Store:               req.Store,
			Background:          req.Req.Background,
			PreviousResponseID:  history.ParentResponseID,
		},
	}

	if req.Store {
		st, err := s.store()
		if err != nil {
			return nil, errorFromStore(err)
		}
		if _, err := st.CreateResponse(ctx, store.NewResponse{
			ID:                 id,
			OwnerID:            ownerID,
			PreviousResponseID: history.ParentResponseID,
			Model:              req.Req.Model,
			Status:             store.StatusInProgress,
			Background:         req.Req.Background,
			Instructions:       req.Req.Instructions,
			Metadata:           req.Req.Metadata,
			ToolsRaw:           []byte(req.Req.ToolsRaw),
			RequestRaw:         req.Raw,
			CreatedAt:          createdAt,
		}); err != nil {
			return nil, errorFromStore(err)
		}
	}

	return t, nil
}

// persistInput writes t's own input items, tagged OriginInput and numbered
// by their position in req.InputItems — the same order the render that
// built t.Messages already walked them in. It performs no store call at
// all when t.Req.Store is false, matching openTurn's own response-row
// write on that same path.
//
// The duplicate-displayed-id check runs before anything else here, ahead
// of the store lookup: it is a fact about req.InputItems alone, so there
// is nothing to gain from reaching storage first to discover it, and every
// other rejection this function can produce (an encode failure, a store
// outage) already happens before the write too.
func (s *Server) persistInput(ctx context.Context, t *turn) error {
	if !t.Req.Store || len(t.Req.InputItems) == 0 {
		return nil
	}

	if id, dup := duplicateDisplayedItemID(t.Req.InputItems); dup {
		return fmt.Errorf("api: persist input: %w: id %q", errDuplicateInputItemID, id)
	}

	st, err := s.store()
	if err != nil {
		return err
	}

	rows, err := itemRows(t.ID, t.OwnerID, store.OriginInput, t.Req.InputItems, t.CreatedAt)
	if err != nil {
		return fmt.Errorf("api: persist input: %w", err)
	}
	if err := st.AppendItems(ctx, rows); err != nil {
		return fmt.Errorf("api: persist input: append items: %w", err)
	}
	return nil
}

// finishTurn writes the parts of a turn that exist only once the upstream
// call has actually returned: resp's own output items, its usage, its
// terminal status and completion time, and the materialised prefix a
// follow-up turn will build on. The caller runs this on a context already
// detached from the request's own cancellation, typically without waiting
// for it to return, so every step here is best-effort and logged rather
// than propagated: a persistence failure at this point can no longer
// change what the client already read off the wire, and treating any one
// step's failure as fatal would only stop the steps after it from getting
// their own chance to succeed.
//
// This is safe ONLY because every caller of this function reaches it with
// resp.Status already StatusFailed: failCreate's own error path, and
// createStreaming's terminate closure on every branch that never attempts
// persistTurnOutcomeSync below. A failed turn is never eligible as a later
// turn's own previous_response_id (resolveHistory's own historyReplayable
// gate refuses it outright), so nothing about what a client can
// legitimately do next depends on when, or even whether, this detached
// write lands — unlike a completed or incomplete outcome, which becomes a
// legal parent the instant the client sees it and therefore may never be
// told to a client before persistTurnOutcomeSync below has actually run.
// Do not add a new call site that reaches this with a replayable status;
// use persistTurnOutcomeSync, synchronously, instead.
//
// One step is the deliberate exception to "best-effort": the terminal
// status write. openTurn stamped this row in_progress, with no
// completed_at, specifically so a pod that dies mid-turn leaves a reapable
// record instead of nothing — that marker is the ONLY signal this system
// has that a turn's own content is not whole. Writing a terminal status
// over it regardless of whether the output items actually made it into
// storage would erase that signal and leave a gutted turn — real usage,
// real status, real completed_at, an assistant message with no question
// in front of it once replayed — permanently indistinguishable from a
// healthy one. So when the output-item write fails, this skips the status
// write and leaves the row in_progress for FailStaleResponses to retire;
// the usage write still runs exactly as before, since it does not make a
// partial write look whole the way stamping "completed" over one does.
//
// The prefix blob is gated on resp.Status itself, via historyReplayable,
// not merely on contentWritten: see savePrefix's own call site below for
// why writing one for a turn a client did not successfully receive would
// poison every later turn built on it, not merely this one.
//
// t.Req.Stream, not anything read back out of ctx, is what times
// obs.PhasePersist's own streaming label: ctx still resolves a value
// lookup against the request's own per-request state (detaching
// cancellation does not detach values — see requestState's own doc
// comment), but that state is sealed by the time a call running this late
// reaches it, and a plain field already carried on t is what keeps this
// function from ever needing to touch a marker or a snapshot on it,
// sealed or not. The timer itself starts only once the store is confirmed
// reachable, not before: starting it around the s.store() check too would
// let a store outage contribute a flood of near-instant observations that
// pull the phase's own latency percentiles down exactly when they should
// be climbing.
func (s *Server) finishTurn(ctx context.Context, t *turn, resp *translate.Response, outputItems []translate.Item, assistantMessages []translate.ChatMessage) {
	if !t.Req.Store {
		return
	}

	st, err := s.store()
	if err != nil {
		s.log.Warn("finish turn: store unavailable", slog.String("response_id", t.ID), slog.Any("error", err))
		return
	}

	timer := obs.StartPhase(obs.PhasePersist, t.Req.Stream)
	defer timer.Stop()

	completedAt := time.Now().UTC()

	// contentWritten tracks whether outputItems, the turn's own content,
	// actually made it into storage. len(outputItems) == 0 leaves it true:
	// a turn with nothing to write has nothing that could have failed to
	// write, so a genuinely content-free terminal outcome (an upstream
	// failure before any output existed at all) still reaches its real
	// terminal status below.
	contentWritten := true
	if len(outputItems) > 0 {
		// t.CreatedAt, not completedAt: created_at is part of the items
		// primary key InsertItems' own ON CONFLICT DO NOTHING targets (see
		// itemRows), and t.CreatedAt is the one value stable across a retry
		// of this exact turn - completedAt is a fresh clock read on every
		// attempt, which would give a replay a different key each time and
		// leave the conflict clause with nothing to catch.
		rows, err := itemRows(t.ID, t.OwnerID, store.OriginOutput, outputItems, t.CreatedAt)
		if err != nil {
			s.log.Error("finish turn: encode output items", slog.String("response_id", t.ID), slog.Any("error", err))
			contentWritten = false
		} else if err := st.AppendItems(ctx, rows); err != nil {
			s.log.Error("finish turn: append output items", slog.String("response_id", t.ID), slog.Any("error", err))
			contentWritten = false
		}
	}

	if usageRaw, err := json.Marshal(resp.Usage); err != nil {
		s.log.Error("finish turn: marshal usage", slog.String("response_id", t.ID), slog.Any("error", err))
	} else if err := st.SetResponseUsage(ctx, t.OwnerID, t.ID, usageRaw); err != nil {
		s.log.Error("finish turn: set usage", slog.String("response_id", t.ID), slog.Any("error", err))
	}

	if !contentWritten {
		s.log.Error("finish turn: content write failed, leaving status in_progress for the reaper",
			slog.String("response_id", t.ID))
	} else {
		upd := store.StatusUpdate{Status: store.Status(resp.Status), CompletedAt: &completedAt}
		if resp.Error != nil {
			if raw, err := json.Marshal(resp.Error); err != nil {
				s.log.Error("finish turn: marshal error", slog.String("response_id", t.ID), slog.Any("error", err))
			} else {
				upd.Error = raw
			}
		}
		if resp.IncompleteDetails != nil {
			if raw, err := json.Marshal(resp.IncompleteDetails); err != nil {
				s.log.Error("finish turn: marshal incomplete details", slog.String("response_id", t.ID), slog.Any("error", err))
			} else {
				upd.IncompleteDetails = raw
			}
		}
		// resp.Model carries the upstream's own resolved model whenever the
		// reply reported one (see translateCompletion's and streamOutcome's
		// own AssembleOptions.Model handling); the row CreateResponse wrote
		// still holds the client's own requested model, stamped before any
		// upstream call ran, so a later GET must see this settled value
		// instead.
		if resp.Model != "" {
			model := resp.Model
			upd.Model = &model
		}
		if err := st.SetResponseStatus(ctx, t.OwnerID, t.ID, upd); err != nil {
			s.log.Error("finish turn: set status", slog.String("response_id", t.ID), slog.Any("error", err))
		}
	}

	// A blob is a cache of a valid prefix: caching one for a turn whose
	// own status a client could not have actually received as settled
	// content (see historyReplayable) would let that turn's own unseen
	// generation become the starting point every later turn in this
	// conversation is rendered on top of, permanently, since each new
	// blob is built from the one before it. Item rows are written
	// regardless, above, for an operator's own forensics; resolveHistory's
	// own historyReplayable check is what stops a REPLAY from ever reading
	// them back as if they were part of the conversation.
	if historyReplayable(resp.Status) {
		if err := s.savePrefix(ctx, t, assistantMessages); err != nil {
			s.log.Error("finish turn: save prefix", slog.String("response_id", t.ID), slog.Any("error", err))
		}
	}
}

// persistTurnOutcomeSync durably writes resp's own output items, usage and
// terminal status, on the SAME goroutine as - and strictly before - the
// caller that is about to tell its own client resp succeeded.
//
// A completed or incomplete outcome becomes a legal previous_response_id
// the instant a client sees it (resolveHistory's own historyReplayable gate
// lets either status through), and the client acts on what it was just
// told, not on when this server's own detached write happens to land. Once
// finishTurn's detachment (schedulePersist, run after the client already
// has its answer) was applied uniformly to every outcome, a client fast
// enough to chain its own just-completed turn via previous_response_id
// could be told, correctly by the row's own contents and incorrectly by
// what it had just been promised a moment earlier, that the turn it was
// just handed never finished (errPreviousResponseNotReplayable, a 400).
// This is that fix's own mechanism: every caller that is still able to
// withhold "succeeded" from its client - createSync's own success path,
// createStreaming's terminator for a replayable outcome - calls this
// BEFORE writing that claim anywhere a client can read it, and downgrades
// to a failure of its own if this returns an error, rather than ever
// letting "completed" reach a client ahead of the row that makes it true.
//
// Unlike finishTurn, a failure here does not continue past itself: nothing
// calling this synchronously may go on to tell its own client resp
// succeeded once any step of actually making it durable has failed, so
// there is no value in still attempting the later steps the way
// finishTurn's own best-effort design does for a write nobody is waiting
// on. The row stays exactly where openTurn left it - in_progress - for the
// same stale-response reaper finishTurn's own failure path already relies
// on; retrying the same writes through finishTurn instead would risk a
// second attempt at the same item rows under a different timestamp, which
// is why no caller of this function may fall back to finishTurn for the
// SAME turn on the same outcome.
//
// The prefix blob is deliberately NOT this function's job: savePrefix is
// an optimisation over resolveHistory's own from-items rebuild, which
// exists specifically so a cold or missing prefix cache degrades a
// follow-up turn's history resolution rather than breaking it (see
// rebuildFromPrefix's own doc comment on errPrefixUnusable). Nothing about
// what a client can legitimately do next depends on when, or whether, that
// write lands, so it belongs on the detached, tracked, drained path
// instead - the caller schedules it separately, after this function has
// already succeeded.
//
// ctx is detached from the caller's own cancellation before any store call
// runs, the same way schedulePersist detaches finishTurn's own writes, and
// for the identical reason: by the time this function is called, the
// upstream has already produced everything it is going to produce. A
// client that hangs up in exactly this window has not un-happened the
// generation it was billed for; it has only made itself unable to read the
// terminal event this function's own caller is about to try to send. Were
// ctx left as the caller's own r.Context(), that ordinary disconnect would
// cancel the one write that makes the turn durable, this function would
// return an error, and its own caller would downgrade a genuinely complete
// generation to a stored "failed" outcome that is never eligible as a
// later turn's own parent - silently discarding real, already-billed work
// for no better reason than the client not sticking around to be told it
// succeeded. Detaching trades that loss for a bounded wait instead:
// detachedPersistTimeout, the same ceiling schedulePersist's own detached
// writes already accept, still bounds how long a genuinely wedged
// connection can hold this goroutine open.
func (s *Server) persistTurnOutcomeSync(ctx context.Context, t *turn, resp *translate.Response, outputItems []translate.Item) error {
	if !t.Req.Store {
		return nil
	}

	st, err := s.store()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachedPersistTimeout)
	defer cancel()

	timer := obs.StartPhase(obs.PhasePersist, t.Req.Stream)
	defer timer.Stop()

	completedAt := time.Now().UTC()

	if len(outputItems) > 0 {
		// t.CreatedAt, not completedAt: see finishTurn's own identical
		// substitution above for why the items primary key needs the
		// stable value here, not a fresh clock read.
		rows, err := itemRows(t.ID, t.OwnerID, store.OriginOutput, outputItems, t.CreatedAt)
		if err != nil {
			return fmt.Errorf("api: persist turn outcome: encode output items: %w", err)
		}
		if err := st.AppendItems(ctx, rows); err != nil {
			return fmt.Errorf("api: persist turn outcome: append output items: %w", err)
		}
	}

	usageRaw, err := json.Marshal(resp.Usage)
	if err != nil {
		return fmt.Errorf("api: persist turn outcome: marshal usage: %w", err)
	}
	if err := st.SetResponseUsage(ctx, t.OwnerID, t.ID, usageRaw); err != nil {
		return fmt.Errorf("api: persist turn outcome: set usage: %w", err)
	}

	upd := store.StatusUpdate{Status: store.Status(resp.Status), CompletedAt: &completedAt}
	if resp.Error != nil {
		raw, err := json.Marshal(resp.Error)
		if err != nil {
			return fmt.Errorf("api: persist turn outcome: marshal error: %w", err)
		}
		upd.Error = raw
	}
	if resp.IncompleteDetails != nil {
		raw, err := json.Marshal(resp.IncompleteDetails)
		if err != nil {
			return fmt.Errorf("api: persist turn outcome: marshal incomplete details: %w", err)
		}
		upd.IncompleteDetails = raw
	}
	// See finishTurn's own identical Model handling: the row CreateResponse
	// wrote still holds the client's own requested model, and resp.Model
	// here is the upstream's own resolved one whenever a reply reported it.
	if resp.Model != "" {
		model := resp.Model
		upd.Model = &model
	}
	if err := st.SetResponseStatus(ctx, t.OwnerID, t.ID, upd); err != nil {
		return fmt.Errorf("api: persist turn outcome: set status: %w", err)
	}

	return nil
}

// savePrefix materialises stored — t.Messages (everything that went
// upstream this turn, history included) plus assistantMessages (this
// turn's own output) — as the blob the NEXT follow-up turn's own history
// resolution builds on: exactly what makes that next turn a concatenation
// rather than a full re-render.
//
// Within s.deps.SnapshotInterval turns of the nearest snapshot, the write
// is a delta carrying only the suffix beyond t.History.Messages — what
// this turn actually added on top of what it started from — so disk usage
// stays linear rather than quadratic in a conversation's length. A root
// turn (no ParentResponseID), one that has drifted deps.SnapshotInterval
// turns from its own nearest snapshot, or — critically — one whose own
// history came from the items fallback rather than the prefix fast path
// instead gets a full snapshot. That last case is not an optimisation, it
// is what makes the cache recover at all: resolvedHistory.PrefixChainLen
// stays 0 whenever FromPrefix is false (its own doc comment states this),
// so a turn served from items always satisfies "PrefixChainLen <
// SnapshotInterval" and would otherwise write ANOTHER delta on top of a
// parent chain already known to be unusable — a delta nothing can ever
// walk, served by a history rebuild that then also has no chain to reach.
// Requiring FromPrefix here is what turns "one blob write fails" into "one
// extra snapshot next turn" instead of "this conversation never has a
// usable prefix cache again".
func (s *Server) savePrefix(ctx context.Context, t *turn, assistantMessages []translate.ChatMessage) error {
	st, err := s.store()
	if err != nil {
		return err
	}

	stored := translate.ConcatMessages(t.Messages, assistantMessages)

	raw, err := translate.MarshalMessages(stored)
	if err != nil {
		return fmt.Errorf("api: save prefix: marshal snapshot: %w", err)
	}
	// The full rendered length, captured before raw is possibly narrowed to
	// a delta's own suffix below: this is the denominator ObservePrefixReuse
	// measures reuse against, the size of what this turn just made durable,
	// not merely of whatever ends up on the wire for this one write.
	fullLen := len(raw)

	kind, parent := store.BlobSnapshot, (*string)(nil)
	if t.History.FromPrefix && t.History.ParentResponseID != nil && t.History.PrefixChainLen < s.deps.SnapshotInterval {
		kind, parent = store.BlobDelta, t.History.ParentResponseID
		raw, err = translate.MarshalMessages(stored[len(t.History.Messages):])
		if err != nil {
			return fmt.Errorf("api: save prefix: marshal delta: %w", err)
		}
	}

	// A root turn (t.History.ParentResponseID nil, the same test savePrefix
	// already uses above to pick snapshot over delta) has no prefix to
	// reuse by construction: ReusedBytes is 0 not because caching failed
	// but because there was nothing yet to cache against. Recording it
	// anyway would land in the histogram's le=0 bucket next to a genuine
	// cache miss on a follow-up turn, making the two indistinguishable in
	// a conversation-heavy workload's own share-at-zero reading. Skipping
	// it here matches ObservePrefixReuse's own zero-denominator skip: it
	// already treats "nothing measured yet" as a different claim from
	// "nothing reused", and a root turn is exactly that same case on the
	// numerator side instead of the denominator.
	if t.History.ParentResponseID != nil {
		obs.ObservePrefixReuse(fullLen, t.History.ReusedBytes)
	}

	return st.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: t.ID,
		Kind:       kind,
		ParentID:   parent,
		Body:       store.CompressBlob(s.deps.Compress, nil, raw),
		RawLen:     store.ClampInt32(len(raw)),
		PromptHash: translate.PromptHash(stored),
		// t.CreatedAt, not time.Now(): prefix_blobs' primary key is
		// (response_id, created_at) and InsertPrefixBlob carries no ON
		// CONFLICT clause, so a fresh clock read here would let a retried
		// save of the same turn land as a second, undetected row every
		// time instead of a real, catchable conflict on the one value that
		// stays fixed for this turn across any number of attempts.
		CreatedAt: t.CreatedAt,
	})
}
