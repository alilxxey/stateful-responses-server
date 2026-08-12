package api

import (
	"context"
	"encoding/json"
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
// NOT always item.ID(): item_reference and any item type this layer never
// learned to model at all are the two kinds itemIDStampPrefix already
// refuses to mint an id for (see its own doc comment - a reference's id
// names something else, and an unmodelled item has no typed field to mint
// one into), so item.ID() can legitimately still be empty by the time a
// batch reaches here. Two such items in one AppendItems batch previously
// wrote the SAME empty string into this column: every row in one batch
// shares one created_at, the table's primary key is (id, created_at), and
// AppendItems' own ON CONFLICT (id, created_at) DO NOTHING - added for
// retry idempotency, never for this - silently kept only the first and
// discarded the second, real, distinct item a client actually sent. A fresh
// id minted here only for the ROW's own column, never written back onto
// the item's own typed payload, gives every row its own storage key while
// leaving translate.ToStored's byte-for-byte contract on the payload itself
// untouched: this is a storage-key detail an unmodelled item's own
// Item.ID() accessor already refuses to surface back to a client (see that
// method's own doc comment), so a synthetic value here changes nothing a
// caller could ever read off the item itself.
func rowID(item translate.Item) string {
	if id := item.ID(); id != "" {
		return id
	}
	return ids.Mint(ids.PrefixItem)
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
		OnUnknownRole:   obs.CountUnknownRole,
		OnUnknownItem:   obs.CountUnknownItemType,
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
func (s *Server) persistInput(ctx context.Context, t *turn) error {
	if !t.Req.Store || len(t.Req.InputItems) == 0 {
		return nil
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
		rows, err := itemRows(t.ID, t.OwnerID, store.OriginOutput, outputItems, completedAt)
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

	obs.ObservePrefixReuse(fullLen, t.History.ReusedBytes)

	return st.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: t.ID,
		Kind:       kind,
		ParentID:   parent,
		Body:       store.CompressBlob(nil, raw),
		RawLen:     int32(len(raw)),
		PromptHash: translate.PromptHash(stored),
		CreatedAt:  time.Now().UTC(),
	})
}
