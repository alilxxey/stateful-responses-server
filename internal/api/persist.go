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
			ID:         item.ID(),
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
// Instructions is handed to the renderer unconditionally, whatever the
// caller's own request set: translate.AppendMessages already knows to
// drop a leading instructions message once history.Messages is non-empty,
// since a follow-up turn's own instructions already live inside the
// parent prefix it builds on — repeating that decision here would only be
// a second copy of a rule this file does not own.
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

	opts := translate.RenderOptions{
		Instructions:    req.Req.Instructions,
		OnUnknownRole:   obs.CountUnknownRole,
		OnUnknownItem:   obs.CountUnknownItemType,
		OnUnknownCallID: obs.CountUnknownCallID,
	}
	messages := translate.AppendMessages(history.Messages, historyItems, opts)

	// Mirrors the exact condition AppendMessages just applied above: it
	// strips Instructions the moment history.Messages is non-empty, so this
	// agrees with what was actually rendered rather than merely with what
	// the client asked for — see AssembleOptions.InstructionsApplied's own
	// doc comment for why the two can otherwise differ.
	instructionsApplied := req.Req.Instructions != nil && len(history.Messages) == 0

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
// t.Req.Stream, not anything read back out of ctx, is what times
// obs.PhasePersist's own streaming label: ctx still resolves a value
// lookup against the request's own per-request state (detaching
// cancellation does not detach values — see requestState's own doc
// comment), but that state is sealed by the time a call running this late
// reaches it, and a plain field already carried on t is what keeps this
// function from ever needing to touch a marker or a snapshot on it,
// sealed or not.
func (s *Server) finishTurn(ctx context.Context, t *turn, resp *translate.Response, outputItems []translate.Item, assistantMessages []translate.ChatMessage) {
	if !t.Req.Store {
		return
	}

	timer := obs.StartPhase(obs.PhasePersist, t.Req.Stream)
	defer timer.Stop()

	st, err := s.store()
	if err != nil {
		s.log.Warn("finish turn: store unavailable", slog.String("response_id", t.ID), slog.Any("error", err))
		return
	}

	completedAt := time.Now().UTC()

	if len(outputItems) > 0 {
		rows, err := itemRows(t.ID, t.OwnerID, store.OriginOutput, outputItems, completedAt)
		if err != nil {
			s.log.Error("finish turn: encode output items", slog.String("response_id", t.ID), slog.Any("error", err))
		} else if err := st.AppendItems(ctx, rows); err != nil {
			s.log.Error("finish turn: append output items", slog.String("response_id", t.ID), slog.Any("error", err))
		}
	}

	if usageRaw, err := json.Marshal(resp.Usage); err != nil {
		s.log.Error("finish turn: marshal usage", slog.String("response_id", t.ID), slog.Any("error", err))
	} else if err := st.SetResponseUsage(ctx, t.OwnerID, t.ID, usageRaw); err != nil {
		s.log.Error("finish turn: set usage", slog.String("response_id", t.ID), slog.Any("error", err))
	}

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

	if err := s.savePrefix(ctx, t, assistantMessages); err != nil {
		s.log.Error("finish turn: save prefix", slog.String("response_id", t.ID), slog.Any("error", err))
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
// turn (no ParentResponseID) or one that has drifted deps.SnapshotInterval
// turns from its own nearest snapshot instead gets a full snapshot,
// bounding how many hops a later prefix walk needs to reassemble it
// rather than letting a chain of deltas grow without limit.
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
	if t.History.ParentResponseID != nil && t.History.PrefixChainLen < s.deps.SnapshotInterval {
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
