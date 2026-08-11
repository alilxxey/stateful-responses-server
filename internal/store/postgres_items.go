package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store/sqlcgen"
)

// itemFromRow converts one generated row into the store's Item shape.
func itemFromRow(r sqlcgen.Item) Item {
	return Item{
		ID:             r.ID,
		ResponseID:     r.ResponseID,
		ConversationID: r.ConversationID,
		OwnerID:        r.OwnerID,
		Origin:         Origin(r.Origin),
		Seq:            r.Seq,
		Type:           r.Type,
		Role:           r.Role,
		CallID:         r.CallID,
		Payload:        r.Payload,
		CreatedAt:      r.CreatedAt,
	}
}

// itemsFromRows converts a batch of rows, preserving order.
func itemsFromRows(rows []sqlcgen.Item) []Item {
	out := make([]Item, len(rows))
	for i, r := range rows {
		out[i] = itemFromRow(r)
	}
	return out
}

// batchItem is the JSON shape queries/items.sql's InsertItems decodes back
// into columns via jsonb_to_recordset; field names must match its column
// list exactly, since jsonb_to_recordset matches by name, not position.
type batchItem struct {
	ID             string          `json:"id"`
	ResponseID     string          `json:"response_id"`
	ConversationID *string         `json:"conversation_id"`
	OwnerID        string          `json:"owner_id"`
	Origin         int16           `json:"origin"`
	Seq            int32           `json:"seq"`
	Type           string          `json:"type"`
	Role           *string         `json:"role"`
	CallID         *string         `json:"call_id"`
	Payload        json.RawMessage `json:"payload"`
	CreatedAt      time.Time       `json:"created_at"`
}

// marshalItemBatch builds the single jsonb parameter InsertItems decodes via
// jsonb_to_recordset. A zero CreatedAt means the caller never set the
// timestamp, so it is stamped here rather than left to the database: unlike
// InsertItem's coalesce(..., now()), a batch insert has no per-row server
// side default to fall back on.
func marshalItemBatch(items []Item) (json.RawMessage, error) {
	batch := make([]batchItem, len(items))
	for i, it := range items {
		createdAt := it.CreatedAt
		if createdAt.IsZero() {
			createdAt = time.Now().UTC()
		}
		batch[i] = batchItem{
			ID:             it.ID,
			ResponseID:     it.ResponseID,
			ConversationID: it.ConversationID,
			OwnerID:        it.OwnerID,
			Origin:         int16(it.Origin),
			Seq:            it.Seq,
			Type:           it.Type,
			Role:           it.Role,
			CallID:         it.CallID,
			Payload:        it.Payload,
			CreatedAt:      createdAt,
		}
	}
	return json.Marshal(batch)
}

// validateItemBatchOwner is the strongest guarantee AppendItems can enforce
// without an ownerID parameter of its own to check the batch against, unlike
// every other ItemStore method. It rejects an empty OwnerID, since a row
// written under one is unreachable by every owner-filtered read forever
// after, and it rejects a batch that mixes OwnerID values, since that shape
// can only arise from a caller stitching together Items fetched under
// different tenants. It cannot, and does not try to, prove that the shared
// OwnerID actually belongs to the caller: the API layer still owns checking
// that before this method is ever reached.
func validateItemBatchOwner(items []Item) error {
	if len(items) == 0 {
		return nil
	}
	owner := items[0].OwnerID
	if owner == "" {
		return fmt.Errorf("store: append items: item %q has an empty owner id", items[0].ID)
	}
	for _, it := range items[1:] {
		if it.OwnerID == "" {
			return fmt.Errorf("store: append items: item %q has an empty owner id", it.ID)
		}
		if it.OwnerID != owner {
			return fmt.Errorf("store: append items: batch mixes owner ids %q and %q", owner, it.OwnerID)
		}
	}
	return nil
}

// AppendItems writes a batch through a single multi-row INSERT carrying
// ON CONFLICT (id, created_at) DO NOTHING (see queries/items.sql): a worker
// that appends output items and then dies before its status update gets
// rescheduled and replays the same batch, and the conflict clause makes that
// a no-op instead of duplicated history. A replayed batch therefore succeeds
// silently; it is never reported as ErrConflict, because the rows are
// already there and the caller's intent (this batch exists) is satisfied.
// Items are immutable once written, so there is no upsert path to reconcile
// beyond the conflict clause keeping the first write. Metrics count only the
// rows InsertItems actually returned, i.e. the ones that were not skipped by
// the conflict clause, never speculatively before the write or for a row a
// retry skipped.
func (p *Postgres) AppendItems(ctx context.Context, items []Item) error {
	if err := validateItemBatchOwner(items); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}

	batch, err := marshalItemBatch(items)
	if err != nil {
		return fmt.Errorf("store: append items: encode batch: %w", err)
	}

	start := time.Now()
	inserted, err := p.q.InsertItems(ctx, batch)
	if err := observe("append_items", start, err); err != nil {
		return err
	}
	for _, row := range inserted {
		obs.CountItemWritten(row.Type)
	}
	return nil
}

func (p *Postgres) ListResponseItems(ctx context.Context, ownerID, responseID string) ([]Item, error) {
	start := time.Now()
	rows, err := p.q.ListResponseItems(ctx, sqlcgen.ListResponseItemsParams{
		ResponseID: responseID,
		OwnerID:    ownerID,
	})
	if err := observe("list_response_items", start, err); err != nil {
		return nil, err
	}
	return itemsFromRows(rows), nil
}

// ListItemsForResponses orders by response_id lexicographically only to give
// the query one stable sort key over the whole set in a single round trip.
// That is NOT chain order: a lexicographically later response_id can be an
// earlier turn. The caller must regroup the result by its own walk of
// previous_response_id before treating it as replay order.
func (p *Postgres) ListItemsForResponses(ctx context.Context, ownerID string, responseIDs []string) ([]Item, error) {
	start := time.Now()
	rows, err := p.q.ListItemsForResponses(ctx, sqlcgen.ListItemsForResponsesParams{
		ResponseIds: responseIDs,
		OwnerID:     ownerID,
	})
	if err := observe("list_items_for_responses", start, err); err != nil {
		return nil, err
	}
	return itemsFromRows(rows), nil
}

// ListInputItems returns exactly the rows the underlying query answers, no
// more and no fewer. has_more is a property of the page boundary, not of
// this method: the handler asks for Limit+1 and trims the extra row itself.
//
// The underlying queries accept an after-id half of the cursor and use it to
// make the boundary a correct, total-order tuple over (seq, id); see the doc
// comment on ListResponseInputItemsAsc/Desc in queries/items.sql. InputItemPage
// carries only AfterSeq, so this call site always passes AfterID nil, which
// falls back to the seq-only boundary and can still miss or repeat a row
// when two input items share the boundary seq. Closing that gap for real
// callers needs InputItemPage widened to carry the id half of the cursor,
// which is a contract change this method does not make on its own.
func (p *Postgres) ListInputItems(ctx context.Context, ownerID string, page InputItemPage) ([]Item, error) {
	start := time.Now()
	var (
		rows []sqlcgen.Item
		err  error
	)
	if page.Order == OrderAsc {
		rows, err = p.q.ListResponseInputItemsAsc(ctx, sqlcgen.ListResponseInputItemsAscParams{
			ResponseID: page.ResponseID,
			OwnerID:    ownerID,
			AfterSeq:   page.AfterSeq,
			AfterID:    nil,
			RowLimit:   int32(page.Limit),
		})
	} else {
		rows, err = p.q.ListResponseInputItemsDesc(ctx, sqlcgen.ListResponseInputItemsDescParams{
			ResponseID: page.ResponseID,
			OwnerID:    ownerID,
			AfterSeq:   page.AfterSeq,
			AfterID:    nil,
			RowLimit:   int32(page.Limit),
		})
	}
	if err := observe("list_input_items", start, err); err != nil {
		return nil, err
	}
	return itemsFromRows(rows), nil
}

func (p *Postgres) ListConversationItems(ctx context.Context, ownerID string, page ConversationItemPage) ([]Item, error) {
	var afterCreatedAt *time.Time
	var afterID *string
	if page.After != nil {
		afterCreatedAt = &page.After.CreatedAt
		afterID = &page.After.ID
	}

	start := time.Now()
	var (
		rows []sqlcgen.Item
		err  error
	)
	if page.Order == OrderAsc {
		rows, err = p.q.ListConversationItemsAsc(ctx, sqlcgen.ListConversationItemsAscParams{
			ConversationID: &page.ConversationID,
			OwnerID:        ownerID,
			AfterCreatedAt: afterCreatedAt,
			AfterID:        afterID,
			RowLimit:       int32(page.Limit),
		})
	} else {
		rows, err = p.q.ListConversationItemsDesc(ctx, sqlcgen.ListConversationItemsDescParams{
			ConversationID: &page.ConversationID,
			OwnerID:        ownerID,
			AfterCreatedAt: afterCreatedAt,
			AfterID:        afterID,
			RowLimit:       int32(page.Limit),
		})
	}
	if err := observe("list_conversation_items", start, err); err != nil {
		return nil, err
	}
	return itemsFromRows(rows), nil
}

func (p *Postgres) GetItem(ctx context.Context, ownerID, id string) (Item, error) {
	start := time.Now()
	row, err := p.q.GetItem(ctx, sqlcgen.GetItemParams{ID: id, OwnerID: ownerID})
	if err := observe("get_item", start, err); err != nil {
		return Item{}, err
	}
	return itemFromRow(row), nil
}

func (p *Postgres) GetItemByCallID(ctx context.Context, ownerID, callID string) (Item, error) {
	start := time.Now()
	row, err := p.q.GetItemByCallID(ctx, sqlcgen.GetItemByCallIDParams{CallID: &callID, OwnerID: ownerID})
	if err := observe("get_item_by_call_id", start, err); err != nil {
		return Item{}, err
	}
	return itemFromRow(row), nil
}

func (p *Postgres) DeleteItem(ctx context.Context, ownerID, id string) error {
	start := time.Now()
	rows, err := p.q.DeleteItem(ctx, sqlcgen.DeleteItemParams{ID: id, OwnerID: ownerID})
	return affected("delete_item", start, rows, err)
}

func (p *Postgres) DeleteConversationItem(ctx context.Context, ownerID, conversationID, itemID string) error {
	start := time.Now()
	rows, err := p.q.DeleteConversationItem(ctx, sqlcgen.DeleteConversationItemParams{
		ID:             itemID,
		ConversationID: &conversationID,
		OwnerID:        ownerID,
	})
	return affected("delete_conversation_item", start, rows, err)
}
