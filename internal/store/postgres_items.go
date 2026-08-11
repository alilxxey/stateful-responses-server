package store

import (
	"context"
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

// insertItemsParams builds the COPY rows for AppendItems. A zero CreatedAt
// means the caller never set the timestamp, so it is stamped here rather
// than left to the database: COPY has no server-side default the way a plain
// insert does (see InsertItem's coalesce(..., now()) versus InsertItems'
// plain positional values in queries/items.sql).
func insertItemsParams(items []Item) []sqlcgen.InsertItemsParams {
	out := make([]sqlcgen.InsertItemsParams, len(items))
	for i, it := range items {
		createdAt := it.CreatedAt
		if createdAt.IsZero() {
			createdAt = time.Now().UTC()
		}
		out[i] = sqlcgen.InsertItemsParams{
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
	return out
}

// AppendItems writes a batch through COPY; the partitioned items table
// routes each row to its month by created_at itself, so no partition
// selection happens here. Items are immutable once written, so there is no
// upsert path to reconcile. Metrics count only after the write succeeds,
// never speculatively before it.
func (p *Postgres) AppendItems(ctx context.Context, items []Item) error {
	start := time.Now()
	_, err := p.q.InsertItems(ctx, insertItemsParams(items))
	if err := observe("append_items", start, err); err != nil {
		return err
	}
	for _, it := range items {
		obs.CountItemWritten(it.Type)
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
			RowLimit:   int32(page.Limit),
		})
	} else {
		rows, err = p.q.ListResponseInputItemsDesc(ctx, sqlcgen.ListResponseInputItemsDescParams{
			ResponseID: page.ResponseID,
			OwnerID:    ownerID,
			AfterSeq:   page.AfterSeq,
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
