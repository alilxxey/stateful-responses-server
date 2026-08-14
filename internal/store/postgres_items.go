package store

import (
	"bytes"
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

// batchItemFieldOrder is the JSON shape queries/items.sql's InsertItems
// decodes back into columns via json_to_recordset; the names must match its
// column list exactly, since json_to_recordset matches by name, not
// position. It exists as a named order (rather than a struct json.Marshal
// could build from) because Payload cannot be built the same way as the
// other fields; see marshalItemBatch.
var batchItemFieldOrder = []string{
	"id", "response_id", "conversation_id", "owner_id", "origin", "seq",
	"type", "role", "call_id", "created_at",
}

// marshalItemBatch builds the single json parameter InsertItems decodes via
// json_to_recordset. A zero CreatedAt means the caller never set the
// timestamp, so it is stamped here rather than left to the database: unlike
// InsertItem's coalesce(..., now()), a batch insert has no per-row server
// side default to fall back on.
//
// Every field but Payload is encoded through json.Marshal one at a time,
// deliberately never as one json.Marshal(wholeBatch) call: encoding/json
// compacts whatever bytes a nested json.Marshaler returns before splicing
// them into the surrounding output, and json.RawMessage is exactly such a
// Marshaler. Payload already IS the JSON this function is building, so
// running it through that path would silently strip whatever insignificant
// whitespace an unmodelled item was storing to replay unchanged - the same
// byte-fidelity property migrations/00001_core_schema.sql's payload column
// exists to preserve, undone one level up in the stack instead of in the
// column type. Writing Payload's bytes straight into the buffer, after
// every other field has gone through its own, isolated json.Marshal, keeps
// that property regardless of what the column type does with it.
func marshalItemBatch(items []Item) (json.RawMessage, error) {
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, it := range items {
		if i > 0 {
			buf.WriteByte(',')
		}
		createdAt := it.CreatedAt
		if createdAt.IsZero() {
			createdAt = time.Now().UTC()
		}
		if err := writeBatchItem(&buf, it, createdAt); err != nil {
			return nil, fmt.Errorf("store: append items: encode item %q: %w", it.ID, err)
		}
	}
	buf.WriteByte(']')
	return json.RawMessage(buf.Bytes()), nil
}

// writeBatchItem appends one row object to buf, in batchItemFieldOrder's
// field order plus payload last. See marshalItemBatch for why payload is
// written separately from the rest.
func writeBatchItem(buf *bytes.Buffer, it Item, createdAt time.Time) error {
	values := map[string]any{
		"id":              it.ID,
		"response_id":     it.ResponseID,
		"conversation_id": it.ConversationID,
		"owner_id":        it.OwnerID,
		"origin":          int16(it.Origin),
		"seq":             it.Seq,
		"type":            it.Type,
		"role":            it.Role,
		"call_id":         it.CallID,
		"created_at":      createdAt,
	}

	buf.WriteByte('{')
	for _, name := range batchItemFieldOrder {
		encoded, err := json.Marshal(values[name])
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		buf.WriteByte('"')
		buf.WriteString(name)
		buf.WriteString(`":`)
		buf.Write(encoded)
		buf.WriteByte(',')
	}

	buf.WriteString(`"payload":`)
	if len(it.Payload) == 0 {
		// items.payload is not null; writing the JSON null literal here
		// rather than nothing lets that constraint reject the row with an
		// ordinary database error instead of this function handing
		// json_to_recordset unparseable input.
		buf.WriteString("null")
	} else {
		buf.Write(it.Payload)
	}
	buf.WriteByte('}')
	return nil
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

// validateItemBatchIDs rejects a batch that assigns one id to two distinct
// rows, before any of it reaches Postgres. Every row in one AppendItems call
// shares one created_at (see itemRows, internal/api/persist.go), and the
// items table's primary key is (id, created_at): two rows sharing an id
// therefore share the whole key, and the very ON CONFLICT DO NOTHING clause
// this method's own doc comment describes for a REPLAYED call would keep
// only the first of them and silently drop the second, distinct row the
// caller actually sent - the turn then completes as though nothing were
// lost. Checking the batch itself, in Go, before the INSERT ever runs, is
// what tells the two situations apart in a way a post-write row count
// cannot: a replay resends exactly the ids an earlier call already wrote,
// each exactly once, so it can never trip this check regardless of how many
// of those rows Postgres reports as skipped; two rows that disagree with
// each other yet claim one id can only ever arise inside a single call,
// because nothing before this call could already have written one id twice
// for the conflict clause to be absorbing a second time now.
//
// This is a store-layer invariant, not the caller-facing guard against a
// client sending two items with the same displayed id: internal/api's own
// rowID mints every row's id independently of the item it carries, so the
// one caller AppendItems has today can no longer construct a batch that
// trips this at all (the API layer's own duplicateDisplayedItemID,
// internal/api/persist.go, rejects a client's duplicate before a row id is
// ever minted). This check stays regardless, exactly as it would for any
// future caller that builds a batch some other way: AppendItems' own
// contract - it must never report success while silently discarding a row
// - has to hold for whatever calls it next, not only for the one caller
// that exists right now.
func validateItemBatchIDs(items []Item) error {
	seen := make(map[string]struct{}, len(items))
	for _, it := range items {
		if _, ok := seen[it.ID]; ok {
			return fmt.Errorf("store: append items: id %q is assigned to more than one item in this batch: %w", it.ID, ErrConflict)
		}
		seen[it.ID] = struct{}{}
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
	if err := validateItemBatchIDs(items); err != nil {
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

// CountItemsForResponses is ListItemsForResponses' own row count, without
// the fetch: same owner filter, same response_id set, one aggregate
// instead of every row's payload.
func (p *Postgres) CountItemsForResponses(ctx context.Context, ownerID string, responseIDs []string) (int64, error) {
	start := time.Now()
	count, err := p.q.CountItemsForResponses(ctx, sqlcgen.CountItemsForResponsesParams{
		ResponseIds: responseIDs,
		OwnerID:     ownerID,
	})
	if err := observe("count_items_for_responses", start, err); err != nil {
		return 0, err
	}
	return count, nil
}

// ListInputItems returns exactly the rows the underlying query answers, no
// more and no fewer. has_more is a property of the page boundary, not of
// this method: the handler asks for Limit+1 and trims the extra row itself.
//
// page.AfterSeq and page.AfterID are passed through together to give the
// underlying query a correct, total-order boundary over (seq, id); see the
// doc comment on ListResponseInputItemsAsc/Desc in queries/items.sql and on
// InputItemPage in store.go. Passing AfterSeq without AfterID (anything past
// page one that supplies only a seq) degrades back to a seq-only boundary
// that can miss or repeat a row when two input items share that seq, so a
// caller building the next page must resolve its cursor to both halves.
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
			AfterID:    page.AfterID,
			RowLimit:   ClampInt32(page.Limit),
		})
	} else {
		rows, err = p.q.ListResponseInputItemsDesc(ctx, sqlcgen.ListResponseInputItemsDescParams{
			ResponseID: page.ResponseID,
			OwnerID:    ownerID,
			AfterSeq:   page.AfterSeq,
			AfterID:    page.AfterID,
			RowLimit:   ClampInt32(page.Limit),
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
			RowLimit:       ClampInt32(page.Limit),
		})
	} else {
		rows, err = p.q.ListConversationItemsDesc(ctx, sqlcgen.ListConversationItemsDescParams{
			ConversationID: &page.ConversationID,
			OwnerID:        ownerID,
			AfterCreatedAt: afterCreatedAt,
			AfterID:        afterID,
			RowLimit:       ClampInt32(page.Limit),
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
