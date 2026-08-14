package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store/sqlcgen"
)

// The tests below run against a fake sqlcgen.DBTX rather than a live
// Postgres, since none is reachable in this environment. pgx documents Rows
// and Row as interfaces specifically so callers can mock Query and QueryRow;
// this fake takes that path to verify statement dispatch, parameter mapping
// and the CreatedAt-defaulting behaviour that a database round trip would
// otherwise be needed to see. It does not exercise the SQL itself: whether
// the queries actually behave as their text claims is the integration
// suite's job once a database is reachable.

// scanItem writes it into the positional destinations the generated code
// scans an items row into, matching the column order shared by every query
// in queries/items.sql.
func scanItem(dest []any, it sqlcgen.Item) error {
	*dest[0].(*string) = it.ID
	*dest[1].(*string) = it.ResponseID
	*dest[2].(**string) = it.ConversationID
	*dest[3].(*string) = it.OwnerID
	*dest[4].(*int16) = it.Origin
	*dest[5].(*int32) = it.Seq
	*dest[6].(*string) = it.Type
	*dest[7].(**string) = it.Role
	*dest[8].(**string) = it.CallID
	*dest[9].(*json.RawMessage) = it.Payload
	*dest[10].(*time.Time) = it.CreatedAt
	return nil
}

type fakeRow struct {
	item sqlcgen.Item
	err  error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return scanItem(dest, r.item)
}

type fakeRows struct {
	items []sqlcgen.Item
	idx   int
	err   error
}

func (r *fakeRows) Close()                                       {}
func (r *fakeRows) Err() error                                   { return r.err }
func (r *fakeRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeRows) Values() ([]any, error)                       { return nil, nil }
func (r *fakeRows) RawValues() [][]byte                          { return nil }
func (r *fakeRows) Conn() *pgx.Conn                              { return nil }

func (r *fakeRows) Next() bool {
	if r.idx >= len(r.items) {
		return false
	}
	r.idx++
	return true
}

func (r *fakeRows) Scan(dest ...any) error {
	return scanItem(dest, r.items[r.idx-1])
}

// fakeDBTX implements sqlcgen.DBTX. It captures exactly what one method call
// sent to Postgres, without opening a socket.
type fakeDBTX struct {
	execTag pgconn.CommandTag
	execErr error

	queryRows *fakeRows
	queryErr  error

	row fakeRow

	lastSQL  string
	lastArgs []any
}

func (f *fakeDBTX) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.lastSQL, f.lastArgs = sql, args
	return f.execTag, f.execErr
}

func (f *fakeDBTX) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	f.lastSQL, f.lastArgs = sql, args
	if f.queryErr != nil {
		return nil, f.queryErr
	}
	return f.queryRows, nil
}

func (f *fakeDBTX) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	f.lastSQL, f.lastArgs = sql, args
	return f.row
}

func newFakePostgres(db sqlcgen.DBTX) *Postgres {
	return &Postgres{q: sqlcgen.New(db)}
}

// batchItem decodes one row of marshalItemBatch's output for the tests
// below to inspect. Production code has no struct of this shape: it cannot
// build the batch through one json.Marshal(wholeBatch) call the way this
// type's field list implies, because that call would run Payload through
// encoding/json's compaction of nested Marshaler output (see
// marshalItemBatch's own doc comment). This type exists only as a decoding
// target, matching queries/items.sql's InsertItems column list by field
// name, the same names marshalItemBatch itself writes.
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

func sampleRow() sqlcgen.Item {
	conv := "conv_1"
	role := "assistant"
	call := "call_1"
	return sqlcgen.Item{
		ID:             "msg_1",
		ResponseID:     "resp_1",
		ConversationID: &conv,
		OwnerID:        "owner_1",
		Origin:         int16(OriginOutput),
		Seq:            3,
		Type:           "message",
		Role:           &role,
		CallID:         &call,
		Payload:        json.RawMessage(`{"a":1}`),
		CreatedAt:      time.Date(2026, 8, 11, 12, 0, 0, 0, time.UTC),
	}
}

// --- pure helpers ---

func TestItemFromRowMapsAllFields(t *testing.T) {
	row := sampleRow()

	got := itemFromRow(row)

	if got.ID != row.ID || got.ResponseID != row.ResponseID || got.OwnerID != row.OwnerID {
		t.Fatalf("itemFromRow identity fields mismatch: %+v", got)
	}
	if got.ConversationID != row.ConversationID {
		t.Fatalf("itemFromRow(ConversationID) = %v, want pointer passthrough %v", got.ConversationID, row.ConversationID)
	}
	if got.Origin != Origin(row.Origin) {
		t.Fatalf("itemFromRow(Origin) = %v, want %v", got.Origin, Origin(row.Origin))
	}
	if got.Seq != row.Seq {
		t.Fatalf("itemFromRow(Seq) = %v, want %v", got.Seq, row.Seq)
	}
	if got.Type != row.Type {
		t.Fatalf("itemFromRow(Type) = %v, want %v", got.Type, row.Type)
	}
	if got.Role != row.Role {
		t.Fatalf("itemFromRow(Role) = %v, want pointer passthrough %v", got.Role, row.Role)
	}
	if got.CallID != row.CallID {
		t.Fatalf("itemFromRow(CallID) = %v, want pointer passthrough %v", got.CallID, row.CallID)
	}
	if string(got.Payload) != string(row.Payload) {
		t.Fatalf("itemFromRow(Payload) = %s, want %s", got.Payload, row.Payload)
	}
	if !got.CreatedAt.Equal(row.CreatedAt) {
		t.Fatalf("itemFromRow(CreatedAt) = %v, want %v", got.CreatedAt, row.CreatedAt)
	}
}

func TestItemsFromRowsPreservesOrder(t *testing.T) {
	a, b := sampleRow(), sampleRow()
	a.ID, b.ID = "msg_1", "msg_2"

	got := itemsFromRows([]sqlcgen.Item{a, b})

	if len(got) != 2 || got[0].ID != "msg_1" || got[1].ID != "msg_2" {
		t.Fatalf("itemsFromRows = %+v, want [msg_1, msg_2] in order", got)
	}
}

func TestItemsFromRowsEmptyInputYieldsEmptyNotNil(t *testing.T) {
	got := itemsFromRows(nil)
	if got == nil {
		t.Fatal("itemsFromRows(nil) = nil, want an empty non-nil slice")
	}
	if len(got) != 0 {
		t.Fatalf("itemsFromRows(nil) = %v, want empty", got)
	}
}

func TestMarshalItemBatchDefaultsZeroCreatedAt(t *testing.T) {
	before := time.Now()
	items := []Item{{ID: "msg_1", ResponseID: "resp_1", OwnerID: "owner_1", Type: "message", Payload: json.RawMessage(`{}`)}}

	raw, err := marshalItemBatch(items)
	after := time.Now()
	if err != nil {
		t.Fatalf("marshalItemBatch() = %v, want nil", err)
	}

	var got []batchItem
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("json.Unmarshal(marshalItemBatch output) = %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("marshalItemBatch produced %d entries, want 1", len(got))
	}
	if got[0].CreatedAt.Before(before) || got[0].CreatedAt.After(after) {
		t.Fatalf("marshalItemBatch(zero CreatedAt) = %v, want between %v and %v", got[0].CreatedAt, before, after)
	}
}

func TestMarshalItemBatchPassesThroughNonZeroCreatedAt(t *testing.T) {
	want := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	items := []Item{{ID: "msg_1", ResponseID: "resp_1", OwnerID: "owner_1", Type: "message", Payload: json.RawMessage(`{}`), CreatedAt: want}}

	raw, err := marshalItemBatch(items)
	if err != nil {
		t.Fatalf("marshalItemBatch() = %v, want nil", err)
	}
	var got []batchItem
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("json.Unmarshal = %v", err)
	}
	if !got[0].CreatedAt.Equal(want) {
		t.Fatalf("marshalItemBatch(non-zero CreatedAt) = %v, want passthrough %v", got[0].CreatedAt, want)
	}
}

func TestMarshalItemBatchCarriesFieldsUnchanged(t *testing.T) {
	conv := "conv_1"
	role := "user"
	call := "call_1"
	items := []Item{{
		ID:             "msg_1",
		ResponseID:     "resp_1",
		ConversationID: &conv,
		OwnerID:        "owner_1",
		Origin:         OriginInput,
		Seq:            5,
		Type:           "message",
		Role:           &role,
		CallID:         &call,
		Payload:        json.RawMessage(`{"a":1}`),
		CreatedAt:      time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}}

	raw, err := marshalItemBatch(items)
	if err != nil {
		t.Fatalf("marshalItemBatch() = %v, want nil", err)
	}
	var got []batchItem
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("json.Unmarshal = %v", err)
	}
	b := got[0]

	if b.ID != "msg_1" || b.ResponseID != "resp_1" || b.OwnerID != "owner_1" {
		t.Fatalf("marshalItemBatch identity fields mismatch: %+v", b)
	}
	if b.ConversationID == nil || *b.ConversationID != conv {
		t.Fatalf("marshalItemBatch(ConversationID) = %v, want %v", b.ConversationID, conv)
	}
	if b.Origin != int16(OriginInput) {
		t.Fatalf("marshalItemBatch(Origin) = %v, want %v", b.Origin, int16(OriginInput))
	}
	if b.Seq != 5 {
		t.Fatalf("marshalItemBatch(Seq) = %v, want 5", b.Seq)
	}
	if b.Role == nil || *b.Role != role || b.CallID == nil || *b.CallID != call {
		t.Fatalf("marshalItemBatch(Role/CallID) = %v/%v, want %v/%v", b.Role, b.CallID, role, call)
	}
	if string(b.Payload) != `{"a":1}` {
		t.Fatalf("marshalItemBatch(Payload) = %s, want passthrough", b.Payload)
	}
}

// TestMarshalItemBatchPreservesPayloadBytesVerbatim is the case
// marshalItemBatch's own doc comment names as the reason it never builds
// the whole batch through one json.Marshal([]batchItem) call: doing so
// would compact every item's Payload on the way out, silently stripping
// the insignificant whitespace an unmodelled item is stored to replay
// unchanged. json.Unmarshal into a json.RawMessage field does not
// re-compact (decoding a RawMessage is a verbatim sub-slice, unlike
// encoding one), so comparing the decoded Payload against the original
// bytes catches recompaction on the way into the batch even without a
// database in the loop.
func TestMarshalItemBatchPreservesPayloadBytesVerbatim(t *testing.T) {
	payload := json.RawMessage("{\"score\":  1.50,\n  \"type\": \"x\",\t\"dup\":1,\"dup\":2,\"big\":9007199254740993}")
	items := []Item{{ID: "msg_1", ResponseID: "resp_1", OwnerID: "owner_1", Type: "message", Payload: payload}}

	raw, err := marshalItemBatch(items)
	if err != nil {
		t.Fatalf("marshalItemBatch() = %v, want nil", err)
	}
	var got []batchItem
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("json.Unmarshal = %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("marshalItemBatch produced %d entries, want 1", len(got))
	}
	if !bytes.Equal(got[0].Payload, payload) {
		t.Fatalf("marshalItemBatch(Payload) = %s, want byte-identical %s", got[0].Payload, payload)
	}
}

func TestMarshalItemBatchEmptyProducesEmptyArray(t *testing.T) {
	raw, err := marshalItemBatch(nil)
	if err != nil {
		t.Fatalf("marshalItemBatch(nil) = %v, want nil error", err)
	}
	if string(raw) != "[]" {
		t.Fatalf("marshalItemBatch(nil) = %s, want []", raw)
	}
}

// --- validateItemBatchOwner ---

func TestValidateItemBatchOwnerAcceptsHomogeneousBatch(t *testing.T) {
	items := []Item{{ID: "msg_1", OwnerID: "owner_1"}, {ID: "msg_2", OwnerID: "owner_1"}}
	if err := validateItemBatchOwner(items); err != nil {
		t.Fatalf("validateItemBatchOwner(homogeneous) = %v, want nil", err)
	}
}

func TestValidateItemBatchOwnerAcceptsEmptyBatch(t *testing.T) {
	if err := validateItemBatchOwner(nil); err != nil {
		t.Fatalf("validateItemBatchOwner(nil) = %v, want nil", err)
	}
}

func TestValidateItemBatchOwnerRejectsEmptyOwnerIDOnALaterItem(t *testing.T) {
	items := []Item{{ID: "msg_1", OwnerID: "owner_1"}, {ID: "msg_2", OwnerID: ""}}
	if err := validateItemBatchOwner(items); err == nil {
		t.Fatal("validateItemBatchOwner(empty owner) = nil, want an error")
	}
}

func TestValidateItemBatchOwnerRejectsEmptyOwnerIDOnFirstItem(t *testing.T) {
	items := []Item{{ID: "msg_1", OwnerID: ""}}
	if err := validateItemBatchOwner(items); err == nil {
		t.Fatal("validateItemBatchOwner(empty owner) = nil, want an error")
	}
}

func TestValidateItemBatchOwnerRejectsMixedOwners(t *testing.T) {
	items := []Item{{ID: "msg_1", OwnerID: "owner_1"}, {ID: "msg_2", OwnerID: "owner_2"}}
	if err := validateItemBatchOwner(items); err == nil {
		t.Fatal("validateItemBatchOwner(mixed owners) = nil, want an error")
	}
}

// --- AppendItems ---

func TestAppendItemsSendsEveryRowAndCountsOnlyReturnedRows(t *testing.T) {
	// A real, modelled type, deliberately: this test is about counting only
	// returned rows, not about label bounding (see obs.CountItemWritten's
	// own tests for that), and an out-of-vocabulary type would collapse to
	// the shared "other" series shared with every other bounded test in
	// this run.
	itemType := "message"
	before := obstest.CounterValue(t, "items_written_total", map[string]string{"type": itemType})

	// Simulates ON CONFLICT DO NOTHING skipping one of the two rows: the
	// RETURNING set carries only the row that was actually written, even
	// though the batch sent two.
	returned := []sqlcgen.Item{{ID: "msg_1", ResponseID: "resp_1", OwnerID: "owner_1", Type: itemType, Payload: json.RawMessage(`{}`), CreatedAt: time.Now()}}
	db := &fakeDBTX{queryRows: &fakeRows{items: returned}}
	p := newFakePostgres(db)

	items := []Item{
		{ID: "msg_1", ResponseID: "resp_1", OwnerID: "owner_1", Type: itemType, Payload: json.RawMessage(`{}`)},
		{ID: "msg_2", ResponseID: "resp_1", OwnerID: "owner_1", Type: itemType, Payload: json.RawMessage(`{}`)},
	}
	if err := p.AppendItems(context.Background(), items); err != nil {
		t.Fatalf("AppendItems() = %v, want nil", err)
	}

	after := obstest.CounterValue(t, "items_written_total", map[string]string{"type": itemType})
	if after != before+1 {
		t.Fatalf("ItemsWrittenTotal{type=%s} = %v, want %v (only the row InsertItems actually returned)", itemType, after, before+1)
	}

	raw, ok := db.lastArgs[0].(json.RawMessage)
	if !ok {
		t.Fatalf("InsertItems arg = %T, want json.RawMessage", db.lastArgs[0])
	}
	var sent []batchItem
	if err := json.Unmarshal(raw, &sent); err != nil {
		t.Fatalf("json.Unmarshal(sent batch) = %v", err)
	}
	if len(sent) != 2 || sent[0].ID != "msg_1" || sent[1].ID != "msg_2" {
		t.Fatalf("InsertItems batch = %+v, want both rows in order", sent)
	}
}

func TestAppendItemsDoesNotCountMetricsOnFailure(t *testing.T) {
	db := &fakeDBTX{queryErr: errors.New("insert failed")}
	p := newFakePostgres(db)
	itemType := "test_metric_type_failure"
	before := obstest.CounterValue(t, "items_written_total", map[string]string{"type": itemType})

	items := []Item{{ID: "msg_1", ResponseID: "resp_1", OwnerID: "owner_1", Type: itemType, Payload: json.RawMessage(`{}`)}}
	if err := p.AppendItems(context.Background(), items); err == nil {
		t.Fatal("AppendItems() = nil error, want the InsertItems failure propagated")
	}

	after := obstest.CounterValue(t, "items_written_total", map[string]string{"type": itemType})
	if after != before {
		t.Fatalf("ItemsWrittenTotal{type=%s} = %v, want unchanged at %v: the write did not succeed", itemType, after, before)
	}
}

func TestAppendItemsDefaultsCreatedAtInSentBatch(t *testing.T) {
	db := &fakeDBTX{queryRows: &fakeRows{}}
	p := newFakePostgres(db)
	before := time.Now()

	items := []Item{{ID: "msg_1", ResponseID: "resp_1", OwnerID: "owner_1", Type: "message", Payload: json.RawMessage(`{}`)}}
	if err := p.AppendItems(context.Background(), items); err != nil {
		t.Fatalf("AppendItems() = %v, want nil", err)
	}
	after := time.Now()

	raw := db.lastArgs[0].(json.RawMessage)
	var sent []batchItem
	if err := json.Unmarshal(raw, &sent); err != nil {
		t.Fatalf("json.Unmarshal = %v", err)
	}
	ts := sent[0].CreatedAt
	if ts.Before(before) || ts.After(after) {
		t.Fatalf("AppendItems(zero CreatedAt) sent CreatedAt = %v, want between %v and %v", ts, before, after)
	}
}

func TestAppendItemsEmptyBatchIsANoOp(t *testing.T) {
	db := &fakeDBTX{}
	p := newFakePostgres(db)

	if err := p.AppendItems(context.Background(), nil); err != nil {
		t.Fatalf("AppendItems(nil) = %v, want nil", err)
	}
	if db.lastSQL != "" {
		t.Fatalf("AppendItems(nil) issued a query %q, want no database round trip", db.lastSQL)
	}
}

func TestAppendItemsRejectsMixedOwnerBatchBeforeTouchingTheDatabase(t *testing.T) {
	db := &fakeDBTX{}
	p := newFakePostgres(db)

	items := []Item{
		{ID: "msg_1", ResponseID: "resp_1", OwnerID: "owner_1", Type: "message", Payload: json.RawMessage(`{}`)},
		{ID: "msg_2", ResponseID: "resp_1", OwnerID: "owner_2", Type: "message", Payload: json.RawMessage(`{}`)},
	}
	if err := p.AppendItems(context.Background(), items); err == nil {
		t.Fatal("AppendItems(mixed owners) = nil error, want a rejection")
	}
	if db.lastSQL != "" {
		t.Fatalf("AppendItems(mixed owners) issued a query %q, want rejection before any database call", db.lastSQL)
	}
}

func TestAppendItemsRejectsEmptyOwnerBeforeTouchingTheDatabase(t *testing.T) {
	db := &fakeDBTX{}
	p := newFakePostgres(db)

	items := []Item{{ID: "msg_1", ResponseID: "resp_1", OwnerID: "", Type: "message", Payload: json.RawMessage(`{}`)}}
	if err := p.AppendItems(context.Background(), items); err == nil {
		t.Fatal("AppendItems(empty owner) = nil error, want a rejection")
	}
	if db.lastSQL != "" {
		t.Fatalf("AppendItems(empty owner) issued a query %q, want rejection before any database call", db.lastSQL)
	}
}

// TestAppendItemsRejectsInBatchDuplicateIDBeforeTouchingTheDatabase pins
// validateItemBatchIDs' own contract: two DISTINCT items sharing one id in
// a single call must never reach InsertItems at all, since the primary key
// (id, created_at) and ON CONFLICT DO NOTHING would otherwise keep only the
// first and silently discard the second. Asserting no query was issued (not
// merely that an error came back) is what a mutant that let the batch
// through and only checked the RETURNING count afterward would fail: this
// case must never depend on what Postgres decides to return.
func TestAppendItemsRejectsInBatchDuplicateIDBeforeTouchingTheDatabase(t *testing.T) {
	db := &fakeDBTX{}
	p := newFakePostgres(db)

	items := []Item{
		{ID: "msg_dupe", ResponseID: "resp_1", OwnerID: "owner_1", Seq: 0, Type: "message", Payload: json.RawMessage(`{"text":"first"}`)},
		{ID: "msg_dupe", ResponseID: "resp_1", OwnerID: "owner_1", Seq: 1, Type: "message", Payload: json.RawMessage(`{"text":"second"}`)},
	}
	err := p.AppendItems(context.Background(), items)
	if err == nil {
		t.Fatal("AppendItems(duplicate id) = nil error, want a rejection")
	}
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("AppendItems(duplicate id) err = %v, want it to satisfy errors.Is(err, ErrConflict)", err)
	}
	if db.lastSQL != "" {
		t.Fatalf("AppendItems(duplicate id) issued a query %q, want rejection before any database call", db.lastSQL)
	}
}

// TestAppendItemsAcceptsAReplayedBatchWithNoInternalDuplicate is the
// negative control for the test above: a batch whose own ids are all
// distinct from each other must never trip the new check, regardless of
// whether every one of those ids already exists in the database from an
// earlier, identical call. The duplicate-id guard only ever looks inside
// the batch it was handed; it has no way to know, and must not need to
// know, what a prior call already wrote.
func TestAppendItemsAcceptsAReplayedBatchWithNoInternalDuplicate(t *testing.T) {
	db := &fakeDBTX{queryRows: &fakeRows{}}
	p := newFakePostgres(db)

	items := []Item{
		{ID: "msg_a", ResponseID: "resp_1", OwnerID: "owner_1", Seq: 0, Type: "message", Payload: json.RawMessage(`{}`)},
		{ID: "msg_b", ResponseID: "resp_1", OwnerID: "owner_1", Seq: 1, Type: "message", Payload: json.RawMessage(`{}`)},
	}
	if err := p.AppendItems(context.Background(), items); err != nil {
		t.Fatalf("AppendItems(distinct ids) = %v, want nil", err)
	}
	if db.lastSQL == "" {
		t.Fatal("AppendItems(distinct ids) issued no query, want InsertItems called")
	}
}

// --- ListInputItems ---

func TestListInputItemsDefaultsToDescendingOrder(t *testing.T) {
	db := &fakeDBTX{queryRows: &fakeRows{}}
	p := newFakePostgres(db)

	// Order left at its zero value: SortOrder's zero value is descending.
	_, err := p.ListInputItems(context.Background(), "owner_1", InputItemPage{ResponseID: "resp_1", Limit: 10})
	if err != nil {
		t.Fatalf("ListInputItems() = %v, want nil", err)
	}
	if !strings.Contains(db.lastSQL, "seq desc, id desc") {
		t.Fatalf("ListInputItems(zero Order) issued %q, want the descending tuple query", db.lastSQL)
	}
}

func TestListInputItemsUsesAscendingWhenRequested(t *testing.T) {
	db := &fakeDBTX{queryRows: &fakeRows{}}
	p := newFakePostgres(db)
	seq := int32(7)
	id := "msg_boundary"

	_, err := p.ListInputItems(context.Background(), "owner_1", InputItemPage{ResponseID: "resp_1", Limit: 10, Order: OrderAsc, AfterSeq: &seq, AfterID: &id})
	if err != nil {
		t.Fatalf("ListInputItems() = %v, want nil", err)
	}
	if !strings.Contains(db.lastSQL, "seq asc, id asc") {
		t.Fatalf("ListInputItems(OrderAsc) issued %q, want the ascending tuple query", db.lastSQL)
	}
	if len(db.lastArgs) != 5 {
		t.Fatalf("ListInputItems args = %v, want 5 positional params", db.lastArgs)
	}
	if db.lastArgs[0] != "resp_1" || db.lastArgs[1] != "owner_1" {
		t.Fatalf("ListInputItems args = %v, want response id then owner id", db.lastArgs)
	}
	if p, ok := db.lastArgs[2].(*int32); !ok || p == nil || *p != seq {
		t.Fatalf("ListInputItems AfterSeq arg = %v, want %v", db.lastArgs[2], seq)
	}
	gotID, ok := db.lastArgs[3].(*string)
	if !ok || gotID == nil || *gotID != "msg_boundary" {
		t.Fatalf("ListInputItems AfterID arg = %v, want msg_boundary", db.lastArgs[3])
	}
	if got := db.lastArgs[4]; got != int32(10) {
		t.Fatalf("ListInputItems RowLimit arg = %v, want int32(10)", got)
	}
}

func TestListInputItemsPassesBothCursorHalvesThrough(t *testing.T) {
	// page.AfterSeq and page.AfterID must travel together to the query in
	// both orders: that's what guarantees a real caller's cursor survives
	// intact no matter which sort order they request.
	seq := int32(5)
	id := "msg_boundary"
	for _, order := range []SortOrder{OrderDesc, OrderAsc} {
		db := &fakeDBTX{queryRows: &fakeRows{}}
		p := newFakePostgres(db)
		if _, err := p.ListInputItems(context.Background(), "owner_1", InputItemPage{ResponseID: "resp_1", Limit: 10, Order: order, AfterSeq: &seq, AfterID: &id}); err != nil {
			t.Fatalf("ListInputItems(order=%v) = %v, want nil", order, err)
		}
		got, ok := db.lastArgs[3].(*string)
		if !ok || got == nil || *got != id {
			t.Fatalf("ListInputItems(order=%v) AfterID arg = %v, want %v", order, db.lastArgs[3], id)
		}
	}
}

func TestListInputItemsLeavesAfterIDNilWhenPageOmitsIt(t *testing.T) {
	// page one, or any caller that only ever supplies a seq: the query must
	// still receive an explicit nil, not a stale value from a previous call.
	for _, order := range []SortOrder{OrderDesc, OrderAsc} {
		db := &fakeDBTX{queryRows: &fakeRows{}}
		p := newFakePostgres(db)
		if _, err := p.ListInputItems(context.Background(), "owner_1", InputItemPage{ResponseID: "resp_1", Limit: 10, Order: order}); err != nil {
			t.Fatalf("ListInputItems(order=%v) = %v, want nil", order, err)
		}
		if db.lastArgs[3] != (*string)(nil) {
			t.Fatalf("ListInputItems(order=%v) AfterID arg = %v, want nil", order, db.lastArgs[3])
		}
	}
}

func TestListInputItemsReturnsExactlyWhatTheQueryHands(t *testing.T) {
	// has_more is a property of the page boundary the caller derives by asking
	// for Limit+1 and trimming; this method must not compute it or otherwise
	// alter row count.
	rows := []sqlcgen.Item{sampleRow(), sampleRow()}
	db := &fakeDBTX{queryRows: &fakeRows{items: rows}}
	p := newFakePostgres(db)

	got, err := p.ListInputItems(context.Background(), "owner_1", InputItemPage{ResponseID: "resp_1", Limit: 2})
	if err != nil {
		t.Fatalf("ListInputItems() = %v, want nil", err)
	}
	if len(got) != len(rows) {
		t.Fatalf("ListInputItems returned %d rows, want exactly %d, the number the query answered", len(got), len(rows))
	}
}

// --- ListConversationItems ---

func TestListConversationItemsDefaultsToDescendingOrder(t *testing.T) {
	db := &fakeDBTX{queryRows: &fakeRows{}}
	p := newFakePostgres(db)

	_, err := p.ListConversationItems(context.Background(), "owner_1", ConversationItemPage{ConversationID: "conv_1", Limit: 10})
	if err != nil {
		t.Fatalf("ListConversationItems() = %v, want nil", err)
	}
	if !strings.Contains(db.lastSQL, "created_at desc, id desc") {
		t.Fatalf("ListConversationItems(zero Order) issued %q, want the descending query", db.lastSQL)
	}
}

func TestListConversationItemsUsesAscendingWhenRequested(t *testing.T) {
	db := &fakeDBTX{queryRows: &fakeRows{}}
	p := newFakePostgres(db)

	_, err := p.ListConversationItems(context.Background(), "owner_1", ConversationItemPage{ConversationID: "conv_1", Limit: 10, Order: OrderAsc})
	if err != nil {
		t.Fatalf("ListConversationItems() = %v, want nil", err)
	}
	if !strings.Contains(db.lastSQL, "created_at asc, id asc") {
		t.Fatalf("ListConversationItems(OrderAsc) issued %q, want the ascending query", db.lastSQL)
	}
}

func TestListConversationItemsPassesCursorFields(t *testing.T) {
	db := &fakeDBTX{queryRows: &fakeRows{}}
	p := newFakePostgres(db)
	cursor := &ItemCursor{CreatedAt: time.Date(2026, 8, 11, 0, 0, 0, 0, time.UTC), ID: "msg_5"}

	_, err := p.ListConversationItems(context.Background(), "owner_1", ConversationItemPage{ConversationID: "conv_1", Limit: 10, After: cursor})
	if err != nil {
		t.Fatalf("ListConversationItems() = %v, want nil", err)
	}
	if len(db.lastArgs) != 5 {
		t.Fatalf("ListConversationItems args = %v, want 5 positional params", db.lastArgs)
	}
	afterCreatedAt, ok := db.lastArgs[2].(*time.Time)
	if !ok || afterCreatedAt == nil || !afterCreatedAt.Equal(cursor.CreatedAt) {
		t.Fatalf("ListConversationItems AfterCreatedAt arg = %v, want %v", db.lastArgs[2], cursor.CreatedAt)
	}
	afterID, ok := db.lastArgs[3].(*string)
	if !ok || afterID == nil || *afterID != cursor.ID {
		t.Fatalf("ListConversationItems AfterID arg = %v, want %v", db.lastArgs[3], cursor.ID)
	}
}

func TestListConversationItemsNilCursorLeavesBoundsNil(t *testing.T) {
	db := &fakeDBTX{queryRows: &fakeRows{}}
	p := newFakePostgres(db)

	_, err := p.ListConversationItems(context.Background(), "owner_1", ConversationItemPage{ConversationID: "conv_1", Limit: 10})
	if err != nil {
		t.Fatalf("ListConversationItems() = %v, want nil", err)
	}
	if db.lastArgs[2] != (*time.Time)(nil) {
		t.Fatalf("ListConversationItems(no cursor) AfterCreatedAt arg = %v, want nil", db.lastArgs[2])
	}
	if db.lastArgs[3] != (*string)(nil) {
		t.Fatalf("ListConversationItems(no cursor) AfterID arg = %v, want nil", db.lastArgs[3])
	}
}

// --- GetItem / GetItemByCallID ---

func TestGetItemMapsRow(t *testing.T) {
	row := sampleRow()
	db := &fakeDBTX{row: fakeRow{item: row}}
	p := newFakePostgres(db)

	got, err := p.GetItem(context.Background(), "owner_1", "msg_1")
	if err != nil {
		t.Fatalf("GetItem() = %v, want nil", err)
	}
	if got.ID != row.ID || got.Type != row.Type {
		t.Fatalf("GetItem() = %+v, want fields mapped from %+v", got, row)
	}
}

func TestGetItemPropagatesNotFound(t *testing.T) {
	db := &fakeDBTX{row: fakeRow{err: pgx.ErrNoRows}}
	p := newFakePostgres(db)

	_, err := p.GetItem(context.Background(), "owner_1", "missing")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetItem(missing) = %v, want ErrNotFound", err)
	}
}

func TestGetItemByCallIDPassesCallIDAndOwner(t *testing.T) {
	db := &fakeDBTX{row: fakeRow{item: sampleRow()}}
	p := newFakePostgres(db)

	_, err := p.GetItemByCallID(context.Background(), "owner_1", "call_1")
	if err != nil {
		t.Fatalf("GetItemByCallID() = %v, want nil", err)
	}
	if len(db.lastArgs) != 2 {
		t.Fatalf("GetItemByCallID args = %v, want 2 positional params", db.lastArgs)
	}
	callID, ok := db.lastArgs[0].(*string)
	if !ok || callID == nil || *callID != "call_1" {
		t.Fatalf("GetItemByCallID CallID arg = %v, want call_1", db.lastArgs[0])
	}
	if db.lastArgs[1] != "owner_1" {
		t.Fatalf("GetItemByCallID OwnerID arg = %v, want owner_1", db.lastArgs[1])
	}
}

func TestGetItemByCallIDPropagatesNotFound(t *testing.T) {
	db := &fakeDBTX{row: fakeRow{err: pgx.ErrNoRows}}
	p := newFakePostgres(db)

	_, err := p.GetItemByCallID(context.Background(), "owner_1", "missing")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetItemByCallID(missing) = %v, want ErrNotFound", err)
	}
}

// --- DeleteItem / DeleteConversationItem ---

func TestDeleteItemZeroRowsReturnsNotFound(t *testing.T) {
	db := &fakeDBTX{execTag: pgconn.NewCommandTag("DELETE 0")}
	p := newFakePostgres(db)

	err := p.DeleteItem(context.Background(), "owner_1", "msg_1")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteItem(no match) = %v, want ErrNotFound", err)
	}
}

func TestDeleteItemNonZeroRowsSucceeds(t *testing.T) {
	db := &fakeDBTX{execTag: pgconn.NewCommandTag("DELETE 1")}
	p := newFakePostgres(db)

	if err := p.DeleteItem(context.Background(), "owner_1", "msg_1"); err != nil {
		t.Fatalf("DeleteItem() = %v, want nil", err)
	}
	if len(db.lastArgs) != 2 || db.lastArgs[0] != "msg_1" || db.lastArgs[1] != "owner_1" {
		t.Fatalf("DeleteItem args = %v, want [msg_1 owner_1]", db.lastArgs)
	}
}

func TestDeleteConversationItemZeroRowsReturnsNotFound(t *testing.T) {
	// A correct item id from another conversation must still yield
	// ErrNotFound, since the row matches on all three of id, conversation_id
	// and owner_id together.
	db := &fakeDBTX{execTag: pgconn.NewCommandTag("DELETE 0")}
	p := newFakePostgres(db)

	err := p.DeleteConversationItem(context.Background(), "owner_1", "conv_1", "msg_1")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteConversationItem(no match) = %v, want ErrNotFound", err)
	}
}

func TestDeleteConversationItemPassesAllThreeKeys(t *testing.T) {
	db := &fakeDBTX{execTag: pgconn.NewCommandTag("DELETE 1")}
	p := newFakePostgres(db)

	if err := p.DeleteConversationItem(context.Background(), "owner_1", "conv_1", "msg_1"); err != nil {
		t.Fatalf("DeleteConversationItem() = %v, want nil", err)
	}
	if len(db.lastArgs) != 3 {
		t.Fatalf("DeleteConversationItem args = %v, want 3 positional params", db.lastArgs)
	}
	if db.lastArgs[0] != "msg_1" {
		t.Fatalf("DeleteConversationItem id arg = %v, want msg_1", db.lastArgs[0])
	}
	convID, ok := db.lastArgs[1].(*string)
	if !ok || convID == nil || *convID != "conv_1" {
		t.Fatalf("DeleteConversationItem conversation_id arg = %v, want conv_1", db.lastArgs[1])
	}
	if db.lastArgs[2] != "owner_1" {
		t.Fatalf("DeleteConversationItem owner_id arg = %v, want owner_1", db.lastArgs[2])
	}
}

// --- ListResponseItems / ListItemsForResponses ---

func TestListResponseItemsMapsRowsAndPassesArgs(t *testing.T) {
	rows := []sqlcgen.Item{sampleRow()}
	db := &fakeDBTX{queryRows: &fakeRows{items: rows}}
	p := newFakePostgres(db)

	got, err := p.ListResponseItems(context.Background(), "owner_1", "resp_1")
	if err != nil {
		t.Fatalf("ListResponseItems() = %v, want nil", err)
	}
	if len(got) != 1 || got[0].ID != rows[0].ID {
		t.Fatalf("ListResponseItems() = %+v, want one mapped row", got)
	}
	if db.lastArgs[0] != "resp_1" || db.lastArgs[1] != "owner_1" {
		t.Fatalf("ListResponseItems args = %v, want [resp_1 owner_1]", db.lastArgs)
	}
}

func TestListItemsForResponsesPassesIDsAndOwner(t *testing.T) {
	db := &fakeDBTX{queryRows: &fakeRows{}}
	p := newFakePostgres(db)
	ids := []string{"resp_1", "resp_2"}

	_, err := p.ListItemsForResponses(context.Background(), "owner_1", ids)
	if err != nil {
		t.Fatalf("ListItemsForResponses() = %v, want nil", err)
	}
	gotIDs, ok := db.lastArgs[0].([]string)
	if !ok || len(gotIDs) != 2 || gotIDs[0] != "resp_1" || gotIDs[1] != "resp_2" {
		t.Fatalf("ListItemsForResponses ids arg = %v, want %v", db.lastArgs[0], ids)
	}
	if db.lastArgs[1] != "owner_1" {
		t.Fatalf("ListItemsForResponses owner arg = %v, want owner_1", db.lastArgs[1])
	}
}
