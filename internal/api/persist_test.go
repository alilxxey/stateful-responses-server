package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// testMaxRequestBytes is large enough that no fixture body in this file
// ever brushes against it; decodeCreate treats a zero Deps.MaxRequestBytes
// (New's own zero value, left undefaulted since only cmd/server's real
// config ever sets it) as a zero-byte cap, so any test driving decodeCreate
// through a *Server built here must set this explicitly.
const testMaxRequestBytes = 1 << 20

// jsonStr encodes s as a JSON string literal, for building ChatMessage.Content
// fixtures without pulling in a JSON-string-marshalling helper this file does
// not otherwise need.
func jsonStr(s string) json.RawMessage {
	b, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	return b
}

// pxMsg builds a message item, distinct in name from history_integration_test.go's
// own fxMsg (that file's helpers are //go:build integration and would collide
// with a same-named declaration here once both files compile together under
// that tag).
func pxMsg(role, text string) translate.Item {
	var part translate.ContentPart
	if role == translate.ChatRoleAssistant {
		part = translate.NewOutputText(text)
	} else {
		part = translate.NewInputText(text)
	}
	return translate.Item{Type: translate.ItemTypeMessage, Message: &translate.MessageItem{Role: role, Content: []translate.ContentPart{part}}}
}

// --- itemIDStampPrefix / stampItemIDs ---

// TestItemIDStampPrefixNamesTheRightPrefixPerVariant pins the exact prefix
// string itemIDStampPrefix returns for each modelled item kind, and its
// deliberate refusal on item_reference and on an item with no variant set
// (Unknown): asserting the returned VALUE, not merely that ok came back
// true, is what would catch a copy-paste mistake that wired, say,
// PrefixFunctionCall onto the reasoning case.
func TestItemIDStampPrefixNamesTheRightPrefixPerVariant(t *testing.T) {
	cases := []struct {
		name       string
		item       translate.Item
		wantPrefix string
		wantOK     bool
	}{
		{"message", pxMsg(translate.ChatRoleUser, "hi"), ids.PrefixMessage, true},
		{"function_call", translate.Item{FunctionCall: &translate.FunctionCallItem{CallID: "call_1", Name: "f"}}, ids.PrefixFunctionCall, true},
		{"function_call_output", translate.Item{FunctionCallOutput: &translate.FunctionCallOutputItem{CallID: "call_1", Output: "ok"}}, ids.PrefixFunctionCallOutput, true},
		{"reasoning", translate.Item{Reasoning: &translate.ReasoningItem{}}, ids.PrefixReasoning, true},
		{"item_reference", translate.Item{Reference: &translate.ItemReference{ID: "resp_target"}}, "", false},
		{"unknown", translate.Item{Type: "future_kind", Unknown: json.RawMessage(`{"type":"future_kind"}`)}, "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			prefix, ok := itemIDStampPrefix(c.item)
			if ok != c.wantOK {
				t.Fatalf("itemIDStampPrefix(%s) ok = %v, want %v", c.name, ok, c.wantOK)
			}
			if prefix != c.wantPrefix {
				t.Fatalf("itemIDStampPrefix(%s) prefix = %q, want %q", c.name, prefix, c.wantPrefix)
			}
		})
	}
}

// TestStampItemIDsMintsMissingAndPreservesExisting drives the full slice
// path: every id-less modelled item gets a fresh, correctly-prefixed id;
// an item that already carries one keeps that EXACT string (not merely
// "still non-empty" — a mutant that re-stamped every item regardless would
// still leave every id non-empty, and only comparing the literal string
// catches it); a bare item_reference is left exactly as it arrived, empty
// id included, because inventing one for it would silently redirect a
// reference rather than give it an identity; and an Unknown item is left
// byte-identical, proving stampItemIDs never touches its raw payload.
func TestStampItemIDsMintsMissingAndPreservesExisting(t *testing.T) {
	unknownRaw := json.RawMessage(`{"type":"future_kind","x":1}`)
	items := []translate.Item{
		pxMsg(translate.ChatRoleUser, "no id yet"),
		{Message: &translate.MessageItem{ID: "msg_keepme", Role: translate.ChatRoleUser, Content: []translate.ContentPart{translate.NewInputText("already has one")}}},
		{FunctionCall: &translate.FunctionCallItem{CallID: "call_1", Name: "f", Arguments: "{}"}},
		{FunctionCallOutput: &translate.FunctionCallOutputItem{CallID: "call_1", Output: "done"}},
		{Reasoning: &translate.ReasoningItem{}},
		{Reference: &translate.ItemReference{ID: "resp_target_untouched"}},
		{Reference: &translate.ItemReference{}}, // malformed: empty target, must stay empty
		{Type: "future_kind", Unknown: unknownRaw},
	}

	stampItemIDs(items)

	if !strings.HasPrefix(items[0].ID(), ids.PrefixMessage) {
		t.Fatalf("items[0].ID() = %q, want prefix %q", items[0].ID(), ids.PrefixMessage)
	}
	if items[1].ID() != "msg_keepme" {
		t.Fatalf("items[1].ID() = %q, want unchanged %q", items[1].ID(), "msg_keepme")
	}
	if !strings.HasPrefix(items[2].ID(), ids.PrefixFunctionCall) {
		t.Fatalf("items[2].ID() = %q, want prefix %q", items[2].ID(), ids.PrefixFunctionCall)
	}
	if !strings.HasPrefix(items[3].ID(), ids.PrefixFunctionCallOutput) {
		t.Fatalf("items[3].ID() = %q, want prefix %q", items[3].ID(), ids.PrefixFunctionCallOutput)
	}
	if !strings.HasPrefix(items[4].ID(), ids.PrefixReasoning) {
		t.Fatalf("items[4].ID() = %q, want prefix %q", items[4].ID(), ids.PrefixReasoning)
	}
	if items[5].ID() != "resp_target_untouched" {
		t.Fatalf("items[5] (item_reference) ID() = %q, want unchanged %q", items[5].ID(), "resp_target_untouched")
	}
	if items[6].ID() != "" {
		t.Fatalf("items[6] (malformed item_reference) ID() = %q, want it left empty rather than stamped", items[6].ID())
	}
	if !bytes.Equal(items[7].Unknown, unknownRaw) {
		t.Fatalf("items[7] (Unknown) payload = %s, want unchanged %s", items[7].Unknown, unknownRaw)
	}

	seen := map[string]bool{}
	for i, it := range items {
		id := it.ID()
		if id == "" {
			continue
		}
		if seen[id] {
			t.Fatalf("items[%d] minted a duplicate id %q", i, id)
		}
		seen[id] = true
	}
}

// --- itemRows ---

// TestItemRowsFieldValuesOutputOriginReusesEachItemsOwnID builds two output
// items and asserts every resulting store.Item field by value: response
// id, owner id, origin, seq (by position), type/role/call_id (from
// ToStored) and created-at, so a mutant that swapped, say, Seq for a
// constant 0 or ResponseID for OwnerID fails here rather than merely
// producing a slice of the right length. The row id is checked as EQUAL to
// each item's own fixed id ("msg_fixed"/"fc_fixed"): an output item's own
// id is always minted by this service, never a client, so rowID reuses it
// - see rowID's own doc comment for why that reuse, not independence, is
// what output rows need for retry-idempotency.
func TestItemRowsFieldValuesOutputOriginReusesEachItemsOwnID(t *testing.T) {
	createdAt := time.Date(2026, 8, 11, 12, 0, 0, 0, time.UTC)
	items := []translate.Item{
		pxMsg(translate.ChatRoleUser, "hello"),
		{FunctionCall: &translate.FunctionCallItem{CallID: "call_abc", Name: "lookup", Arguments: `{"x":1}`}},
	}
	items[0].SetID("msg_fixed")
	items[1].SetID("fc_fixed")

	rows, err := itemRows("resp_1", "owner_1", store.OriginOutput, items, createdAt)
	if err != nil {
		t.Fatalf("itemRows: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("len(rows) = %d, want 2", len(rows))
	}

	r0 := rows[0]
	if r0.ID != "msg_fixed" || r0.ResponseID != "resp_1" || r0.OwnerID != "owner_1" ||
		r0.Origin != store.OriginOutput || r0.Seq != 0 || r0.Type != translate.ItemTypeMessage ||
		r0.Role == nil || *r0.Role != translate.ChatRoleUser || !r0.CreatedAt.Equal(createdAt) {
		t.Fatalf("rows[0] = %+v, fields did not match the expected message row", r0)
	}

	r1 := rows[1]
	if r1.ID != "fc_fixed" || r1.ResponseID != "resp_1" || r1.OwnerID != "owner_1" ||
		r1.Origin != store.OriginOutput || r1.Seq != 1 || r1.Type != translate.ItemTypeFunctionCall ||
		r1.CallID == nil || *r1.CallID != "call_abc" || !r1.CreatedAt.Equal(createdAt) {
		t.Fatalf("rows[1] = %+v, fields did not match the expected function_call row", r1)
	}
}

// TestItemRowsFieldValuesInputOriginMintsFreshRegardlessOfEachItemsOwnID is
// TestItemRowsFieldValuesOutputOriginReusesEachItemsOwnID's own mirror for
// the input side: the SAME two items, given the SAME fixed ids, must NOT
// see those ids reused as their row keys once origin is OriginInput -
// itemRows' own dispatch to rowID(origin, item), exercised end to end
// rather than through rowID directly, must actually route on origin the
// way rowID's own doc comment says it does.
func TestItemRowsFieldValuesInputOriginMintsFreshRegardlessOfEachItemsOwnID(t *testing.T) {
	createdAt := time.Date(2026, 8, 11, 12, 0, 0, 0, time.UTC)
	items := []translate.Item{
		pxMsg(translate.ChatRoleUser, "hello"),
		{FunctionCall: &translate.FunctionCallItem{CallID: "call_abc", Name: "lookup", Arguments: `{"x":1}`}},
	}
	items[0].SetID("msg_fixed")
	items[1].SetID("fc_fixed")

	rows, err := itemRows("resp_1", "owner_1", store.OriginInput, items, createdAt)
	if err != nil {
		t.Fatalf("itemRows: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("len(rows) = %d, want 2", len(rows))
	}
	if rows[0].ID == "" || rows[0].ID == "msg_fixed" || !strings.HasPrefix(rows[0].ID, ids.PrefixItem) {
		t.Fatalf("rows[0].ID = %q, want a fresh row id distinct from %q", rows[0].ID, "msg_fixed")
	}
	if rows[1].ID == "" || rows[1].ID == "fc_fixed" || !strings.HasPrefix(rows[1].ID, ids.PrefixItem) {
		t.Fatalf("rows[1].ID = %q, want a fresh row id distinct from %q", rows[1].ID, "fc_fixed")
	}
	if rows[0].ID == rows[1].ID {
		t.Fatalf("rows[0].ID = rows[1].ID = %q, want two distinct minted row ids", rows[0].ID)
	}
}

// TestItemRowsPropagatesEncodeErrorNamingTheIndex proves a batch that fails
// to encode is reported with the offending index rather than silently
// dropped or panicking: an Item with no variant and no Unknown payload is
// the one shape translate.ToStored cannot serialise (Item.MarshalJSON's own
// "no variant set" case).
func TestItemRowsPropagatesEncodeErrorNamingTheIndex(t *testing.T) {
	items := []translate.Item{
		pxMsg(translate.ChatRoleUser, "fine"),
		{}, // no variant, no Unknown: MarshalJSON fails
	}
	_, err := itemRows("resp_1", "owner_1", store.OriginInput, items, time.Now())
	if err == nil {
		t.Fatal("itemRows err = nil, want an error naming the broken item")
	}
	if !strings.Contains(err.Error(), "item 1") {
		t.Fatalf("itemRows err = %v, want it to name index 1", err)
	}
}

// --- rowID ---

// TestRowIDInputOriginAlwaysMintsFreshRegardlessOfTheItemsOwnID pins the
// cross-kind half of rowID's own contract, directly at the unit level: an
// ORDINARY modelled item (not just item_reference) carrying its own
// non-empty, client-visible id must still get a row key fully independent
// of it on the input side, for every kind that carries an id field at all.
// Two calls with the SAME item and the SAME id must also mint two
// DIFFERENT row ids - the property that keeps two turns each supplying
// that same id from ever colliding in GetItem.
func TestRowIDInputOriginAlwaysMintsFreshRegardlessOfTheItemsOwnID(t *testing.T) {
	cases := []struct {
		name string
		item translate.Item
	}{
		{"message", translate.Item{Message: &translate.MessageItem{ID: "msg_client_set", Role: translate.ChatRoleUser}}},
		{"function_call", translate.Item{FunctionCall: &translate.FunctionCallItem{ID: "fc_client_set", CallID: "call_1"}}},
		{"function_call_output", translate.Item{FunctionCallOutput: &translate.FunctionCallOutputItem{ID: "fco_client_set", CallID: "call_1"}}},
		{"reasoning", translate.Item{Reasoning: &translate.ReasoningItem{ID: "rs_client_set"}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ownID := c.item.ID()
			got := rowID(store.OriginInput, c.item)
			if got == "" {
				t.Fatal("rowID(OriginInput) = \"\", want a minted id")
			}
			if got == ownID {
				t.Fatalf("rowID(OriginInput) = %q, want a fresh row id distinct from the item's own displayed id %q", got, ownID)
			}
			// Called again with the identical item: a client resupplying
			// the same id across two turns must never collide.
			if again := rowID(store.OriginInput, c.item); again == got {
				t.Fatalf("rowID(OriginInput) called twice for the same item = %q both times, want two distinct row ids", got)
			}
		})
	}
}

// TestRowIDItemReferenceAlwaysMintsFreshRegardlessOfOrigin proves the
// item_reference rule holds no matter which origin carries it: its own
// ID() names the item it points AT, never a row of its own, so it is never
// reused as the row's key even on the (never actually produced by the
// model) output side.
func TestRowIDItemReferenceAlwaysMintsFreshRegardlessOfOrigin(t *testing.T) {
	ref := translate.Item{Reference: &translate.ItemReference{ID: "msg_target"}}
	for _, origin := range []store.Origin{store.OriginInput, store.OriginOutput} {
		if got := rowID(origin, ref); got == "msg_target" || got == "" {
			t.Fatalf("rowID(%v, item_reference) = %q, want a fresh row id distinct from the referenced item's own id", origin, got)
		}
	}
}

// TestRowIDOutputOriginReusesTheItemsOwnMintedID is finishTurn's own
// retry-idempotency guarantee, pinned at the unit level: an output item's
// id is minted by this service itself before rowID ever sees it (the
// accumulator's own MintID), never by a client, so reusing it as the row's
// key is what lets InsertItems' own ON CONFLICT (id, created_at) DO
// NOTHING absorb a genuine replay of the same write - see rowID's own doc
// comment for why that is safe specifically because the id was never a
// client's to begin with.
func TestRowIDOutputOriginReusesTheItemsOwnMintedID(t *testing.T) {
	item := translate.Item{Message: &translate.MessageItem{ID: "msg_server_minted", Role: translate.ChatRoleAssistant}}
	if got := rowID(store.OriginOutput, item); got != "msg_server_minted" {
		t.Fatalf("rowID(OriginOutput) = %q, want unchanged %q", got, "msg_server_minted")
	}
}

// TestRowIDOutputOriginMintsFreshWhenTheItemHasNoIDOfItsOwn is the
// defensive fallback: an output item that somehow reaches rowID with no id
// of its own (should not happen - the accumulator mints one for every
// output item it builds - but rowID must not return an empty row key
// either way) still gets a real, minted value.
func TestRowIDOutputOriginMintsFreshWhenTheItemHasNoIDOfItsOwn(t *testing.T) {
	item := translate.Item{Message: &translate.MessageItem{Role: translate.ChatRoleAssistant}}
	if got := rowID(store.OriginOutput, item); got == "" {
		t.Fatal("rowID(OriginOutput, id-less item) = \"\", want a minted id")
	}
}

// --- duplicateDisplayedItemID ---

// TestDuplicateDisplayedItemIDFindsASharedNonEmptyID pins the positive
// case: two items with the SAME non-empty displayed id, of two different
// modelled kinds, must be reported as a match, by that exact id value -
// not merely "found something".
func TestDuplicateDisplayedItemIDFindsASharedNonEmptyID(t *testing.T) {
	items := []translate.Item{
		{Message: &translate.MessageItem{ID: "shared_id", Role: translate.ChatRoleUser}},
		{FunctionCall: &translate.FunctionCallItem{ID: "shared_id", CallID: "call_1"}},
	}
	id, dup := duplicateDisplayedItemID(items)
	if !dup {
		t.Fatal("duplicateDisplayedItemID = false, want true")
	}
	if id != "shared_id" {
		t.Fatalf("duplicateDisplayedItemID id = %q, want %q", id, "shared_id")
	}
}

// TestDuplicateDisplayedItemIDIgnoresEmptyIDs is the negative control
// stampItemIDs' own scope depends on staying true: two items that both
// arrived with no id of their own (an Unknown kind, or a bare
// item_reference) must NOT be flagged, since "" is not a claim that either
// one is really the other.
func TestDuplicateDisplayedItemIDIgnoresEmptyIDs(t *testing.T) {
	items := []translate.Item{
		{Type: "future_kind", Unknown: json.RawMessage(`{"type":"future_kind"}`)},
		{Type: "future_kind", Unknown: json.RawMessage(`{"type":"future_kind","x":2}`)},
	}
	if id, dup := duplicateDisplayedItemID(items); dup {
		t.Fatalf("duplicateDisplayedItemID = (%q, true), want (_, false): two id-less items must not collide", id)
	}
}

// TestDuplicateDisplayedItemIDAcceptsAllDistinctIDs is the ordinary,
// well-formed-batch negative control: every item carries its own distinct
// id, and nothing is reported.
func TestDuplicateDisplayedItemIDAcceptsAllDistinctIDs(t *testing.T) {
	items := []translate.Item{
		{Message: &translate.MessageItem{ID: "msg_a", Role: translate.ChatRoleUser}},
		{Message: &translate.MessageItem{ID: "msg_b", Role: translate.ChatRoleUser}},
		{FunctionCall: &translate.FunctionCallItem{ID: "fc_a", CallID: "call_1"}},
	}
	if id, dup := duplicateDisplayedItemID(items); dup {
		t.Fatalf("duplicateDisplayedItemID = (%q, true), want (_, false)", id)
	}
}

// --- openTurn ---

// mustDecodeCreateRequest runs the real decodeCreate path against body, the
// same decoding a live request goes through, so a persist_test.go fixture
// is never a hand-built createRequest that happens to look right.
func mustDecodeCreateRequest(t *testing.T, s *Server, body string) *createRequest {
	t.Helper()
	req, st := decodeCreateRequest(body)
	req = req.WithContext(withRequestState(req.Context(), st))
	cr, apiErr := s.decodeCreate(req)
	if apiErr != nil {
		t.Fatalf("decodeCreate(%s): %+v", body, apiErr)
	}
	return cr
}

// TestOpenTurnStoreFalseTouchesNoStoreAtAll drives openTurn on a store:false
// request against testpg.PanicStore, the same "any call at all fails this
// test loudly, naming the method" technique internal/store/testpg's own
// package uses. A nil previousID already keeps resolveHistory off the
// store, so the only way this test can pass is if the response-row write
// openTurn performs when req.Store is true is genuinely skipped, not merely
// coincidentally never reached.
func TestOpenTurnStoreFalseTouchesNoStoreAtAll(t *testing.T) {
	s := New(Deps{Store: storeHandleFor(testpg.PanicStore{}), MaxRequestBytes: testMaxRequestBytes})
	cr := mustDecodeCreateRequest(t, s, `{"model":"m","store":false,"input":"hi"}`)

	tr, apiErr := s.openTurn(context.Background(), "owner-1", "bearer-1", cr)
	if apiErr != nil {
		t.Fatalf("openTurn err = %+v, want nil", apiErr)
	}
	if tr.Assemble.Store {
		t.Fatalf("turn.Assemble.Store = true, want false")
	}
	if len(tr.Messages) != 1 || tr.Messages[0].Role != translate.ChatRoleUser {
		t.Fatalf("turn.Messages = %+v, want a single rendered user message", tr.Messages)
	}
}

// recordingCreateStore panics on every method except CreateResponse (via
// embedding testpg.PanicStore and overriding just that one), which it
// records instead of writing anywhere: it proves both that CreateResponse
// is the ONLY store call openTurn makes on the store:true root-turn path,
// and exactly what was passed to it.
type recordingCreateStore struct {
	testpg.PanicStore
	captured *store.NewResponse
}

func (r *recordingCreateStore) CreateResponse(_ context.Context, in store.NewResponse) (store.Response, error) {
	cp := in
	r.captured = &cp
	return store.Response{ID: in.ID, OwnerID: in.OwnerID, Status: in.Status}, nil
}

// TestOpenTurnStoreTrueWritesResponseRowWithInProgressAndInstructions pins
// the property the responses.instructions column exists for: openTurn must
// set NewResponse.Instructions, not merely write a row, or a from-items
// history rebuild has no way to recover a conversation's own system prompt
// once its prefix cache ever goes cold. Checking the captured struct's own
// field VALUES — status, instructions,
// model, created-at, previous_response_id — is what a mutant dropping just
// the Instructions assignment (leaving every other field correct, the row
// still written, every existing test still green) cannot survive.
func TestOpenTurnStoreTrueWritesResponseRowWithInProgressAndInstructions(t *testing.T) {
	rs := &recordingCreateStore{}
	s := New(Deps{Store: storeHandleFor(rs), MaxRequestBytes: testMaxRequestBytes})
	cr := mustDecodeCreateRequest(t, s, `{"model":"test-model","instructions":"be terse","input":"hi"}`)

	tr, apiErr := s.openTurn(context.Background(), "owner-1", "bearer-1", cr)
	if apiErr != nil {
		t.Fatalf("openTurn err = %+v, want nil", apiErr)
	}
	if rs.captured == nil {
		t.Fatal("CreateResponse was never called")
	}
	got := *rs.captured

	if got.ID != tr.ID {
		t.Fatalf("NewResponse.ID = %q, want %q", got.ID, tr.ID)
	}
	if got.OwnerID != "owner-1" {
		t.Fatalf("NewResponse.OwnerID = %q, want %q", got.OwnerID, "owner-1")
	}
	if got.Status != store.StatusInProgress {
		t.Fatalf("NewResponse.Status = %q, want %q", got.Status, store.StatusInProgress)
	}
	if got.Instructions == nil || *got.Instructions != "be terse" {
		t.Fatalf("NewResponse.Instructions = %v, want a pointer to %q", got.Instructions, "be terse")
	}
	if got.Model != "test-model" {
		t.Fatalf("NewResponse.Model = %q, want %q", got.Model, "test-model")
	}
	if got.PreviousResponseID != nil {
		t.Fatalf("NewResponse.PreviousResponseID = %v, want nil for a root turn", got.PreviousResponseID)
	}
	if !got.CreatedAt.Equal(tr.CreatedAt) {
		t.Fatalf("NewResponse.CreatedAt = %v, want %v", got.CreatedAt, tr.CreatedAt)
	}
	if !tr.Assemble.InstructionsApplied {
		t.Fatal("turn.Assemble.InstructionsApplied = false, want true: a root turn with instructions set must apply them")
	}
	if len(tr.Messages) == 0 || tr.Messages[0].Role != translate.ChatRoleSystem {
		t.Fatalf("turn.Messages[0] = %+v, want a leading system message", tr.Messages)
	}
	var leading string
	if err := json.Unmarshal(tr.Messages[0].Content, &leading); err != nil || leading != "be terse" {
		t.Fatalf("turn.Messages[0].Content = %s, want %q", tr.Messages[0].Content, "be terse")
	}
}

// TestOpenTurnStampsInputItemIDsInPlace proves openTurn actually calls
// stampItemIDs on the request's own input items, not merely that
// stampItemIDs works in isolation: a real client's bare-string input parses
// to a message item with no id (translate.ParseInput's own single-user-turn
// case never sets one), and after openTurn returns, cr.InputItems — the
// SAME slice persistInput goes on to write — must carry a real, correctly
// prefixed id, checked by value and not merely "non-empty".
func TestOpenTurnStampsInputItemIDsInPlace(t *testing.T) {
	rs := &recordingCreateStore{}
	s := New(Deps{Store: storeHandleFor(rs), MaxRequestBytes: testMaxRequestBytes})
	cr := mustDecodeCreateRequest(t, s, `{"model":"m","input":"hi"}`)
	if cr.InputItems[0].ID() != "" {
		t.Fatalf("fixture is not discriminating: decodeCreate already produced an id %q", cr.InputItems[0].ID())
	}

	if _, apiErr := s.openTurn(context.Background(), "owner-1", "bearer-1", cr); apiErr != nil {
		t.Fatalf("openTurn err = %+v, want nil", apiErr)
	}

	got := cr.InputItems[0].ID()
	if !strings.HasPrefix(got, ids.PrefixMessage) {
		t.Fatalf("cr.InputItems[0].ID() = %q, want prefix %q", got, ids.PrefixMessage)
	}
}

// TestOpenTurnNoInstructionsLeavesTheColumnNil is
// TestOpenTurnStoreTrueWritesResponseRowWithInProgressAndInstructions's own
// negative case: a caller that never set instructions must store a genuine
// nil, not a pointer to an empty string — the two are different claims
// (store.Response.Instructions's own doc comment draws exactly this
// distinction) and collapsing them would misreport "instructions were sent
// empty on purpose" for a caller that never sent them at all.
func TestOpenTurnNoInstructionsLeavesTheColumnNil(t *testing.T) {
	rs := &recordingCreateStore{}
	s := New(Deps{Store: storeHandleFor(rs), MaxRequestBytes: testMaxRequestBytes})
	cr := mustDecodeCreateRequest(t, s, `{"model":"test-model","input":"hi"}`)

	if _, apiErr := s.openTurn(context.Background(), "owner-1", "bearer-1", cr); apiErr != nil {
		t.Fatalf("openTurn err = %+v, want nil", apiErr)
	}
	if rs.captured == nil {
		t.Fatal("CreateResponse was never called")
	}
	if rs.captured.Instructions != nil {
		t.Fatalf("NewResponse.Instructions = %q, want nil", *rs.captured.Instructions)
	}
}

// TestOpenTurnDegradedStartReturnsTruthfulErrorNotPanic proves a store:true
// request arriving with no store handle published at all (Deps{}, the
// shape a degraded start leaves persistence in) gets an honest 503-shaped
// apiError, both when history resolution is what reaches the missing store
// first (a non-nil previous_response_id) and when the response-row write
// is (a nil one, root turn).
func TestOpenTurnDegradedStartReturnsTruthfulErrorNotPanic(t *testing.T) {
	s := New(Deps{MaxRequestBytes: testMaxRequestBytes})

	t.Run("root turn: response-row write reaches the missing store", func(t *testing.T) {
		cr := mustDecodeCreateRequest(t, s, `{"model":"m","input":"hi"}`)
		tr, apiErr := s.openTurn(context.Background(), "owner-1", "bearer-1", cr)
		if tr != nil {
			t.Fatalf("openTurn turn = %+v, want nil on failure", tr)
		}
		if apiErr == nil || apiErr.status != 503 {
			t.Fatalf("openTurn apiErr = %+v, want a 503", apiErr)
		}
	})

	t.Run("follow-up turn: history resolution reaches the missing store first", func(t *testing.T) {
		cr := mustDecodeCreateRequest(t, s, `{"model":"m","input":"hi","previous_response_id":"resp_missing"}`)
		tr, apiErr := s.openTurn(context.Background(), "owner-1", "bearer-1", cr)
		if tr != nil {
			t.Fatalf("openTurn turn = %+v, want nil on failure", tr)
		}
		if apiErr == nil || apiErr.status != 503 {
			t.Fatalf("openTurn apiErr = %+v, want a 503", apiErr)
		}
	})
}

// --- persistInput ---

// TestPersistInputStoreFalseTouchesNoStoreAtAll mirrors
// TestOpenTurnStoreFalseTouchesNoStoreAtAll for persistInput's own half of
// the same write-nothing contract.
func TestPersistInputStoreFalseTouchesNoStoreAtAll(t *testing.T) {
	s := New(Deps{Store: storeHandleFor(testpg.PanicStore{})})
	tr := &turn{
		ID: "resp_1", OwnerID: "owner-1", CreatedAt: time.Now().UTC(),
		Req: &createRequest{Store: false, InputItems: []translate.Item{pxMsg(translate.ChatRoleUser, "hi")}},
	}
	if err := s.persistInput(context.Background(), tr); err != nil {
		t.Fatalf("persistInput err = %v, want nil", err)
	}
}

// TestPersistInputEmptyInputItemsTouchesNoStoreAtAll proves the early
// return covers "nothing to write" as well as "not storing at all": a
// store:true turn whose caller sent no input items must not pay a round
// trip to append zero rows.
func TestPersistInputEmptyInputItemsTouchesNoStoreAtAll(t *testing.T) {
	s := New(Deps{Store: storeHandleFor(testpg.PanicStore{})})
	tr := &turn{
		ID: "resp_1", OwnerID: "owner-1", CreatedAt: time.Now().UTC(),
		Req: &createRequest{Store: true, InputItems: nil},
	}
	if err := s.persistInput(context.Background(), tr); err != nil {
		t.Fatalf("persistInput err = %v, want nil", err)
	}
}

// TestPersistInputRejectsDuplicateDisplayedIDBeforeTouchingTheStore proves
// the new guard fires ahead of the store lookup, using PanicStore the same
// way TestPersistInputStoreFalseTouchesNoStoreAtAll does: any store call at
// all fails this test loudly, naming the method, so a passing run is proof
// the rejection genuinely happens before storage is ever reached, not
// merely that AppendItems eventually rejects it.
func TestPersistInputRejectsDuplicateDisplayedIDBeforeTouchingTheStore(t *testing.T) {
	s := New(Deps{Store: storeHandleFor(testpg.PanicStore{})})
	dup := []translate.Item{
		{Message: &translate.MessageItem{ID: "msg_dupe", Role: translate.ChatRoleUser, Content: []translate.ContentPart{translate.NewInputText("first")}}},
		{Message: &translate.MessageItem{ID: "msg_dupe", Role: translate.ChatRoleUser, Content: []translate.ContentPart{translate.NewInputText("second")}}},
	}
	tr := &turn{
		ID: "resp_1", OwnerID: "owner-1", CreatedAt: time.Now().UTC(),
		Req: &createRequest{Store: true, InputItems: dup},
	}
	err := s.persistInput(context.Background(), tr)
	if !errors.Is(err, errDuplicateInputItemID) {
		t.Fatalf("persistInput err = %v, want errors.Is(err, errDuplicateInputItemID)", err)
	}
}

// TestPersistInputDegradedStartReturnsTruthfulErrorNotPanic mirrors
// openTurn's own degraded-start proof for persistInput.
func TestPersistInputDegradedStartReturnsTruthfulErrorNotPanic(t *testing.T) {
	s := New(Deps{})
	tr := &turn{
		ID: "resp_1", OwnerID: "owner-1", CreatedAt: time.Now().UTC(),
		Req: &createRequest{Store: true, InputItems: []translate.Item{pxMsg(translate.ChatRoleUser, "hi")}},
	}
	err := s.persistInput(context.Background(), tr)
	if !errors.Is(err, errStoreUnavailable) {
		t.Fatalf("persistInput err = %v, want errStoreUnavailable", err)
	}
}

// --- finishTurn ---

// TestFinishTurnStoreFalseTouchesNoStoreAndRecordsNoPersistPhase proves
// finishTurn's own early return covers both dimensions of "did nothing":
// no store call at all (PanicStore), and no obs.PhasePersist observation
// either — the same "skip the timer entirely on a genuine no-op fast path"
// discipline resolveHistory's own nil-previousID case already established.
// obstest.HistogramCount reads 0 for a family or label combination that has
// never been observed at all, so a bare before-equals-after delta would
// still pass — vacuously — against a metric name this file got wrong or
// that was renamed out from under it. The positive control below rules
// that out: it drives one real, store:true finishTurn call through
// noopStore first and requires THIS SAME query to move by exactly +1,
// before the negative assertion (store:false leaves it unchanged) is
// allowed to mean anything.
func TestFinishTurnStoreFalseTouchesNoStoreAndRecordsNoPersistPhase(t *testing.T) {
	label := map[string]string{"phase": obs.PhasePersist, "streaming": "false"}

	control := New(Deps{Store: storeHandleFor(noopStore{})})
	controlBefore := obstest.HistogramCount(t, "overhead_seconds", label)
	control.finishTurn(context.Background(), &turn{
		ID: "resp_control", OwnerID: "owner-1", CreatedAt: time.Now().UTC(),
		Req:      &createRequest{Store: true, Stream: false},
		Messages: []translate.ChatMessage{{Role: translate.ChatRoleUser, Content: jsonStr("hi")}},
	}, &translate.Response{Status: translate.StatusCompleted, Usage: translate.UsageFromChat(nil)}, nil, nil)
	controlAfter := obstest.HistogramCount(t, "overhead_seconds", label)
	if controlAfter != controlBefore+1 {
		t.Fatalf("control: overhead_seconds{phase=persist,streaming=false} count = %d, want %d (baseline %d): this metric name/label combination must be real before the negative assertion below can mean anything",
			controlAfter, controlBefore+1, controlBefore)
	}

	s := New(Deps{Store: storeHandleFor(testpg.PanicStore{})})
	tr := &turn{
		ID: "resp_1", OwnerID: "owner-1", CreatedAt: time.Now().UTC(),
		Req:      &createRequest{Store: false, Stream: false},
		Messages: []translate.ChatMessage{{Role: translate.ChatRoleUser, Content: jsonStr("hi")}},
	}
	resp := &translate.Response{Status: translate.StatusCompleted, Usage: translate.UsageFromChat(nil)}
	s.finishTurn(context.Background(), tr, resp, nil, nil)

	after := obstest.HistogramCount(t, "overhead_seconds", label)
	if after != controlAfter {
		t.Fatalf("overhead_seconds{phase=persist,streaming=false} count = %d, want unchanged %d: store:false must skip the phase timer entirely", after, controlAfter)
	}
}

// recordingFinishStore lets a test drive finishTurn's real sequence while
// choosing exactly one step to fail (AppendItems, standing in for the
// output-item write) and observing which of the later steps still ran.
// Every other method panics via the embedded testpg.PanicStore, so a call
// this test does not anticipate fails loudly rather than passing by
// accident.
type recordingFinishStore struct {
	testpg.PanicStore
	appendItemsErr error

	usageCalled  bool
	statusCalled bool
	prefixCalled bool
}

func (r *recordingFinishStore) AppendItems(_ context.Context, _ []store.Item) error {
	return r.appendItemsErr
}

func (r *recordingFinishStore) SetResponseUsage(_ context.Context, _, _ string, _ json.RawMessage) error {
	r.usageCalled = true
	return nil
}

func (r *recordingFinishStore) SetResponseStatus(_ context.Context, _, _ string, _ store.StatusUpdate) error {
	r.statusCalled = true
	return nil
}

func (r *recordingFinishStore) PutPrefixBlob(_ context.Context, _ store.PrefixBlob) error {
	r.prefixCalled = true
	return nil
}

// TestFinishTurnContinuesPastFailedOutputItemAppendButSkipsTerminalStatus
// pins the two halves of one design decision together, because a mutant
// that only breaks one of them can still look correct on the other: a
// failed content write must not stop the OTHER best-effort steps from
// getting their own chance (usage and the prefix blob still run), but it
// MUST stop the terminal status write, since stamping "completed" over
// content that never made it into storage is exactly what would erase the
// in_progress marker that is this system's only signal of a partial turn.
// A mutant that returns immediately after the failed append (this file's
// own doc comment on finishTurn already claims it does not) would fail
// this on the first two assertions; a mutant that stamps the status
// regardless of contentWritten would fail it on the third.
func TestFinishTurnContinuesPastFailedOutputItemAppendButSkipsTerminalStatus(t *testing.T) {
	rs := &recordingFinishStore{appendItemsErr: errors.New("boom: append items failed")}
	s := New(Deps{Store: storeHandleFor(rs)})

	tr := &turn{
		ID: "resp_1", OwnerID: "owner-1", CreatedAt: time.Now().UTC(),
		Req:      &createRequest{Store: true, Stream: false},
		Messages: []translate.ChatMessage{{Role: translate.ChatRoleUser, Content: jsonStr("hi")}},
	}
	outputItem := pxMsg(translate.ChatRoleAssistant, "hello back")
	resp := &translate.Response{Status: translate.StatusCompleted, Usage: translate.UsageFromChat(nil)}

	s.finishTurn(context.Background(), tr, resp, []translate.Item{outputItem}, nil)

	if !rs.usageCalled {
		t.Fatal("SetResponseUsage was never called: finishTurn must continue past a failed output-item append")
	}
	if !rs.prefixCalled {
		t.Fatal("PutPrefixBlob was never called: finishTurn must continue past a failed output-item append")
	}
	if rs.statusCalled {
		t.Fatal("SetResponseStatus was called despite a failed output-item append: the in_progress marker must survive for the reaper to find")
	}
}

// TestFinishTurnWritesTerminalStatusWhenContentWriteSucceeds is the
// positive control for the test above: the same recordingFinishStore, with
// AppendItems left to succeed, must still reach SetResponseStatus — proving
// the previous test's own assertion that status is skipped is conditional
// on the failure, not a standing behaviour a mutant that always skips the
// status write could hide behind.
func TestFinishTurnWritesTerminalStatusWhenContentWriteSucceeds(t *testing.T) {
	rs := &recordingFinishStore{}
	s := New(Deps{Store: storeHandleFor(rs)})

	tr := &turn{
		ID: "resp_1", OwnerID: "owner-1", CreatedAt: time.Now().UTC(),
		Req:      &createRequest{Store: true, Stream: false},
		Messages: []translate.ChatMessage{{Role: translate.ChatRoleUser, Content: jsonStr("hi")}},
	}
	outputItem := pxMsg(translate.ChatRoleAssistant, "hello back")
	resp := &translate.Response{Status: translate.StatusCompleted, Usage: translate.UsageFromChat(nil)}

	s.finishTurn(context.Background(), tr, resp, []translate.Item{outputItem}, nil)

	if !rs.statusCalled {
		t.Fatal("SetResponseStatus was never called despite a successful output-item append")
	}
}

// TestFinishTurnDegradedStartLogsAndReturnsWithoutPanicking proves finishTurn
// honours "logged, not propagated, not fatal" for a store that vanished (or
// never existed) by the time the detached goroutine reaches it: no panic,
// a real warning actually reaches the logger rather than the failure being
// swallowed in silence, and the obs.PhasePersist timer never started at
// all — it begins only once the store is confirmed reachable, specifically
// so an outage cannot contribute a flood of near-zero samples that pull the
// phase's own latency percentiles down exactly when they should be
// climbing. TestFinishTurnStoreFalseTouchesNoStoreAndRecordsNoPersistPhase
// already proves this exact series responds to a real observation, so the
// before/after delta here is not read against a metric name nothing has
// ever exercised.
func TestFinishTurnDegradedStartLogsAndReturnsWithoutPanicking(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	s := New(Deps{Logger: logger})
	before := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhasePersist, "streaming": "false"})

	tr := &turn{
		ID: "resp_1", OwnerID: "owner-1", CreatedAt: time.Now().UTC(),
		Req:      &createRequest{Store: true, Stream: false},
		Messages: []translate.ChatMessage{{Role: translate.ChatRoleUser, Content: jsonStr("hi")}},
	}
	resp := &translate.Response{Status: translate.StatusCompleted, Usage: translate.UsageFromChat(nil)}

	s.finishTurn(context.Background(), tr, resp, nil, nil) // must not panic

	if !strings.Contains(buf.String(), "resp_1") {
		t.Fatalf("log output = %q, want it to name the response id that could not be persisted", buf.String())
	}
	after := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhasePersist, "streaming": "false"})
	if after != before {
		t.Fatalf("overhead_seconds{phase=persist,streaming=false} count = %d, want unchanged %d: the timer must not start before the store-availability check", after, before)
	}
}

// noopStore embeds testpg.PanicStore for every method finishTurn's own full
// sequence does not exercise, and overrides the four it does with a
// trivial success, so finishTurn can be driven end to end — item writes,
// usage, terminal status, and savePrefix's own blob write — without a real
// database.
type noopStore struct {
	testpg.PanicStore
}

func (noopStore) AppendItems(_ context.Context, _ []store.Item) error { return nil }
func (noopStore) SetResponseUsage(_ context.Context, _, _ string, _ json.RawMessage) error {
	return nil
}
func (noopStore) SetResponseStatus(_ context.Context, _, _ string, _ store.StatusUpdate) error {
	return nil
}
func (noopStore) PutPrefixBlob(_ context.Context, _ store.PrefixBlob) error { return nil }

// TestFinishTurnDetachedSealedContextNeverWritesRequestStateAndUsesPlainStreamingField
// proves the rule requestState's own doc comment states for a marker
// reaching sealed state from another goroutine: it builds a requestState,
// seals it (exactly what accessLog's deferred func does before a handler's
// detached goroutine could plausibly run), derives a context.WithoutCancel
// from it — still able to resolve the sealed state by value lookup, the
// same reachability requestState's own doc comment warns about — and drives
// the REAL finishTurn (full item/usage/status/prefix sequence, via
// noopStore) on it.
//
// Two independent properties are checked, not one: LateRequestStateWriteTotal
// must not move for owner, store OR streaming (a marker call reaching sealed
// state would count there, not merely return quietly), and the
// obs.PhasePersist observation's own "streaming" label must come out true —
// matching t.Req.Stream, a plain field on the turn — even though the sealed
// requestState in ctx was deliberately marked streaming=false first. A
// regression that read streaming back off ctx (streamingFromContext, safe
// to call in isolation but not the value this function is supposed to use)
// would still avoid the late-write counter (a read is not a marker) while
// silently mislabelling the metric; only checking the label's own value
// catches that.
func TestFinishTurnDetachedSealedContextNeverWritesRequestStateAndUsesPlainStreamingField(t *testing.T) {
	s := New(Deps{Store: storeHandleFor(noopStore{})})

	st := &requestState{}
	ctx := withRequestState(context.Background(), st)
	markOwner(ctx, "owner-x", "bearer-x")
	markStore(ctx, true)
	markStreaming(ctx, false) // deliberately the OPPOSITE of tr.Req.Stream below
	st.seal()
	detached := context.WithoutCancel(ctx)

	lateBefore := map[string]float64{
		obs.RequestStateFieldOwner:     obstest.CounterValue(t, "late_request_state_write_total", map[string]string{"field": obs.RequestStateFieldOwner}),
		obs.RequestStateFieldStore:     obstest.CounterValue(t, "late_request_state_write_total", map[string]string{"field": obs.RequestStateFieldStore}),
		obs.RequestStateFieldStreaming: obstest.CounterValue(t, "late_request_state_write_total", map[string]string{"field": obs.RequestStateFieldStreaming}),
	}
	persistTrueBefore := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhasePersist, "streaming": "true"})

	tr := &turn{
		ID: "resp_detached_1", OwnerID: "owner-x", Bearer: "bearer-x",
		Req:       &createRequest{Store: true, Stream: true, Req: &translate.ResponseRequest{Model: "m"}},
		CreatedAt: time.Now().UTC(),
		Messages:  []translate.ChatMessage{{Role: translate.ChatRoleUser, Content: jsonStr("hi")}},
	}
	resp := &translate.Response{Status: translate.StatusCompleted, Usage: translate.UsageFromChat(nil)}

	s.finishTurn(detached, tr, resp, nil, nil)

	for field, want := range lateBefore {
		got := obstest.CounterValue(t, "late_request_state_write_total", map[string]string{"field": field})
		if got != want {
			t.Fatalf("late_request_state_write_total{field=%q} = %v, want unchanged %v: finishTurn touched sealed request state", field, got, want)
		}
	}

	persistTrueAfter := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhasePersist, "streaming": "true"})
	if persistTrueAfter != persistTrueBefore+1 {
		t.Fatalf("overhead_seconds{phase=persist,streaming=true} count = %d, want %d: finishTurn must time itself against t.Req.Stream, not the (opposite, sealed) value in ctx's own request state",
			persistTrueAfter, persistTrueBefore+1)
	}
}

// TestFinishTurnDetachedSealedContextMirrorImage runs the previous test's
// proof in the opposite direction (Req.Stream=false, sealed requestState
// streaming=true), so the pair together rules out a mutant that hardcodes
// either boolean rather than genuinely reading t.Req.Stream.
func TestFinishTurnDetachedSealedContextMirrorImage(t *testing.T) {
	s := New(Deps{Store: storeHandleFor(noopStore{})})

	st := &requestState{}
	ctx := withRequestState(context.Background(), st)
	markStreaming(ctx, true) // deliberately the OPPOSITE of tr.Req.Stream below
	st.seal()
	detached := context.WithoutCancel(ctx)

	persistFalseBefore := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhasePersist, "streaming": "false"})

	tr := &turn{
		ID: "resp_detached_2", OwnerID: "owner-x",
		Req:       &createRequest{Store: true, Stream: false, Req: &translate.ResponseRequest{Model: "m"}},
		CreatedAt: time.Now().UTC(),
		Messages:  []translate.ChatMessage{{Role: translate.ChatRoleUser, Content: jsonStr("hi")}},
	}
	resp := &translate.Response{Status: translate.StatusCompleted, Usage: translate.UsageFromChat(nil)}

	s.finishTurn(detached, tr, resp, nil, nil)

	persistFalseAfter := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhasePersist, "streaming": "false"})
	if persistFalseAfter != persistFalseBefore+1 {
		t.Fatalf("overhead_seconds{phase=persist,streaming=false} count = %d, want %d", persistFalseAfter, persistFalseBefore+1)
	}
}

// --- persistTurnOutcomeSync ---

// ctxCapturingStore records whether each call happened and what ctx.Err()
// read AT THE MOMENT it was called, rather than the context value itself:
// persistTurnOutcomeSync's own detached context is deliberately cancelled
// by its own deferred cancel() once the function returns (the correct,
// required way to release a context.WithTimeout), so a context captured by
// reference and inspected only after the call returns would read as
// cancelled regardless of whether the call itself ever observed that - not
// a defect this store double exists to catch, just Go's own context
// contract. Capturing ctx.Err() synchronously, inside the call, is what
// actually answers "did the write see this context as already gone".
type ctxCapturingStore struct {
	testpg.PanicStore
	appendItemsCalled, setUsageCalled, setStatusCalled bool
	appendItemsErr, setUsageErr, setStatusErr          error
}

func (c *ctxCapturingStore) AppendItems(ctx context.Context, _ []store.Item) error {
	c.appendItemsCalled = true
	c.appendItemsErr = ctx.Err()
	return nil
}

func (c *ctxCapturingStore) SetResponseUsage(ctx context.Context, _, _ string, _ json.RawMessage) error {
	c.setUsageCalled = true
	c.setUsageErr = ctx.Err()
	return nil
}

func (c *ctxCapturingStore) SetResponseStatus(ctx context.Context, _, _ string, _ store.StatusUpdate) error {
	c.setStatusCalled = true
	c.setStatusErr = ctx.Err()
	return nil
}

// TestPersistTurnOutcomeSyncDetachesFromCallerCancellation proves the
// durable write persistTurnOutcomeSync makes does not depend on its own
// caller's context staying alive. Passed an already-cancelled context - the
// state a request's own r.Context() is in the instant a client disconnects,
// the worst case rather than a mid-flight race - AppendItems,
// SetResponseUsage and SetResponseStatus must all still run, and none of
// them may observe that cancellation on the context they are actually
// called with. Without this, a client that goes away in the narrow window
// between a genuinely complete generation and this write landing turns a
// completed, already-billed turn into one recorded failed and never
// eligible as a later turn's own parent - the caller's own disconnect
// erasing work the caller had nothing left to do with anyway.
func TestPersistTurnOutcomeSyncDetachesFromCallerCancellation(t *testing.T) {
	cs := &ctxCapturingStore{}
	s := New(Deps{Store: storeHandleFor(cs)})

	callerCtx, cancel := context.WithCancel(context.Background())
	cancel()

	tr := &turn{
		ID: "resp_disconnect_1", OwnerID: "owner-1", CreatedAt: time.Now().UTC(),
		Req: &createRequest{Store: true},
	}
	resp := &translate.Response{Status: translate.StatusCompleted, Usage: translate.UsageFromChat(nil)}
	output := []translate.Item{pxMsg(translate.ChatRoleAssistant, "the whole reply")}

	if err := s.persistTurnOutcomeSync(callerCtx, tr, resp, output); err != nil {
		t.Fatalf("persistTurnOutcomeSync err = %v, want nil: an already-cancelled caller context must not fail the one write that makes a completed turn durable", err)
	}

	for name, call := range map[string]struct {
		called bool
		err    error
	}{
		"AppendItems":       {cs.appendItemsCalled, cs.appendItemsErr},
		"SetResponseUsage":  {cs.setUsageCalled, cs.setUsageErr},
		"SetResponseStatus": {cs.setStatusCalled, cs.setStatusErr},
	} {
		if !call.called {
			t.Fatalf("%s was never called", name)
		}
		if call.err != nil {
			t.Fatalf("%s observed ctx.Err() = %v at call time, want nil: the write must run detached from the caller's own cancellation", name, call.err)
		}
	}
}

// TestPersistTurnOutcomeSyncStillDetachesWhenThereAreNoOutputItems mirrors
// the test above for a turn whose output is empty (len(outputItems) == 0
// skips the AppendItems call entirely - see persistTurnOutcomeSync's own
// branch): SetResponseUsage and SetResponseStatus must still run detached,
// so an empty-output outcome (an upstream reply the model answered with no
// content at all) gets the identical guarantee.
func TestPersistTurnOutcomeSyncStillDetachesWhenThereAreNoOutputItems(t *testing.T) {
	cs := &ctxCapturingStore{}
	s := New(Deps{Store: storeHandleFor(cs)})

	callerCtx, cancel := context.WithCancel(context.Background())
	cancel()

	tr := &turn{
		ID: "resp_disconnect_2", OwnerID: "owner-1", CreatedAt: time.Now().UTC(),
		Req: &createRequest{Store: true},
	}
	resp := &translate.Response{Status: translate.StatusCompleted, Usage: translate.UsageFromChat(nil)}

	if err := s.persistTurnOutcomeSync(callerCtx, tr, resp, nil); err != nil {
		t.Fatalf("persistTurnOutcomeSync err = %v, want nil", err)
	}
	if cs.appendItemsCalled {
		t.Fatal("AppendItems was called for a turn with no output items")
	}
	if !cs.setUsageCalled || cs.setUsageErr != nil {
		t.Fatalf("SetResponseUsage called=%v err=%v, want called with a non-cancelled context", cs.setUsageCalled, cs.setUsageErr)
	}
	if !cs.setStatusCalled || cs.setStatusErr != nil {
		t.Fatalf("SetResponseStatus called=%v err=%v, want called with a non-cancelled context", cs.setStatusCalled, cs.setStatusErr)
	}
}

// --- savePrefix ---

// recordingPrefixStore captures the single PutPrefixBlob call savePrefix
// makes, panicking on every other method, so savePrefix's own snapshot-vs-
// delta decision, hash computation and body slicing can be pinned without a
// real database.
type recordingPrefixStore struct {
	testpg.PanicStore
	captured *store.PrefixBlob
}

func (r *recordingPrefixStore) PutPrefixBlob(_ context.Context, blob store.PrefixBlob) error {
	cp := blob
	r.captured = &cp
	return nil
}

// TestSavePrefixRootTurnWritesAFullSnapshot proves a turn with no
// ParentResponseID (a new conversation's own first turn) always gets a full
// snapshot, regardless of SnapshotInterval, with the exact concatenated
// bytes and hash a fresh, independent render of the same inputs produces.
func TestSavePrefixRootTurnWritesAFullSnapshot(t *testing.T) {
	rs := &recordingPrefixStore{}
	s := New(Deps{Store: storeHandleFor(rs), SnapshotInterval: 5})

	tr := &turn{
		ID:       "resp_snap_1",
		Messages: []translate.ChatMessage{{Role: translate.ChatRoleUser, Content: jsonStr("hi")}},
		History:  resolvedHistory{}, // zero value: ParentResponseID nil
	}
	assistant := []translate.ChatMessage{{Role: translate.ChatRoleAssistant, Content: jsonStr("hello")}}

	if err := s.savePrefix(context.Background(), tr, assistant); err != nil {
		t.Fatalf("savePrefix err = %v, want nil", err)
	}
	if rs.captured == nil {
		t.Fatal("PutPrefixBlob was never called")
	}
	got := *rs.captured

	wantStored := translate.ConcatMessages(tr.Messages, assistant)
	wantRaw, err := translate.MarshalMessages(wantStored)
	if err != nil {
		t.Fatalf("MarshalMessages: %v", err)
	}
	wantHash := translate.PromptHash(wantStored)

	if got.ResponseID != tr.ID {
		t.Fatalf("ResponseID = %q, want %q", got.ResponseID, tr.ID)
	}
	if got.Kind != store.BlobSnapshot {
		t.Fatalf("Kind = %v, want BlobSnapshot", got.Kind)
	}
	if got.ParentID != nil {
		t.Fatalf("ParentID = %v, want nil", got.ParentID)
	}
	if got.RawLen != int32(len(wantRaw)) {
		t.Fatalf("RawLen = %d, want %d", got.RawLen, len(wantRaw))
	}
	if !bytes.Equal(got.PromptHash, wantHash) {
		t.Fatalf("PromptHash = %x, want %x", got.PromptHash, wantHash)
	}
	gotRaw, err := store.DecompressBlob(nil, got.Body)
	if err != nil {
		t.Fatalf("DecompressBlob: %v", err)
	}
	if !bytes.Equal(gotRaw, wantRaw) {
		t.Fatalf("decompressed body = %s, want %s", gotRaw, wantRaw)
	}
}

// TestSavePrefixFollowUpTurnWithinIntervalWritesADeltaOfOnlyTheSuffix proves
// the delta path: the stored body carries only the bytes beyond
// t.History.Messages (what THIS turn actually added), while PromptHash is
// still computed over the FULL concatenated array, never over the delta's
// own narrower bytes — the one detail a mutant hashing "whatever raw ended
// up being" instead of "stored" would get wrong silently, since both
// produce a valid-looking hash.
func TestSavePrefixFollowUpTurnWithinIntervalWritesADeltaOfOnlyTheSuffix(t *testing.T) {
	rs := &recordingPrefixStore{}
	s := New(Deps{Store: storeHandleFor(rs), SnapshotInterval: 5})

	parent := "resp_parent_1"
	sysMsg := translate.ChatMessage{Role: translate.ChatRoleSystem, Content: jsonStr("sys")}
	userMsg := translate.ChatMessage{Role: translate.ChatRoleUser, Content: jsonStr("q2")}
	tr := &turn{
		ID:       "resp_child_1",
		Messages: []translate.ChatMessage{sysMsg, userMsg},
		History: resolvedHistory{
			Messages:         []translate.ChatMessage{sysMsg},
			FromPrefix:       true, // PrefixChainLen/ReusedBytes are only ever non-zero when this is true; see resolvedHistory's own doc comment
			ParentResponseID: &parent,
			PrefixChainLen:   1,
			ReusedBytes:      7,
		},
	}
	assistant := []translate.ChatMessage{{Role: translate.ChatRoleAssistant, Content: jsonStr("a2")}}

	if err := s.savePrefix(context.Background(), tr, assistant); err != nil {
		t.Fatalf("savePrefix err = %v, want nil", err)
	}
	if rs.captured == nil {
		t.Fatal("PutPrefixBlob was never called")
	}
	got := *rs.captured

	wantStored := translate.ConcatMessages(tr.Messages, assistant) // [sys, q2, a2]
	wantSuffix := wantStored[len(tr.History.Messages):]            // [q2, a2]
	wantSuffixRaw, err := translate.MarshalMessages(wantSuffix)
	if err != nil {
		t.Fatalf("MarshalMessages(suffix): %v", err)
	}
	wantFullHash := translate.PromptHash(wantStored)

	if got.Kind != store.BlobDelta {
		t.Fatalf("Kind = %v, want BlobDelta", got.Kind)
	}
	if got.ParentID == nil || *got.ParentID != parent {
		t.Fatalf("ParentID = %v, want %q", got.ParentID, parent)
	}
	if got.RawLen != int32(len(wantSuffixRaw)) {
		t.Fatalf("RawLen = %d, want %d (the suffix, not the full array)", got.RawLen, len(wantSuffixRaw))
	}
	gotRaw, err := store.DecompressBlob(nil, got.Body)
	if err != nil {
		t.Fatalf("DecompressBlob: %v", err)
	}
	if !bytes.Equal(gotRaw, wantSuffixRaw) {
		t.Fatalf("decompressed body = %s, want the suffix only: %s", gotRaw, wantSuffixRaw)
	}
	if !bytes.Equal(got.PromptHash, wantFullHash) {
		t.Fatalf("PromptHash = %x, want the hash of the FULL stored array %x, not of the delta body alone", got.PromptHash, wantFullHash)
	}
}

// TestSavePrefixSnapshotIntervalBoundary pins the exact off-by-one this
// file's own PrefixChainLen < SnapshotInterval comparison must get right:
// one hop short of the interval is still a delta, and landing exactly on it
// resets to a fresh snapshot rather than letting the delta chain grow
// without bound. Every case here is a genuine prefix-path history
// (FromPrefix true): see TestSavePrefixItemsFallbackAlwaysWritesASnapshotEvenWithAParent
// below for the other state resolveHistory can produce, and why it must
// never take this function's delta branch regardless of PrefixChainLen.
func TestSavePrefixSnapshotIntervalBoundary(t *testing.T) {
	parent := "resp_parent_2"
	base := translate.ChatMessage{Role: translate.ChatRoleUser, Content: jsonStr("base")}
	assistant := []translate.ChatMessage{{Role: translate.ChatRoleAssistant, Content: jsonStr("a")}}

	cases := []struct {
		name           string
		prefixChainLen int
		wantKind       store.BlobKind
	}{
		{"one short of the interval: delta", 1, store.BlobDelta},
		{"exactly at the interval: fresh snapshot", 2, store.BlobSnapshot},
		{"past the interval: fresh snapshot", 3, store.BlobSnapshot},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rs := &recordingPrefixStore{}
			s := New(Deps{Store: storeHandleFor(rs), SnapshotInterval: 2})
			tr := &turn{
				ID:       "resp_boundary",
				Messages: []translate.ChatMessage{base},
				History: resolvedHistory{
					Messages:         []translate.ChatMessage{base},
					FromPrefix:       true,
					ParentResponseID: &parent,
					PrefixChainLen:   c.prefixChainLen,
				},
			}
			if err := s.savePrefix(context.Background(), tr, assistant); err != nil {
				t.Fatalf("savePrefix err = %v, want nil", err)
			}
			if rs.captured.Kind != c.wantKind {
				t.Fatalf("PrefixChainLen=%d: Kind = %v, want %v", c.prefixChainLen, rs.captured.Kind, c.wantKind)
			}
		})
	}
}

// TestSavePrefixItemsFallbackAlwaysWritesASnapshotEvenWithAParent proves the
// real cache-miss shape resolveHistory can actually produce: FromPrefix
// false, PrefixChainLen 0 (resolvedHistory.PrefixChainLen's own doc comment
// states it "stays 0 whenever FromPrefix is false"), while
// ParentResponseID is still set, because this IS a genuine follow-up turn —
// its own history just had to fall back to items. Before requiring
// t.History.FromPrefix in the delta condition, a state exactly this shape
// satisfied "PrefixChainLen < SnapshotInterval" for any positive interval
// and wrote a delta against a parent chain already known to be unusable:
// this asserts a snapshot instead, for every SnapshotInterval a caller
// might configure, which is what lets the conversation's prefix cache
// recover on the very next turn rather than staying broken forever. Neither
// TestSavePrefixFollowUpTurnWithinIntervalWritesADeltaOfOnlyTheSuffix nor
// TestSavePrefixSnapshotIntervalBoundary can stand in for this: both set
// PrefixChainLen > 0 together with FromPrefix true, a state this function
// never actually sees on the fallback path.
func TestSavePrefixItemsFallbackAlwaysWritesASnapshotEvenWithAParent(t *testing.T) {
	parent := "resp_parent_fallback"
	base := translate.ChatMessage{Role: translate.ChatRoleUser, Content: jsonStr("base")}
	assistant := []translate.ChatMessage{{Role: translate.ChatRoleAssistant, Content: jsonStr("a")}}

	for _, snapshotInterval := range []int{1, 5, 100} {
		t.Run(fmt.Sprintf("SnapshotInterval=%d", snapshotInterval), func(t *testing.T) {
			rs := &recordingPrefixStore{}
			s := New(Deps{Store: storeHandleFor(rs), SnapshotInterval: snapshotInterval})
			tr := &turn{
				ID:       "resp_fallback_child",
				Messages: []translate.ChatMessage{base},
				History: resolvedHistory{
					FromPrefix:       false,
					ParentResponseID: &parent,
					PrefixChainLen:   0,
				},
			}
			if err := s.savePrefix(context.Background(), tr, assistant); err != nil {
				t.Fatalf("savePrefix err = %v, want nil", err)
			}
			if rs.captured.Kind != store.BlobSnapshot {
				t.Fatalf("SnapshotInterval=%d: Kind = %v, want BlobSnapshot: an items-fallback turn must never write a delta",
					snapshotInterval, rs.captured.Kind)
			}
			if rs.captured.ParentID != nil {
				t.Fatalf("ParentID = %v, want nil on a snapshot", rs.captured.ParentID)
			}
		})
	}
}

// TestSavePrefixObservesPrefixReuseWithTotalAsDenominator pins the argument
// order savePrefix calls obs.ObservePrefixReuse with: totalTokens (the full
// rendered size of what this turn just made durable) first, reusedTokens
// (t.History.ReusedBytes) second — the order obs.ObservePrefixReuse's own
// signature declares. Checking the computed histogram SUM delta against an
// independently computed ratio, not merely that the count moved, is what
// catches the two arguments having been swapped: a swap still records
// exactly one observation, just the wrong number.
func TestSavePrefixObservesPrefixReuseWithTotalAsDenominator(t *testing.T) {
	rs := &recordingPrefixStore{}
	s := New(Deps{Store: storeHandleFor(rs), SnapshotInterval: 5})

	sysMsg := translate.ChatMessage{Role: translate.ChatRoleSystem, Content: jsonStr("a reused system prompt")}
	userMsg := translate.ChatMessage{Role: translate.ChatRoleUser, Content: jsonStr("a brand new question")}
	parent := "resp_parent_3"
	tr := &turn{
		ID:       "resp_ratio_1",
		Messages: []translate.ChatMessage{sysMsg, userMsg},
		History: resolvedHistory{
			Messages:         []translate.ChatMessage{sysMsg},
			FromPrefix:       true, // PrefixChainLen/ReusedBytes are only ever non-zero when this is true; see resolvedHistory's own doc comment
			ParentResponseID: &parent,
			PrefixChainLen:   1,
			ReusedBytes:      42, // a fixed, arbitrary value distinct from the real rendered size below
		},
	}
	assistant := []translate.ChatMessage{{Role: translate.ChatRoleAssistant, Content: jsonStr("an answer")}}

	fullBytes, err := translate.MarshalMessages(translate.ConcatMessages(tr.Messages, assistant))
	if err != nil {
		t.Fatalf("MarshalMessages: %v", err)
	}
	fullLen := len(fullBytes)
	if fullLen <= tr.History.ReusedBytes {
		t.Fatalf("test fixture is not discriminating: fullLen=%d must exceed ReusedBytes=%d", fullLen, tr.History.ReusedBytes)
	}
	wantRatio := float64(tr.History.ReusedBytes) / float64(fullLen)

	sumBefore := obstest.HistogramSum(t, "prefix_reuse_ratio", nil)
	countBefore := obstest.HistogramCount(t, "prefix_reuse_ratio", nil)

	if err := s.savePrefix(context.Background(), tr, assistant); err != nil {
		t.Fatalf("savePrefix err = %v, want nil", err)
	}

	sumAfter := obstest.HistogramSum(t, "prefix_reuse_ratio", nil)
	countAfter := obstest.HistogramCount(t, "prefix_reuse_ratio", nil)

	if countAfter != countBefore+1 {
		t.Fatalf("prefix_reuse_ratio count = %d, want %d", countAfter, countBefore+1)
	}
	gotRatio := sumAfter - sumBefore
	const epsilon = 1e-9
	if diff := gotRatio - wantRatio; diff > epsilon || diff < -epsilon {
		t.Fatalf("prefix_reuse_ratio observed = %v, want %v (reused=%d, total=%d): argument order must be (total, reused)",
			gotRatio, wantRatio, tr.History.ReusedBytes, fullLen)
	}
}

// TestSavePrefixDegradedStartReturnsTruthfulErrorNotPanic mirrors openTurn's
// and persistInput's own degraded-start proof for savePrefix.
func TestSavePrefixDegradedStartReturnsTruthfulErrorNotPanic(t *testing.T) {
	s := New(Deps{})
	tr := &turn{
		ID:       "resp_1",
		Messages: []translate.ChatMessage{{Role: translate.ChatRoleUser, Content: jsonStr("hi")}},
	}
	err := s.savePrefix(context.Background(), tr, nil)
	if !errors.Is(err, errStoreUnavailable) {
		t.Fatalf("savePrefix err = %v, want errStoreUnavailable", err)
	}
}

// failingPrefixStore returns a fixed error from PutPrefixBlob, so a caller
// (here, the test itself; in production, finishTurn) can be proven to see
// it rather than have it swallowed.
type failingPrefixStore struct {
	testpg.PanicStore
	err error
}

func (f failingPrefixStore) PutPrefixBlob(_ context.Context, _ store.PrefixBlob) error {
	return f.err
}

// TestSavePrefixPropagatesPutPrefixBlobFailure proves a real write failure
// (as opposed to the store being entirely absent) is returned to the
// caller rather than swallowed.
func TestSavePrefixPropagatesPutPrefixBlobFailure(t *testing.T) {
	sentinel := errors.New("boom: disk full")
	s := New(Deps{Store: storeHandleFor(failingPrefixStore{err: sentinel})})
	tr := &turn{
		ID:       "resp_1",
		Messages: []translate.ChatMessage{{Role: translate.ChatRoleUser, Content: jsonStr("hi")}},
	}
	err := s.savePrefix(context.Background(), tr, nil)
	if !errors.Is(err, sentinel) {
		t.Fatalf("savePrefix err = %v, want it to wrap %v", err, sentinel)
	}
}
