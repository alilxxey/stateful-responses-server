//go:build integration

// Package store_test proves the Postgres implementation against a real
// database rather than a mock. Every test below goes through testpg.Open,
// which resolves a live Postgres or skips visibly; nothing in this file
// substitutes a fake for the storage layer, because that substitution is
// exactly what let two critical bugs reach production undetected the last
// time this history was resolved by a mock that agreed with the test's own
// expectations instead of with a real recursive query.
package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/sqlcgen"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
)

func strPtr(s string) *string { return &s }

func mustCreateConversation(t *testing.T, ctx context.Context, s store.Store, owner string) store.Conversation {
	t.Helper()
	conv, err := s.CreateConversation(ctx, store.NewConversation{
		ID:      ids.Mint(ids.PrefixConversation),
		OwnerID: owner,
	})
	if err != nil {
		t.Fatalf("CreateConversation: %v", err)
	}
	return conv
}

// mustCreateResponse fills in the columns every response needs (model,
// status, an id) when the caller only cares about the field its test is
// actually exercising, the same way a hand-written fixture would.
func mustCreateResponse(t *testing.T, ctx context.Context, s store.Store, in store.NewResponse) store.Response {
	t.Helper()
	if in.ID == "" {
		in.ID = ids.Mint(ids.PrefixResponse)
	}
	if in.Model == "" {
		in.Model = "test-model"
	}
	if in.Status == "" {
		in.Status = store.StatusCompleted
	}
	resp, err := s.CreateResponse(ctx, in)
	if err != nil {
		t.Fatalf("CreateResponse(%s): %v", in.ID, err)
	}
	return resp
}

func mustAppendItems(t *testing.T, ctx context.Context, s store.Store, items []store.Item) {
	t.Helper()
	if err := s.AppendItems(ctx, items); err != nil {
		t.Fatalf("AppendItems: %v", err)
	}
}

func itemIDs(items []store.Item) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.ID
	}
	return out
}

func wantNotFound(t *testing.T, label string, err error) {
	t.Helper()
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("%s = %v, want ErrNotFound", label, err)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func containsID(got []string, want string) bool {
	for _, id := range got {
		if id == want {
			return true
		}
	}
	return false
}

// --- brief-mandated cases ---

func TestForeignResponseIsNotFoundNotForbidden(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store

	const ownerA, ownerB = "owner-fnf-a", "owner-fnf-b"
	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: ownerA, Status: store.StatusInProgress})

	_, err := s.GetResponse(ctx, ownerB, resp.ID)
	wantNotFound(t, "GetResponse(foreign owner)", err)

	err = s.DeleteResponse(ctx, ownerB, resp.ID)
	wantNotFound(t, "DeleteResponse(foreign owner)", err)

	err = s.SetResponseStatus(ctx, ownerB, resp.ID, store.StatusUpdate{Status: store.StatusFailed})
	wantNotFound(t, "SetResponseStatus(foreign owner)", err)

	// None of the foreign-owner calls above may have touched the row: the
	// owner's own read must still see it exactly as created.
	got, err := s.GetResponse(ctx, ownerA, resp.ID)
	if err != nil {
		t.Fatalf("GetResponse(own owner) = %v, want success", err)
	}
	if got.ID != resp.ID || got.Status != store.StatusInProgress {
		t.Fatalf("GetResponse(own owner) = %+v, want id %q status %q untouched by rejected foreign calls", got, resp.ID, store.StatusInProgress)
	}
}

func TestWalkResponseChainIsHeadFirstAndOwnerFilteredAtEveryLevel(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-chain"

	root := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})
	mid := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner, PreviousResponseID: strPtr(root.ID)})
	head := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner, PreviousResponseID: strPtr(mid.ID)})

	chain, err := s.WalkResponseChain(ctx, owner, head.ID, 10)
	if err != nil {
		t.Fatalf("WalkResponseChain: %v", err)
	}
	wantChain := []string{head.ID, mid.ID, root.ID}
	if len(chain) != len(wantChain) {
		t.Fatalf("WalkResponseChain length = %d, want %d", len(chain), len(wantChain))
	}
	for i, id := range wantChain {
		if chain[i].ID != id || chain[i].Depth != i+1 {
			t.Fatalf("chain[%d] = {ID:%s Depth:%d}, want {ID:%s Depth:%d} (head-first, depth ascending)", i, chain[i].ID, chain[i].Depth, id, i+1)
		}
	}

	bounded, err := s.WalkResponseChain(ctx, owner, head.ID, 2)
	if err != nil {
		t.Fatalf("WalkResponseChain(maxDepth=2): %v", err)
	}
	if len(bounded) != 2 || bounded[0].ID != head.ID || bounded[1].ID != mid.ID {
		t.Fatalf("WalkResponseChain(maxDepth=2) = %v, want [head, mid]", bounded)
	}

	// A branch whose parent belongs to another tenant must not let the walk
	// step across that boundary, even though previous_response_id carries no
	// foreign key and could in principle point anywhere.
	const otherOwner = "owner-chain-other"
	foreignRoot := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: otherOwner})
	branch := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner, PreviousResponseID: strPtr(foreignRoot.ID)})

	crossTenant, err := s.WalkResponseChain(ctx, owner, branch.ID, 10)
	if err != nil {
		t.Fatalf("WalkResponseChain(foreign parent): %v", err)
	}
	if len(crossTenant) != 1 || crossTenant[0].ID != branch.ID {
		t.Fatalf("WalkResponseChain(foreign parent) = %v, want just [branch]: the walk must stop at the tenant boundary", crossTenant)
	}
}

func TestListInputItemsPagesBySeqInBothOrders(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-input-page"

	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})
	base := time.Now().UTC()
	var batch []store.Item
	for seq := int32(0); seq < 5; seq++ {
		batch = append(batch, store.Item{
			ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, OwnerID: owner,
			Origin: store.OriginInput, Seq: seq, Type: "message",
			Payload: json.RawMessage(`{}`), CreatedAt: base.Add(time.Duration(seq) * time.Millisecond),
		})
	}
	mustAppendItems(t, ctx, s, batch)

	descPage, err := s.ListInputItems(ctx, owner, store.InputItemPage{ResponseID: resp.ID, Limit: 3, Order: store.OrderDesc})
	if err != nil {
		t.Fatalf("ListInputItems(desc, page1): %v", err)
	}
	if len(descPage) != 3 || descPage[0].Seq != 4 {
		t.Fatalf("ListInputItems(desc, page1) = %v, want 3 rows starting at seq 4", descPage)
	}

	afterSeq := int32(2)
	descTail, err := s.ListInputItems(ctx, owner, store.InputItemPage{ResponseID: resp.ID, Limit: 10, Order: store.OrderDesc, AfterSeq: &afterSeq})
	if err != nil {
		t.Fatalf("ListInputItems(desc, AfterSeq=2): %v", err)
	}
	if len(descTail) != 2 || descTail[0].Seq != 1 || descTail[1].Seq != 0 {
		t.Fatalf("ListInputItems(desc, AfterSeq=2) = %v, want seqs [1, 0]", descTail)
	}

	ascPage, err := s.ListInputItems(ctx, owner, store.InputItemPage{ResponseID: resp.ID, Limit: 3, Order: store.OrderAsc})
	if err != nil {
		t.Fatalf("ListInputItems(asc, page1): %v", err)
	}
	if len(ascPage) != 3 || ascPage[0].Seq != 0 {
		t.Fatalf("ListInputItems(asc, page1) = %v, want 3 rows starting at seq 0", ascPage)
	}

	whole, err := s.ListInputItems(ctx, owner, store.InputItemPage{ResponseID: resp.ID, Limit: 6, Order: store.OrderDesc})
	if err != nil {
		t.Fatalf("ListInputItems(limit=6): %v", err)
	}
	if len(whole) != 5 {
		t.Fatalf("ListInputItems(limit=6) returned %d rows, want exactly the 5 stored rows, never a manufactured extra", len(whole))
	}
}

func TestPrefixWalkReturnsSnapshotFirstThenDeltas(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-prefix"

	r1 := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})
	r2 := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner, PreviousResponseID: strPtr(r1.ID)})
	r3 := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner, PreviousResponseID: strPtr(r2.ID)})

	put := func(responseID string, kind store.BlobKind, parent *string, body string) {
		t.Helper()
		if err := s.PutPrefixBlob(ctx, store.PrefixBlob{
			ResponseID: responseID, Kind: kind, ParentID: parent,
			Body: []byte(body), RawLen: int32(len(body)), PromptHash: []byte("hash-" + responseID),
		}); err != nil {
			t.Fatalf("PutPrefixBlob(%s): %v", responseID, err)
		}
	}
	put(r1.ID, store.BlobSnapshot, nil, "snapshot-r1")
	put(r2.ID, store.BlobDelta, strPtr(r1.ID), "delta-r2")
	put(r3.ID, store.BlobDelta, strPtr(r2.ID), "delta-r3")

	chain, err := s.WalkPrefixChain(ctx, r3.ID, 10)
	if err != nil {
		t.Fatalf("WalkPrefixChain: %v", err)
	}
	if len(chain) != 3 {
		t.Fatalf("WalkPrefixChain length = %d, want 3: exactly one blob per response", len(chain))
	}
	if chain[0].ResponseID != r1.ID || chain[0].Kind != store.BlobSnapshot {
		t.Fatalf("chain[0] = %+v, want the r1 snapshot first", chain[0])
	}
	if chain[1].ResponseID != r2.ID || chain[1].Kind != store.BlobDelta {
		t.Fatalf("chain[1] = %+v, want the r2 delta second", chain[1])
	}
	if chain[2].ResponseID != r3.ID || chain[2].Kind != store.BlobDelta {
		t.Fatalf("chain[2] = %+v, want the r3 delta last (apply order)", chain[2])
	}

	// A walk bounded before it reaches the snapshot must refuse to hand back
	// a partial chain: a caller that applied deltas onto nothing would
	// silently corrupt history instead of falling back to items.
	incomplete, err := s.WalkPrefixChain(ctx, r3.ID, 2)
	if !errors.Is(err, store.ErrPrefixIncomplete) {
		t.Fatalf("WalkPrefixChain(maxDepth=2) err = %v, want ErrPrefixIncomplete", err)
	}
	if incomplete != nil {
		t.Fatalf("WalkPrefixChain(maxDepth=2) = %v, want no rows alongside ErrPrefixIncomplete", incomplete)
	}

	r4 := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})
	if err := s.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: r4.ID, Kind: store.BlobDelta, ParentID: nil,
		Body: []byte("orphan-delta"), RawLen: 12, PromptHash: []byte("hash-r4"),
	}); err == nil {
		t.Fatal("PutPrefixBlob(delta, no parent) = nil error, want a rejection")
	}
	if _, err := s.GetPrefixBlob(ctx, r4.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetPrefixBlob(r4) = %v, want ErrNotFound: the rejected delta must not have been written", err)
	}
}

func TestBlobRoundTripSurvivesCompression(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-blob-roundtrip"

	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})
	original := []byte(`{"messages":[{"role":"user","content":"hello, this compresses well well well well well"}]}`)
	compressed := store.CompressBlob(true, nil, original)

	if err := s.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: resp.ID, Kind: store.BlobSnapshot,
		Body: compressed, RawLen: int32(len(original)), PromptHash: []byte("hash-roundtrip"),
	}); err != nil {
		t.Fatalf("PutPrefixBlob: %v", err)
	}

	got, err := s.GetPrefixBlob(ctx, resp.ID)
	if err != nil {
		t.Fatalf("GetPrefixBlob: %v", err)
	}

	decompressed, err := store.DecompressBlob(nil, got.Body)
	if err != nil {
		t.Fatalf("DecompressBlob: %v", err)
	}
	if string(decompressed) != string(original) {
		t.Fatalf("round trip = %q, want %q", decompressed, original)
	}
}

// --- idempotent writes, ordering under ties, and cross-tenant isolation ---

func TestAppendItemsIsIdempotentOnReplay(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-idempotent"

	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})
	createdAt := time.Now().UTC()
	batch := []store.Item{
		{ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, OwnerID: owner, Origin: store.OriginOutput, Seq: 0, Type: "message", Payload: json.RawMessage(`{"a":1}`), CreatedAt: createdAt},
		{ID: ids.Mint(ids.PrefixFunctionCall), ResponseID: resp.ID, OwnerID: owner, Origin: store.OriginOutput, Seq: 1, Type: "function_call", Payload: json.RawMessage(`{"b":2}`), CreatedAt: createdAt},
	}

	metric := func() float64 {
		return testutil.ToFloat64(obs.ItemsWrittenTotal.WithLabelValues("message")) +
			testutil.ToFloat64(obs.ItemsWrittenTotal.WithLabelValues("function_call"))
	}
	before := metric()

	if err := s.AppendItems(ctx, batch); err != nil {
		t.Fatalf("AppendItems(first write) = %v, want nil", err)
	}
	afterFirst := metric()
	if afterFirst != before+2 {
		t.Fatalf("ItemsWrittenTotal after first write = %v, want %v", afterFirst, before+2)
	}

	if err := s.AppendItems(ctx, batch); err != nil {
		t.Fatalf("AppendItems(replay) = %v, want nil: a replayed batch must succeed silently, not report ErrConflict", err)
	}
	afterReplay := metric()
	if afterReplay != afterFirst {
		t.Fatalf("ItemsWrittenTotal after replay = %v, want unchanged at %v: a replay must not double-count the metric", afterReplay, afterFirst)
	}

	items, err := s.ListResponseItems(ctx, owner, resp.ID)
	if err != nil {
		t.Fatalf("ListResponseItems: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("ListResponseItems after replay = %d items, want 2: the replay must not have inserted a second copy", len(items))
	}
}

// TestAppendItemsRejectsTwoDistinctItemsSharingOneIDAgainstRealPostgres is
// the store-seam reproduction of the row-loss defect, against a real
// database rather than the fake DBTX the unit test in postgres_items_test.go
// uses: two items that genuinely differ (distinct Seq, distinct Payload)
// but share one client-supplied id must be rejected, and - unlike the old
// ON CONFLICT DO NOTHING behaviour that kept the first row silently -
// neither one may land in the table. A caller that only checked the error
// return and never re-queried the table could still pass against a
// mutant that let the batch through and merely reported the row-count
// mismatch after the fact; counting rows here is what rules that out.
func TestAppendItemsRejectsTwoDistinctItemsSharingOneIDAgainstRealPostgres(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-duplicate-id-batch"

	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})
	createdAt := time.Now().UTC()
	batch := []store.Item{
		{ID: "msg_dupe", ResponseID: resp.ID, OwnerID: owner, Origin: store.OriginInput, Seq: 0, Type: "message", Payload: json.RawMessage(`{"text":"FIRST-QUESTION"}`), CreatedAt: createdAt},
		{ID: "msg_dupe", ResponseID: resp.ID, OwnerID: owner, Origin: store.OriginInput, Seq: 1, Type: "message", Payload: json.RawMessage(`{"text":"SECOND-QUESTION"}`), CreatedAt: createdAt},
	}

	err := s.AppendItems(ctx, batch)
	if err == nil {
		t.Fatal("AppendItems(two distinct items sharing an id) = nil error, want a rejection")
	}
	if !errors.Is(err, store.ErrConflict) {
		t.Fatalf("AppendItems(duplicate id) err = %v, want errors.Is(err, store.ErrConflict)", err)
	}

	items, err := s.ListResponseItems(ctx, owner, resp.ID)
	if err != nil {
		t.Fatalf("ListResponseItems: %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("ListResponseItems after a rejected duplicate-id batch = %v, want empty: neither item may land, not merely the second one", items)
	}
}

func TestListInputItemsKeysetHandlesSharedSeqBoundaryInBothOrders(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-keyset-tie"

	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})
	// Two items deliberately share seq=1: nothing in the schema enforces
	// uniqueness of (response_id, origin, seq), and this is exactly the shape
	// that drops or repeats a row under a seq-only cursor.
	items := []store.Item{
		{ID: "item-tie-0", ResponseID: resp.ID, OwnerID: owner, Origin: store.OriginInput, Seq: 0, Type: "message", Payload: json.RawMessage(`{}`)},
		{ID: "item-tie-1-a", ResponseID: resp.ID, OwnerID: owner, Origin: store.OriginInput, Seq: 1, Type: "message", Payload: json.RawMessage(`{}`)},
		{ID: "item-tie-1-b", ResponseID: resp.ID, OwnerID: owner, Origin: store.OriginInput, Seq: 1, Type: "message", Payload: json.RawMessage(`{}`)},
		{ID: "item-tie-2", ResponseID: resp.ID, OwnerID: owner, Origin: store.OriginInput, Seq: 2, Type: "message", Payload: json.RawMessage(`{}`)},
	}
	mustAppendItems(t, ctx, s, items)

	pageAll := func(order store.SortOrder) []string {
		t.Helper()
		var (
			got      []string
			afterSeq *int32
			afterID  *string
		)
		for range items {
			page, err := s.ListInputItems(ctx, owner, store.InputItemPage{
				ResponseID: resp.ID, Limit: 1, Order: order, AfterSeq: afterSeq, AfterID: afterID,
			})
			if err != nil {
				t.Fatalf("ListInputItems(Limit=1): %v", err)
			}
			if len(page) == 0 {
				break
			}
			if len(page) != 1 {
				t.Fatalf("ListInputItems(Limit=1) returned %d rows", len(page))
			}
			got = append(got, page[0].ID)
			seq, id := page[0].Seq, page[0].ID
			afterSeq, afterID = &seq, &id
		}
		// One extra call proves the walk actually terminates instead of
		// looping on a boundary that never advances.
		final, err := s.ListInputItems(ctx, owner, store.InputItemPage{
			ResponseID: resp.ID, Limit: 1, Order: order, AfterSeq: afterSeq, AfterID: afterID,
		})
		if err != nil {
			t.Fatalf("ListInputItems(final): %v", err)
		}
		if len(final) != 0 {
			t.Fatalf("ListInputItems(final) = %v, want no more rows after walking every item once", final)
		}
		return got
	}

	gotDesc := pageAll(store.OrderDesc)
	wantDesc := []string{"item-tie-2", "item-tie-1-b", "item-tie-1-a", "item-tie-0"}
	if !equalStrings(gotDesc, wantDesc) {
		t.Fatalf("desc keyset walk = %v, want %v: a row was dropped or repeated across the shared-seq boundary", gotDesc, wantDesc)
	}

	gotAsc := pageAll(store.OrderAsc)
	wantAsc := []string{"item-tie-0", "item-tie-1-a", "item-tie-1-b", "item-tie-2"}
	if !equalStrings(gotAsc, wantAsc) {
		t.Fatalf("asc keyset walk = %v, want %v: a row was dropped or repeated across the shared-seq boundary", gotAsc, wantAsc)
	}
}

func TestAppendItemsRejectsMixedOrEmptyOwnerBeforeWriting(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-batch-guard"

	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})

	mixed := []store.Item{
		{ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, OwnerID: owner, Origin: store.OriginOutput, Seq: 0, Type: "message", Payload: json.RawMessage(`{}`)},
		{ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, OwnerID: "owner-batch-guard-other", Origin: store.OriginOutput, Seq: 1, Type: "message", Payload: json.RawMessage(`{}`)},
	}
	if err := s.AppendItems(ctx, mixed); err == nil {
		t.Fatal("AppendItems(mixed owners) = nil, want a rejection")
	}

	emptyOwnerItemID := ids.Mint(ids.PrefixMessage)
	empty := []store.Item{
		{ID: emptyOwnerItemID, ResponseID: resp.ID, OwnerID: "", Origin: store.OriginOutput, Seq: 0, Type: "message", Payload: json.RawMessage(`{}`)},
	}
	if err := s.AppendItems(ctx, empty); err == nil {
		t.Fatal("AppendItems(empty owner) = nil, want a rejection")
	}

	// A row written with an empty owner is invisible to a list scoped to the
	// real caller's owner by construction, so that alone would prove nothing:
	// query for it under the exact empty owner it would have been stored
	// under instead.
	if _, err := s.GetItem(ctx, "", emptyOwnerItemID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetItem(empty owner) = %v, want ErrNotFound: the empty-owner item must never have been written", err)
	}

	items, err := s.ListResponseItems(ctx, owner, resp.ID)
	if err != nil {
		t.Fatalf("ListResponseItems: %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("ListResponseItems after rejected batches = %d items, want 0: nothing may be written before the whole batch is validated", len(items))
	}
}

func TestConversationItemOrderingIsDeterministicWhenCreatedAtCollides(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-collide"

	conv := mustCreateConversation(t, ctx, s, owner)
	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner, ConversationID: strPtr(conv.ID)})

	// Four Go timestamps that differ only in their sub-microsecond remainder:
	// distinct values going in, but Postgres's timestamptz has microsecond
	// resolution, so storing them collapses every one onto the same instant.
	// That is the actual collision this test is named for, not four calls
	// handed the literal same value. The offsets stay well under half a
	// microsecond so they land on the same side regardless of whether
	// Postgres's timestamp parser truncates or rounds the remainder; a value
	// near the 500ns midpoint would round up onto the next microsecond
	// instead of colliding, which is what a first attempt at this test
	// learned the hard way. Ids are inserted out of lexicographic order so a
	// correct read can only come from the (created_at, id) tie-break the
	// query defines, never from physical insertion order.
	base := time.Now().UTC().Truncate(time.Microsecond)
	offsets := []time.Duration{0, 100 * time.Nanosecond, 200 * time.Nanosecond, 300 * time.Nanosecond}
	insertOrder := []string{"item-collide-c", "item-collide-a", "item-collide-d", "item-collide-b"}
	var batch []store.Item
	for i, id := range insertOrder {
		batch = append(batch, store.Item{
			ID: id, ResponseID: resp.ID, ConversationID: strPtr(conv.ID), OwnerID: owner,
			Origin: store.OriginOutput, Seq: int32(i), Type: "message",
			Payload: json.RawMessage(`{}`), CreatedAt: base.Add(offsets[i]),
		})
	}
	mustAppendItems(t, ctx, s, batch)

	wantAsc := []string{"item-collide-a", "item-collide-b", "item-collide-c", "item-collide-d"}
	wantDesc := []string{"item-collide-d", "item-collide-c", "item-collide-b", "item-collide-a"}

	asc, err := s.ListConversationItems(ctx, owner, store.ConversationItemPage{ConversationID: conv.ID, Limit: 10, Order: store.OrderAsc})
	if err != nil {
		t.Fatalf("ListConversationItems(asc): %v", err)
	}
	if got := itemIDs(asc); !equalStrings(got, wantAsc) {
		t.Fatalf("ListConversationItems(asc) order = %v, want %v: id must break the created_at tie deterministically", got, wantAsc)
	}

	desc, err := s.ListConversationItems(ctx, owner, store.ConversationItemPage{ConversationID: conv.ID, Limit: 10, Order: store.OrderDesc})
	if err != nil {
		t.Fatalf("ListConversationItems(desc): %v", err)
	}
	if got := itemIDs(desc); !equalStrings(got, wantDesc) {
		t.Fatalf("ListConversationItems(desc) order = %v, want %v: id must break the created_at tie deterministically", got, wantDesc)
	}

	// items_conversation_idx is keyed exactly (conversation_id, created_at,
	// id), so a plain index scan hands back rows already in the right order
	// even if the query's own ORDER BY dropped the id tie-break entirely:
	// the two would be indistinguishable from the outside. Forcing every
	// non-sequential scan path off for one transaction removes that
	// coincidence, so only the ORDER BY clause itself can be responsible for
	// what comes back.
	gotAscForced := queryConversationItemsForcingSeqScan(t, ctx, db.Pool, conv.ID, owner, store.OrderAsc)
	if !equalStrings(gotAscForced, wantAsc) {
		t.Fatalf("forced-seq-scan ListConversationItems(asc) order = %v, want %v", gotAscForced, wantAsc)
	}
	gotDescForced := queryConversationItemsForcingSeqScan(t, ctx, db.Pool, conv.ID, owner, store.OrderDesc)
	if !equalStrings(gotDescForced, wantDesc) {
		t.Fatalf("forced-seq-scan ListConversationItems(desc) order = %v, want %v", gotDescForced, wantDesc)
	}
}

// queryConversationItemsForcingSeqScan runs the real production
// ListConversationItemsAsc/Desc query (via sqlcgen, not a hand-copied
// string) on a single connection with every non-sequential scan method
// disabled for one transaction, so Postgres cannot satisfy the requested
// order by coincidentally walking items_conversation_idx in its natural key
// order. Whatever order comes back is what the query's own ORDER BY
// produced, nothing else. SET LOCAL is scoped to the transaction and never
// escapes it, and the transaction is always rolled back, so no session- or
// database-level state survives this call.
func queryConversationItemsForcingSeqScan(t *testing.T, ctx context.Context, pool *pgxpool.Pool, conversationID, ownerID string, order store.SortOrder) []string {
	t.Helper()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	for _, guc := range []string{"enable_indexscan", "enable_indexonlyscan", "enable_bitmapscan"} {
		if _, err := tx.Exec(ctx, "set local "+guc+" = off"); err != nil {
			t.Fatalf("set local %s: %v", guc, err)
		}
	}

	q := sqlcgen.New(tx)
	var rows []sqlcgen.Item
	if order == store.OrderAsc {
		rows, err = q.ListConversationItemsAsc(ctx, sqlcgen.ListConversationItemsAscParams{
			ConversationID: &conversationID, OwnerID: ownerID, RowLimit: 10,
		})
	} else {
		rows, err = q.ListConversationItemsDesc(ctx, sqlcgen.ListConversationItemsDescParams{
			ConversationID: &conversationID, OwnerID: ownerID, RowLimit: 10,
		})
	}
	if err != nil {
		t.Fatalf("forced-seq-scan ListConversationItems: %v", err)
	}
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.ID
	}
	return out
}

// TestTenancyErrNotFoundIsIndistinguishableFromMissing drives every read and
// write in the store surface that takes an owner id, for both a foreign
// tenant and an id that was never written. None of the rejected calls below
// may mutate their target, which is what lets the whole sequence run against
// one set of fixtures instead of a fresh one per assertion.
//
// The four list methods (ListResponseItems, ListItemsForResponses,
// ListInputItems, ListConversationItems) are owner-scoped too but never
// return ErrNotFound: a foreign tenant asking about a real response or
// conversation gets an empty result instead, which is the more dangerous
// failure mode, since a broken filter does not error, it leaks rows. The
// "lists" subtest below proves both directions by row content: the owner's
// own call must contain the fixture items by id, and the foreign call must
// contain none of them.
func TestTenancyErrNotFoundIsIndistinguishableFromMissing(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store

	const ownerA, ownerB = "owner-tenancy-a", "owner-tenancy-b"

	conv := mustCreateConversation(t, ctx, s, ownerA)
	foreignConv := mustCreateConversation(t, ctx, s, ownerB)
	// in_progress, not a terminal status, so a tenancy failure in
	// CancelResponse cannot be mistaken for "already terminal": if the owner
	// filter were ever dropped, the foreign-owner call below would succeed.
	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: ownerA, ConversationID: strPtr(conv.ID), Status: store.StatusInProgress})

	const callID = "call-tenancy-1"
	itemID := ids.Mint(ids.PrefixFunctionCall)
	inputItemID := ids.Mint(ids.PrefixMessage)
	mustAppendItems(t, ctx, s, []store.Item{
		{
			ID: inputItemID, ResponseID: resp.ID, ConversationID: strPtr(conv.ID),
			OwnerID: ownerA, Origin: store.OriginInput, Seq: 0, Type: "message",
			Payload: json.RawMessage(`{}`),
		},
		{
			ID: itemID, ResponseID: resp.ID, ConversationID: strPtr(conv.ID),
			OwnerID: ownerA, Origin: store.OriginOutput, Seq: 0, Type: "function_call",
			CallID: strPtr(callID), Payload: json.RawMessage(`{}`),
		},
	})

	missingResponseID := ids.Mint(ids.PrefixResponse)
	missingConversationID := ids.Mint(ids.PrefixConversation)
	missingItemID := ids.Mint(ids.PrefixMessage)
	const missingCallID = "call-tenancy-missing"

	t.Run("responses", func(t *testing.T) {
		_, err := s.GetResponse(ctx, ownerB, resp.ID)
		wantNotFound(t, "GetResponse(foreign)", err)
		_, err = s.GetResponse(ctx, ownerA, missingResponseID)
		wantNotFound(t, "GetResponse(missing)", err)

		err = s.SetResponseStatus(ctx, ownerB, resp.ID, store.StatusUpdate{Status: store.StatusFailed})
		wantNotFound(t, "SetResponseStatus(foreign)", err)
		err = s.SetResponseStatus(ctx, ownerA, missingResponseID, store.StatusUpdate{Status: store.StatusFailed})
		wantNotFound(t, "SetResponseStatus(missing)", err)

		err = s.SetResponseUsage(ctx, ownerB, resp.ID, json.RawMessage(`{"x":1}`))
		wantNotFound(t, "SetResponseUsage(foreign)", err)
		err = s.SetResponseUsage(ctx, ownerA, missingResponseID, json.RawMessage(`{"x":1}`))
		wantNotFound(t, "SetResponseUsage(missing)", err)

		err = s.DeleteResponse(ctx, ownerB, resp.ID)
		wantNotFound(t, "DeleteResponse(foreign)", err)
		err = s.DeleteResponse(ctx, ownerA, missingResponseID)
		wantNotFound(t, "DeleteResponse(missing)", err)

		_, err = s.WalkResponseChain(ctx, ownerB, resp.ID, 5)
		wantNotFound(t, "WalkResponseChain(foreign)", err)
		_, err = s.WalkResponseChain(ctx, ownerA, missingResponseID, 5)
		wantNotFound(t, "WalkResponseChain(missing)", err)

		err = s.CancelResponse(ctx, ownerB, resp.ID)
		wantNotFound(t, "CancelResponse(foreign)", err)
		err = s.CancelResponse(ctx, ownerA, missingResponseID)
		wantNotFound(t, "CancelResponse(missing)", err)

		// Proves the two foreign/missing CancelResponse calls above failed
		// because of tenancy, not because the response was already terminal.
		if err := s.CancelResponse(ctx, ownerA, resp.ID); err != nil {
			t.Fatalf("CancelResponse(own owner) = %v, want success now that tenancy is the only thing that was blocking it", err)
		}

		// The existence-oracle defence documented in queries/responses.sql:
		// a conversation_id belonging to another tenant must be rejected
		// exactly like one that does not exist at all, so the write never
		// confirms or denies whether a foreign identifier exists.
		_, err = s.CreateResponse(ctx, store.NewResponse{
			ID: ids.Mint(ids.PrefixResponse), OwnerID: ownerA, Model: "test-model", Status: store.StatusCompleted,
			ConversationID: strPtr(foreignConv.ID),
		})
		wantNotFound(t, "CreateResponse(foreign conversation)", err)
		_, err = s.CreateResponse(ctx, store.NewResponse{
			ID: ids.Mint(ids.PrefixResponse), OwnerID: ownerA, Model: "test-model", Status: store.StatusCompleted,
			ConversationID: strPtr(missingConversationID),
		})
		wantNotFound(t, "CreateResponse(missing conversation)", err)
	})

	t.Run("conversations", func(t *testing.T) {
		_, err := s.GetConversation(ctx, ownerB, conv.ID)
		wantNotFound(t, "GetConversation(foreign)", err)
		_, err = s.GetConversation(ctx, ownerA, missingConversationID)
		wantNotFound(t, "GetConversation(missing)", err)

		_, err = s.SetConversationMetadata(ctx, ownerB, conv.ID, json.RawMessage(`{"x":1}`))
		wantNotFound(t, "SetConversationMetadata(foreign)", err)
		_, err = s.SetConversationMetadata(ctx, ownerA, missingConversationID, json.RawMessage(`{"x":1}`))
		wantNotFound(t, "SetConversationMetadata(missing)", err)

		err = s.DeleteConversation(ctx, ownerB, conv.ID)
		wantNotFound(t, "DeleteConversation(foreign)", err)
		err = s.DeleteConversation(ctx, ownerA, missingConversationID)
		wantNotFound(t, "DeleteConversation(missing)", err)
	})

	t.Run("items", func(t *testing.T) {
		_, err := s.GetItem(ctx, ownerB, itemID)
		wantNotFound(t, "GetItem(foreign)", err)
		_, err = s.GetItem(ctx, ownerA, missingItemID)
		wantNotFound(t, "GetItem(missing)", err)

		_, err = s.GetItemByCallID(ctx, ownerB, callID)
		wantNotFound(t, "GetItemByCallID(foreign)", err)
		_, err = s.GetItemByCallID(ctx, ownerA, missingCallID)
		wantNotFound(t, "GetItemByCallID(missing)", err)

		err = s.DeleteItem(ctx, ownerB, itemID)
		wantNotFound(t, "DeleteItem(foreign)", err)
		err = s.DeleteItem(ctx, ownerA, missingItemID)
		wantNotFound(t, "DeleteItem(missing)", err)

		err = s.DeleteConversationItem(ctx, ownerB, conv.ID, itemID)
		wantNotFound(t, "DeleteConversationItem(foreign)", err)
		err = s.DeleteConversationItem(ctx, ownerA, conv.ID, missingItemID)
		wantNotFound(t, "DeleteConversationItem(missing)", err)
	})

	t.Run("lists", func(t *testing.T) {
		// Positive control first: each list must actually return the
		// fixture under its rightful owner, so the foreign-owner emptiness
		// checked right after is proof of tenancy filtering, not proof that
		// the method never returns anything at all.
		ownRespItems, err := s.ListResponseItems(ctx, ownerA, resp.ID)
		if err != nil {
			t.Fatalf("ListResponseItems(own): %v", err)
		}
		gotOwnResp := itemIDs(ownRespItems)
		if len(gotOwnResp) != 2 || !containsID(gotOwnResp, itemID) || !containsID(gotOwnResp, inputItemID) {
			t.Fatalf("ListResponseItems(own) = %v, want exactly [%s, %s]", gotOwnResp, itemID, inputItemID)
		}
		foreignRespItems, err := s.ListResponseItems(ctx, ownerB, resp.ID)
		if err != nil {
			t.Fatalf("ListResponseItems(foreign): %v", err)
		}
		if len(foreignRespItems) != 0 {
			t.Fatalf("ListResponseItems(foreign) = %v, want empty: a foreign tenant must not see another tenant's items", itemIDs(foreignRespItems))
		}

		ownChain, err := s.ListItemsForResponses(ctx, ownerA, []string{resp.ID})
		if err != nil {
			t.Fatalf("ListItemsForResponses(own): %v", err)
		}
		gotOwnChain := itemIDs(ownChain)
		if len(gotOwnChain) != 2 || !containsID(gotOwnChain, itemID) || !containsID(gotOwnChain, inputItemID) {
			t.Fatalf("ListItemsForResponses(own) = %v, want exactly [%s, %s]", gotOwnChain, itemID, inputItemID)
		}
		foreignChain, err := s.ListItemsForResponses(ctx, ownerB, []string{resp.ID})
		if err != nil {
			t.Fatalf("ListItemsForResponses(foreign): %v", err)
		}
		if len(foreignChain) != 0 {
			t.Fatalf("ListItemsForResponses(foreign) = %v, want empty", itemIDs(foreignChain))
		}

		ownInput, err := s.ListInputItems(ctx, ownerA, store.InputItemPage{ResponseID: resp.ID, Limit: 10, Order: store.OrderDesc})
		if err != nil {
			t.Fatalf("ListInputItems(own,desc): %v", err)
		}
		gotOwnInput := itemIDs(ownInput)
		if len(gotOwnInput) != 1 || gotOwnInput[0] != inputItemID {
			t.Fatalf("ListInputItems(own,desc) = %v, want exactly [%s]", gotOwnInput, inputItemID)
		}
		foreignInput, err := s.ListInputItems(ctx, ownerB, store.InputItemPage{ResponseID: resp.ID, Limit: 10, Order: store.OrderDesc})
		if err != nil {
			t.Fatalf("ListInputItems(foreign,desc): %v", err)
		}
		if len(foreignInput) != 0 {
			t.Fatalf("ListInputItems(foreign,desc) = %v, want empty", itemIDs(foreignInput))
		}

		// The ascending twin is a genuinely separate generated statement
		// (ListResponseInputItemsAsc, not a sort applied after Desc's own
		// query runs), reachable through the public API via ?order=asc, so
		// its own owner filter needs the identical own/foreign proof the
		// Desc case just got - a store whose Asc statement quietly leaked a
		// foreign owner's row would still pass every check above.
		ownInputAsc, err := s.ListInputItems(ctx, ownerA, store.InputItemPage{ResponseID: resp.ID, Limit: 10, Order: store.OrderAsc})
		if err != nil {
			t.Fatalf("ListInputItems(own,asc): %v", err)
		}
		gotOwnInputAsc := itemIDs(ownInputAsc)
		if len(gotOwnInputAsc) != 1 || gotOwnInputAsc[0] != inputItemID {
			t.Fatalf("ListInputItems(own,asc) = %v, want exactly [%s]", gotOwnInputAsc, inputItemID)
		}
		foreignInputAsc, err := s.ListInputItems(ctx, ownerB, store.InputItemPage{ResponseID: resp.ID, Limit: 10, Order: store.OrderAsc})
		if err != nil {
			t.Fatalf("ListInputItems(foreign,asc): %v", err)
		}
		if len(foreignInputAsc) != 0 {
			t.Fatalf("ListInputItems(foreign,asc) = %v, want empty: a foreign tenant must not see another tenant's row through ?order=asc either", itemIDs(foreignInputAsc))
		}

		ownConvItems, err := s.ListConversationItems(ctx, ownerA, store.ConversationItemPage{ConversationID: conv.ID, Limit: 10, Order: store.OrderDesc})
		if err != nil {
			t.Fatalf("ListConversationItems(own,desc): %v", err)
		}
		gotOwnConv := itemIDs(ownConvItems)
		if len(gotOwnConv) != 2 || !containsID(gotOwnConv, itemID) || !containsID(gotOwnConv, inputItemID) {
			t.Fatalf("ListConversationItems(own,desc) = %v, want exactly [%s, %s]", gotOwnConv, itemID, inputItemID)
		}
		foreignConvItems, err := s.ListConversationItems(ctx, ownerB, store.ConversationItemPage{ConversationID: conv.ID, Limit: 10, Order: store.OrderDesc})
		if err != nil {
			t.Fatalf("ListConversationItems(foreign,desc): %v", err)
		}
		if len(foreignConvItems) != 0 {
			t.Fatalf("ListConversationItems(foreign,desc) = %v, want empty", itemIDs(foreignConvItems))
		}

		// Same asc/desc split as ListInputItems above: ListConversationItemsAsc
		// is its own generated statement with its own owner filter.
		ownConvItemsAsc, err := s.ListConversationItems(ctx, ownerA, store.ConversationItemPage{ConversationID: conv.ID, Limit: 10, Order: store.OrderAsc})
		if err != nil {
			t.Fatalf("ListConversationItems(own,asc): %v", err)
		}
		gotOwnConvAsc := itemIDs(ownConvItemsAsc)
		if len(gotOwnConvAsc) != 2 || !containsID(gotOwnConvAsc, itemID) || !containsID(gotOwnConvAsc, inputItemID) {
			t.Fatalf("ListConversationItems(own,asc) = %v, want exactly [%s, %s]", gotOwnConvAsc, itemID, inputItemID)
		}
		foreignConvItemsAsc, err := s.ListConversationItems(ctx, ownerB, store.ConversationItemPage{ConversationID: conv.ID, Limit: 10, Order: store.OrderAsc})
		if err != nil {
			t.Fatalf("ListConversationItems(foreign,asc): %v", err)
		}
		if len(foreignConvItemsAsc) != 0 {
			t.Fatalf("ListConversationItems(foreign,asc) = %v, want empty: a foreign tenant must not see another tenant's row through ?order=asc either", itemIDs(foreignConvItemsAsc))
		}
	})

	t.Run("counts", func(t *testing.T) {
		// CountItemsForResponses shares ListItemsForResponses' owner filter
		// but is its own generated statement (an aggregate, not a row
		// fetch), so its own filter needs its own proof rather than
		// inheriting ListItemsForResponses' coverage above.
		ownCount, err := s.CountItemsForResponses(ctx, ownerA, []string{resp.ID})
		if err != nil {
			t.Fatalf("CountItemsForResponses(own): %v", err)
		}
		if ownCount != 2 {
			t.Fatalf("CountItemsForResponses(own) = %d, want 2", ownCount)
		}
		foreignCount, err := s.CountItemsForResponses(ctx, ownerB, []string{resp.ID})
		if err != nil {
			t.Fatalf("CountItemsForResponses(foreign): %v", err)
		}
		if foreignCount != 0 {
			t.Fatalf("CountItemsForResponses(foreign) = %d, want 0: a foreign owner must not be able to count another tenant's items", foreignCount)
		}
	})

	// Run last, after every read-only subtest above has finished relying on
	// resp's two fixture items still existing: DeleteItemsForResponse is
	// only ever reached in production through DeleteResponse's own
	// transaction, which already gates entry on an owner-matched response
	// row, so calling it that way can never exercise a mutation of its OWN
	// owner_id filter - the outer guard would refuse the call first. Going
	// through sqlcgen directly against db.Pool, bypassing DeleteResponse
	// entirely, is what actually reaches the filter under test.
	t.Run("delete_items_for_response", func(t *testing.T) {
		rawQ := sqlcgen.New(db.Pool)

		foreignDeleted, err := rawQ.DeleteItemsForResponse(ctx, sqlcgen.DeleteItemsForResponseParams{
			ResponseID: resp.ID, OwnerID: ownerB,
		})
		if err != nil {
			t.Fatalf("DeleteItemsForResponse(foreign): %v", err)
		}
		if foreignDeleted != 0 {
			t.Fatalf("DeleteItemsForResponse(foreign) reported %d rows deleted, want 0", foreignDeleted)
		}
		survivors, err := s.ListResponseItems(ctx, ownerA, resp.ID)
		if err != nil {
			t.Fatalf("ListResponseItems after foreign delete attempt: %v", err)
		}
		if len(survivors) != 2 {
			t.Fatalf("ListResponseItems after foreign delete attempt = %v, want both fixture items still present: a foreign owner's DeleteItemsForResponse call must have no effect", itemIDs(survivors))
		}

		ownDeleted, err := rawQ.DeleteItemsForResponse(ctx, sqlcgen.DeleteItemsForResponseParams{
			ResponseID: resp.ID, OwnerID: ownerA,
		})
		if err != nil {
			t.Fatalf("DeleteItemsForResponse(own): %v", err)
		}
		if ownDeleted != 2 {
			t.Fatalf("DeleteItemsForResponse(own) reported %d rows deleted, want 2: the rightful owner's call must actually remove both fixture items", ownDeleted)
		}
		remaining, err := s.ListResponseItems(ctx, ownerA, resp.ID)
		if err != nil {
			t.Fatalf("ListResponseItems after own delete: %v", err)
		}
		if len(remaining) != 0 {
			t.Fatalf("ListResponseItems after own delete = %v, want empty", itemIDs(remaining))
		}
	})
}

// TestGetItemByCallIDResolvesTheCallNotTheOutput is the direct reproduction
// of a real tool round trip: it writes a function_call row and, later, its
// own function_call_output row under the SAME call_id - call_id is written
// for both, and items_call_id_idx is not unique - so a plain "order by
// created_at desc limit 1" tie-break would resolve to whichever row is
// newest, which in every real round trip is the output the caller already
// has. The query's own doc comment says it resolves a function_call_output
// back to its call, and it must return the call regardless of which of the
// two rows was written more recently.
func TestGetItemByCallIDResolvesTheCallNotTheOutput(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-call-id-resolution"

	respCall := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})
	respOutput := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})
	const callID = "call_probe_1"

	callItemID := ids.Mint(ids.PrefixFunctionCall)
	mustAppendItems(t, ctx, s, []store.Item{{
		ID: callItemID, ResponseID: respCall.ID, OwnerID: owner,
		Origin: store.OriginOutput, Seq: 0, Type: "function_call", CallID: strPtr(callID),
		Payload:   json.RawMessage(`{"type":"function_call","call_id":"call_probe_1","name":"lookup","arguments":"{}"}`),
		CreatedAt: time.Now().UTC(),
	}})

	outputItemID := ids.Mint(ids.PrefixFunctionCallOutput)
	mustAppendItems(t, ctx, s, []store.Item{{
		ID: outputItemID, ResponseID: respOutput.ID, OwnerID: owner,
		Origin: store.OriginInput, Seq: 0, Type: "function_call_output", CallID: strPtr(callID),
		Payload: json.RawMessage(`{"type":"function_call_output","call_id":"call_probe_1","output":"42"}`),
		// Strictly after the call's own CreatedAt, matching a real round
		// trip: the output is always written on a later turn than the call
		// that produced it.
		CreatedAt: time.Now().UTC().Add(time.Second),
	}})

	got, err := s.GetItemByCallID(ctx, owner, callID)
	if err != nil {
		t.Fatalf("GetItemByCallID: %v", err)
	}
	if got.ID != callItemID {
		t.Fatalf("GetItemByCallID(%q) = %+v, want the function_call row %q, not the newer function_call_output %q", callID, got, callItemID, outputItemID)
	}
	if got.Type != "function_call" {
		t.Fatalf("GetItemByCallID(%q).Type = %q, want %q", callID, got.Type, "function_call")
	}
}

// TestWalkResponseChainTerminatesOnCycleAndTruncatesAtMaxDepth exercises
// cycle termination and the depth bound twice: once through the public
// WalkResponseChain, and once directly against the generated query (via
// sqlcgen, reusing the exact production SQL text rather than a hand-copied
// string) so the Go-side cap and dedup in chainEntriesFromRows cannot mask a
// broken guard or a loosened bound in the SQL itself.
func TestWalkResponseChainTerminatesOnCycleAndTruncatesAtMaxDepth(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-cycle"

	idA := ids.Mint(ids.PrefixResponse)
	idB := ids.Mint(ids.PrefixResponse)

	// previous_response_id carries no foreign key (migrations/00001_core_schema.sql),
	// so A can point at B before B exists; creating B pointing back at A then
	// closes a genuine two-node cycle entirely through the public store
	// surface, with no SQL of this test's own creating it.
	mustCreateResponse(t, ctx, s, store.NewResponse{ID: idA, OwnerID: owner, PreviousResponseID: strPtr(idB)})
	mustCreateResponse(t, ctx, s, store.NewResponse{ID: idB, OwnerID: owner, PreviousResponseID: strPtr(idA)})

	chain, err := s.WalkResponseChain(ctx, owner, idA, 50)
	if err != nil {
		t.Fatalf("WalkResponseChain(cycle): %v", err)
	}
	if len(chain) != 2 {
		t.Fatalf("WalkResponseChain(cycle, maxDepth=50) returned %d entries, want 2: a cycle must terminate rather than alternate until the bound", len(chain))
	}
	if chain[0].ID != idA || chain[1].ID != idB {
		t.Fatalf("WalkResponseChain(cycle) = [%s, %s], want head-first [%s, %s]", chain[0].ID, chain[1].ID, idA, idB)
	}

	oneHop, err := s.WalkResponseChain(ctx, owner, idA, 1)
	if err != nil {
		t.Fatalf("WalkResponseChain(cycle, maxDepth=1): %v", err)
	}
	if len(oneHop) != 1 || oneHop[0].ID != idA {
		t.Fatalf("WalkResponseChain(cycle, maxDepth=1) = %v, want just [%s]", oneHop, idA)
	}

	rawQ := sqlcgen.New(db.Pool)

	rawCycle, err := rawQ.WalkResponseChain(ctx, sqlcgen.WalkResponseChainParams{ResponseID: idA, OwnerID: owner, MaxDepth: 50})
	if err != nil {
		t.Fatalf("raw SQL layer WalkResponseChain(cycle): %v", err)
	}
	if len(rawCycle) != 2 {
		t.Fatalf("raw SQL layer WalkResponseChain(cycle, maxDepth=50) returned %d rows, want 2: the CTE's own visited guard must stop the cycle before the depth bound does, independent of the Go-side cap and dedup", len(rawCycle))
	}
	if rawCycle[0].ID != idA || rawCycle[1].ID != idB {
		t.Fatalf("raw SQL layer WalkResponseChain(cycle) = [%s, %s], want head-first [%s, %s]", rawCycle[0].ID, rawCycle[1].ID, idA, idB)
	}

	// A straight, non-cyclic chain longer than the depth bound isolates the
	// bound itself: nothing here can terminate the walk early except
	// child.depth < max_depth, so an off-by-N loosening of that comparison
	// shows up directly in the row count.
	const chainLen = 8
	chainIDs := make([]string, 0, chainLen)
	var prevID *string
	for i := 0; i < chainLen; i++ {
		r := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner, PreviousResponseID: prevID})
		chainIDs = append(chainIDs, r.ID)
		id := r.ID
		prevID = &id
	}
	longHead := chainIDs[chainLen-1]

	const boundedDepth = 4
	boundedRaw, err := rawQ.WalkResponseChain(ctx, sqlcgen.WalkResponseChainParams{ResponseID: longHead, OwnerID: owner, MaxDepth: boundedDepth})
	if err != nil {
		t.Fatalf("raw SQL layer WalkResponseChain(long chain, maxDepth=%d): %v", boundedDepth, err)
	}
	if len(boundedRaw) != boundedDepth {
		t.Fatalf("raw SQL layer WalkResponseChain(long chain, maxDepth=%d) returned %d rows, want exactly %d: the CTE's own depth bound must be exact, not loose", boundedDepth, len(boundedRaw), boundedDepth)
	}
	wantBoundedIDs := []string{chainIDs[7], chainIDs[6], chainIDs[5], chainIDs[4]}
	for i, id := range wantBoundedIDs {
		if boundedRaw[i].ID != id || int(boundedRaw[i].Depth) != i+1 {
			t.Fatalf("raw SQL layer WalkResponseChain(long chain)[%d] = {ID:%s Depth:%d}, want {ID:%s Depth:%d}", i, boundedRaw[i].ID, boundedRaw[i].Depth, id, i+1)
		}
	}
}

// TestDeleteResponseCascadesToItemsAndPrefixBlobs is the direct, store-level
// proof behind DeleteResponse's own doc comment: a response's own item rows
// and prefix blob must both be gone once the response itself is, not merely
// the responses row. ListResponseItems and GetPrefixBlob are queried
// straight against Postgres, independent of any higher layer, so this is
// evidence about what the database actually holds, not about what a caller
// built on top of it reports.
func TestDeleteResponseCascadesToItemsAndPrefixBlobs(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-delete-cascade"

	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})
	mustAppendItems(t, ctx, s, []store.Item{{
		ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, OwnerID: owner,
		Origin: store.OriginInput, Seq: 0, Type: "message", Payload: json.RawMessage(`{"type":"message","role":"user","content":[]}`),
	}})
	if err := s.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: resp.ID, Kind: store.BlobSnapshot,
		Body: []byte("snapshot"), RawLen: 8, PromptHash: []byte("hash-" + resp.ID),
	}); err != nil {
		t.Fatalf("PutPrefixBlob: %v", err)
	}

	if err := s.DeleteResponse(ctx, owner, resp.ID); err != nil {
		t.Fatalf("DeleteResponse: %v", err)
	}

	if _, err := s.GetResponse(ctx, owner, resp.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetResponse(after delete) = %v, want ErrNotFound", err)
	}
	items, err := s.ListResponseItems(ctx, owner, resp.ID)
	if err != nil {
		t.Fatalf("ListResponseItems(after delete): %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("ListResponseItems(after delete) = %v, want empty: DeleteResponse must remove its own item rows, not merely the responses row", items)
	}
	if _, err := s.GetPrefixBlob(ctx, resp.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetPrefixBlob(after delete) = %v, want ErrNotFound: DeleteResponse must remove its own prefix blob too", err)
	}
}

// TestDeleteResponseForeignOwnerLeavesItemsAndPrefixBlobsUntouched is the
// negative control: a delete that does not even match the response row (the
// existing tenancy contract, ErrNotFound) must have zero effect on every
// table, not items and blobs gone while the untouched response row survives
// - the cascade must be transactional, not three independent statements
// that happen to usually agree.
func TestDeleteResponseForeignOwnerLeavesItemsAndPrefixBlobsUntouched(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const ownerA, ownerB = "owner-delete-cascade-a", "owner-delete-cascade-b"

	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: ownerA})
	mustAppendItems(t, ctx, s, []store.Item{{
		ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, OwnerID: ownerA,
		Origin: store.OriginInput, Seq: 0, Type: "message", Payload: json.RawMessage(`{"type":"message","role":"user","content":[]}`),
	}})
	if err := s.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: resp.ID, Kind: store.BlobSnapshot,
		Body: []byte("snapshot"), RawLen: 8, PromptHash: []byte("hash-" + resp.ID),
	}); err != nil {
		t.Fatalf("PutPrefixBlob: %v", err)
	}

	if err := s.DeleteResponse(ctx, ownerB, resp.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("DeleteResponse(foreign owner) = %v, want ErrNotFound", err)
	}

	if _, err := s.GetResponse(ctx, ownerA, resp.ID); err != nil {
		t.Fatalf("GetResponse(own owner, after a foreign delete attempt) = %v, want success", err)
	}
	items, err := s.ListResponseItems(ctx, ownerA, resp.ID)
	if err != nil {
		t.Fatalf("ListResponseItems: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("ListResponseItems(after a foreign delete attempt) = %v, want the one untouched item row", items)
	}
	if _, err := s.GetPrefixBlob(ctx, resp.ID); err != nil {
		t.Fatalf("GetPrefixBlob(after a foreign delete attempt) = %v, want success", err)
	}
}

// TestDeleteConversationCascadesToResponsesItemsAndPrefixBlobs sets up a
// conversation, one response inside it, one item row and one prefix blob,
// deletes the conversation straight against real Postgres, and requires
// every one of those rows gone: the schema's own ON DELETE CASCADE only
// ever reaches responses.conversation_id, so items and prefix blobs -
// reachable by response_id alone, with no foreign key of their own back to
// either the response or the conversation - would otherwise survive,
// reachable forever by nothing that could ever reach them again.
func TestDeleteConversationCascadesToResponsesItemsAndPrefixBlobs(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-delete-conversation-cascade"

	conv := mustCreateConversation(t, ctx, s, owner)
	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner, ConversationID: strPtr(conv.ID)})
	mustAppendItems(t, ctx, s, []store.Item{{
		ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, ConversationID: strPtr(conv.ID), OwnerID: owner,
		Origin: store.OriginInput, Seq: 0, Type: "message", Payload: json.RawMessage(`{"type":"message","role":"user","content":[]}`),
	}})
	if err := s.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: resp.ID, Kind: store.BlobSnapshot,
		Body: []byte("snapshot"), RawLen: 8, PromptHash: []byte("hash-" + resp.ID),
	}); err != nil {
		t.Fatalf("PutPrefixBlob: %v", err)
	}

	if err := s.DeleteConversation(ctx, owner, conv.ID); err != nil {
		t.Fatalf("DeleteConversation: %v", err)
	}

	if _, err := s.GetConversation(ctx, owner, conv.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetConversation(after delete) = %v, want ErrNotFound", err)
	}
	if _, err := s.GetResponse(ctx, owner, resp.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetResponse(after delete) = %v, want ErrNotFound: the schema's own cascade should already have removed it", err)
	}
	items, err := s.ListResponseItems(ctx, owner, resp.ID)
	if err != nil {
		t.Fatalf("ListResponseItems(after delete): %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("ListResponseItems(after delete) = %v, want empty: DeleteConversation must remove its responses' own item rows, not merely the conversation and response rows", items)
	}
	if _, err := s.GetPrefixBlob(ctx, resp.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetPrefixBlob(after delete) = %v, want ErrNotFound: DeleteConversation must remove its responses' own prefix blobs too", err)
	}
}

// TestDeleteConversationForeignOwnerLeavesResponsesItemsAndPrefixBlobsUntouched
// is the negative control: a delete that does not even match the
// conversation row (the existing tenancy contract, ErrNotFound) must leave
// every table it would otherwise touch completely alone - proof that
// deleteConversationCascade's own transaction genuinely gates the whole
// cascade on the owner-scoped delete actually matching a row, not merely on
// the two cascade statements happening to run after a read that looked
// like a check.
func TestDeleteConversationForeignOwnerLeavesResponsesItemsAndPrefixBlobsUntouched(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const ownerA, ownerB = "owner-delete-conv-cascade-a", "owner-delete-conv-cascade-b"

	conv := mustCreateConversation(t, ctx, s, ownerA)
	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: ownerA, ConversationID: strPtr(conv.ID)})
	mustAppendItems(t, ctx, s, []store.Item{{
		ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, ConversationID: strPtr(conv.ID), OwnerID: ownerA,
		Origin: store.OriginInput, Seq: 0, Type: "message", Payload: json.RawMessage(`{"type":"message","role":"user","content":[]}`),
	}})
	if err := s.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: resp.ID, Kind: store.BlobSnapshot,
		Body: []byte("snapshot"), RawLen: 8, PromptHash: []byte("hash-" + resp.ID),
	}); err != nil {
		t.Fatalf("PutPrefixBlob: %v", err)
	}

	if err := s.DeleteConversation(ctx, ownerB, conv.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("DeleteConversation(foreign owner) = %v, want ErrNotFound", err)
	}

	if _, err := s.GetConversation(ctx, ownerA, conv.ID); err != nil {
		t.Fatalf("GetConversation(own owner, after a foreign delete attempt) = %v, want success", err)
	}
	if _, err := s.GetResponse(ctx, ownerA, resp.ID); err != nil {
		t.Fatalf("GetResponse(own owner, after a foreign delete attempt) = %v, want success", err)
	}
	items, err := s.ListResponseItems(ctx, ownerA, resp.ID)
	if err != nil {
		t.Fatalf("ListResponseItems: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("ListResponseItems(after a foreign delete attempt) = %v, want the one untouched item row", items)
	}
	if _, err := s.GetPrefixBlob(ctx, resp.ID); err != nil {
		t.Fatalf("GetPrefixBlob(after a foreign delete attempt) = %v, want success", err)
	}
}
