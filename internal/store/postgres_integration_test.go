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

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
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
	compressed := store.CompressBlob(nil, original)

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

// --- carried forward from earlier tasks (see progress.md) ---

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

	empty := []store.Item{
		{ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, OwnerID: "", Origin: store.OriginOutput, Seq: 0, Type: "message", Payload: json.RawMessage(`{}`)},
	}
	if err := s.AppendItems(ctx, empty); err == nil {
		t.Fatal("AppendItems(empty owner) = nil, want a rejection")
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

	// One shared timestamp stands in for a batch stamped from a single clock
	// reading; Postgres itself would truncate several such calls made in a
	// tight loop down to the same microsecond in practice. Ids are inserted
	// out of lexicographic order so a correct read can only come from the
	// (created_at, id) tie-break the query defines, never from physical
	// insertion order.
	collided := time.Now().UTC()
	insertOrder := []string{"item-collide-c", "item-collide-a", "item-collide-d", "item-collide-b"}
	var batch []store.Item
	for i, id := range insertOrder {
		batch = append(batch, store.Item{
			ID: id, ResponseID: resp.ID, ConversationID: strPtr(conv.ID), OwnerID: owner,
			Origin: store.OriginOutput, Seq: int32(i), Type: "message",
			Payload: json.RawMessage(`{}`), CreatedAt: collided,
		})
	}
	mustAppendItems(t, ctx, s, batch)

	asc, err := s.ListConversationItems(ctx, owner, store.ConversationItemPage{ConversationID: conv.ID, Limit: 10, Order: store.OrderAsc})
	if err != nil {
		t.Fatalf("ListConversationItems(asc): %v", err)
	}
	wantAsc := []string{"item-collide-a", "item-collide-b", "item-collide-c", "item-collide-d"}
	if got := itemIDs(asc); !equalStrings(got, wantAsc) {
		t.Fatalf("ListConversationItems(asc) order = %v, want %v: id must break the created_at tie deterministically", got, wantAsc)
	}

	desc, err := s.ListConversationItems(ctx, owner, store.ConversationItemPage{ConversationID: conv.ID, Limit: 10, Order: store.OrderDesc})
	if err != nil {
		t.Fatalf("ListConversationItems(desc): %v", err)
	}
	wantDesc := []string{"item-collide-d", "item-collide-c", "item-collide-b", "item-collide-a"}
	if got := itemIDs(desc); !equalStrings(got, wantDesc) {
		t.Fatalf("ListConversationItems(desc) order = %v, want %v: id must break the created_at tie deterministically", got, wantDesc)
	}
}

// TestTenancyErrNotFoundIsIndistinguishableFromMissing drives every read and
// write in the store surface that takes an owner id, for both a foreign
// tenant and an id that was never written. None of the rejected calls below
// may mutate their target, which is what lets the whole sequence run against
// one set of fixtures instead of a fresh one per assertion.
func TestTenancyErrNotFoundIsIndistinguishableFromMissing(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store

	const ownerA, ownerB = "owner-tenancy-a", "owner-tenancy-b"

	conv := mustCreateConversation(t, ctx, s, ownerA)
	// in_progress, not a terminal status, so a tenancy failure in
	// CancelResponse cannot be mistaken for "already terminal": if the owner
	// filter were ever dropped, the foreign-owner call below would succeed.
	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: ownerA, ConversationID: strPtr(conv.ID), Status: store.StatusInProgress})
	const callID = "call-tenancy-1"
	mustAppendItems(t, ctx, s, []store.Item{{
		ID: ids.Mint(ids.PrefixFunctionCall), ResponseID: resp.ID, ConversationID: strPtr(conv.ID),
		OwnerID: ownerA, Origin: store.OriginOutput, Seq: 0, Type: "function_call",
		CallID: strPtr(callID), Payload: json.RawMessage(`{}`),
	}})
	itemID := ids.Mint(ids.PrefixFunctionCall)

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
}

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
	// surface, with no SQL of this test's own.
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
}
