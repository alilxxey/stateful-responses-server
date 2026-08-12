//go:build integration

// See internal/store/postgres_integration_test.go's own package doc
// comment: every test below goes through testpg.Open against a real
// Postgres. History resolution is exactly the code this project's own
// history warns against trusting a mock for - see testpg's package doc
// comment - so nothing here substitutes a fake store for it.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sort"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// --- fixture construction: reproduces render_test.go's hist/msg/reasoning/
// call/callOut constructors (internal/translate is a leaf package and
// cannot be imported the other way; render_test.go's own doc comment notes
// these are meant to be reused verbatim by a real-store test) so a fixture
// built here and one built purely in-memory by translate's own property
// tests describe the same shapes. ---

func fxMsg(role, text string) translate.Item {
	var part translate.ContentPart
	if role == translate.ChatRoleAssistant {
		part = translate.NewOutputText(text)
	} else {
		part = translate.NewInputText(text)
	}
	return translate.Item{Type: translate.ItemTypeMessage, Message: &translate.MessageItem{Role: role, Content: []translate.ContentPart{part}}}
}

func fxReasoning(text string) translate.Item {
	return translate.Item{Type: translate.ItemTypeReasoning, Reasoning: &translate.ReasoningItem{
		Content: []translate.ReasoningText{{Type: translate.PartTypeReasoningText, Text: text}},
	}}
}

func fxCall(callID, name, arguments string) translate.Item {
	return translate.Item{Type: translate.ItemTypeFunctionCall, FunctionCall: &translate.FunctionCallItem{
		CallID: callID, Name: name, Arguments: arguments,
	}}
}

func fxCallOut(callID, output string) translate.Item {
	return translate.Item{Type: translate.ItemTypeFunctionCallOutput, FunctionCallOutput: &translate.FunctionCallOutputItem{
		CallID: callID, Output: output,
	}}
}

// fixtureTurn is one response's own input and output items, kept alongside
// the response id so both the store fixture and the independently computed
// expectation can be built from the same slice. instructions mirrors
// store.NewResponse.Instructions; only the root turn's own value is ever
// rendered (see AppendMessages' own rule that Instructions applies to a
// conversation's very first turn only), but it is stored on every turn
// that sets it, the same as a real client resending the same field would.
type fixtureTurn struct {
	id           string
	instructions *string
	input        []translate.Item
	output       []translate.Item
}

// historyItems returns ft's own items in replay order (input then output,
// each in argument order), the shape translate.RenderMessages consumes.
func (ft fixtureTurn) historyItems() []translate.HistoryItem {
	var out []translate.HistoryItem
	for i, it := range ft.input {
		out = append(out, translate.HistoryItem{ResponseID: ft.id, Origin: int16(store.OriginInput), Seq: int32(i), Item: it})
	}
	for i, it := range ft.output {
		out = append(out, translate.HistoryItem{ResponseID: ft.id, Origin: int16(store.OriginOutput), Seq: int32(i), Item: it})
	}
	return out
}

// chainHistoryItems concatenates every turn's own historyItems in the given
// (root-first) order, the ground truth rebuildFromItems and rebuildFromPrefix
// are both measured against.
func chainHistoryItems(turns []fixtureTurn) []translate.HistoryItem {
	var out []translate.HistoryItem
	for _, ft := range turns {
		out = append(out, ft.historyItems()...)
	}
	return out
}

// chainRenderOptions is chainHistoryItems' own Instructions counterpart:
// the root turn's own value, which is the only one a real conversation
// ever renders (see fixtureTurn's own doc comment). opts is the caller's
// drift-callback wiring; only Instructions is overridden here.
func chainRenderOptions(turns []fixtureTurn, opts translate.RenderOptions) translate.RenderOptions {
	if len(turns) > 0 {
		opts.Instructions = turns[0].instructions
	}
	return opts
}

// mustStoreTurn persists one fixtureTurn's items through the real store,
// via translate.ToStored, the same conversion the request path uses.
func mustStoreTurn(t *testing.T, ctx context.Context, st store.Store, owner string, ft fixtureTurn) {
	t.Helper()
	var batch []store.Item
	add := func(origin store.Origin, seq int, it translate.Item) {
		stored, err := translate.ToStored(it)
		if err != nil {
			t.Fatalf("ToStored: %v", err)
		}
		batch = append(batch, store.Item{
			ID: ids.Mint(ids.PrefixMessage), ResponseID: ft.id, OwnerID: owner,
			Origin: origin, Seq: int32(seq), Type: stored.Type, Role: stored.Role, CallID: stored.CallID,
			Payload: stored.Payload,
		})
	}
	for i, it := range ft.input {
		add(store.OriginInput, i, it)
	}
	for i, it := range ft.output {
		add(store.OriginOutput, i, it)
	}
	if len(batch) == 0 {
		return
	}
	if err := st.AppendItems(ctx, batch); err != nil {
		t.Fatalf("AppendItems(%s): %v", ft.id, err)
	}
}

// mustStoreChain creates a response row and its items for every turn, in
// order, chaining each one's PreviousResponseID onto the one before it.
func mustStoreChain(t *testing.T, ctx context.Context, st store.Store, owner string, turns []fixtureTurn) {
	t.Helper()
	var prev *string
	for _, ft := range turns {
		id := ft.id
		if _, err := st.CreateResponse(ctx, store.NewResponse{
			ID: id, OwnerID: owner, Model: "test-model", Status: store.StatusCompleted,
			PreviousResponseID: prev,
			Instructions:       ft.instructions,
		}); err != nil {
			t.Fatalf("CreateResponse(%s): %v", id, err)
		}
		mustStoreTurn(t, ctx, st, owner, ft)
		prev = strPtr(id)
	}
}

// mustWritePrefixChain renders turns exactly the way a persist step would
// (RenderMessages for the root, AppendMessages for every following turn)
// and writes one real, internally-consistent snapshot/delta blob per turn:
// a genuine chain WalkPrefixChain can walk and whose PromptHash actually
// matches what a fresh render produces, not a hand-faked placeholder like
// internal/store's own lower-level tests use (those are testing storage
// plumbing, not rendering correctness). opts is shared with whatever
// computed the expectation the caller compares against, so both sides
// render under the same drift-callback behaviour; its own Instructions
// field is overridden from turns[0], the same rule chainRenderOptions
// applies for the ground-truth side of the same comparison.
func mustWritePrefixChain(t *testing.T, ctx context.Context, st store.Store, turns []fixtureTurn, opts translate.RenderOptions) {
	t.Helper()
	opts = chainRenderOptions(turns, opts)

	var running []translate.ChatMessage
	var parent *string
	for i, ft := range turns {
		items := ft.historyItems()
		var full []translate.ChatMessage
		var body []translate.ChatMessage
		kind := store.BlobDelta
		if i == 0 {
			full = translate.RenderMessages(items, opts)
			body = full
			kind = store.BlobSnapshot
		} else {
			full = translate.AppendMessages(running, items, opts)
			body = full[len(running):]
		}

		bodyBytes, err := translate.MarshalMessages(body)
		if err != nil {
			t.Fatalf("MarshalMessages(%s): %v", ft.id, err)
		}
		hash := translate.PromptHash(full)
		compressed := store.CompressBlob(nil, bodyBytes)

		if err := st.PutPrefixBlob(ctx, store.PrefixBlob{
			ResponseID: ft.id, Kind: kind, ParentID: parent,
			Body: compressed, RawLen: int32(len(bodyBytes)), PromptHash: hash,
		}); err != nil {
			t.Fatalf("PutPrefixBlob(%s): %v", ft.id, err)
		}

		running = full
		id := ft.id
		parent = &id
	}
}

// standardConversation returns a three-turn fixture exercising every field
// rebuildFromItems/rebuildFromPrefix must agree on: a leading Instructions
// message (the field a from-items rebuild has no other way to recover; see
// history.go's own rebuildFromItems doc comment), a turn with parallel tool
// calls answered in the next turn's own input (the ordinary shape where a
// call's function_call item and its function_call_output land in different
// responses), and a closing turn.
func standardConversation(prefix string) []fixtureTurn {
	instructions := "You are a terse weather assistant. Always answer in Fahrenheit."
	return []fixtureTurn{
		{
			id:           prefix + "-r1",
			instructions: &instructions,
			input:        []translate.Item{fxMsg(translate.ChatRoleUser, "What's the weather in NYC and SF?")},
			output: []translate.Item{
				fxReasoning("Two independent lookups, one per city."),
				fxCall(prefix+"-call-nyc", "get_weather", `{"city":"nyc"}`),
				fxCall(prefix+"-call-sf", "get_weather", `{"city":"sf"}`),
			},
		},
		{
			id: prefix + "-r2",
			input: []translate.Item{
				fxCallOut(prefix+"-call-nyc", "58F, overcast"),
				fxCallOut(prefix+"-call-sf", "64F, clear"),
			},
			output: []translate.Item{fxMsg(translate.ChatRoleAssistant, "NYC is 58F and overcast, SF is 64F and clear.")},
		},
		{
			id:     prefix + "-r3",
			input:  []translate.Item{fxMsg(translate.ChatRoleUser, "Thanks, that's all.")},
			output: []translate.Item{fxMsg(translate.ChatRoleAssistant, "You're welcome.")},
		},
	}
}

func failOnDrift(t *testing.T) translate.RenderOptions {
	t.Helper()
	return translate.RenderOptions{
		OnUnknownRole: func(role string) {
			t.Errorf("unexpected OnUnknownRole(%q): standardConversation only uses roles this layer renders", role)
		},
		OnUnknownItem: func(kind string) {
			t.Errorf("unexpected OnUnknownItem(%q): standardConversation only uses item kinds this layer renders", kind)
		},
		OnUnknownCallID: func(callID string) {
			t.Errorf("unexpected OnUnknownCallID(%q): standardConversation answers every call it opens", callID)
		},
	}
}

// mustWalkResponseChain is the owner-filtered chain resolveHistory itself
// always walks first; tests that call rebuildFromPrefix or rebuildFromItems
// directly (rather than through resolveHistory) need to build the same
// input by hand.
func mustWalkResponseChain(t *testing.T, ctx context.Context, st store.Store, owner, headID string, maxDepth int) []store.ChainEntry {
	t.Helper()
	chain, err := st.WalkResponseChain(ctx, owner, headID, maxDepth)
	if err != nil {
		t.Fatalf("WalkResponseChain: %v", err)
	}
	return chain
}

// --- the property this whole task exists to prove ---

// TestPrefixAndItemRebuildAgreeByteForByte drives resolveHistory's two
// rebuild modes over the identical stored conversation and asserts they
// produce byte-identical wire bytes and an identical PromptHash: the exact
// guarantee an upstream prefix-cache hit depends on, verified against a
// real recursive WalkPrefixChain/WalkResponseChain, not a mock that could
// agree with the test's own expectations without ever exercising the SQL
// this depends on. standardConversation's own leading Instructions message
// is what makes this comparison able to see a rebuild that silently drops
// it: dropping the same message from only one path would previously have
// left this test green, since neither path ever rendered one at all.
func TestPrefixAndItemRebuildAgreeByteForByte(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const owner = "owner-prefix-item-agree"

	turns := standardConversation("agree")
	mustStoreChain(t, ctx, db.Store, owner, turns)
	mustWritePrefixChain(t, ctx, db.Store, turns, failOnDrift(t))

	headID := turns[len(turns)-1].id
	chain := mustWalkResponseChain(t, ctx, db.Store, owner, headID, 50)

	viaPrefix, err := s.rebuildFromPrefix(ctx, chain)
	if err != nil {
		t.Fatalf("rebuildFromPrefix: %v", err)
	}
	if !viaPrefix.FromPrefix {
		t.Fatalf("rebuildFromPrefix: FromPrefix = false, want true")
	}
	if viaPrefix.PrefixChainLen != len(turns) {
		t.Fatalf("rebuildFromPrefix: PrefixChainLen = %d, want %d (one blob per turn)", viaPrefix.PrefixChainLen, len(turns))
	}

	viaItemsMessages, viaItemsCount, err := s.rebuildFromItems(ctx, owner, chain)
	if err != nil {
		t.Fatalf("rebuildFromItems: %v", err)
	}
	wantItemCount := 0
	for _, ft := range turns {
		wantItemCount += len(ft.input) + len(ft.output)
	}
	if viaItemsCount != wantItemCount {
		t.Fatalf("rebuildFromItems item count = %d, want %d", viaItemsCount, wantItemCount)
	}

	prefixBytes, err := translate.MarshalMessages(viaPrefix.Messages)
	if err != nil {
		t.Fatalf("MarshalMessages(prefix path): %v", err)
	}
	itemsBytes, err := translate.MarshalMessages(viaItemsMessages)
	if err != nil {
		t.Fatalf("MarshalMessages(items path): %v", err)
	}
	if string(prefixBytes) != string(itemsBytes) {
		t.Fatalf("prefix and items rebuild diverged:\nprefix %s\nitems  %s", prefixBytes, itemsBytes)
	}

	prefixHash := translate.PromptHash(viaPrefix.Messages)
	itemsHash := translate.PromptHash(viaItemsMessages)
	if string(prefixHash) != string(itemsHash) {
		t.Fatalf("PromptHash diverged between prefix (%x) and items (%x) rebuilds", prefixHash, itemsHash)
	}

	// Setup check: prove this fixture actually exercises a multi-turn,
	// multi-role, tool-bearing, instructions-bearing conversation, so the
	// byte/hash equality above is not vacuously true over a trivial
	// render. A rebuild that silently dropped the leading system message
	// from one path only would fail here on roles[ChatRoleSystem] alone,
	// well before the byte comparison above even ran.
	var decoded []translate.ChatMessage
	if err := json.Unmarshal(itemsBytes, &decoded); err != nil {
		t.Fatalf("Unmarshal rendered conversation: %v", err)
	}
	if len(decoded) < 7 {
		t.Fatalf("rendered conversation has only %d messages, want at least 7 (system, user, assistant+tools, 2 tool results, assistant, user, assistant): this property is meant to exercise a real multi-turn history", len(decoded))
	}
	if decoded[0].Role != translate.ChatRoleSystem {
		t.Fatalf("rendered conversation's first message has role %q, want %q (the leading Instructions message)", decoded[0].Role, translate.ChatRoleSystem)
	}
	roles := map[string]bool{}
	toolMessages := 0
	for _, m := range decoded {
		roles[m.Role] = true
		if m.Role == translate.ChatRoleTool {
			toolMessages++
		}
	}
	if !roles[translate.ChatRoleUser] || !roles[translate.ChatRoleAssistant] || !roles[translate.ChatRoleTool] {
		t.Fatalf("rendered conversation is missing a role family, want user/assistant/tool present: got %v", roles)
	}
	if toolMessages != 2 {
		t.Fatalf("rendered conversation carries %d tool results, want exactly 2", toolMessages)
	}

	// resolveHistory's own end-to-end call must pick the fast path when a
	// usable prefix chain exists, and must produce these same bytes.
	full, err := s.resolveHistory(ctx, owner, &headID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	if !full.FromPrefix {
		t.Fatalf("resolveHistory: FromPrefix = false, want true (a full, matching prefix chain was written)")
	}
	fullBytes, err := translate.MarshalMessages(full.Messages)
	if err != nil {
		t.Fatalf("MarshalMessages(resolveHistory): %v", err)
	}
	if string(fullBytes) != string(prefixBytes) {
		t.Fatalf("resolveHistory diverged from rebuildFromPrefix's own bytes:\nresolveHistory %s\nrebuildFromPrefix %s", fullBytes, prefixBytes)
	}
	if full.ReusedBytes != len(fullBytes) {
		t.Fatalf("resolveHistory.ReusedBytes = %d, want %d (len of its own MarshalMessages output)", full.ReusedBytes, len(fullBytes))
	}
	if full.Items != len(full.Messages) {
		t.Fatalf("resolveHistory.Items = %d, want %d (len(Messages), the prefix path's own stand-in for a row count it has none of)", full.Items, len(full.Messages))
	}
	if full.ParentResponseID == nil || *full.ParentResponseID != headID {
		t.Fatalf("resolveHistory.ParentResponseID = %v, want %q", full.ParentResponseID, headID)
	}
}

// --- GetResponse gate ---

func TestResolveHistoryForeignOrMissingPreviousIDIsNotFound(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const ownerA, ownerB = "owner-history-a", "owner-history-b"

	turns := standardConversation("tenancy")
	mustStoreChain(t, ctx, db.Store, ownerA, turns)
	headID := turns[len(turns)-1].id

	t.Run("foreign owner", func(t *testing.T) {
		_, err := s.resolveHistory(ctx, ownerB, &headID)
		if !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("resolveHistory(foreign owner) err = %v, want store.ErrNotFound", err)
		}
	})

	t.Run("missing id", func(t *testing.T) {
		missing := ids.Mint(ids.PrefixResponse)
		_, err := s.resolveHistory(ctx, ownerA, &missing)
		if !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("resolveHistory(missing id) err = %v, want store.ErrNotFound", err)
		}
	})
}

// --- CRITICAL 2: the prefix path must never cross a tenant boundary ---

// TestRebuildFromPrefixRefusesBlobChainThatCrossesTenantBoundary manufactures
// exactly the divergence prefix_blobs' own missing owner_id column allows:
// a response's own prefix blob chains (via parent_id) onto a DIFFERENT
// response than the one previous_response_id actually names, and that
// different response belongs to another tenant entirely. Nothing at the
// schema level prevents this - parent_id carries no foreign key and no
// owner filter of its own - so the only thing that can catch it is
// checking every blob WalkPrefixChain returns against the SAME
// owner-filtered chain WalkResponseChain already proved belongs to this
// owner. A version of rebuildFromPrefix that trusted the blob chain on its
// own would render ownerB's own content into ownerA's prompt; this proves
// it does not, by searching the actual rendered bytes for content only
// ownerB's own turn ever wrote.
//
// The tampered delta's own stored hash is computed correctly, over
// foreignRoot's own real messages plus the tampered continuation, exactly
// the way a genuine delta's hash would be: measured directly, an earlier
// version of this test left the hash deliberately wrong, and the hash
// check alone caught the tampering before the tenancy check under test
// ever ran, which meant a mutant that disabled the tenancy check outright
// still passed this test. Making the chain internally hash-consistent is
// what forces the tenancy check to be the only thing standing between
// ownerA's request and ownerB's content.
func TestRebuildFromPrefixRefusesBlobChainThatCrossesTenantBoundary(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const ownerA, ownerB = "owner-tenant-a", "owner-tenant-b"

	foreign := []fixtureTurn{
		{id: "leak-foreign-" + ids.Mint(""), input: []translate.Item{fxMsg(translate.ChatRoleUser, "ownerB only own secret question")}},
	}
	mustStoreChain(t, ctx, db.Store, ownerB, foreign)
	mustWritePrefixChain(t, ctx, db.Store, foreign, failOnDrift(t))

	turns := standardConversation("leak-owner-a")
	mustStoreChain(t, ctx, db.Store, ownerA, turns)
	headID := turns[len(turns)-1].id

	// The head's own prefix blob is rewritten to chain onto ownerB's own
	// response instead of its real parent (turns[1].id). A real bug would
	// produce this by writing parent_id from a value that drifted from
	// previous_response_id; this reproduces the shape directly rather than
	// the bug that would cause it, since the check under test must hold
	// regardless of how a mismatched chain ever came to exist.
	foreignMessages := translate.RenderMessages(foreign[0].historyItems(), chainRenderOptions(foreign, failOnDrift(t)))
	tamperedDelta := []translate.ChatMessage{{Role: translate.ChatRoleUser, Content: []byte(`"a plausible continuation, hash-consistent with foreignRoot"`)}}
	fullFake := translate.ConcatMessages(foreignMessages, tamperedDelta)

	tamperedBody, err := translate.MarshalMessages(tamperedDelta)
	if err != nil {
		t.Fatalf("MarshalMessages(delta): %v", err)
	}
	foreignRootID := foreign[0].id
	if err := db.Store.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: headID, Kind: store.BlobDelta, ParentID: &foreignRootID,
		Body: store.CompressBlob(nil, tamperedBody), RawLen: int32(len(tamperedBody)),
		PromptHash: translate.PromptHash(fullFake),
	}); err != nil {
		t.Fatalf("PutPrefixBlob(tampered parent): %v", err)
	}

	got, err := s.resolveHistory(ctx, ownerA, &headID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	if got.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = true, want false: the prefix chain reaches a response outside ownerA's own owner-filtered chain and must be refused")
	}

	gotBytes, err := translate.MarshalMessages(got.Messages)
	if err != nil {
		t.Fatalf("MarshalMessages(got): %v", err)
	}
	if bytes.Contains(gotBytes, []byte("ownerB")) {
		t.Fatalf("resolveHistory result contains ownerB's own content, a cross-tenant leak: %s", gotBytes)
	}

	want := translate.RenderMessages(chainHistoryItems(turns), chainRenderOptions(turns, failOnDrift(t)))
	wantBytes, err := translate.MarshalMessages(want)
	if err != nil {
		t.Fatalf("MarshalMessages(want): %v", err)
	}
	if string(gotBytes) != string(wantBytes) {
		t.Fatalf("items fallback after a tenant-boundary blob diverged from a clean render:\ngot  %s\nwant %s", gotBytes, wantBytes)
	}
}

// --- fallback triggers: ErrNotFound, ErrPrefixIncomplete, hash mismatch ---

// TestResolveHistoryFallsBackToItemsWhenNoPrefixWasEverWritten covers the
// ordinary, most common fallback: a chain whose items are real but which
// never had a prefix blob written for it at all (WalkPrefixChain's own
// ErrNotFound). The items-path result must still match an independently
// rendered expectation byte for byte, and the rebuild-mode histogram must
// record the items mode, not the prefix one.
func TestResolveHistoryFallsBackToItemsWhenNoPrefixWasEverWritten(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const owner = "owner-no-prefix-ever"

	turns := standardConversation("noprefix")
	mustStoreChain(t, ctx, db.Store, owner, turns)
	headID := turns[len(turns)-1].id

	before := obstest.HistogramCount(t, "history_rebuild_seconds", map[string]string{"mode": obs.RebuildFromItems})

	got, err := s.resolveHistory(ctx, owner, &headID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	if got.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = true, want false: no prefix blob was ever written for this chain")
	}
	if got.PrefixChainLen != 0 {
		t.Fatalf("resolveHistory.PrefixChainLen = %d, want 0 on an items rebuild", got.PrefixChainLen)
	}
	if got.ReusedBytes != 0 {
		t.Fatalf("resolveHistory.ReusedBytes = %d, want 0 on an items rebuild: nothing was reused from a stored prefix", got.ReusedBytes)
	}

	want := translate.RenderMessages(chainHistoryItems(turns), chainRenderOptions(turns, failOnDrift(t)))
	wantBytes, err := translate.MarshalMessages(want)
	if err != nil {
		t.Fatalf("MarshalMessages(expected): %v", err)
	}
	gotBytes, err := translate.MarshalMessages(got.Messages)
	if err != nil {
		t.Fatalf("MarshalMessages(got): %v", err)
	}
	if string(gotBytes) != string(wantBytes) {
		t.Fatalf("items rebuild diverged from an independently rendered expectation:\ngot  %s\nwant %s", gotBytes, wantBytes)
	}

	after := obstest.HistogramCount(t, "history_rebuild_seconds", map[string]string{"mode": obs.RebuildFromItems})
	if after != before+1 {
		t.Fatalf("history_rebuild_seconds{mode=from_items} count = %v, want %v", after, before+1)
	}
}

// TestResolveHistoryFallsBackWhenPrefixChainIncomplete writes a delta blob
// with no snapshot anywhere behind it (ErrPrefixIncomplete), the shape a
// snapshot interval or a retention sweep can leave behind, and confirms the
// request still succeeds through items rather than surfacing an error a
// client cannot do anything about.
func TestResolveHistoryFallsBackWhenPrefixChainIncomplete(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const owner = "owner-incomplete-prefix"

	turns := standardConversation("incomplete")
	mustStoreChain(t, ctx, db.Store, owner, turns)
	headID := turns[len(turns)-1].id

	// A single delta blob pointing at a parent that itself has no blob:
	// WalkPrefixChain walks one hop, never finds a snapshot, and reports
	// ErrPrefixIncomplete.
	orphanBody, err := translate.MarshalMessages([]translate.ChatMessage{{Role: translate.ChatRoleUser, Content: []byte(`"unused"`)}})
	if err != nil {
		t.Fatalf("MarshalMessages: %v", err)
	}
	if err := db.Store.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: headID, Kind: store.BlobDelta, ParentID: &turns[1].id,
		Body:       store.CompressBlob(nil, orphanBody),
		RawLen:     int32(len(orphanBody)),
		PromptHash: []byte("irrelevant, never reached"),
	}); err != nil {
		t.Fatalf("PutPrefixBlob(orphan delta): %v", err)
	}

	got, err := s.resolveHistory(ctx, owner, &headID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	if got.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = true, want false: the only blob in this chain is an orphan delta with no snapshot behind it")
	}

	want := translate.RenderMessages(chainHistoryItems(turns), chainRenderOptions(turns, failOnDrift(t)))
	wantBytes, _ := translate.MarshalMessages(want)
	gotBytes, _ := translate.MarshalMessages(got.Messages)
	if string(gotBytes) != string(wantBytes) {
		t.Fatalf("items fallback after ErrPrefixIncomplete diverged:\ngot  %s\nwant %s", gotBytes, wantBytes)
	}
}

// TestResolveHistoryFallsBackAndCountsMismatchOnCorruptPromptHash writes a
// prefix chain whose stored hash disagrees with what a fresh render of the
// same bytes actually produces - the one condition this whole task exists
// to police - and asserts three independent facts: the request still
// succeeds (through items), it produces bytes identical to a clean render
// rather than the corrupted ones, and prompt_hash_mismatch_total is
// incremented by exactly one, not merely nonzero, so a mutant that fires it
// on every call would still be caught.
func TestResolveHistoryFallsBackAndCountsMismatchOnCorruptPromptHash(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const owner = "owner-hash-mismatch"

	turns := standardConversation("mismatch")
	mustStoreChain(t, ctx, db.Store, owner, turns)
	mustWritePrefixChain(t, ctx, db.Store, turns, failOnDrift(t))
	headID := turns[len(turns)-1].id

	// Corrupt only the head blob's own stored hash, leaving its body byte
	// for byte correct: this isolates the hash-comparison gate itself from
	// the decompress/unmarshal path, which the ErrPrefixIncomplete test
	// above already exercises via a different route.
	head, err := db.Store.GetPrefixBlob(ctx, headID)
	if err != nil {
		t.Fatalf("GetPrefixBlob: %v", err)
	}
	corrupted := append([]byte(nil), head.PromptHash...)
	corrupted[0] ^= 0xFF
	if err := db.Store.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: headID, Kind: head.Kind, ParentID: head.ParentID,
		Body: head.Body, RawLen: head.RawLen, PromptHash: corrupted,
	}); err != nil {
		t.Fatalf("PutPrefixBlob(corrupted hash): %v", err)
	}

	before := obstest.CounterValue(t, "prompt_hash_mismatch_total", nil)

	got, err := s.resolveHistory(ctx, owner, &headID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	if got.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = true, want false: the head blob's own hash was corrupted")
	}

	want := translate.RenderMessages(chainHistoryItems(turns), chainRenderOptions(turns, failOnDrift(t)))
	wantBytes, _ := translate.MarshalMessages(want)
	gotBytes, _ := translate.MarshalMessages(got.Messages)
	if string(gotBytes) != string(wantBytes) {
		t.Fatalf("items fallback after a hash mismatch diverged from a clean render:\ngot  %s\nwant %s", gotBytes, wantBytes)
	}

	after := obstest.CounterValue(t, "prompt_hash_mismatch_total", nil)
	if after != before+1 {
		t.Fatalf("prompt_hash_mismatch_total = %v, want exactly %v (one mismatch, not zero and not more than one)", after, before+1)
	}
}

// --- ListItemsForResponses' lexicographic order must be corrected to chain order ---

// TestRebuildFromItemsRestoresChainOrderDespiteLexicographicRows manufactures
// response ids whose lexicographic order is the OPPOSITE of chain order (a
// leading digit that counts down while the chain walks forward), so a
// resort implementation that silently reduced to a no-op - trusting
// ListItemsForResponses' own row order - is caught by content, not merely
// by a row count staying the same.
func TestRebuildFromItemsRestoresChainOrderDespiteLexicographicRows(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const owner = "owner-lex-order"

	turns := []fixtureTurn{
		{id: "9-reorder-root-" + ids.Mint(""), input: []translate.Item{fxMsg(translate.ChatRoleUser, "first, chronologically")}},
		{id: "5-reorder-mid-" + ids.Mint(""), input: []translate.Item{fxMsg(translate.ChatRoleUser, "second, chronologically")}},
		{id: "1-reorder-head-" + ids.Mint(""), input: []translate.Item{fxMsg(translate.ChatRoleUser, "third, chronologically")}},
	}
	responseIDs := []string{turns[0].id, turns[1].id, turns[2].id}
	sorted := append([]string(nil), responseIDs...)
	sort.Strings(sorted)
	if sorted[0] != turns[2].id || sorted[2] != turns[0].id {
		t.Fatalf("setup check: response ids %v do not actually sort opposite of chain order; this fixture proves nothing about the resort until they do", responseIDs)
	}

	mustStoreChain(t, ctx, db.Store, owner, turns)
	headID := turns[2].id
	chain := mustWalkResponseChain(t, ctx, db.Store, owner, headID, 50)

	messages, _, err := s.rebuildFromItems(ctx, owner, chain)
	if err != nil {
		t.Fatalf("rebuildFromItems: %v", err)
	}

	if len(messages) != 3 {
		t.Fatalf("rebuildFromItems produced %d messages, want 3", len(messages))
	}
	var texts []string
	for _, m := range messages {
		var text string
		if err := json.Unmarshal(m.Content, &text); err != nil {
			t.Fatalf("decode message content: %v", err)
		}
		texts = append(texts, text)
	}
	want := []string{"first, chronologically", "second, chronologically", "third, chronologically"}
	for i, w := range want {
		if texts[i] != w {
			t.Fatalf("message order = %v, want %v (chain/root-first order, not the lexicographic response_id order ListItemsForResponses returns rows in)", texts, want)
		}
	}
}

// TestRebuildFromItemsBreaksSharedSeqTieByID manufactures two input items on
// the SAME response sharing origin and seq - a shape store.go's own
// InputItemPage doc comment states plainly ListItemsForResponses' own
// ORDER BY (response_id, origin, seq) does not resolve - and asserts the
// rebuilt order matches the id-sorted order sortItemGroup produces,
// independent of which physical row Postgres happens to scan first.
func TestRebuildFromItemsBreaksSharedSeqTieByID(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const owner = "owner-seq-tie"

	responseID := "seq-tie-r1-" + ids.Mint("")
	if _, err := db.Store.CreateResponse(ctx, store.NewResponse{
		ID: responseID, OwnerID: owner, Model: "test-model", Status: store.StatusCompleted,
	}); err != nil {
		t.Fatalf("CreateResponse: %v", err)
	}

	mkItem := func(id, text string) store.Item {
		it := fxMsg(translate.ChatRoleUser, text)
		stored, err := translate.ToStored(it)
		if err != nil {
			t.Fatalf("ToStored: %v", err)
		}
		return store.Item{
			ID: id, ResponseID: responseID, OwnerID: owner,
			Origin: store.OriginInput, Seq: 0, // both rows deliberately share seq 0
			Type: stored.Type, Role: stored.Role, CallID: stored.CallID, Payload: stored.Payload,
		}
	}
	// Ids chosen out of alphabetical order so a correct read can only come
	// from an explicit id sort, never from insertion order.
	itemB := mkItem("seq-tie-item-b", "second by id")
	itemA := mkItem("seq-tie-item-a", "first by id")
	if err := db.Store.AppendItems(ctx, []store.Item{itemB, itemA}); err != nil {
		t.Fatalf("AppendItems: %v", err)
	}

	chain := mustWalkResponseChain(t, ctx, db.Store, owner, responseID, 50)
	messages, _, err := s.rebuildFromItems(ctx, owner, chain)
	if err != nil {
		t.Fatalf("rebuildFromItems: %v", err)
	}
	if len(messages) != 2 {
		t.Fatalf("rebuildFromItems produced %d messages, want 2", len(messages))
	}
	var first, second string
	if err := json.Unmarshal(messages[0].Content, &first); err != nil {
		t.Fatalf("decode messages[0]: %v", err)
	}
	if err := json.Unmarshal(messages[1].Content, &second); err != nil {
		t.Fatalf("decode messages[1]: %v", err)
	}
	if first != "first by id" || second != "second by id" {
		t.Fatalf("message order = [%q, %q], want [\"first by id\", \"second by id\"]: two items sharing (origin, seq) must break the tie by id", first, second)
	}
}

// --- bounds: truthful errors, not silent truncation, on both paths ---

func TestRebuildFromItemsEnforcesMaxHistoryItemsBoundWithATruthfulError(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-max-items"

	turns := standardConversation("maxitems")
	mustStoreChain(t, ctx, db.Store, owner, turns)
	headID := turns[len(turns)-1].id

	totalItems := 0
	for _, ft := range turns {
		totalItems += len(ft.input) + len(ft.output)
	}

	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: totalItems - 1, PrefixWalkDepth: 50})

	_, err := s.resolveHistory(ctx, owner, &headID)
	if !errors.Is(err, errHistoryBoundExceeded) {
		t.Fatalf("resolveHistory err = %v, want errHistoryBoundExceeded (history carries %d items, configured max is %d)", err, totalItems, totalItems-1)
	}

	// The bound must be exact, not off by one: MaxHistoryItems equal to
	// the real count must succeed.
	sExact := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: totalItems, PrefixWalkDepth: 50})
	if _, err := sExact.resolveHistory(ctx, owner, &headID); err != nil {
		t.Fatalf("resolveHistory with MaxHistoryItems exactly equal to the real count = %v, want success", err)
	}
}

// TestRebuildFromPrefixEnforcesMaxHistoryItemsBoundTooWithATruthfulError is
// finding 7/IMPORTANT 5's own acceptance test: MaxHistoryItems must fail a
// conversation past it the same way regardless of which path serves it. A
// real, hash-verified prefix chain exists here - the fast path would
// otherwise happily serve it - so a bound checked only on the items path
// would let this succeed, and a client would see a conversation flip
// between working and permanently erroring purely based on whether its
// prefix cache happened to still be warm.
func TestRebuildFromPrefixEnforcesMaxHistoryItemsBoundTooWithATruthfulError(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-max-items-prefix"

	turns := standardConversation("maxitems-prefix")
	mustStoreChain(t, ctx, db.Store, owner, turns)
	mustWritePrefixChain(t, ctx, db.Store, turns, failOnDrift(t))
	headID := turns[len(turns)-1].id

	want := translate.RenderMessages(chainHistoryItems(turns), chainRenderOptions(turns, failOnDrift(t)))
	messageCount := len(want)

	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: messageCount - 1, PrefixWalkDepth: 50})
	_, err := s.resolveHistory(ctx, owner, &headID)
	if !errors.Is(err, errHistoryBoundExceeded) {
		t.Fatalf("resolveHistory (prefix path, one under the bound) err = %v, want errHistoryBoundExceeded", err)
	}

	sExact := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: messageCount, PrefixWalkDepth: 50})
	got, err := sExact.resolveHistory(ctx, owner, &headID)
	if err != nil {
		t.Fatalf("resolveHistory (prefix path, exactly at the bound) = %v, want success", err)
	}
	if !got.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = false, want true: a real, hash-verified prefix chain was written and the bound was not actually exceeded")
	}
}

func TestResolveHistoryEnforcesMaxChainDepthBoundWithATruthfulError(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-max-depth"

	turns := standardConversation("maxdepth")
	mustStoreChain(t, ctx, db.Store, owner, turns)
	headID := turns[len(turns)-1].id

	// No prefix blob at all, so this always falls to the items path, whose
	// own bound is under test here.
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: len(turns) - 1, MaxHistoryItems: 1000, PrefixWalkDepth: 50})

	_, err := s.resolveHistory(ctx, owner, &headID)
	if !errors.Is(err, errHistoryBoundExceeded) {
		t.Fatalf("resolveHistory err = %v, want errHistoryBoundExceeded (chain is %d turns, configured max chain depth is %d)", err, len(turns), len(turns)-1)
	}

	sExact := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: len(turns), MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	if _, err := sExact.resolveHistory(ctx, owner, &headID); err != nil {
		t.Fatalf("resolveHistory with MaxChainDepth exactly equal to the real chain length = %v, want success", err)
	}
}

// TestResolveHistoryEnforcesMaxChainDepthBoundOnPrefixPathToo is
// TestResolveHistoryEnforcesMaxChainDepthBoundWithATruthfulError's own
// prefix-path counterpart: resolveHistory now walks and bound-checks the
// response chain before attempting either rebuild mode, so a chain past
// MaxChainDepth must fail even when a usable prefix chain also exists.
func TestResolveHistoryEnforcesMaxChainDepthBoundOnPrefixPathToo(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-max-depth-prefix"

	turns := standardConversation("maxdepth-prefix")
	mustStoreChain(t, ctx, db.Store, owner, turns)
	mustWritePrefixChain(t, ctx, db.Store, turns, failOnDrift(t))
	headID := turns[len(turns)-1].id

	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: len(turns) - 1, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	_, err := s.resolveHistory(ctx, owner, &headID)
	if !errors.Is(err, errHistoryBoundExceeded) {
		t.Fatalf("resolveHistory (prefix chain exists, chain depth one under the bound) err = %v, want errHistoryBoundExceeded", err)
	}
}

// --- drift callbacks: this layer owns wiring them, not merely exposing them ---

func TestRebuildFromItemsWiresUnknownRoleAndUnknownItemMetrics(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const owner = "owner-drift-metrics"

	const futureRole = "future_role_v9"
	turns := []fixtureTurn{
		{
			id: "drift-r1-" + ids.Mint(""),
			input: []translate.Item{
				fxMsg(translate.ChatRoleUser, "hello"),
				fxMsg(futureRole, "a role this build does not render"),
				{Type: "mcp_call", Unknown: []byte(`{"type":"mcp_call","id":"x"}`)},
			},
		},
	}
	mustStoreChain(t, ctx, db.Store, owner, turns)
	headID := turns[0].id

	roleLabels := map[string]string{"role": futureRole}
	itemLabels := map[string]string{"type": "mcp_call"}
	roleBefore := obstest.CounterValue(t, "unknown_role_total", roleLabels)
	itemBefore := obstest.CounterValue(t, "unknown_item_type_total", itemLabels)

	got, err := s.resolveHistory(ctx, owner, &headID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	// The user message is the only item this fixture expects rendered;
	// the unrecognised role and the unmodelled item type must both drop
	// out of the message array rather than appear on the wire, which is
	// exactly why they must be counted instead of merely absent.
	if len(got.Messages) != 1 || got.Messages[0].Role != translate.ChatRoleUser {
		t.Fatalf("resolveHistory.Messages = %+v, want exactly one user message", got.Messages)
	}

	roleAfter := obstest.CounterValue(t, "unknown_role_total", roleLabels)
	if roleAfter != roleBefore+1 {
		t.Fatalf("unknown_role_total{role=%s} = %v, want %v: rebuildFromItems must wire OnUnknownRole", futureRole, roleAfter, roleBefore+1)
	}
	itemAfter := obstest.CounterValue(t, "unknown_item_type_total", itemLabels)
	if itemAfter != itemBefore+1 {
		t.Fatalf("unknown_item_type_total{type=mcp_call} = %v, want %v: rebuildFromItems must wire OnUnknownItem", itemAfter, itemBefore+1)
	}
}

// TestRebuildFromItemsWiresOnUnknownCallIDMetric is IMPORTANT 6's own
// acceptance test: render.go's Turn boundary rules state as a contract that
// every item this function discards is reported through exactly one of its
// three drift callbacks, "nothing is ever dropped silently" - and
// rebuildFromItems is the one call site in this tree that replays a
// client's own stored history, so a ghost function_call_output vanishing
// here uncounted is exactly the silent drop that contract rules out. The
// fixture's single item is a function_call_output with no preceding
// function_call anywhere in the render, the simplest shape that is a ghost
// from the very first item.
func TestRebuildFromItemsWiresOnUnknownCallIDMetric(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const owner = "owner-ghost-metric"

	turns := []fixtureTurn{
		{
			id:    "ghost-r1-" + ids.Mint(""),
			input: []translate.Item{fxCallOut("ghost-call-never-opened", "a stale answer with no matching call")},
		},
	}
	mustStoreChain(t, ctx, db.Store, owner, turns)
	headID := turns[0].id

	before := obstest.CounterValue(t, "unknown_call_id_total", nil)

	got, err := s.resolveHistory(ctx, owner, &headID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	if len(got.Messages) != 0 {
		t.Fatalf("resolveHistory.Messages = %+v, want empty: a ghost function_call_output with nothing open must render nothing", got.Messages)
	}

	after := obstest.CounterValue(t, "unknown_call_id_total", nil)
	if after != before+1 {
		t.Fatalf("unknown_call_id_total = %v, want %v: rebuildFromItems must wire OnUnknownCallID", after, before+1)
	}
}

// --- IMPORTANT 7: the two size metrics must not read backwards ---

// TestResolveHistoryMetricValuesReadCorrectlyOnBothPaths pins two facts by
// value rather than by presence: Items is non-zero and equals len(Messages)
// on a healthy prefix path (previously it stayed 0 always, so
// history_depth{unit="items"} read zero exactly when the system was
// working), and ReusedBytes is exactly 0 on an items rebuild (previously it
// reported the full rendered length even though nothing was reused from a
// prefix, which would have made a caller's obs.ObservePrefixReuse read
// close to 100% reuse on exactly the requests where the prefix cache had
// just failed).
func TestResolveHistoryMetricValuesReadCorrectlyOnBothPaths(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-metric-values"
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})

	prefixTurns := standardConversation("metric-values-prefix")
	mustStoreChain(t, ctx, db.Store, owner, prefixTurns)
	mustWritePrefixChain(t, ctx, db.Store, prefixTurns, failOnDrift(t))
	prefixHeadID := prefixTurns[len(prefixTurns)-1].id

	itemsUnitBefore := obstest.HistogramSum(t, "history_depth", map[string]string{"unit": "items"})

	viaPrefix, err := s.resolveHistory(ctx, owner, &prefixHeadID)
	if err != nil {
		t.Fatalf("resolveHistory(prefix path): %v", err)
	}
	if !viaPrefix.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = false, want true")
	}
	if viaPrefix.Items == 0 {
		t.Fatal("resolveHistory.Items = 0 on the prefix path, want the rendered message count: a healthy fast path must not report the same size as an empty history")
	}
	if viaPrefix.Items != len(viaPrefix.Messages) {
		t.Fatalf("resolveHistory.Items = %d, want %d (len(Messages))", viaPrefix.Items, len(viaPrefix.Messages))
	}
	if viaPrefix.ReusedBytes == 0 {
		t.Fatal("resolveHistory.ReusedBytes = 0 on the prefix path, want the rendered byte length")
	}

	itemsUnitAfter := obstest.HistogramSum(t, "history_depth", map[string]string{"unit": "items"})
	if itemsUnitAfter != itemsUnitBefore+float64(viaPrefix.Items) {
		t.Fatalf("history_depth{unit=items} sum moved by %v, want exactly %v (viaPrefix.Items)", itemsUnitAfter-itemsUnitBefore, viaPrefix.Items)
	}

	// A second, independent conversation forced through the items path (no
	// prefix blob ever written for it).
	itemsTurns := standardConversation("metric-values-items")
	mustStoreChain(t, ctx, db.Store, owner, itemsTurns)
	itemsHeadID := itemsTurns[len(itemsTurns)-1].id

	viaItems, err := s.resolveHistory(ctx, owner, &itemsHeadID)
	if err != nil {
		t.Fatalf("resolveHistory(items path): %v", err)
	}
	if viaItems.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = true, want false: no prefix blob was ever written for this second conversation")
	}
	if viaItems.ReusedBytes != 0 {
		t.Fatalf("resolveHistory.ReusedBytes = %d on the items path, want 0: nothing was reused from a stored prefix", viaItems.ReusedBytes)
	}
	if viaItems.Items == 0 {
		t.Fatal("resolveHistory.Items = 0 on the items path, want the real stored row count")
	}
}

// --- open call id precedence: the materialised prefix always wins ---

// TestMaterialisedPrefixAnswerWinsOverADuplicateInNewInput pins the rule
// this file's own resolvedHistory doc comment states: when a call id the
// stored prefix already answered is answered AGAIN by input built on top of
// it, the prefix's own answer stands and the duplicate is dropped as a
// ghost rather than rendered a second time. rebuildFromPrefix supplies the
// real, hash-verified prefix; translate.AppendMessages (a later stage's
// own job, not this file's) is what actually enforces the rule via
// unansweredCallIDs, so this proves resolveHistory's output composes
// correctly with that existing contract instead of needing its own copy of
// it.
func TestMaterialisedPrefixAnswerWinsOverADuplicateInNewInput(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const owner = "owner-callid-precedence"

	turns := standardConversation("callid")
	mustStoreChain(t, ctx, db.Store, owner, turns)
	mustWritePrefixChain(t, ctx, db.Store, turns, failOnDrift(t))
	headID := turns[len(turns)-1].id
	chain := mustWalkResponseChain(t, ctx, db.Store, owner, headID, 50)

	rh, err := s.rebuildFromPrefix(ctx, chain)
	if err != nil {
		t.Fatalf("rebuildFromPrefix: %v", err)
	}

	beforeBytes, err := translate.MarshalMessages(rh.Messages)
	if err != nil {
		t.Fatalf("MarshalMessages(before): %v", err)
	}

	// call-nyc was answered inside r2, well before headID: reissuing an
	// output for it now is a ghost by translate's own Turn boundary rules.
	ghostCallID := "callid-call-nyc"
	var ghostFired int
	opts := translate.RenderOptions{OnUnknownCallID: func(id string) {
		if id == ghostCallID {
			ghostFired++
		}
	}}

	duplicateInput := []translate.HistoryItem{
		{ResponseID: "callid-r4", Origin: int16(store.OriginInput), Seq: 0, Item: fxCallOut(ghostCallID, "78F, sunny (a stale duplicate answer)")},
	}
	extended := translate.AppendMessages(rh.Messages, duplicateInput, opts)

	if ghostFired != 1 {
		t.Fatalf("OnUnknownCallID fired %d times for the duplicate answer, want exactly 1", ghostFired)
	}

	afterBytes, err := translate.MarshalMessages(extended)
	if err != nil {
		t.Fatalf("MarshalMessages(after): %v", err)
	}
	if string(afterBytes) != string(beforeBytes) {
		t.Fatalf("appending a duplicate answer for an already-closed call id changed the prefix's own bytes:\nbefore %s\nafter  %s", beforeBytes, afterBytes)
	}

	toolMessages := 0
	for _, m := range extended {
		if m.Role == translate.ChatRoleTool {
			toolMessages++
		}
	}
	if toolMessages != 2 {
		t.Fatalf("tool message count after the duplicate = %d, want 2 (unchanged): the stale answer must not have rendered a second one", toolMessages)
	}
}
