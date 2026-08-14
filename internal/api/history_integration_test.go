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
	"fmt"
	"net/http"
	"sort"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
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
		compressed := store.CompressBlob(true, nil, bodyBytes)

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
	// The returned count is always len(viaItemsMessages), the rendered
	// message count, not the raw stored-row count standardConversation's
	// own input/output items would sum to: see resolvedHistory.Items' own
	// doc comment for why the items path reports the same unit the prefix
	// path does, which has no row count of its own left to report.
	if viaItemsCount != len(viaItemsMessages) {
		t.Fatalf("rebuildFromItems item count = %d, want %d (len(viaItemsMessages))", viaItemsCount, len(viaItemsMessages))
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

// --- the prefix path must never cross a tenant boundary ---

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
// the way a genuine delta's hash would be. That is deliberate, not
// incidental: a wrong hash here would let the hash-verification gate alone
// catch the tampering before the tenancy check under test ever runs, so a
// mutant that disabled tenancy checking outright would still pass this
// test for the wrong reason. Making the chain internally hash-consistent
// is what forces the tenancy check to be the only thing standing between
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
		Body: store.CompressBlob(true, nil, tamperedBody), RawLen: int32(len(tamperedBody)),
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

// TestRebuildFromPrefixRefusesForeignBlobInTheMiddleOfAnOwnedChain closes a
// gap the test above cannot: there, the foreign response sits at the root,
// which WalkPrefixChain's own apply order (snapshot first) always places
// first in the slice rebuildFromPrefix checks - so a broken implementation
// that only ever inspected the first entry would still have been rejected
// by that fixture alone, for the wrong reason. Here the foreign response is
// a delta in the MIDDLE of an otherwise entirely legitimate chain: an owned
// snapshot behind it, an owned delta in front of it. A check that only
// looked at the first (or only the last) entry would see a legitimate id
// both times and never reach the one in between at all. Every hash in this
// chain is computed correctly over the full accumulated array at each hop,
// the same way TestRebuildFromPrefixRefusesBlobChainThatCrossesTenantBoundary's
// own tampered chain is, so the hash-verification gate cannot be doing the
// tenancy check's job here either.
func TestRebuildFromPrefixRefusesForeignBlobInTheMiddleOfAnOwnedChain(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50})
	const ownerA, ownerB = "owner-tenant-mid-a", "owner-tenant-mid-b"

	root := fixtureTurn{id: "mid-root-" + ids.Mint(""), input: []translate.Item{fxMsg(translate.ChatRoleUser, "the conversation's own first question")}}
	head := fixtureTurn{id: "mid-head-" + ids.Mint(""), input: []translate.Item{fxMsg(translate.ChatRoleUser, "a real follow-up from ownerA")}}
	foreignMiddle := fixtureTurn{id: "mid-foreign-" + ids.Mint(""), input: []translate.Item{fxMsg(translate.ChatRoleUser, "ownerB only own reply, never sent by ownerA")}}

	// root and head are chained through previous_response_id exactly the
	// way a real, legitimate two-turn conversation would be; foreignMiddle
	// is never linked into that chain at all - it belongs to a different
	// owner and is reachable only through the blob chain built below.
	if _, err := db.Store.CreateResponse(ctx, store.NewResponse{
		ID: root.id, OwnerID: ownerA, Model: "test-model", Status: store.StatusCompleted,
	}); err != nil {
		t.Fatalf("CreateResponse(root): %v", err)
	}
	mustStoreTurn(t, ctx, db.Store, ownerA, root)

	if _, err := db.Store.CreateResponse(ctx, store.NewResponse{
		ID: foreignMiddle.id, OwnerID: ownerB, Model: "test-model", Status: store.StatusCompleted,
	}); err != nil {
		t.Fatalf("CreateResponse(foreignMiddle): %v", err)
	}
	mustStoreTurn(t, ctx, db.Store, ownerB, foreignMiddle)

	rootID := root.id
	if _, err := db.Store.CreateResponse(ctx, store.NewResponse{
		ID: head.id, OwnerID: ownerA, Model: "test-model", Status: store.StatusCompleted,
		PreviousResponseID: &rootID,
	}); err != nil {
		t.Fatalf("CreateResponse(head): %v", err)
	}
	mustStoreTurn(t, ctx, db.Store, ownerA, head)

	opts := failOnDrift(t)
	rootMessages := translate.RenderMessages(root.historyItems(), opts)
	rootBody, err := translate.MarshalMessages(rootMessages)
	if err != nil {
		t.Fatalf("MarshalMessages(root): %v", err)
	}
	if err := db.Store.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: root.id, Kind: store.BlobSnapshot,
		Body: store.CompressBlob(true, nil, rootBody), RawLen: int32(len(rootBody)),
		PromptHash: translate.PromptHash(rootMessages),
	}); err != nil {
		t.Fatalf("PutPrefixBlob(root): %v", err)
	}

	throughForeign := translate.AppendMessages(rootMessages, foreignMiddle.historyItems(), opts)
	foreignDelta := throughForeign[len(rootMessages):]
	foreignBody, err := translate.MarshalMessages(foreignDelta)
	if err != nil {
		t.Fatalf("MarshalMessages(foreignMiddle delta): %v", err)
	}
	if err := db.Store.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: foreignMiddle.id, Kind: store.BlobDelta, ParentID: &rootID,
		Body: store.CompressBlob(true, nil, foreignBody), RawLen: int32(len(foreignBody)),
		PromptHash: translate.PromptHash(throughForeign),
	}); err != nil {
		t.Fatalf("PutPrefixBlob(foreignMiddle): %v", err)
	}

	throughHead := translate.AppendMessages(throughForeign, head.historyItems(), opts)
	headDelta := throughHead[len(throughForeign):]
	headBody, err := translate.MarshalMessages(headDelta)
	if err != nil {
		t.Fatalf("MarshalMessages(head delta): %v", err)
	}
	foreignMiddleID := foreignMiddle.id
	if err := db.Store.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: head.id, Kind: store.BlobDelta, ParentID: &foreignMiddleID,
		Body: store.CompressBlob(true, nil, headBody), RawLen: int32(len(headBody)),
		PromptHash: translate.PromptHash(throughHead),
	}); err != nil {
		t.Fatalf("PutPrefixBlob(head): %v", err)
	}

	// Setup check: the fixture only proves anything about mid-chain
	// checking if the blob chain's own apply order really does put the
	// foreign response second of three, between two of ownerA's own -
	// otherwise a resort bug elsewhere could silently turn this back into
	// the root-position case the sibling test already covers.
	blobs, err := db.Store.WalkPrefixChain(ctx, head.id, 50)
	if err != nil {
		t.Fatalf("setup check: WalkPrefixChain: %v", err)
	}
	if len(blobs) != 3 || blobs[0].ResponseID != root.id || blobs[1].ResponseID != foreignMiddle.id || blobs[2].ResponseID != head.id {
		got := make([]string, len(blobs))
		for i, b := range blobs {
			got[i] = b.ResponseID
		}
		t.Fatalf("setup check: WalkPrefixChain apply order = %v, want [%s, %s, %s] (owned root, foreign middle, owned head): this fixture proves nothing about mid-chain checking until the foreign response actually sits in the middle", got, root.id, foreignMiddle.id, head.id)
	}

	headID := head.id
	got, err := s.resolveHistory(ctx, ownerA, &headID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	if got.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = true, want false: the prefix chain's own middle entry belongs to a different owner and must be refused, even with a legitimate id on both sides of it")
	}

	gotBytes, err := translate.MarshalMessages(got.Messages)
	if err != nil {
		t.Fatalf("MarshalMessages(got): %v", err)
	}
	if bytes.Contains(gotBytes, []byte("ownerB")) {
		t.Fatalf("resolveHistory result contains ownerB's own content from the middle of the chain, a cross-tenant leak: %s", gotBytes)
	}

	want := translate.RenderMessages(chainHistoryItems([]fixtureTurn{root, head}), chainRenderOptions([]fixtureTurn{root, head}, failOnDrift(t)))
	wantBytes, err := translate.MarshalMessages(want)
	if err != nil {
		t.Fatalf("MarshalMessages(want): %v", err)
	}
	if string(gotBytes) != string(wantBytes) {
		t.Fatalf("items fallback after a mid-chain tenant-boundary blob diverged from a clean render of ownerA's own real chain:\ngot  %s\nwant %s", gotBytes, wantBytes)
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
		Body:       store.CompressBlob(true, nil, orphanBody),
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

// TestRebuildFromPrefixEnforcesMaxHistoryItemsBoundTooWithATruthfulError
// pins that MaxHistoryItems fails a conversation past it the same way
// regardless of which path serves it, against the SAME unit
// TestRebuildFromItemsEnforcesMaxHistoryItemsBoundWithATruthfulError checks
// above: real stored rows, not the rendered message count a real,
// hash-verified prefix chain would otherwise happily serve without ever
// reading a row. A bound checked against message count on this path and
// row count on the other would let the two paths disagree on the exact
// same conversation whenever rendering collapses several rows into one
// message; TestWarmAndColdPathsAgreeOnMaxHistoryItemsForTheSameConversation
// pins that specific case directly.
func TestRebuildFromPrefixEnforcesMaxHistoryItemsBoundTooWithATruthfulError(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-max-items-prefix"

	turns := standardConversation("maxitems-prefix")
	mustStoreChain(t, ctx, db.Store, owner, turns)
	mustWritePrefixChain(t, ctx, db.Store, turns, failOnDrift(t))
	headID := turns[len(turns)-1].id

	totalItems := 0
	for _, ft := range turns {
		totalItems += len(ft.input) + len(ft.output)
	}

	s := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: totalItems - 1, PrefixWalkDepth: 50})
	_, err := s.resolveHistory(ctx, owner, &headID)
	if !errors.Is(err, errHistoryBoundExceeded) {
		t.Fatalf("resolveHistory (prefix path, one under the bound) err = %v, want errHistoryBoundExceeded", err)
	}

	sExact := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: totalItems, PrefixWalkDepth: 50})
	got, err := sExact.resolveHistory(ctx, owner, &headID)
	if err != nil {
		t.Fatalf("resolveHistory (prefix path, exactly at the bound) = %v, want success", err)
	}
	if !got.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = false, want true: a real, hash-verified prefix chain was written and the bound was not actually exceeded")
	}
}

// TestWarmAndColdPathsAgreeOnMaxHistoryItemsForTheSameConversation is the
// acceptance test for enforcing MaxHistoryItems in one unit on both paths.
// standardConversation's own root turn renders its reasoning-plus-two-calls
// output as one assistant message from three stored rows, and its leading
// Instructions message renders from a column, not a row at all - between
// them the fixture's real row count is provably higher than its rendered
// message count, which is exactly the shape that would let the two paths
// disagree if the bound were compared against message count on the fast
// path and row count on the slow one: the identical conversation would be
// accepted or rejected depending only on which path happened to serve it.
// This drives the exact
// same stored chain through both paths - one with a real, hash-verified
// prefix chain, one forced through items by never writing one - at a bound
// set to each side of the gap, and asserts the two paths answer identically
// every time: both reject one under the true row count, both succeed
// exactly at it.
func TestWarmAndColdPathsAgreeOnMaxHistoryItemsForTheSameConversation(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-warm-cold-bound"

	warmTurns := standardConversation("warm-cold-warm")
	mustStoreChain(t, ctx, db.Store, owner, warmTurns)
	mustWritePrefixChain(t, ctx, db.Store, warmTurns, failOnDrift(t))
	warmHeadID := warmTurns[len(warmTurns)-1].id

	coldTurns := standardConversation("warm-cold-cold")
	mustStoreChain(t, ctx, db.Store, owner, coldTurns)
	coldHeadID := coldTurns[len(coldTurns)-1].id

	totalItems := 0
	for _, ft := range warmTurns {
		totalItems += len(ft.input) + len(ft.output)
	}
	renderedMessages := len(translate.RenderMessages(chainHistoryItems(warmTurns), chainRenderOptions(warmTurns, failOnDrift(t))))

	// Setup check: the fixture only proves anything about unit agreement if
	// its real row count and its rendered message count actually differ, and
	// specifically if the row count is the larger of the two - otherwise a
	// bound sitting between them would not distinguish "checked against
	// messages" from "checked against rows" at all.
	if renderedMessages >= totalItems {
		t.Fatalf("setup check: standardConversation renders %d messages from %d stored rows; want strictly fewer messages than rows, or this fixture proves nothing about which unit the bound uses", renderedMessages, totalItems)
	}

	atMessageCountOnly := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: renderedMessages, PrefixWalkDepth: 50})
	_, warmErr := atMessageCountOnly.resolveHistory(ctx, owner, &warmHeadID)
	_, coldErr := atMessageCountOnly.resolveHistory(ctx, owner, &coldHeadID)
	if (warmErr == nil) != (coldErr == nil) {
		t.Fatalf("MaxHistoryItems=%d (the rendered message count, one below the real row count): warm path err=%v, cold path err=%v - the two paths must agree", renderedMessages, warmErr, coldErr)
	}
	if warmErr == nil {
		t.Fatalf("MaxHistoryItems=%d: both paths succeeded, want both to reject: the real row count (%d) exceeds this bound", renderedMessages, totalItems)
	}
	if !errors.Is(warmErr, errHistoryBoundExceeded) || !errors.Is(coldErr, errHistoryBoundExceeded) {
		t.Fatalf("MaxHistoryItems=%d: want errHistoryBoundExceeded on both paths, got warm=%v cold=%v", renderedMessages, warmErr, coldErr)
	}

	atRowCount := New(Deps{Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: totalItems, PrefixWalkDepth: 50})
	warmAtRows, warmErr := atRowCount.resolveHistory(ctx, owner, &warmHeadID)
	coldAtRows, coldErr := atRowCount.resolveHistory(ctx, owner, &coldHeadID)
	if warmErr != nil || coldErr != nil {
		t.Fatalf("MaxHistoryItems=%d (the real row count): want both paths to succeed, got warm=%v cold=%v", totalItems, warmErr, coldErr)
	}
	if !warmAtRows.FromPrefix {
		t.Fatal("warm path: FromPrefix = false, want true (a real, hash-verified prefix chain was written for this conversation)")
	}
	if coldAtRows.FromPrefix {
		t.Fatal("cold path: FromPrefix = true, want false (no prefix blob was ever written for this conversation)")
	}
	// warmTurns and coldTurns are two independently stored conversations,
	// not one shared conversation two paths replay - each response id and
	// call id is minted fresh per prefix (mustStoreChain/standardConversation
	// cannot share a primary key across them), so their rendered bytes
	// legitimately differ in those literal strings. What must agree is the
	// shape both bound checks are actually measuring: the same structure,
	// built from standardConversation the same way, produces the same
	// message count on both paths.
	if len(warmAtRows.Messages) != len(coldAtRows.Messages) {
		t.Fatalf("warm rendered %d messages, cold rendered %d, want equal: both are standardConversation's own shape", len(warmAtRows.Messages), len(coldAtRows.Messages))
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

// TestRebuildFromItemsWiresUnknownRoleButNotUnknownItemType covers two
// callbacks with opposite expectations on the exact same rebuild, not one:
// OnUnknownRole must still be wired here, the same as it always was, but
// OnUnknownItem must NOT be - see history.go's own rebuildFromItems call
// site for why unknown_item_type_total counts an item's one true arrival
// (decodeCreate's ParseInput, the moment a live request first introduces
// it) and must stay unaffected by a later rebuild replaying the same
// already-counted item with nothing new having arrived. This fixture seeds
// its rows directly into storage rather than through a live create
// request, the same way this whole file's other rebuildFromItems tests do,
// so the mcp_call item here was never counted at arrival either: a real
// deployment can only ever reach a rebuild with an item that already went
// through decodeCreate once, which this synthetic setup, by construction,
// never did.
func TestRebuildFromItemsWiresUnknownRoleButNotUnknownItemType(t *testing.T) {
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

	// Both futureRole and "mcp_call" are outside obs's own bounded
	// vocabularies (see obs.CountUnknownRole/CountUnknownItemType), so
	// either counter, if it moves at all, moves under the bounded "other"
	// label rather than its own raw string.
	roleLabels := map[string]string{"role": "other"}
	itemLabels := map[string]string{"type": "other"}
	roleBefore := obstest.CounterValue(t, "unknown_role_total", roleLabels)
	itemBefore := obstest.CounterValue(t, "unknown_item_type_total", itemLabels)

	got, err := s.resolveHistory(ctx, owner, &headID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	// The user message is the only item this fixture expects rendered;
	// the unrecognised role and the unmodelled item type must both drop
	// out of the message array rather than appear on the wire.
	if len(got.Messages) != 1 || got.Messages[0].Role != translate.ChatRoleUser {
		t.Fatalf("resolveHistory.Messages = %+v, want exactly one user message", got.Messages)
	}

	roleAfter := obstest.CounterValue(t, "unknown_role_total", roleLabels)
	if roleAfter != roleBefore+1 {
		t.Fatalf("unknown_role_total{role=other} = %v, want %v: rebuildFromItems must wire OnUnknownRole", roleAfter, roleBefore+1)
	}
	itemAfter := obstest.CounterValue(t, "unknown_item_type_total", itemLabels)
	if itemAfter != itemBefore {
		t.Fatalf("unknown_item_type_total{type=other} = %v, want unchanged at %v: rebuildFromItems must not wire OnUnknownItem, or a cold rebuild would recount an item every time it replays with no new arrival", itemAfter, itemBefore)
	}
}

// TestRebuildFromItemsWiresOnUnknownCallIDMetric pins that a dropped ghost
// call result is counted, not merely absent: render.go's Turn boundary
// rules state as a contract that every item this function discards is
// reported through exactly one of its three drift callbacks, "nothing is
// ever dropped silently" - and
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

// --- the two size metrics must not read backwards ---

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
		t.Fatal("resolveHistory.Items = 0 on the items path, want the rendered message count")
	}
	// The items path must report the same unit the prefix path does: the
	// rendered message count, not standardConversation's own raw stored-row
	// count (reasoning items collapse into fewer rendered messages than
	// stored rows for this fixture, so the two numbers genuinely differ -
	// see TestPrefixAndItemRebuildAgreeByteForByte for the exact counts).
	if viaItems.Items != len(viaItems.Messages) {
		t.Fatalf("resolveHistory.Items = %d, want %d (len(Messages)): the items path must report the same unit the prefix path does", viaItems.Items, len(viaItems.Messages))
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

// --- replay proved through the real HTTP layer, against a fake upstream
// that keeps what it actually received ---

// recordingUpstream stands up a fresh fakeupstream.Server behind a real
// upstream.Client, via newFakeUpstream (harness_integration_test.go), and
// hands back the fake itself alongside it. fakeupstream.Server already
// keeps every request body it actually served (Requests/LastRequest); this
// is the one source of truth the tests below compare against - what a real
// HTTP round trip put on the wire, never what createSync or persist merely
// intended to send.
func recordingUpstream(t testing.TB) (*upstream.Client, *fakeupstream.Server) {
	t.Helper()
	fake := fakeupstream.Default()
	client := newFakeUpstream(t, fake.ServeHTTP)
	return client, fake
}

// decodeSentMessages reads the "messages" field a /v1/chat/completions upstream
// request body carries out of one recorded fakeupstream.Request's own Body -
// the literal bytes a real HTTP round trip sent, never t.Messages or
// anything else the code under test itself computed.
func decodeSentMessages(t testing.TB, body json.RawMessage) []translate.ChatMessage {
	t.Helper()
	var sent struct {
		Messages []translate.ChatMessage `json:"messages"`
	}
	if err := json.Unmarshal(body, &sent); err != nil {
		t.Fatalf("decode upstream request body: %v (raw=%s)", err, body)
	}
	return sent.Messages
}

// TestSecondTurnReplaysTheFirst drives two turns through the real HTTP
// create endpoint - s.Handler(), never resolveHistory or createSync called
// directly - and reads the second turn's own upstream request body back off
// recordingUpstream's own log: the actual bytes a real fake upstream
// received, not a copy of the request-building path re-run in isolation.
// Waiting for the first turn's own prefix blob to land as a snapshot before
// posting the follow-up is what makes the second turn's own history
// resolution exercise finishTurn's real detached persistence write, rather
// than racing it and passing only because items happened to still be there
// as a fallback.
func TestSecondTurnReplaysTheFirst(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	up, fake := recordingUpstream(t)
	s := newIntegrationServer(t, db.Store, up)
	h := s.Handler()

	const firstQuestion = "What is the capital of France?"
	const secondQuestion = "And what is its population?"
	const scriptedAnswer = "Hello" // fakeupstream's own textScenario fixture, not read off any response.

	firstBody := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelText, firstQuestion)
	rec1 := doJSON(t, h, http.MethodPost, "/v1/responses", firstBody, testBearer)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first turn status = %d, want 200 (body=%s)", rec1.Code, rec1.Body.String())
	}
	var resp1 translate.Response
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode first response: %v", err)
	}

	waitFor(t, func() bool {
		blob, err := db.Store.GetPrefixBlob(ctx, resp1.ID)
		return err == nil && blob.Kind == store.BlobSnapshot
	})
	blob1, err := db.Store.GetPrefixBlob(ctx, resp1.ID)
	if err != nil {
		t.Fatalf("GetPrefixBlob(first turn): %v", err)
	}
	if blob1.Kind != store.BlobSnapshot {
		t.Fatalf("first turn's own prefix blob kind = %v, want %v: a root turn always snapshots", blob1.Kind, store.BlobSnapshot)
	}

	secondBody := fmt.Sprintf(`{"model":%q,"store":true,"previous_response_id":%q,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelText, resp1.ID, secondQuestion)
	rec2 := doJSON(t, h, http.MethodPost, "/v1/responses", secondBody, testBearer)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second turn status = %d, want 200 (body=%s)", rec2.Code, rec2.Body.String())
	}
	var resp2 translate.Response
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode second response: %v", err)
	}
	if resp2.PreviousResponseID == nil || *resp2.PreviousResponseID != resp1.ID {
		t.Fatalf("second response PreviousResponseID = %v, want %q", resp2.PreviousResponseID, resp1.ID)
	}

	requests := fake.Requests()
	if len(requests) != 2 {
		t.Fatalf("fake upstream received %d requests, want 2", len(requests))
	}

	got := decodeSentMessages(t, requests[1].Body)
	want := translate.ConcatMessages(
		translate.RenderMessages([]translate.HistoryItem{
			{Item: fxMsg(translate.ChatRoleUser, firstQuestion)},
			{Item: fxMsg(translate.ChatRoleAssistant, scriptedAnswer)},
		}, translate.RenderOptions{}),
		translate.RenderMessages([]translate.HistoryItem{
			{Item: fxMsg(translate.ChatRoleUser, secondQuestion)},
		}, translate.RenderOptions{}),
	)
	wantBytes, err := translate.MarshalMessages(want)
	if err != nil {
		t.Fatalf("MarshalMessages(want): %v", err)
	}
	gotBytes, err := translate.MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages(got): %v", err)
	}
	if !bytes.Equal(wantBytes, gotBytes) {
		t.Fatalf("second turn's own upstream request body diverged from the first turn's own conversation plus its new input:\ngot  %s\nwant %s", gotBytes, wantBytes)
	}

	// The byte comparison above already proves the new input is the LAST
	// element (it is the tail of the exact array just compared whole), but
	// this states plainly, independent of that comparison, the three roles
	// the upstream must have seen: first user, an assistant reply, the new
	// user input last.
	if len(got) != 3 {
		t.Fatalf("second turn's own upstream request carried %d messages, want 3", len(got))
	}
	if got[0].Role != translate.ChatRoleUser || got[1].Role != translate.ChatRoleAssistant || got[2].Role != translate.ChatRoleUser {
		t.Fatalf("second turn's own upstream request roles = [%s, %s, %s], want [user, assistant, user]", got[0].Role, got[1].Role, got[2].Role)
	}

	// Ground truth for WHY, not merely THAT: the follow-up's own history
	// resolution actually took the fast, prefix-reuse path, not a fallback
	// that happened to render the same bytes by coincidence.
	full, err := s.resolveHistory(ctx, testOwner, &resp1.ID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	if !full.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = false, want true: the first turn's own prefix blob was confirmed a snapshot above")
	}
}

// TestPrefixAndItemRebuildAgree closes a gap
// TestPrefixAndItemRebuildAgreeByteForByte's own fixture cannot:
// mustWritePrefixChain writes its prefix blobs directly through
// st.PutPrefixBlob, using the same rendering calls savePrefix itself uses
// but never savePrefix's own code path or a real finishTurn run. Here the
// chain under test is whatever a real two-turn conversation - an
// Instructions root turn, an upstream tool call answered by the client's
// own next turn - actually produced through the real HTTP handler,
// openTurn/finishTurn/savePrefix included, so resolveHistory's own
// FromPrefix answer and rebuildFromItems's own independent read of the same
// rows are checked against each other on the genuine path, not a stand-in
// for it.
func TestPrefixAndItemRebuildAgree(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	up, _ := recordingUpstream(t)
	s := newIntegrationServer(t, db.Store, up)
	h := s.Handler()

	const instructions = "Respond as a terse weather assistant."
	const question = "What is the weather like in Paris right now?"
	const toolOutput = "58F and sunny in Paris"

	firstBody := fmt.Sprintf(`{"model":%q,"store":true,"instructions":%q,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelTools, instructions, question)
	rec1 := doJSON(t, h, http.MethodPost, "/v1/responses", firstBody, testBearer)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first turn status = %d, want 200 (body=%s)", rec1.Code, rec1.Body.String())
	}
	var resp1 translate.Response
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode first response: %v", err)
	}
	var callID string
	for _, item := range resp1.Output {
		if item.Type == translate.ItemTypeFunctionCall && item.FunctionCall != nil {
			callID = item.FunctionCall.CallID
		}
	}
	if callID == "" {
		t.Fatalf("first response carried no function_call item, want the scripted tool call: output=%+v", resp1.Output)
	}

	waitFor(t, func() bool {
		blob, err := db.Store.GetPrefixBlob(ctx, resp1.ID)
		return err == nil && blob.Kind == store.BlobSnapshot
	})

	secondBody := fmt.Sprintf(`{"model":%q,"store":true,"previous_response_id":%q,"input":[{"type":"function_call_output","call_id":%q,"output":%q}]}`,
		fakeupstream.ModelTools, resp1.ID, callID, toolOutput)
	rec2 := doJSON(t, h, http.MethodPost, "/v1/responses", secondBody, testBearer)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second turn status = %d, want 200 (body=%s)", rec2.Code, rec2.Body.String())
	}
	var resp2 translate.Response
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode second response: %v", err)
	}

	waitFor(t, func() bool {
		blob, err := db.Store.GetPrefixBlob(ctx, resp2.ID)
		return err == nil && blob.Kind == store.BlobDelta
	})
	blob2, err := db.Store.GetPrefixBlob(ctx, resp2.ID)
	if err != nil {
		t.Fatalf("GetPrefixBlob(second turn): %v", err)
	}
	if blob2.Kind != store.BlobDelta {
		t.Fatalf("second turn's own prefix blob kind = %v, want %v: chain length 1 is well under SnapshotInterval, or this test is not exercising delta reconstruction at all", blob2.Kind, store.BlobDelta)
	}

	chain := mustWalkResponseChain(t, ctx, db.Store, testOwner, resp2.ID, 50)

	viaPrefix, err := s.rebuildFromPrefix(ctx, chain)
	if err != nil {
		t.Fatalf("rebuildFromPrefix: %v", err)
	}
	if !viaPrefix.FromPrefix {
		t.Fatal("rebuildFromPrefix.FromPrefix = false, want true: a real, hash-verified two-turn prefix chain was just written through the real HTTP handler")
	}

	viaItemsMessages, _, err := s.rebuildFromItems(ctx, testOwner, chain)
	if err != nil {
		t.Fatalf("rebuildFromItems: %v", err)
	}

	prefixBytes, err := translate.MarshalMessages(viaPrefix.Messages)
	if err != nil {
		t.Fatalf("MarshalMessages(prefix path): %v", err)
	}
	itemsBytes, err := translate.MarshalMessages(viaItemsMessages)
	if err != nil {
		t.Fatalf("MarshalMessages(items path): %v", err)
	}
	if !bytes.Equal(prefixBytes, itemsBytes) {
		t.Fatalf("prefix and items rebuild diverged over a real HTTP-produced chain:\nprefix %s\nitems  %s", prefixBytes, itemsBytes)
	}

	full, err := s.resolveHistory(ctx, testOwner, &resp2.ID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	if !full.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = false, want true")
	}
	fullBytes, err := translate.MarshalMessages(full.Messages)
	if err != nil {
		t.Fatalf("MarshalMessages(resolveHistory): %v", err)
	}
	if !bytes.Equal(fullBytes, prefixBytes) {
		t.Fatalf("resolveHistory diverged from rebuildFromPrefix's own bytes:\nresolveHistory %s\nrebuildFromPrefix %s", fullBytes, prefixBytes)
	}

	// Setup check: this fixture only proves the byte comparison above is not
	// vacuous if the rendered conversation really does carry the Instructions
	// message, the assistant's own tool call, and its answer - not merely a
	// user/assistant text pair a trivial two-turn exchange would also
	// produce identically on both paths.
	var decoded []translate.ChatMessage
	if err := json.Unmarshal(itemsBytes, &decoded); err != nil {
		t.Fatalf("Unmarshal rendered conversation: %v", err)
	}
	if len(decoded) < 4 {
		t.Fatalf("rendered conversation has only %d messages, want at least 4 (system, user, assistant tool-call, tool result): this property is meant to exercise a real tool-calling turn, not a trivial exchange", len(decoded))
	}
	if decoded[0].Role != translate.ChatRoleSystem {
		t.Fatalf("rendered conversation's first message has role %q, want %q (the Instructions message)", decoded[0].Role, translate.ChatRoleSystem)
	}
	var haveTool bool
	for _, m := range decoded {
		if m.Role == translate.ChatRoleTool {
			haveTool = true
		}
	}
	if !haveTool {
		t.Fatal("rendered conversation carries no tool-role message, want the tool call's own answer rendered")
	}
}

// TestForeignPreviousResponseIdIs404 drives the real create endpoint, not
// resolveHistory directly: a second tenant naming the first tenant's own
// response id as previous_response_id must get 404 before generation ever
// starts - proven here by the fake upstream never receiving that request at
// all, not merely by the HTTP status - and the first tenant's own row must
// read back untouched afterward. A version that instead silently started a
// brand-new, empty conversation for the second tenant (rather than a hard
// failure) would look like a model regression to whoever debugged it, not
// like an access-control decision, which is why this checks that nothing
// was generated at all, not only the status code.
func TestForeignPreviousResponseIdIs404(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	up, fake := recordingUpstream(t)
	s := newIntegrationServer(t, db.Store, up)
	h := s.Handler()

	id := createOneTurn(t, h)
	waitFor(t, func() bool {
		got, err := db.Store.GetResponse(ctx, testOwner, id)
		return err == nil && got.Status == store.StatusCompleted
	})

	body := fmt.Sprintf(`{"model":%q,"store":true,"previous_response_id":%q,"input":[{"role":"user","content":"a different tenant's own follow-up"}]}`,
		fakeupstream.ModelText, id)
	rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, otherBearer)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusNotFound, rec.Body.String())
	}
	var env ErrorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if env.Error.Param != nil {
		t.Fatalf("error.param = %q, want null: a foreign id carries no field-specific signal, the same shape a genuinely missing one gets", *env.Error.Param)
	}

	if got := fake.RequestCount(); got != 1 {
		t.Fatalf("fake upstream received %d requests, want exactly 1 (only the first tenant's own root turn): the rejected cross-tenant request must never reach the upstream", got)
	}

	still, err := db.Store.GetResponse(ctx, testOwner, id)
	if err != nil {
		t.Fatalf("GetResponse(testOwner, %s) after the foreign attempt: %v", id, err)
	}
	if still.Status != store.StatusCompleted {
		t.Fatalf("testOwner's own row Status = %q after the foreign attempt, want %q: untouched", still.Status, store.StatusCompleted)
	}
}

// --- WalkPrefixChain must never fan out ---

// TestOneBlobPerResponse proves WalkPrefixChain's own recursive walk visits
// each response in the chain exactly once: a fan-out bug in the recursive
// query - a join that widens instead of following a single parent_id per
// step - would show up here as either a wrong length or a response id
// repeated in the result, not merely as wrong rendered bytes the way a
// rendering-layer bug would surface.
func TestOneBlobPerResponse(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-one-blob-per-response"

	turns := standardConversation("oneblob")
	mustStoreChain(t, ctx, db.Store, owner, turns)
	mustWritePrefixChain(t, ctx, db.Store, turns, failOnDrift(t))
	headID := turns[len(turns)-1].id

	blobs, err := db.Store.WalkPrefixChain(ctx, headID, 50)
	if err != nil {
		t.Fatalf("WalkPrefixChain: %v", err)
	}
	if len(blobs) != len(turns) {
		t.Fatalf("WalkPrefixChain returned %d blobs, want %d (one per turn): a fan-out walk would return more", len(blobs), len(turns))
	}

	seen := make(map[string]int, len(blobs))
	order := make([]string, len(blobs))
	for i, b := range blobs {
		seen[b.ResponseID]++
		order[i] = b.ResponseID
	}
	for id, count := range seen {
		if count != 1 {
			t.Fatalf("WalkPrefixChain returned response %q %d times, want exactly once: order=%v", id, count, order)
		}
	}

	wantOrder := make([]string, len(turns))
	for i, ft := range turns {
		wantOrder[i] = ft.id
	}
	if len(order) != len(wantOrder) {
		t.Fatalf("WalkPrefixChain response id order = %v, want %v", order, wantOrder)
	}
	for i := range wantOrder {
		if order[i] != wantOrder[i] {
			t.Fatalf("WalkPrefixChain response id order = %v, want %v (root-first apply order)", order, wantOrder)
		}
	}

	if blobs[0].Kind != store.BlobSnapshot {
		t.Fatalf("blobs[0].Kind = %v, want %v: the root turn's own blob", blobs[0].Kind, store.BlobSnapshot)
	}
	for i := 1; i < len(blobs); i++ {
		if blobs[i].Kind != store.BlobDelta {
			t.Fatalf("blobs[%d].Kind = %v, want %v: every non-root turn's own blob", i, blobs[i].Kind, store.BlobDelta)
		}
	}
}

// --- the items fallback, a snapshot boundary, and reasoning, all forced
// through the real HTTP handler rather than a direct call ---

// newIntegrationServerWithSnapshotInterval mirrors newIntegrationServer
// (harness_integration_test.go) exactly, parameterizing only
// SnapshotInterval: a test that needs to force a real snapshot boundary
// cannot wait out productionSnapshotInterval's own 8 turns just to reach
// one and stay a fast, deterministic unit test.
func newIntegrationServerWithSnapshotInterval(t testing.TB, db *testpg.DB, up *upstream.Client, interval int) *Server {
	t.Helper()
	return New(Deps{
		Logger: testLogger(t), Auth: testAuth(t), Store: storeHandleFor(db.Store), Upstream: up,
		MaxRequestBytes:  8 << 20,
		SnapshotInterval: interval,
		MaxChainDepth:    defaultMaxChainDepth,
		MaxHistoryItems:  defaultMaxHistoryItems,
		PrefixWalkDepth:  defaultPrefixWalkDepth,
	})
}

// TestResolveHistoryFallsBackOverHTTPWhenBlobIsAbsent forces the items
// fallback through the one path that matters - a real request via
// s.Handler(), openTurn/finishTurn/savePrefix included - by deleting the
// root turn's own real prefix blob row directly, the same state a
// retention sweep or a write that silently failed would leave behind.
// Calling resolveHistory or openTurn/finishTurn directly can prove the
// fallback renders correctly once it has already been chosen, but never
// exercises the branch in production code that actually CHOOSES it under
// real request pressure - the one thing only a real request can prove.
func TestResolveHistoryFallsBackOverHTTPWhenBlobIsAbsent(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	up, fake := recordingUpstream(t)
	s := newIntegrationServer(t, db.Store, up)
	h := s.Handler()

	const firstQuestion = "What is the capital of France?"
	const secondQuestion = "And what is its population?"
	const scriptedAnswer = "Hello" // fakeupstream's own textScenario fixture, not read off any response.

	firstBody := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelText, firstQuestion)
	rec1 := doJSON(t, h, http.MethodPost, "/v1/responses", firstBody, testBearer)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first turn status = %d, want 200 (body=%s)", rec1.Code, rec1.Body.String())
	}
	var resp1 translate.Response
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode first response: %v", err)
	}

	waitFor(t, func() bool {
		blob, err := db.Store.GetPrefixBlob(ctx, resp1.ID)
		return err == nil && blob.Kind == store.BlobSnapshot
	})

	if _, err := db.Pool.Exec(ctx, "delete from prefix_blobs where response_id = $1", resp1.ID); err != nil {
		t.Fatalf("delete prefix_blobs row for %s: %v", resp1.ID, err)
	}
	if _, err := db.Store.GetPrefixBlob(ctx, resp1.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetPrefixBlob after deletion = %v, want store.ErrNotFound: setup did not actually remove the row", err)
	}

	secondBody := fmt.Sprintf(`{"model":%q,"store":true,"previous_response_id":%q,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelText, resp1.ID, secondQuestion)
	rec2 := doJSON(t, h, http.MethodPost, "/v1/responses", secondBody, testBearer)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second turn status = %d, want 200 (body=%s): a missing blob must fall back to items, never fail the request", rec2.Code, rec2.Body.String())
	}
	var resp2 translate.Response
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode second response: %v", err)
	}

	requests := fake.Requests()
	if len(requests) != 2 {
		t.Fatalf("fake upstream received %d requests, want 2", len(requests))
	}
	got := decodeSentMessages(t, requests[1].Body)
	want := translate.ConcatMessages(
		translate.RenderMessages([]translate.HistoryItem{
			{Item: fxMsg(translate.ChatRoleUser, firstQuestion)},
			{Item: fxMsg(translate.ChatRoleAssistant, scriptedAnswer)},
		}, translate.RenderOptions{}),
		translate.RenderMessages([]translate.HistoryItem{
			{Item: fxMsg(translate.ChatRoleUser, secondQuestion)},
		}, translate.RenderOptions{}),
	)
	wantBytes, err := translate.MarshalMessages(want)
	if err != nil {
		t.Fatalf("MarshalMessages(want): %v", err)
	}
	gotBytes, err := translate.MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages(got): %v", err)
	}
	if !bytes.Equal(wantBytes, gotBytes) {
		t.Fatalf("items fallback over real HTTP, forced by a genuinely absent blob, diverged from a clean render:\ngot  %s\nwant %s", gotBytes, wantBytes)
	}

	// Ground truth for WHY: resolveHistory must actually have taken the
	// items path for this follow-up, not merely produced the same bytes by
	// coincidence.
	full, err := s.resolveHistory(ctx, testOwner, &resp1.ID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	if full.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = true, want false: the first turn's own prefix blob was deleted above")
	}

	// The fallback turn's own new write must still be a fresh snapshot, not
	// a delta against a parent it has no real, hash-verified prefix
	// relationship to: an items-served turn's own PrefixChainLen is always
	// 0, which trivially satisfies "< SnapshotInterval", so the gate that
	// stops it writing a delta is FromPrefix alone, not the interval check.
	waitFor(t, func() bool {
		_, err := db.Store.GetPrefixBlob(ctx, resp2.ID)
		return err == nil
	})
	blob2, err := db.Store.GetPrefixBlob(ctx, resp2.ID)
	if err != nil {
		t.Fatalf("GetPrefixBlob(second turn): %v", err)
	}
	if blob2.Kind != store.BlobSnapshot {
		t.Fatalf("second turn's own new prefix blob kind = %v, want %v: an items-fallback turn must always write a fresh snapshot, never a delta", blob2.Kind, store.BlobSnapshot)
	}
}

// TestResolveHistoryFallsBackOverHTTPWhenSingleSnapshotHashIsCorrupted
// covers a chain length no other hash test in this module reaches:
// TestResolveHistoryFallsBackAndCountsMismatchOnCorruptPromptHash corrupts
// the head of a THREE-blob chain (standardConversation), never the
// single-blob case - a root turn replaying off nothing but its own
// snapshot, the very first follow-up in any conversation. A hash check that
// special-cased "the chain is exactly one blob" as "trust it without
// comparing hashes" would still pass every other hash test in this module
// while silently accepting a corrupted root. This also forces the same
// items fallback as the test above, this time through the hash-mismatch
// gate rather than a missing row, over a real HTTP round trip.
func TestResolveHistoryFallsBackOverHTTPWhenSingleSnapshotHashIsCorrupted(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	up, fake := recordingUpstream(t)
	s := newIntegrationServer(t, db.Store, up)
	h := s.Handler()

	const firstQuestion = "What is the capital of France?"
	const secondQuestion = "And what is its population?"
	const scriptedAnswer = "Hello" // fakeupstream's own textScenario fixture, not read off any response.

	firstBody := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelText, firstQuestion)
	rec1 := doJSON(t, h, http.MethodPost, "/v1/responses", firstBody, testBearer)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first turn status = %d, want 200 (body=%s)", rec1.Code, rec1.Body.String())
	}
	var resp1 translate.Response
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode first response: %v", err)
	}

	waitFor(t, func() bool {
		blob, err := db.Store.GetPrefixBlob(ctx, resp1.ID)
		return err == nil && blob.Kind == store.BlobSnapshot
	})

	head, err := db.Store.GetPrefixBlob(ctx, resp1.ID)
	if err != nil {
		t.Fatalf("GetPrefixBlob: %v", err)
	}
	corrupted := append([]byte(nil), head.PromptHash...)
	corrupted[0] ^= 0xFF
	if err := db.Store.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: resp1.ID, Kind: head.Kind, ParentID: head.ParentID,
		Body: head.Body, RawLen: head.RawLen, PromptHash: corrupted,
	}); err != nil {
		t.Fatalf("PutPrefixBlob(corrupted hash): %v", err)
	}

	before := obstest.CounterValue(t, "prompt_hash_mismatch_total", nil)

	secondBody := fmt.Sprintf(`{"model":%q,"store":true,"previous_response_id":%q,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelText, resp1.ID, secondQuestion)
	rec2 := doJSON(t, h, http.MethodPost, "/v1/responses", secondBody, testBearer)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second turn status = %d, want 200 (body=%s): a corrupted single-snapshot chain must fall back to items, never fail the request", rec2.Code, rec2.Body.String())
	}
	var resp2 translate.Response
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode second response: %v", err)
	}

	requests := fake.Requests()
	if len(requests) != 2 {
		t.Fatalf("fake upstream received %d requests, want 2", len(requests))
	}
	got := decodeSentMessages(t, requests[1].Body)
	want := translate.ConcatMessages(
		translate.RenderMessages([]translate.HistoryItem{
			{Item: fxMsg(translate.ChatRoleUser, firstQuestion)},
			{Item: fxMsg(translate.ChatRoleAssistant, scriptedAnswer)},
		}, translate.RenderOptions{}),
		translate.RenderMessages([]translate.HistoryItem{
			{Item: fxMsg(translate.ChatRoleUser, secondQuestion)},
		}, translate.RenderOptions{}),
	)
	wantBytes, err := translate.MarshalMessages(want)
	if err != nil {
		t.Fatalf("MarshalMessages(want): %v", err)
	}
	gotBytes, err := translate.MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages(got): %v", err)
	}
	if !bytes.Equal(wantBytes, gotBytes) {
		t.Fatalf("items fallback over real HTTP, forced by a corrupted single-snapshot hash, diverged from a clean render (a version that trusted the corrupted root would send the tampered bytes instead):\ngot  %s\nwant %s", gotBytes, wantBytes)
	}

	after := obstest.CounterValue(t, "prompt_hash_mismatch_total", nil)
	if after != before+1 {
		t.Fatalf("prompt_hash_mismatch_total = %v, want exactly %v (one mismatch, not zero and not more than one)", after, before+1)
	}

	full, err := s.resolveHistory(ctx, testOwner, &resp1.ID)
	if err != nil {
		t.Fatalf("resolveHistory: %v", err)
	}
	if full.FromPrefix {
		t.Fatal("resolveHistory.FromPrefix = true, want false: the root's own single-blob chain has a corrupted hash")
	}

	waitFor(t, func() bool {
		_, err := db.Store.GetPrefixBlob(ctx, resp2.ID)
		return err == nil
	})
	blob2, err := db.Store.GetPrefixBlob(ctx, resp2.ID)
	if err != nil {
		t.Fatalf("GetPrefixBlob(second turn): %v", err)
	}
	if blob2.Kind != store.BlobSnapshot {
		t.Fatalf("second turn's own new prefix blob kind = %v, want %v: an items-fallback turn must always write a fresh snapshot, never a delta", blob2.Kind, store.BlobSnapshot)
	}
}

// TestConversationCrossesASnapshotBoundaryReplayingByteForByteThroughRealHTTP
// drives six real turns through s.Handler() with SnapshotInterval=3, so the
// sequence of prefix blob kinds is snapshot, delta, delta, SNAPSHOT (the
// boundary), delta, delta - two deltas accumulate before the first
// boundary, a fresh snapshot is written exactly at it, and two more deltas
// accumulate riding that SECOND snapshot, including the turn immediately
// after the boundary (turn 5), which no test anywhere in this package
// previously opened. Every one of the six turns' own upstream request body
// is compared byte for byte against an independently rendered expectation,
// not merely the boundary turn's own blob Kind the way the closest
// pre-existing test (persist_integration_test.go,
// TestSavePrefixSnapshotDeltaSnapshotSequenceIsWalkableEndToEnd, driven
// directly rather than over HTTP) does. The root turn also carries a real
// Instructions field and every turn is a plain new question, never a tool
// output: an instructions-bearing, pure-text, multi-turn fast-path
// conversation actually driven over HTTP, distinct from
// TestPrefixAndItemRebuildAgree's own tool-output-shaped follow-up and
// TestSecondTurnReplaysTheFirst's own instructions-free one - each of those
// two proves its own property only in the absence of the other's hazard,
// so a dropped Instructions message on an ordinary text follow-up, several
// turns deep past a snapshot boundary, would have nothing here to catch it
// without this test.
func TestConversationCrossesASnapshotBoundaryReplayingByteForByteThroughRealHTTP(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	up, fake := recordingUpstream(t)
	s := newIntegrationServerWithSnapshotInterval(t, db, up, 3)
	h := s.Handler()

	const instructions = "Answer every question in exactly one short sentence."
	const scriptedAnswer = "Hello" // fakeupstream's own textScenario fixture, not read off any response.
	questions := []string{
		"What is the capital of France?",
		"And what is its population?",
		"Which river runs through it?",
		"What about its most famous museum?",
		"Who designed the glass pyramid there?",
		"When was that pyramid completed?",
	}
	wantKinds := []store.BlobKind{
		store.BlobSnapshot, store.BlobDelta, store.BlobDelta,
		store.BlobSnapshot, store.BlobDelta, store.BlobDelta,
	}

	turns := make([]fixtureTurn, len(questions))
	for i, q := range questions {
		turns[i] = fixtureTurn{
			id:     fmt.Sprintf("boundary-turn-%d", i), // ground-truth-render bookkeeping only; never stored, never sent
			input:  []translate.Item{fxMsg(translate.ChatRoleUser, q)},
			output: []translate.Item{fxMsg(translate.ChatRoleAssistant, scriptedAnswer)},
		}
	}
	turns[0].instructions = strPtr(instructions)

	var prevID *string
	realIDs := make([]string, len(questions))
	for i, q := range questions {
		var body string
		if i == 0 {
			body = fmt.Sprintf(`{"model":%q,"store":true,"instructions":%q,"input":[{"role":"user","content":%q}]}`,
				fakeupstream.ModelText, instructions, q)
		} else {
			body = fmt.Sprintf(`{"model":%q,"store":true,"previous_response_id":%q,"input":[{"role":"user","content":%q}]}`,
				fakeupstream.ModelText, *prevID, q)
		}
		rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
		if rec.Code != http.StatusOK {
			t.Fatalf("turn %d status = %d, want 200 (body=%s)", i+1, rec.Code, rec.Body.String())
		}
		var resp translate.Response
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("turn %d: decode response: %v", i+1, err)
		}

		waitFor(t, func() bool {
			blob, err := db.Store.GetPrefixBlob(ctx, resp.ID)
			return err == nil && blob.Kind == wantKinds[i]
		})
		blob, err := db.Store.GetPrefixBlob(ctx, resp.ID)
		if err != nil {
			t.Fatalf("turn %d: GetPrefixBlob: %v", i+1, err)
		}
		if blob.Kind != wantKinds[i] {
			t.Fatalf("turn %d: prefix blob kind = %v, want %v (snapshot/delta/delta/SNAPSHOT/delta/delta sequence at SnapshotInterval=3)", i+1, blob.Kind, wantKinds[i])
		}

		priorOpts := chainRenderOptions(turns[:i], translate.RenderOptions{})
		prior := translate.RenderMessages(chainHistoryItems(turns[:i]), priorOpts)
		ownOpts := translate.RenderOptions{}
		if i == 0 {
			ownOpts.Instructions = turns[0].instructions
		}
		ownInput := translate.RenderMessages([]translate.HistoryItem{{Item: turns[i].input[0]}}, ownOpts)
		want := translate.ConcatMessages(prior, ownInput)
		wantBytes, err := translate.MarshalMessages(want)
		if err != nil {
			t.Fatalf("turn %d: MarshalMessages(want): %v", i+1, err)
		}

		requests := fake.Requests()
		if len(requests) != i+1 {
			t.Fatalf("turn %d: fake upstream received %d requests so far, want %d", i+1, len(requests), i+1)
		}
		got := decodeSentMessages(t, requests[i].Body)
		gotBytes, err := translate.MarshalMessages(got)
		if err != nil {
			t.Fatalf("turn %d: MarshalMessages(got): %v", i+1, err)
		}
		if !bytes.Equal(wantBytes, gotBytes) {
			t.Fatalf("turn %d: upstream request body diverged from an independently rendered expectation:\ngot  %s\nwant %s", i+1, gotBytes, wantBytes)
		}

		realIDs[i] = resp.ID
		id := resp.ID
		prevID = &id
	}

	// Setup check: the sequence above only proves anything about crossing a
	// boundary and riding a second snapshot if turn 4 really did reset the
	// chain (a fresh snapshot with no parent) rather than merely happening
	// to carry the BlobSnapshot kind while still chaining onto turn 3, and
	// if turn 5 and turn 6's own deltas really do chain onto turn 4's fresh
	// snapshot rather than reaching further back past it.
	turn4Blob, err := db.Store.GetPrefixBlob(ctx, realIDs[3])
	if err != nil {
		t.Fatalf("GetPrefixBlob(turn 4): %v", err)
	}
	if turn4Blob.ParentID != nil {
		t.Fatalf("turn 4's own prefix blob ParentID = %v, want nil: a fresh snapshot at the boundary must not chain onto the turn before it", *turn4Blob.ParentID)
	}
	turn6Chain, err := db.Store.WalkPrefixChain(ctx, realIDs[5], 50)
	if err != nil {
		t.Fatalf("WalkPrefixChain(turn 6): %v", err)
	}
	if len(turn6Chain) != 3 || turn6Chain[0].ResponseID != realIDs[3] || turn6Chain[1].ResponseID != realIDs[4] || turn6Chain[2].ResponseID != realIDs[5] {
		got := make([]string, len(turn6Chain))
		for i, b := range turn6Chain {
			got[i] = b.ResponseID
		}
		t.Fatalf("turn 6's own prefix chain = %v, want exactly [turn4, turn5, turn6] (the second snapshot plus its own two riding deltas, nothing from before the boundary)", got)
	}
}

// TestReasoningRoundTripsByteForByteThroughRealHTTP drives reasoning
// content through the real create endpoint end to end -
// TranslateCompletion parsing a real /v1/chat/completions
// reasoning_content field, AppendItems persisting the resulting
// ItemTypeReasoning row, savePrefix rendering it into the stored blob - and
// then checks the NEXT turn's own real upstream request carries that exact
// text back in the wire assistant message's own reasoning_content field.
// Every other test in this package that stores or replays a reasoning item
// builds a translate.Item{Reasoning: ...} by hand and writes it straight to
// storage (mustStoreTurn/mustWritePrefixChain); none of them prove the real
// parsing half of the round trip, only the replay half.
func TestReasoningRoundTripsByteForByteThroughRealHTTP(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	up, fake := recordingUpstream(t)
	s := newIntegrationServer(t, db.Store, up)
	h := s.Handler()

	const firstQuestion = "Should I refactor this function before the deadline?"
	const secondQuestion = "What about the tests around it?"
	const reasoningText = "Considering the request before answering." // fakeupstream's own reasoningScenario fixture.
	const scriptedAnswer = "Here is the answer."                      // fakeupstream's own reasoningScenario fixture.

	firstBody := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelReasoning, firstQuestion)
	rec1 := doJSON(t, h, http.MethodPost, "/v1/responses", firstBody, testBearer)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first turn status = %d, want 200 (body=%s)", rec1.Code, rec1.Body.String())
	}
	var resp1 translate.Response
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode first response: %v", err)
	}

	// Setup check: this fixture only proves anything about a real round trip
	// if the real completion-translation path actually produced a reasoning
	// item from the real "reasoning_content" field in the fake upstream's
	// scripted response, not merely one this test fabricated and stored by
	// hand the way every other reasoning-bearing fixture in this file does.
	var haveReasoning bool
	for _, item := range resp1.Output {
		if item.Type == translate.ItemTypeReasoning && item.Reasoning != nil {
			haveReasoning = true
		}
	}
	if !haveReasoning {
		t.Fatalf("first response carried no reasoning item, want one produced by the real completion-translation path: output=%+v", resp1.Output)
	}

	waitFor(t, func() bool {
		blob, err := db.Store.GetPrefixBlob(ctx, resp1.ID)
		return err == nil && blob.Kind == store.BlobSnapshot
	})

	secondBody := fmt.Sprintf(`{"model":%q,"store":true,"previous_response_id":%q,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelReasoning, resp1.ID, secondQuestion)
	rec2 := doJSON(t, h, http.MethodPost, "/v1/responses", secondBody, testBearer)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second turn status = %d, want 200 (body=%s)", rec2.Code, rec2.Body.String())
	}
	var resp2 translate.Response
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode second response: %v", err)
	}

	requests := fake.Requests()
	if len(requests) != 2 {
		t.Fatalf("fake upstream received %d requests, want 2", len(requests))
	}
	got := decodeSentMessages(t, requests[1].Body)
	want := translate.ConcatMessages(
		translate.RenderMessages([]translate.HistoryItem{
			{Item: fxMsg(translate.ChatRoleUser, firstQuestion)},
			{Item: fxReasoning(reasoningText)},
			{Item: fxMsg(translate.ChatRoleAssistant, scriptedAnswer)},
		}, translate.RenderOptions{}),
		translate.RenderMessages([]translate.HistoryItem{
			{Item: fxMsg(translate.ChatRoleUser, secondQuestion)},
		}, translate.RenderOptions{}),
	)
	wantBytes, err := translate.MarshalMessages(want)
	if err != nil {
		t.Fatalf("MarshalMessages(want): %v", err)
	}
	gotBytes, err := translate.MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages(got): %v", err)
	}
	if !bytes.Equal(wantBytes, gotBytes) {
		t.Fatalf("second turn's own upstream request body diverged from the first turn's own reasoning-bearing conversation plus its new input:\ngot  %s\nwant %s", gotBytes, wantBytes)
	}

	// The byte comparison above already proves this, but states it plainly,
	// independent of that comparison: the reasoning text rides the wire in
	// the dedicated reasoning_content field of the assistant message, not
	// folded into ordinary content and not dropped.
	if len(got) != 3 {
		t.Fatalf("second turn's own upstream request carried %d messages, want 3 (user, reasoning+content assistant, user)", len(got))
	}
	if got[1].Role != translate.ChatRoleAssistant {
		t.Fatalf("second turn's own upstream request messages[1].Role = %q, want %q", got[1].Role, translate.ChatRoleAssistant)
	}
	if got[1].ReasoningContent != reasoningText {
		t.Fatalf("second turn's own upstream request messages[1].ReasoningContent = %q, want %q", got[1].ReasoningContent, reasoningText)
	}
}
