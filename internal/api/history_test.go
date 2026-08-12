package api

import (
	"context"
	"errors"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
)

func strPtr(s string) *string { return &s }

// storeHandleFor wraps st in a *StoreHandle already holding it, for a test
// that wants a Deps.Store ready to use from the moment New returns rather
// than empty until a later Set call.
func storeHandleFor(st store.Store) *StoreHandle {
	h := &StoreHandle{}
	h.Set(st)
	return h
}

// wantZeroResolvedHistory fails t unless got is the zero resolvedHistory in
// every field. resolvedHistory embeds a slice, so it cannot be compared with
// == directly; this checks each field on its own so a failure names which
// one is non-zero instead of only "structs differ".
func wantZeroResolvedHistory(t *testing.T, label string, got resolvedHistory) {
	t.Helper()
	if len(got.Messages) != 0 {
		t.Fatalf("%s: Messages = %v, want empty", label, got.Messages)
	}
	if got.Items != 0 {
		t.Fatalf("%s: Items = %d, want 0", label, got.Items)
	}
	if got.FromPrefix {
		t.Fatalf("%s: FromPrefix = true, want false", label)
	}
	if got.ReusedBytes != 0 {
		t.Fatalf("%s: ReusedBytes = %d, want 0", label, got.ReusedBytes)
	}
	if got.PrefixChainLen != 0 {
		t.Fatalf("%s: PrefixChainLen = %d, want 0", label, got.PrefixChainLen)
	}
	if got.ParentResponseID != nil {
		t.Fatalf("%s: ParentResponseID = %q, want nil", label, *got.ParentResponseID)
	}
}

// TestResolveHistoryNilPreviousIDTouchesNoStore proves the fast path a nil
// previousID takes by giving it a store whose every method panics: any call
// at all fails this test loudly, naming the exact method that escaped, the
// same defence internal/store/testpg.PanicStore exists to provide for a
// "touches no database" claim in general. Asserting the returned
// resolvedHistory's own fields, not merely that resolveHistory returned
// without error, is what catches a mutant that swapped the early return for
// one that still called through to the store but happened to get lucky on
// an empty table.
func TestResolveHistoryNilPreviousIDTouchesNoStore(t *testing.T) {
	s := New(Deps{Store: storeHandleFor(testpg.PanicStore{})})

	got, err := s.resolveHistory(context.Background(), "owner-nil-previous", nil)
	if err != nil {
		t.Fatalf("resolveHistory(nil previousID) err = %v, want nil", err)
	}
	wantZeroResolvedHistory(t, "resolveHistory(nil previousID)", got)
}

// TestStoreUnavailableFailsTruthfullyNotPanicking proves the store guard
// covers every entry point that can reach persistence, driven directly
// rather than only through resolveHistory: deps.Store.Get() is nil both
// when persistence was never configured and, while a database connects or
// reconnects in the background, before it has published a live handle, and
// a caller must learn that as an error rather than crash on a nil
// interface's method set (there is no receiver to dispatch to) or silently
// answer as if no history could ever have existed. A future caller of
// rebuildFromPrefix/rebuildFromItems need not go through resolveHistory to
// reach this guard, so each is driven on its own here too.
func TestStoreUnavailableFailsTruthfullyNotPanicking(t *testing.T) {
	s := New(Deps{})
	ctx := context.Background()
	previousID := "resp_missing_store"
	chain := []store.ChainEntry{{ID: previousID, OwnerID: "owner-no-store", Depth: 1}}

	t.Run("resolveHistory", func(t *testing.T) {
		got, err := s.resolveHistory(ctx, "owner-no-store", &previousID)
		if !errors.Is(err, errStoreUnavailable) {
			t.Fatalf("resolveHistory err = %v, want errStoreUnavailable", err)
		}
		wantZeroResolvedHistory(t, "resolveHistory", got)
	})

	t.Run("rebuildFromPrefix", func(t *testing.T) {
		got, err := s.rebuildFromPrefix(ctx, chain)
		if !errors.Is(err, errStoreUnavailable) {
			t.Fatalf("rebuildFromPrefix err = %v, want errStoreUnavailable", err)
		}
		wantZeroResolvedHistory(t, "rebuildFromPrefix", got)
	})

	t.Run("rebuildFromItems", func(t *testing.T) {
		messages, items, err := s.rebuildFromItems(ctx, "owner-no-store", chain)
		if !errors.Is(err, errStoreUnavailable) {
			t.Fatalf("rebuildFromItems err = %v, want errStoreUnavailable", err)
		}
		if messages != nil || items != 0 {
			t.Fatalf("rebuildFromItems result = (%v, %d), want (nil, 0) on failure", messages, items)
		}
	})
}

// TestChainDepthExceededDistinguishesTruncationFromLegitimateStops pins
// chainDepthExceeded against every case its own doc comment claims to
// handle, each checked against a literal true/false rather than merely
// exercised: a chain shorter than maxDepth (a real root, or a tenant
// boundary WalkResponseChain already refused to cross) is a complete
// answer even though its own last entry still names a parent, and only a
// chain that lands exactly on maxDepth with a parent still owed is treated
// as cut off.
func TestChainDepthExceededDistinguishesTruncationFromLegitimateStops(t *testing.T) {
	parent := strPtr("resp_parent")

	cases := []struct {
		name  string
		chain []store.ChainEntry
		depth int
		want  bool
	}{
		{
			// Shorter than the bound with a parent still named is not a
			// case chainDepthExceeded itself needs to flag - that shape is
			// chainBroken's own job (see the dedicated test below) - so
			// this only pins that the BOUND specifically is not why this
			// one stopped short.
			name:  "shorter than bound with a parent still named is not what the bound explains",
			chain: []store.ChainEntry{{ID: "resp_head", PreviousResponseID: parent, Depth: 1}},
			depth: 5,
			want:  false,
		},
		{
			name:  "exactly at bound but the last entry is a true root",
			chain: []store.ChainEntry{{ID: "resp_a", Depth: 1}, {ID: "resp_root", PreviousResponseID: nil, Depth: 2}},
			depth: 2,
			want:  false,
		},
		{
			name:  "exactly at bound and the last entry still names a parent: truncated",
			chain: []store.ChainEntry{{ID: "resp_a", Depth: 1}, {ID: "resp_b", PreviousResponseID: parent, Depth: 2}},
			depth: 2,
			want:  true,
		},
		{
			name:  "empty chain never counts as exceeded",
			chain: nil,
			depth: 3,
			want:  false,
		},
		{
			// The specific shape that used to panic: len(chain) == 0 ==
			// maxDepth passes the "len(chain) != maxDepth" check as false,
			// which used to fall straight through to indexing chain's last
			// entry. An empty chain can never be "exceeded" regardless of
			// what maxDepth is, so this must still return false rather than
			// index a slice that has no last entry.
			name:  "empty chain at a zero bound does not panic",
			chain: nil,
			depth: 0,
			want:  false,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := chainDepthExceeded(c.chain, c.depth); got != c.want {
				t.Fatalf("chainDepthExceeded(...) = %v, want %v", got, c.want)
			}
		})
	}
}

// TestChainBrokenDistinguishesUnresolvedParentFromLegitimateStops mirrors
// TestChainDepthExceededDistinguishesTruncationFromLegitimateStops case for
// case, pinning chainBroken as chainDepthExceeded's exact complement: the
// two functions must never both report true for the same chain (chainBroken
// requires strictly under the bound, chainDepthExceeded requires exactly at
// it), and a chain shorter than the bound whose last entry still names an
// unresolved parent - the shape the OLD, pre-fix comment on this file's own
// chainDepthExceeded test used to call "a legitimate stop" - is exactly the
// case this function exists to catch instead.
func TestChainBrokenDistinguishesUnresolvedParentFromLegitimateStops(t *testing.T) {
	parent := strPtr("resp_parent")

	cases := []struct {
		name  string
		chain []store.ChainEntry
		depth int
		want  bool
	}{
		{
			name:  "shorter than bound with a parent still named is broken: the parent could not be resolved",
			chain: []store.ChainEntry{{ID: "resp_head", PreviousResponseID: parent, Depth: 1}},
			depth: 5,
			want:  true,
		},
		{
			name:  "shorter than bound, last entry is a true root: not broken",
			chain: []store.ChainEntry{{ID: "resp_head", PreviousResponseID: nil, Depth: 1}},
			depth: 5,
			want:  false,
		},
		{
			name:  "exactly at bound with a parent still named is chainDepthExceeded's own case, not this one",
			chain: []store.ChainEntry{{ID: "resp_a", Depth: 1}, {ID: "resp_b", PreviousResponseID: parent, Depth: 2}},
			depth: 2,
			want:  false,
		},
		{
			name:  "exactly at bound, last entry is a true root: not broken either",
			chain: []store.ChainEntry{{ID: "resp_a", Depth: 1}, {ID: "resp_root", PreviousResponseID: nil, Depth: 2}},
			depth: 2,
			want:  false,
		},
		{
			name:  "empty chain is never broken",
			chain: nil,
			depth: 3,
			want:  false,
		},
		{
			// The same defensive shape chainDepthExceeded's own doc comment
			// guards against: len(chain) == 0 == maxDepth must not fall
			// through to indexing a chain with no last entry.
			name:  "empty chain at a zero bound does not panic",
			chain: nil,
			depth: 0,
			want:  false,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := chainBroken(c.chain, c.depth); got != c.want {
				t.Fatalf("chainBroken(...) = %v, want %v", got, c.want)
			}
			// The two functions partition "last entry still names an
			// unresolved parent" by whether len(chain) reached maxDepth;
			// they must never agree that BOTH are true for the same input.
			if chainBroken(c.chain, c.depth) && chainDepthExceeded(c.chain, c.depth) {
				t.Fatalf("chainBroken and chainDepthExceeded both reported true for the same chain/depth: they must be mutually exclusive")
			}
		})
	}
}

// TestApproxTokensIsAPureByteDivision pins approxTokens against literal
// numbers, including the truncating (not rounding) integer division at a
// non-multiple boundary, so a future change to the constant it is built
// from is forced to update this test rather than silently changing what
// history_depth{unit="tokens"} reports.
func TestApproxTokensIsAPureByteDivision(t *testing.T) {
	cases := []struct {
		bytes int
		want  int
	}{
		{0, 0},
		{1, 0},
		{4, 1},
		{7, 1},
		{8, 2},
		{400, 100},
	}
	for _, c := range cases {
		if got := approxTokens(c.bytes); got != c.want {
			t.Fatalf("approxTokens(%d) = %d, want %d", c.bytes, got, c.want)
		}
	}
}

// TestStreamingFromContextReadsMarkedStateAndDefaultsFalse mirrors
// streamingLabel's own three-state read (middleware.go) minus the
// query-string fallback, which resolveHistory has no *http.Request to
// consult in the first place: a bare context and a requestState that was
// never marked must both answer false, exactly like
// StartPhase(obs.PhaseAuth, false) and StartPhase(obs.PhaseValidate,
// false) already do earlier in the same request for the same reason.
func TestStreamingFromContextReadsMarkedStateAndDefaultsFalse(t *testing.T) {
	if got := streamingFromContext(context.Background()); got != false {
		t.Fatalf("streamingFromContext(bare context) = %v, want false", got)
	}

	unmarked := withRequestState(context.Background(), &requestState{})
	if got := streamingFromContext(unmarked); got != false {
		t.Fatalf("streamingFromContext(unmarked requestState) = %v, want false", got)
	}

	markedFalse := &requestState{}
	ctxFalse := withRequestState(context.Background(), markedFalse)
	markStreaming(ctxFalse, false)
	if got := streamingFromContext(ctxFalse); got != false {
		t.Fatalf("streamingFromContext(marked false) = %v, want false", got)
	}

	markedTrue := &requestState{}
	ctxTrue := withRequestState(context.Background(), markedTrue)
	markStreaming(ctxTrue, true)
	if got := streamingFromContext(ctxTrue); got != true {
		t.Fatalf("streamingFromContext(marked true) = %v, want true", got)
	}
}
