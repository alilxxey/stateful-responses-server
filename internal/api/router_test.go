package api

import (
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
)

// TestStoreHandleGetOnNilReceiverReturnsNilNotPanic pins the one property
// (*Server).store depends on without checking Deps.Store for nil itself: a
// Deps built without ever setting Store carries a nil *StoreHandle, and
// calling Get on it must answer "no store" rather than dereference a nil
// pointer.
func TestStoreHandleGetOnNilReceiverReturnsNilNotPanic(t *testing.T) {
	var h *StoreHandle
	if got := h.Get(); got != nil {
		t.Fatalf("(*StoreHandle)(nil).Get() = %v, want nil", got)
	}
}

// TestStoreHandleSetThenGetReturnsWhatWasSet pins the ordinary path: a
// handle nothing has published into yet returns nil, and the exact value
// Set was called with is what Get returns afterward, not a copy or a
// wrapper around it.
func TestStoreHandleSetThenGetReturnsWhatWasSet(t *testing.T) {
	h := &StoreHandle{}
	if got := h.Get(); got != nil {
		t.Fatalf("Get() before any Set = %v, want nil", got)
	}

	// testpg.PanicStore{} is a comparable (empty-struct) store.Store, which
	// is what lets this assert identity - the exact value Set received -
	// rather than merely that Get returns something non-nil.
	st := testpg.PanicStore{}
	h.Set(st)
	if got := h.Get(); got != st {
		t.Fatalf("Get() after Set(st) = %v, want %v (the exact value Set received)", got, st)
	}
}

// TestNewDefaultsTheThreeBoundsWhenUnset pins the trap a Deps left at its
// zero value used to fall into: a zero PrefixWalkDepth reaches
// WalkPrefixChain's own "max depth must be positive" guard as a genuine
// error rather than store.ErrPrefixIncomplete, so rebuildFromPrefix would
// hard-fail instead of falling back to items, and a zero MaxHistoryItems
// rejects every non-empty history outright. New must default all three the
// same way it already defaults Logger and Streams.
func TestNewDefaultsTheThreeBoundsWhenUnset(t *testing.T) {
	s := New(Deps{})
	if s.deps.MaxChainDepth != defaultMaxChainDepth {
		t.Fatalf("MaxChainDepth = %d, want the default %d", s.deps.MaxChainDepth, defaultMaxChainDepth)
	}
	if s.deps.MaxHistoryItems != defaultMaxHistoryItems {
		t.Fatalf("MaxHistoryItems = %d, want the default %d", s.deps.MaxHistoryItems, defaultMaxHistoryItems)
	}
	if s.deps.PrefixWalkDepth != defaultPrefixWalkDepth {
		t.Fatalf("PrefixWalkDepth = %d, want the default %d", s.deps.PrefixWalkDepth, defaultPrefixWalkDepth)
	}
}

// TestNewLeavesExplicitBoundsUntouched proves the defaulting is a
// zero-value fallback, not an override: a caller that set these fields on
// purpose, including to a small positive value a test relies on to exercise
// a bound, must get exactly that value back.
func TestNewLeavesExplicitBoundsUntouched(t *testing.T) {
	s := New(Deps{MaxChainDepth: 3, MaxHistoryItems: 7, PrefixWalkDepth: 2})
	if s.deps.MaxChainDepth != 3 {
		t.Fatalf("MaxChainDepth = %d, want 3 (explicitly set, must not be defaulted over)", s.deps.MaxChainDepth)
	}
	if s.deps.MaxHistoryItems != 7 {
		t.Fatalf("MaxHistoryItems = %d, want 7 (explicitly set, must not be defaulted over)", s.deps.MaxHistoryItems)
	}
	if s.deps.PrefixWalkDepth != 2 {
		t.Fatalf("PrefixWalkDepth = %d, want 2 (explicitly set, must not be defaulted over)", s.deps.PrefixWalkDepth)
	}
}
