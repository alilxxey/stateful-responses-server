package config

import (
	"strings"
	"testing"
)

// env builds a Lookup with the one variable every Load call needs to clear
// validate's own upstream-url check, plus whatever overrides a test wants to
// layer on top of the defaults.
func env(overrides map[string]string) Lookup {
	vars := map[string]string{
		"SRS_UPSTREAM_BASE_URL": "http://upstream:8000/v1",
	}
	for k, v := range overrides {
		vars[k] = v
	}
	return func(key string) (string, bool) {
		v, ok := vars[key]
		return v, ok
	}
}

// mustLoad calls Load and fails the test immediately on error, so a broken
// setup shows up as a loud failure at the call site instead of a nil Config
// silently propagating into whatever field assertion runs next.
func mustLoad(t *testing.T, overrides map[string]string) *Config {
	t.Helper()
	cfg, err := Load(env(overrides))
	if err != nil {
		t.Fatalf("Load() = %v, want nil error", err)
	}
	return cfg
}

// TestLoadDefaultsHistoryBounds pins the three history-bound defaults to
// literal numbers rather than to a formula computed from the same fields
// config.go itself derives them from: comparing PrefixWalkDepth against
// cfg.Store.SnapshotInterval+2 here would repeat validate's own arithmetic,
// so a bug that changed both the default snapshot interval and the +2 term
// identically would still pass. The literal 10 is independent of that
// formula and only true because 8 (SnapshotInterval's own default, also
// pinned below) plus 2 happens to equal it.
func TestLoadDefaultsHistoryBounds(t *testing.T) {
	cfg := mustLoad(t, nil)

	if cfg.Store.MaxChainDepth != 256 {
		t.Fatalf("Store.MaxChainDepth = %d, want 256", cfg.Store.MaxChainDepth)
	}
	if cfg.Store.MaxHistoryItems != 4096 {
		t.Fatalf("Store.MaxHistoryItems = %d, want 4096", cfg.Store.MaxHistoryItems)
	}
	if cfg.Store.SnapshotInterval != 8 {
		t.Fatalf("Store.SnapshotInterval = %d, want 8 (its own default)", cfg.Store.SnapshotInterval)
	}
	if cfg.Store.PrefixWalkDepth != 10 {
		t.Fatalf("Store.PrefixWalkDepth = %d, want 10", cfg.Store.PrefixWalkDepth)
	}
}

// TestLoadExplicitHistoryBoundsAndDerivedWalkDepth sets the snapshot
// interval and both explicit bounds together and checks all three land
// where set, plus the walk depth derived from the interval actually chosen,
// not the default one.
func TestLoadExplicitHistoryBoundsAndDerivedWalkDepth(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_STORE_PREFIX_SNAPSHOT_INTERVAL": "4",
		"SRS_STORE_MAX_CHAIN_DEPTH":          "12",
		"SRS_STORE_MAX_HISTORY_ITEMS":        "100",
	})

	if cfg.Store.SnapshotInterval != 4 {
		t.Fatalf("Store.SnapshotInterval = %d, want 4", cfg.Store.SnapshotInterval)
	}
	if cfg.Store.MaxChainDepth != 12 {
		t.Fatalf("Store.MaxChainDepth = %d, want 12", cfg.Store.MaxChainDepth)
	}
	if cfg.Store.MaxHistoryItems != 100 {
		t.Fatalf("Store.MaxHistoryItems = %d, want 100", cfg.Store.MaxHistoryItems)
	}
	if cfg.Store.PrefixWalkDepth != 6 {
		t.Fatalf("Store.PrefixWalkDepth = %d, want 6", cfg.Store.PrefixWalkDepth)
	}
}

// TestLoadExplicitPrefixWalkDepthIsNotOverridden proves the derivation only
// fires when the value is still non-positive: an operator who names a walk
// depth explicitly gets exactly that number, not SnapshotInterval+2 silently
// substituted underneath them.
func TestLoadExplicitPrefixWalkDepthIsNotOverridden(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_STORE_PREFIX_SNAPSHOT_INTERVAL": "4",
		"SRS_STORE_PREFIX_WALK_DEPTH":        "50",
	})

	if cfg.Store.PrefixWalkDepth != 50 {
		t.Fatalf("Store.PrefixWalkDepth = %d, want 50 (explicit value, not the 4+2 derivation)", cfg.Store.PrefixWalkDepth)
	}
}

// TestLoadMaxChainDepthZero pins both sides of the bound at 1: zero is
// rejected with the specific message the loader produces (not merely a
// non-nil error, which a wholly unrelated validation failure would also
// satisfy), and one, the smallest legal value, is accepted and lands
// unchanged.
func TestLoadMaxChainDepthZero(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_STORE_MAX_CHAIN_DEPTH": "0",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of SRS_STORE_MAX_CHAIN_DEPTH=0")
	}
	const want = "SRS_STORE_MAX_CHAIN_DEPTH: must be >= 1, got 0"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

func TestLoadMaxChainDepthOne(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_STORE_MAX_CHAIN_DEPTH": "1",
	})
	if cfg.Store.MaxChainDepth != 1 {
		t.Fatalf("Store.MaxChainDepth = %d, want 1", cfg.Store.MaxChainDepth)
	}
}

// TestLoadMaxHistoryItemsZero mirrors TestLoadMaxChainDepthZero for the
// second bound: both fields share the same intMin(1) call shape, and a
// regression that dropped the floor on only one of the two would not be
// caught by testing just one field.
func TestLoadMaxHistoryItemsZero(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_STORE_MAX_HISTORY_ITEMS": "0",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of SRS_STORE_MAX_HISTORY_ITEMS=0")
	}
	const want = "SRS_STORE_MAX_HISTORY_ITEMS: must be >= 1, got 0"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

func TestLoadMaxHistoryItemsOne(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_STORE_MAX_HISTORY_ITEMS": "1",
	})
	if cfg.Store.MaxHistoryItems != 1 {
		t.Fatalf("Store.MaxHistoryItems = %d, want 1", cfg.Store.MaxHistoryItems)
	}
}

// TestLoadPrefixWalkDepthNegative checks the other side of the walk depth's
// own floor: unlike the two bounds above, 0 is legal here (it is the "not
// set, derive it" sentinel — see TestLoadDefaultsHistoryBounds), so the
// rejection boundary sits one lower, between 0 and -1, not between 1 and 0.
func TestLoadPrefixWalkDepthNegative(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_STORE_PREFIX_WALK_DEPTH": "-1",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of SRS_STORE_PREFIX_WALK_DEPTH=-1")
	}
	const want = "SRS_STORE_PREFIX_WALK_DEPTH: must be >= 0, got -1"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

func TestLoadPrefixWalkDepthZeroIsDerivedNotRejected(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_STORE_PREFIX_WALK_DEPTH": "0",
	})
	if cfg.Store.PrefixWalkDepth != 10 {
		t.Fatalf("Store.PrefixWalkDepth = %d, want 10 (explicit 0 treated the same as unset)", cfg.Store.PrefixWalkDepth)
	}
}

// TestLoadReasoningModeNeverDefaultsToInlineThinkPreseeded guards the
// carried-forward requirement that inline_think_preseeded is reachable only
// by an operator naming it outright. auto is Load's own default with no
// override supplied at all, so if anything in the loader ever started
// resolving auto to the preseeded mode, this would be the first thing to
// catch it.
func TestLoadReasoningModeNeverDefaultsToInlineThinkPreseeded(t *testing.T) {
	cfg := mustLoad(t, nil)
	if cfg.Upstream.ReasoningMode != ReasoningAuto {
		t.Fatalf("Upstream.ReasoningMode = %q, want default %q", cfg.Upstream.ReasoningMode, ReasoningAuto)
	}
}

func TestLoadReasoningModeAcceptsExplicitInlineThinkPreseeded(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_UPSTREAM_REASONING_MODE": "inline_think_preseeded",
	})
	if cfg.Upstream.ReasoningMode != ReasoningInlineThinkTagsPreseeded {
		t.Fatalf("Upstream.ReasoningMode = %q, want %q", cfg.Upstream.ReasoningMode, ReasoningInlineThinkTagsPreseeded)
	}
	if string(ReasoningInlineThinkTagsPreseeded) != "inline_think_preseeded" {
		t.Fatalf("ReasoningInlineThinkTagsPreseeded = %q, want %q", string(ReasoningInlineThinkTagsPreseeded), "inline_think_preseeded")
	}
}

func TestLoadReasoningModeRejectsUnknownValue(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_UPSTREAM_REASONING_MODE": "not_a_real_mode",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of an unrecognised reasoning mode")
	}
	const want = `SRS_UPSTREAM_REASONING_MODE: must be one of`
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}
