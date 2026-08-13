package config

import (
	"strings"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/sealed"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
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
// requirement that inline_think_preseeded is reachable only by an operator
// naming it outright: it changes how a chat template's own preseeded think
// tag is parsed, a template-specific assumption Load has no way to verify
// holds for whichever upstream a deployment actually points at, so it must
// never be guessed at as a default. auto is Load's own default with no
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

// TestReasoningModeConstantsMatchUpstream pins all four of this package's
// ReasoningMode values against internal/upstream's own ReasoningMode
// constants, byte for byte, the same technique
// internal/upstream/reasoning_test.go uses to pin its own four values
// against the internal/reasoning leaf. internal/upstream never imports this
// package, so this is a genuine cross-package check, not a literal restated
// next to itself: cmd/server's newUpstreamOptions carries a Config value
// into an upstream.Options with a bare string conversion
// (upstream.ReasoningMode(cfg.Upstream.ReasoningMode)), so nothing else in
// the build would ever catch these two sets of four silently drifting
// apart — the two typed enums would keep compiling, and a value this
// package accepts would just arrive at upstream's client as a different
// mode than the operator asked for, or as one it does not recognise at all.
func TestReasoningModeConstantsMatchUpstream(t *testing.T) {
	cases := []struct {
		name   string
		config ReasoningMode
		want   upstream.ReasoningMode
	}{
		{"auto", ReasoningAuto, upstream.ReasoningAuto},
		{"content_field", ReasoningContentField, upstream.ReasoningContentField},
		{"inline_think_tags", ReasoningInlineThinkTags, upstream.ReasoningInlineThinkTags},
		{"inline_think_tags_preseeded", ReasoningInlineThinkTagsPreseeded, upstream.ReasoningInlineThinkTagsPreseeded},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got, want := string(c.config), string(c.want); got != want {
				t.Fatalf("config.%s = %q, upstream.%s = %q, want equal", c.name, got, c.name, want)
			}
		})
	}
}

// The tests below cover validate's other cross-field branches and the
// static-token parser: decision points that were already present before
// this file existed, exercised here for the first time. Each pins the exact
// message and offending value on its reject side, the same discipline the
// bound tests above already use, not merely that an error occurred.

// TestLoadAuthModeRequiredFieldRejectsWhenMissing covers static, the one
// Auth.Mode case with a real implementation behind it that also demands a
// companion field.
func TestLoadAuthModeRequiredFieldRejectsWhenMissing(t *testing.T) {
	_, err := Load(env(map[string]string{"SRS_AUTH_MODE": "static"}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of SRS_AUTH_MODE=static with SRS_AUTH_STATIC_TOKENS unset")
	}
	const want = "SRS_AUTH_STATIC_TOKENS: is required when SRS_AUTH_MODE=static"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

// TestLoadAuthModeRejectsUnimplementedModes covers the other two Auth.Mode
// values validate's switch recognises: both have no implementation behind
// them at all (auth.UpstreamIntrospect and auth.OIDC both return
// auth.ErrNotConfigured unconditionally), so Load must refuse to build a
// Config that selects either one, whether or not the field that mode would
// otherwise want is also set - a companion field present changes nothing
// about whether the mode itself works.
func TestLoadAuthModeRejectsUnimplementedModes(t *testing.T) {
	cases := []struct {
		name string
		vars map[string]string
		want string
	}{
		{
			name: "upstream_introspect_no_companion",
			vars: map[string]string{"SRS_AUTH_MODE": "upstream-introspect"},
			want: "SRS_AUTH_MODE: upstream-introspect has no working implementation in this build",
		},
		{
			name: "upstream_introspect_with_companion",
			vars: map[string]string{
				"SRS_AUTH_MODE":           "upstream-introspect",
				"SRS_AUTH_INTROSPECT_URL": "http://introspect.invalid/introspect",
			},
			want: "SRS_AUTH_MODE: upstream-introspect has no working implementation in this build",
		},
		{
			name: "oidc_no_companion",
			vars: map[string]string{"SRS_AUTH_MODE": "oidc"},
			want: "SRS_AUTH_MODE: oidc has no working implementation in this build",
		},
		{
			name: "oidc_with_companion",
			vars: map[string]string{
				"SRS_AUTH_MODE":        "oidc",
				"SRS_AUTH_OIDC_ISSUER": "https://oidc.invalid",
			},
			want: "SRS_AUTH_MODE: oidc has no working implementation in this build",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Load(env(c.vars))
			if err == nil {
				t.Fatalf("Load() = nil error, want rejection of %v", c.vars)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), c.want)
			}
		})
	}
}

// TestLoadAuthModePassthroughAndNoneNeedNoCompanionField proves validate's
// switch has no default case reachable by accident: the two modes with no
// case at all must clear validate with none of the three companion fields
// set, since a switch that quietly grew a default branch demanding one of
// them would break every passthrough deployment that has never set any of
// AUTH_STATIC_TOKENS/AUTH_INTROSPECT_URL/AUTH_OIDC_ISSUER.
func TestLoadAuthModePassthroughAndNoneNeedNoCompanionField(t *testing.T) {
	for _, mode := range []string{"passthrough", "none"} {
		t.Run(mode, func(t *testing.T) {
			cfg := mustLoad(t, map[string]string{"SRS_AUTH_MODE": mode})
			if string(cfg.Auth.Mode) != mode {
				t.Fatalf("Auth.Mode = %q, want %q", cfg.Auth.Mode, mode)
			}
		})
	}
}

// TestLoadStaticTokenSingularDefaultsOwnerToStatic pins the map's actual
// content, not merely that the token key is present: an owner_id of ""
// would also leave the key present and would authenticate as an empty
// owner, a materially different (and dangerous) outcome from the "static"
// default this asserts.
func TestLoadStaticTokenSingularDefaultsOwnerToStatic(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_AUTH_MODE":         "static",
		"SRS_AUTH_STATIC_TOKEN": "tok-abc",
	})
	want := map[string]string{"tok-abc": "static"}
	if len(cfg.Auth.StaticTokens) != len(want) || cfg.Auth.StaticTokens["tok-abc"] != "static" {
		t.Fatalf("Auth.StaticTokens = %#v, want %#v", cfg.Auth.StaticTokens, want)
	}
}

func TestLoadStaticTokenSingularWithCustomOwnerID(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_AUTH_MODE":            "static",
		"SRS_AUTH_STATIC_TOKEN":    "tok-abc",
		"SRS_AUTH_STATIC_OWNER_ID": "owner-xyz",
	})
	if got := cfg.Auth.StaticTokens["tok-abc"]; got != "owner-xyz" {
		t.Fatalf("Auth.StaticTokens[%q] = %q, want %q", "tok-abc", got, "owner-xyz")
	}
}

// TestLoadStaticTokensListParsesEntries covers the comma-separated form's
// two shapes together: an explicit owner=<owner_id>:<token> pair, and a
// bare token falling back to the "static" default the same way the
// singular variable does.
func TestLoadStaticTokensListParsesEntries(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_AUTH_MODE":          "static",
		"SRS_AUTH_STATIC_TOKENS": "owner=owner-a:tok-1, tok-2",
	})
	want := map[string]string{"tok-1": "owner-a", "tok-2": "static"}
	if len(cfg.Auth.StaticTokens) != len(want) {
		t.Fatalf("Auth.StaticTokens = %#v, want %#v", cfg.Auth.StaticTokens, want)
	}
	for token, owner := range want {
		if got := cfg.Auth.StaticTokens[token]; got != owner {
			t.Fatalf("Auth.StaticTokens[%q] = %q, want %q", token, got, owner)
		}
	}
}

// TestLoadStaticTokensListBareEntryRejectsUnescapedColon proves an
// unmarked, unescaped colon in a bare entry is refused rather than
// silently interpreted either way (as a token boundary or as plain
// content): an operator gets a loud, actionable error naming both correct
// spellings, never a table entry that quietly means something other than
// what was written.
func TestLoadStaticTokensListBareEntryRejectsUnescapedColon(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_AUTH_MODE":          "static",
		"SRS_AUTH_STATIC_TOKENS": "sk-live:9f3a2b1c",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of a bare entry containing an unescaped ':'")
	}
	const want = `SRS_AUTH_STATIC_TOKENS: entry "sk-live:9f3a2b1c" contains an unescaped ':'`
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
	if !strings.Contains(err.Error(), "owner=<owner_id>:<token>") {
		t.Fatalf("Load() error = %q, want it to name the owner= alternative", err.Error())
	}
}

// TestLoadStaticTokensListBareEntryWithEscapedColonKeepsColonWhole proves
// the escaped form the rejection above points an operator at actually
// works: a bare token that must contain a colon lands in the map with
// that colon intact, once escaped, not split into a shorter token plus a
// fabricated owner.
func TestLoadStaticTokensListBareEntryWithEscapedColonKeepsColonWhole(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_AUTH_MODE":          "static",
		"SRS_AUTH_STATIC_TOKENS": `sk-live\:9f3a2b1c`,
	})
	want := map[string]string{"sk-live:9f3a2b1c": "static"}
	if len(cfg.Auth.StaticTokens) != len(want) || cfg.Auth.StaticTokens["sk-live:9f3a2b1c"] != "static" {
		t.Fatalf("Auth.StaticTokens = %#v, want %#v", cfg.Auth.StaticTokens, want)
	}
	if _, shorter := cfg.Auth.StaticTokens["sk-live"]; shorter {
		t.Fatal("Auth.StaticTokens contains the truncated prefix \"sk-live\" as its own key")
	}
}

// TestLoadStaticTokensListEscapedCommaSurvivesSplit proves a token needing
// a literal comma crosses the list's own comma split whole, rather than
// being cut into two shorter, independently valid credentials.
func TestLoadStaticTokensListEscapedCommaSurvivesSplit(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_AUTH_MODE":          "static",
		"SRS_AUTH_STATIC_TOKENS": `sk-part1\,sk-part2`,
	})
	want := map[string]string{"sk-part1,sk-part2": "static"}
	if len(cfg.Auth.StaticTokens) != len(want) || cfg.Auth.StaticTokens["sk-part1,sk-part2"] != "static" {
		t.Fatalf("Auth.StaticTokens = %#v, want %#v", cfg.Auth.StaticTokens, want)
	}
	for _, fragment := range []string{"sk-part1", "sk-part2"} {
		if _, ok := cfg.Auth.StaticTokens[fragment]; ok {
			t.Fatalf("Auth.StaticTokens contains fragment %q as its own key", fragment)
		}
	}
}

// TestLoadStaticTokensListOwnerOverrideRejectsMalformedEntry pins the
// parser's own rejection, distinct from validate's separate "must be
// non-empty" check above: this fires while STILL BUILDING the map, for one
// bad entry within an otherwise well-formed list, before validate ever
// runs. Each case is a shape that starts with the "owner=" marker but does
// not carry both a non-empty owner and a non-empty token after it.
func TestLoadStaticTokensListOwnerOverrideRejectsMalformedEntry(t *testing.T) {
	cases := []struct {
		name  string
		entry string
	}{
		{"missing_colon", "owner=tenantA"},
		{"empty_owner", "owner=:tok-1"},
		{"empty_token", "owner=tenantA:"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Load(env(map[string]string{
				"SRS_AUTH_MODE":          "static",
				"SRS_AUTH_STATIC_TOKENS": c.entry,
			}))
			if err == nil {
				t.Fatalf("Load() = nil error, want rejection of owner= entry %q", c.entry)
			}
			const want = "SRS_AUTH_STATIC_TOKENS: an owner= entry must be owner=<owner_id>:<token>"
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
			}
		})
	}
}

// TestLoadPostgresMinConnsExceedsMaxConns pins the offending MaxConns value
// into the message, the same way the earlier bound tests do, and uses
// explicit values for both sides rather than relying on MaxConns' own
// default so the test keeps meaning the same thing if that default ever
// changes.
func TestLoadPostgresMinConnsExceedsMaxConns(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_POSTGRES_MAX_CONNS": "5",
		"SRS_POSTGRES_MIN_CONNS": "6",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of SRS_POSTGRES_MIN_CONNS > SRS_POSTGRES_MAX_CONNS")
	}
	const want = "SRS_POSTGRES_MIN_CONNS: must be <= SRS_POSTGRES_MAX_CONNS (5)"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

// TestLoadPostgresMinConnsEqualsMaxConnsAccepted is the boundary this bound
// actually turns on: MinConns == MaxConns is a legal pool of exactly one
// size, not "min exceeds max," so it must not be rejected.
func TestLoadPostgresMinConnsEqualsMaxConnsAccepted(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_POSTGRES_MAX_CONNS": "6",
		"SRS_POSTGRES_MIN_CONNS": "6",
	})
	if cfg.Postgres.MaxConns != 6 || cfg.Postgres.MinConns != 6 {
		t.Fatalf("Postgres.{Min,Max}Conns = %d,%d, want 6,6", cfg.Postgres.MinConns, cfg.Postgres.MaxConns)
	}
}

// TestLoadRedisURLRejectsParseFailure and
// TestLoadRedisURLRejectsMissingScheme cover the check's two independent
// failure shapes (url.Parse itself erroring, versus parsing fine but
// resolving no scheme at all) separately, since a mutation could plausibly
// break either half of the `||` while leaving the other intact.
func TestLoadRedisURLRejectsParseFailure(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_REDIS_URL": "://bad",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of an unparseable SRS_REDIS_URL")
	}
	const want = `SRS_REDIS_URL: must be a redis:// or rediss:// url, got "://bad"`
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

func TestLoadRedisURLRejectsMissingScheme(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_REDIS_URL": "just-a-string",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of a schemeless SRS_REDIS_URL")
	}
	const want = `SRS_REDIS_URL: must be a redis:// or rediss:// url, got "just-a-string"`
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

func TestLoadRedisURLAcceptsRedisAndRediss(t *testing.T) {
	for _, scheme := range []string{"redis", "rediss"} {
		t.Run(scheme, func(t *testing.T) {
			url := scheme + "://cache.invalid:6379"
			cfg := mustLoad(t, map[string]string{"SRS_REDIS_URL": url})
			if cfg.Redis.URL != url {
				t.Fatalf("Redis.URL = %q, want %q", cfg.Redis.URL, url)
			}
		})
	}
}

// TestLoadTracingEndpointRequiredWhenEnabled and
// TestLoadTracingEndpointNotRequiredWhenDisabled cover both sides of the
// `&&`: the requirement must fire when tracing is on and vanish when it is
// off, not merely "an empty endpoint is always fine" or "always rejected."
func TestLoadTracingEndpointRequiredWhenEnabled(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_TRACING_ENABLED": "true",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of SRS_TRACING_ENABLED=true with no endpoint")
	}
	const want = "SRS_TRACING_ENDPOINT: is required when SRS_TRACING_ENABLED=true"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

func TestLoadTracingEndpointNotRequiredWhenDisabled(t *testing.T) {
	cfg := mustLoad(t, nil)
	if cfg.Tracing.Enabled {
		t.Fatalf("Tracing.Enabled = true, want false (default)")
	}
	if cfg.Tracing.Endpoint != "" {
		t.Fatalf("Tracing.Endpoint = %q, want empty", cfg.Tracing.Endpoint)
	}
}

func TestLoadTracingAcceptsEndpointWhenEnabled(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_TRACING_ENABLED":  "true",
		"SRS_TRACING_ENDPOINT": "http://collector.invalid:4318",
	})
	if !cfg.Tracing.Enabled {
		t.Fatal("Tracing.Enabled = false, want true")
	}
	if cfg.Tracing.Endpoint != "http://collector.invalid:4318" {
		t.Fatalf("Tracing.Endpoint = %q, want %q", cfg.Tracing.Endpoint, "http://collector.invalid:4318")
	}
}

// TestLoadAPIAddrEqualsAdminAddrRejected and
// TestLoadAPIAddrDiffersFromAdminAddrAccepted use non-default addresses on
// both sides so the assertion is about the equality check itself, not about
// either field happening to keep its default.
func TestLoadAPIAddrEqualsAdminAddrRejected(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_API_ADDR":   ":9999",
		"SRS_ADMIN_ADDR": ":9999",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of SRS_API_ADDR == SRS_ADMIN_ADDR")
	}
	const want = "SRS_ADMIN_ADDR: must differ from SRS_API_ADDR so metrics and probes stay off the public listener"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

func TestLoadAPIAddrDiffersFromAdminAddrAccepted(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_API_ADDR":   ":9001",
		"SRS_ADMIN_ADDR": ":9002",
	})
	if cfg.APIAddr != ":9001" || cfg.AdminAddr != ":9002" {
		t.Fatalf("APIAddr,AdminAddr = %q,%q, want :9001,:9002", cfg.APIAddr, cfg.AdminAddr)
	}
}

// --- Reasoning: sealed reasoning is off by default, fails loudly at
// startup on any cross-field inconsistency, and never surfaces a raw or
// base64 key in an error string. ---

// The two 32-byte fixtures below match internal/sealed's own test fixtures
// byte for byte, base64-encoded the way SRS_REASONING_SEAL_KEYS expects.
const (
	reasoningKey1Base64 = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
	reasoningKey2Base64 = "ZmVkY2JhOTg3NjU0MzIxMGZlZGNiYTk4NzY1NDMyMTA="
)

// TestReasoningSealKeyLenMatchesSealedPackage pins the length this loader
// enforces against internal/sealed's own exported constant directly,
// rather than trusting the two literals to stay equal by inspection: a
// config that accepts a key length internal/sealed.NewSealer would go on to
// reject turns a validation failure this function is supposed to catch at
// startup into one NewSealer discovers instead, later, at the first sealed
// turn.
func TestReasoningSealKeyLenMatchesSealedPackage(t *testing.T) {
	if reasoningSealKeyLen != sealed.KeyLen {
		t.Fatalf("reasoningSealKeyLen = %d, sealed.KeyLen = %d, want equal", reasoningSealKeyLen, sealed.KeyLen)
	}
}

func TestLoadReasoningDefaultsOff(t *testing.T) {
	cfg := mustLoad(t, nil)
	if len(cfg.Reasoning.SealKeys) != 0 {
		t.Fatalf("Reasoning.SealKeys = %v, want empty", cfg.Reasoning.SealKeys)
	}
	if cfg.Reasoning.ActiveSealKey != "" {
		t.Fatalf("Reasoning.ActiveSealKey = %q, want empty", cfg.Reasoning.ActiveSealKey)
	}
	if cfg.Reasoning.Configured() {
		t.Fatal("Reasoning.Configured() = true, want false with no keys set")
	}
}

// TestLoadReasoningParsesKeysAndDecodesTheirValue is the hazard this suite
// exists to avoid: proving the map carries the key id (presence) is not the
// same as proving it decoded to the right 32 bytes (value). Both keys are
// checked against their own exact decoded fixture, not merely for a
// non-nil entry or a matching length.
func TestLoadReasoningParsesKeysAndDecodesTheirValue(t *testing.T) {
	cfg := mustLoad(t, map[string]string{
		"SRS_REASONING_SEAL_KEYS":       "k1:" + reasoningKey1Base64 + ",k2:" + reasoningKey2Base64,
		"SRS_REASONING_SEAL_ACTIVE_KEY": "k1",
	})
	if len(cfg.Reasoning.SealKeys) != 2 {
		t.Fatalf("len(Reasoning.SealKeys) = %d, want 2: %v", len(cfg.Reasoning.SealKeys), cfg.Reasoning.SealKeys)
	}
	wantK1 := []byte("0123456789abcdef0123456789abcdef")
	wantK2 := []byte("fedcba9876543210fedcba9876543210")
	if got := cfg.Reasoning.SealKeys["k1"]; string(got) != string(wantK1) {
		t.Fatalf("Reasoning.SealKeys[k1] = %q, want %q", got, wantK1)
	}
	if got := cfg.Reasoning.SealKeys["k2"]; string(got) != string(wantK2) {
		t.Fatalf("Reasoning.SealKeys[k2] = %q, want %q", got, wantK2)
	}
	if cfg.Reasoning.ActiveSealKey != "k1" {
		t.Fatalf("Reasoning.ActiveSealKey = %q, want %q", cfg.Reasoning.ActiveSealKey, "k1")
	}
	if !cfg.Reasoning.Configured() {
		t.Fatal("Reasoning.Configured() = false, want true with keys set")
	}
}

func TestLoadReasoningRejectsActiveKeyMissingWhenKeysSet(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_REASONING_SEAL_KEYS": "k1:" + reasoningKey1Base64,
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of SRS_REASONING_SEAL_KEYS with no active key named")
	}
	const want = "SRS_REASONING_SEAL_ACTIVE_KEY: is required when SRS_REASONING_SEAL_KEYS is set"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

func TestLoadReasoningRejectsActiveKeyNotAmongConfiguredKeys(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_REASONING_SEAL_KEYS":       "k1:" + reasoningKey1Base64,
		"SRS_REASONING_SEAL_ACTIVE_KEY": "does-not-exist",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of an active key absent from SRS_REASONING_SEAL_KEYS")
	}
	const want = "SRS_REASONING_SEAL_ACTIVE_KEY: names a key id not present in SRS_REASONING_SEAL_KEYS"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

func TestLoadReasoningRejectsActiveKeySetWithNoKeysConfigured(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_REASONING_SEAL_ACTIVE_KEY": "k1",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of an active key with SRS_REASONING_SEAL_KEYS unset")
	}
	const want = "SRS_REASONING_SEAL_ACTIVE_KEY: is set but SRS_REASONING_SEAL_KEYS is empty"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

// TestLoadReasoningRejectsWrongLengthKeyWithoutLoggingIt proves both halves
// at once: a 16-byte key is rejected rather than silently loaded under a
// weaker cipher strength, and the resulting error names the offending key
// id and its wrong byte length while never containing the key's own base64
// text.
func TestLoadReasoningRejectsWrongLengthKeyWithoutLoggingIt(t *testing.T) {
	const shortKeyBase64 = "MDEyMzQ1Njc4OWFiY2RlZg==" // 16 raw bytes, not 32
	_, err := Load(env(map[string]string{
		"SRS_REASONING_SEAL_KEYS":       "k1:" + shortKeyBase64,
		"SRS_REASONING_SEAL_ACTIVE_KEY": "k1",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of a 16-byte reasoning seal key")
	}
	msg := err.Error()
	if !strings.Contains(msg, "k1") || !strings.Contains(msg, "16 bytes") {
		t.Fatalf("Load() error = %q, want it to name the key id and its actual byte length", msg)
	}
	if strings.Contains(msg, shortKeyBase64) {
		t.Fatalf("Load() error = %q, contains the key's own base64 text", msg)
	}
}

func TestLoadReasoningRejectsMalformedEntry(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_REASONING_SEAL_KEYS":       "not-a-key-value-pair",
		"SRS_REASONING_SEAL_ACTIVE_KEY": "k1",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of an entry with no id:base64key shape")
	}
	const want = "SRS_REASONING_SEAL_KEYS: entry 1 must be id:base64key"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

// TestLoadReasoningRejectsBareKeyWithoutLoggingIt is the shape an operator
// actually produces by this mistake: a real, valid 32-byte key with no
// "id:" prefix at all, which is exactly what Cut leaves entirely inside id
// once there is no colon to split on. A fixture that is not real key
// material (as TestLoadReasoningRejectsMalformedEntry's own "not-a-key-
// value-pair" is) cannot prove the error never echoes it — this is the
// case that actually reached a real key into a startup error before the
// malformed-entry branch stopped interpolating entry at all.
func TestLoadReasoningRejectsBareKeyWithoutLoggingIt(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_REASONING_SEAL_KEYS":       reasoningKey1Base64,
		"SRS_REASONING_SEAL_ACTIVE_KEY": "k1",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of a bare key with no id: prefix")
	}
	msg := err.Error()
	if !strings.Contains(msg, "entry 1 must be id:base64key") {
		t.Fatalf("Load() error = %q, want it to name the malformed entry's position", msg)
	}
	if strings.Contains(msg, reasoningKey1Base64) {
		t.Fatalf("Load() error = %q, contains the bare key's own base64 text", msg)
	}
}

// TestLoadReasoningRejectsSecondEntryMalformedNamesItsOwnPosition proves the
// index in the error is the entry's own 1-based position in the
// comma-separated list, not a fixed literal that happens to read "1" for
// every malformed entry regardless of where it actually is.
func TestLoadReasoningRejectsSecondEntryMalformedNamesItsOwnPosition(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_REASONING_SEAL_KEYS":       "k1:" + reasoningKey1Base64 + "," + reasoningKey2Base64,
		"SRS_REASONING_SEAL_ACTIVE_KEY": "k1",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of the second, bare-key entry")
	}
	msg := err.Error()
	if !strings.Contains(msg, "entry 2 must be id:base64key") {
		t.Fatalf("Load() error = %q, want it to name entry 2, not entry 1", msg)
	}
	if strings.Contains(msg, reasoningKey2Base64) {
		t.Fatalf("Load() error = %q, contains the second entry's own key material", msg)
	}
}

func TestLoadReasoningRejectsKeyIDContainingTheTokenSeparator(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_REASONING_SEAL_KEYS":       "k.1:" + reasoningKey1Base64,
		"SRS_REASONING_SEAL_ACTIVE_KEY": "k.1",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of a key id containing a dot")
	}
	const want = "must not contain"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}

func TestLoadReasoningRejectsDuplicateKeyID(t *testing.T) {
	_, err := Load(env(map[string]string{
		"SRS_REASONING_SEAL_KEYS":       "k1:" + reasoningKey1Base64 + ",k1:" + reasoningKey2Base64,
		"SRS_REASONING_SEAL_ACTIVE_KEY": "k1",
	}))
	if err == nil {
		t.Fatal("Load() = nil error, want rejection of a repeated key id")
	}
	const want = "SRS_REASONING_SEAL_KEYS: key id \"k1\" is repeated"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Load() error = %q, want it to contain %q", err.Error(), want)
	}
}
