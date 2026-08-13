// Package config loads the whole server configuration from the process
// environment. Nothing is read from files or flags: the deployment surface is a
// single env block, which keeps the container image and the chart honest.
package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"
)

const EnvPrefix = "SRS_"

// APIKeyMode decides which credential the upstream chat.completions client
// presents.
type APIKeyMode string

const (
	// APIKeyPassthrough forwards the caller bearer token untouched. The server
	// never stores credentials in this mode.
	APIKeyPassthrough APIKeyMode = "passthrough"
	// APIKeyStatic presents one fixed service credential for every call.
	APIKeyStatic APIKeyMode = "static"
	// APIKeyNone sends no Authorization header at all.
	APIKeyNone APIKeyMode = "none"
)

// AuthMode selects the authentication plugin that yields owner_id.
type AuthMode string

const (
	AuthPassthrough        AuthMode = "passthrough"
	AuthUpstreamIntrospect AuthMode = "upstream-introspect"
	AuthOIDC               AuthMode = "oidc"
	AuthStatic             AuthMode = "static"
	AuthNone               AuthMode = "none"
)

// ReasoningMode selects how reasoning text is read back from the upstream.
type ReasoningMode string

const (
	// ReasoningAuto accepts whichever of the two shapes the upstream sends.
	ReasoningAuto            ReasoningMode = "auto"
	ReasoningContentField    ReasoningMode = "reasoning_content"
	ReasoningInlineThinkTags ReasoningMode = "inline_think"
	// ReasoningInlineThinkTagsPreseeded is ReasoningInlineThinkTags for a
	// backend whose chat template pre-seeds the opening think marker before
	// the model's own tokens start, so a streamed delta only ever carries
	// the eventual close. A delta stream that never shows an opening marker
	// looks identical whether the backend pre-seeds it or simply never
	// thinks at all, so neither ReasoningAuto's detection nor the plain
	// ReasoningInlineThinkTags mode can ever resolve to this one on their
	// own: it is reachable only by an operator naming it here.
	ReasoningInlineThinkTagsPreseeded ReasoningMode = "inline_think_preseeded"
)

const (
	LogFormatJSON = "json"
	LogFormatText = "text"
)

type Config struct {
	ServiceName          string
	APIAddr              string
	AdminAddr            string
	LogLevel             slog.Level
	LogFormat            string
	MaxRequestBytes      int64
	RequestTimeout       time.Duration
	MaxConcurrentStreams int
	DrainTimeout         time.Duration

	Upstream  Upstream
	Auth      Auth
	Postgres  Postgres
	Redis     Redis
	Store     Store
	Jobs      Jobs
	Tracing   Tracing
	Reasoning Reasoning
}

type Upstream struct {
	BaseURL             string
	APIKeyMode          APIKeyMode
	APIKey              string
	Timeout             time.Duration
	ConnectTimeout      time.Duration
	MaxRetries          int
	MaxIdleConnsPerHost int
	ReasoningMode       ReasoningMode
}

type Auth struct {
	Mode          AuthMode
	OwnerClaim    string
	CacheTTL      time.Duration
	IntrospectURL string
	OIDCIssuer    string
	OIDCAudience  string
	OIDCJWKSURL   string
	// StaticTokens maps a bearer token to the owner_id it authenticates as.
	StaticTokens map[string]string
	// AnonymousOwnerID is the owner_id handed out by the none mode.
	AnonymousOwnerID string
}

type Postgres struct {
	DSN              string
	MaxConns         int
	MinConns         int
	StatementTimeout time.Duration
}

// Configured reports whether persistent state is available. With no DSN the
// server still serves the store:false path end to end.
func (p Postgres) Configured() bool { return p.DSN != "" }

type Redis struct {
	Enabled        bool
	URL            string
	EventBufferTTL time.Duration
}

// Configured reports whether the optional cache is usable. Without it the server
// loses resumable streams and the key-validation cache and nothing else.
func (r Redis) Configured() bool { return r.Enabled && r.URL != "" }

type Store struct {
	RetentionDays    int
	SnapshotInterval int
	Compression      string
	// MaxChainDepth bounds how far previous_response_id is followed so a
	// branch or a cycle costs a bounded number of queries.
	MaxChainDepth int
	// MaxHistoryItems bounds how many items a from-items history rebuild is
	// allowed to collect, so a conversation with an unbounded number of
	// turns costs a bounded number of rows instead of however many the
	// whole chain actually has.
	MaxHistoryItems int
	// PrefixWalkDepth defaults past a full snapshot interval, because a walk
	// that stops short of the nearest snapshot can never use the fast path
	// at all.
	PrefixWalkDepth int
}

const (
	CompressionZstd = "zstd"
	CompressionNone = "none"
)

// Jobs configures internal/jobs.Runner. There is no Workers field: the
// runner is three fixed, named kinds (reaper, partition maintenance,
// retention), each on its own goroutine, not a pool of workers pulling from
// a shared queue - a "worker count" has no honest meaning to apply it to.
// SRS_JOBS_WORKERS is intentionally not read anywhere in this module.
type Jobs struct {
	Enabled       bool
	PollInterval  time.Duration
	ReaperTimeout time.Duration
}

type Tracing struct {
	Enabled     bool
	Endpoint    string
	SampleRatio float64
}

// Reasoning configures sealed reasoning: an encrypted blob a client that
// asked for store:false can hold and echo back on its next turn, so a
// server with nothing persisted for that turn can still recover the
// reasoning text it produced. See internal/sealed for the encryption
// itself; this struct only carries what Load resolves from the process
// environment.
type Reasoning struct {
	// SealKeys maps a key id (the prefix a sealed token carries on the
	// wire) to its raw 32-byte AES-256-GCM key. Empty is how the feature
	// stays off: a client that asks for reasoning.encrypted_content still
	// gets a normal response, just with no encrypted_content field on it,
	// rather than a request this deployment refuses outright for asking
	// for something optional.
	SealKeys map[string][]byte
	// ActiveSealKey names which entry in SealKeys new tokens are sealed
	// under. Every other entry stays valid for opening a token minted
	// before a rotation pointed this at a different id, which is the
	// entire reason a token carries its own key id rather than assuming
	// one deployment-wide key.
	ActiveSealKey string
}

// Configured reports whether sealed reasoning is turned on at all: at least
// one key loaded, which validate() guarantees also carries a valid
// ActiveSealKey once Load has returned without error.
func (r Reasoning) Configured() bool { return len(r.SealKeys) > 0 }

// Lookup mirrors os.LookupEnv so the loader stays testable.
type Lookup func(key string) (string, bool)

func Load(lookup Lookup) (*Config, error) {
	l := &loader{lookup: lookup}

	cfg := &Config{
		ServiceName:          l.str("SERVICE_NAME", "stateful-responses-server"),
		APIAddr:              l.str("API_ADDR", ":8080"),
		AdminAddr:            l.str("ADMIN_ADDR", ":9090"),
		LogLevel:             l.level("LOG_LEVEL", slog.LevelInfo),
		LogFormat:            l.enum("LOG_FORMAT", LogFormatJSON, LogFormatJSON, LogFormatText),
		MaxRequestBytes:      int64(l.intMin("MAX_REQUEST_BYTES", 8<<20, 1024)),
		RequestTimeout:       l.duration("REQUEST_TIMEOUT", 10*time.Minute),
		MaxConcurrentStreams: l.intMin("MAX_CONCURRENT_STREAMS", 256, 1),
		DrainTimeout:         l.duration("DRAIN_TIMEOUT", 120*time.Second),

		Upstream: Upstream{
			BaseURL:             strings.TrimRight(l.str("UPSTREAM_BASE_URL", ""), "/"),
			APIKeyMode:          APIKeyMode(l.enum("UPSTREAM_API_KEY_MODE", string(APIKeyPassthrough), string(APIKeyPassthrough), string(APIKeyStatic), string(APIKeyNone))),
			APIKey:              l.str("UPSTREAM_API_KEY", ""),
			Timeout:             l.duration("UPSTREAM_TIMEOUT", 10*time.Minute),
			ConnectTimeout:      l.duration("UPSTREAM_CONNECT_TIMEOUT", 5*time.Second),
			MaxRetries:          l.intMin("UPSTREAM_MAX_RETRIES", 2, 0),
			MaxIdleConnsPerHost: l.intMin("UPSTREAM_MAX_IDLE_CONNS_PER_HOST", 128, 1),
			ReasoningMode: ReasoningMode(l.enum("UPSTREAM_REASONING_MODE", string(ReasoningAuto),
				string(ReasoningAuto), string(ReasoningContentField), string(ReasoningInlineThinkTags), string(ReasoningInlineThinkTagsPreseeded))),
		},

		Auth: Auth{
			Mode: AuthMode(l.enum("AUTH_MODE", string(AuthPassthrough),
				string(AuthPassthrough), string(AuthUpstreamIntrospect), string(AuthOIDC), string(AuthStatic), string(AuthNone))),
			OwnerClaim:       l.str("AUTH_OWNER_CLAIM", "sub"),
			CacheTTL:         l.duration("AUTH_CACHE_TTL", 5*time.Minute),
			IntrospectURL:    l.str("AUTH_INTROSPECT_URL", ""),
			OIDCIssuer:       l.str("AUTH_OIDC_ISSUER", ""),
			OIDCAudience:     l.str("AUTH_OIDC_AUDIENCE", ""),
			OIDCJWKSURL:      l.str("AUTH_OIDC_JWKS_URL", ""),
			StaticTokens:     l.staticTokens(),
			AnonymousOwnerID: l.str("AUTH_ANONYMOUS_OWNER_ID", "anonymous"),
		},

		Postgres: Postgres{
			DSN:              l.str("POSTGRES_DSN", ""),
			MaxConns:         l.intMin("POSTGRES_MAX_CONNS", 20, 1),
			MinConns:         l.intMin("POSTGRES_MIN_CONNS", 2, 0),
			StatementTimeout: l.duration("POSTGRES_STATEMENT_TIMEOUT", 30*time.Second),
		},

		Redis: Redis{
			Enabled:        l.boolean("REDIS_ENABLED", true),
			URL:            l.str("REDIS_URL", ""),
			EventBufferTTL: l.duration("REDIS_EVENT_BUFFER_TTL", 24*time.Hour),
		},

		Store: Store{
			RetentionDays:    l.intMin("STORE_RETENTION_DAYS", 30, 1),
			SnapshotInterval: l.intMin("STORE_PREFIX_SNAPSHOT_INTERVAL", 8, 1),
			Compression:      l.enum("STORE_COMPRESSION", CompressionZstd, CompressionZstd, CompressionNone),
			MaxChainDepth:    l.intMin("STORE_MAX_CHAIN_DEPTH", 256, 1),
			MaxHistoryItems:  l.intMin("STORE_MAX_HISTORY_ITEMS", 4096, 1),
			// A zero default is the "not set" sentinel validate derives
			// from SnapshotInterval once the rest of Load has finished, not
			// a value ever handed to a caller: see validate below.
			PrefixWalkDepth: l.intMin("STORE_PREFIX_WALK_DEPTH", 0, 0),
		},

		Jobs: Jobs{
			Enabled:       l.boolean("JOBS_ENABLED", true),
			PollInterval:  l.duration("JOBS_POLL_INTERVAL", 2*time.Second),
			ReaperTimeout: l.duration("JOBS_REAPER_TIMEOUT", 15*time.Minute),
		},

		Tracing: Tracing{
			Enabled:     l.boolean("TRACING_ENABLED", false),
			Endpoint:    l.str("TRACING_ENDPOINT", ""),
			SampleRatio: l.ratio("TRACING_SAMPLE_RATIO", 0.01),
		},

		Reasoning: Reasoning{
			SealKeys:      l.reasoningSealKeys(),
			ActiveSealKey: l.str("REASONING_SEAL_ACTIVE_KEY", ""),
		},
	}

	l.validate(cfg)

	if err := errors.Join(l.errs...); err != nil {
		return nil, err
	}
	return cfg, nil
}

type loader struct {
	lookup Lookup
	errs   []error
}

func (l *loader) fail(key string, format string, args ...any) {
	l.errs = append(l.errs, fmt.Errorf("%s%s: %s", EnvPrefix, key, fmt.Sprintf(format, args...)))
}

func (l *loader) raw(key string) (string, bool) {
	v, ok := l.lookup(EnvPrefix + key)
	if !ok {
		return "", false
	}
	v = strings.TrimSpace(v)
	if v == "" {
		return "", false
	}
	return v, true
}

func (l *loader) str(key, def string) string {
	if v, ok := l.raw(key); ok {
		return v
	}
	return def
}

func (l *loader) enum(key, def string, allowed ...string) string {
	v := l.str(key, def)
	for _, a := range allowed {
		if v == a {
			return v
		}
	}
	l.fail(key, "must be one of %s, got %q", strings.Join(allowed, ", "), v)
	return def
}

func (l *loader) intMin(key string, def, min int) int {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	var n int
	if _, err := fmt.Sscanf(v, "%d", &n); err != nil {
		l.fail(key, "must be an integer, got %q", v)
		return def
	}
	if n < min {
		l.fail(key, "must be >= %d, got %d", min, n)
		return def
	}
	return n
}

func (l *loader) boolean(key string, def bool) bool {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	switch strings.ToLower(v) {
	case "1", "t", "true", "yes", "on":
		return true
	case "0", "f", "false", "no", "off":
		return false
	default:
		l.fail(key, "must be a boolean, got %q", v)
		return def
	}
}

// duration accepts a Go duration string and, for chart friendliness, a bare
// number of seconds.
func (l *loader) duration(key string, def time.Duration) time.Duration {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	if d, err := time.ParseDuration(v); err == nil {
		if d <= 0 {
			l.fail(key, "must be positive, got %q", v)
			return def
		}
		return d
	}
	var secs float64
	if _, err := fmt.Sscanf(v, "%g", &secs); err == nil && secs > 0 {
		return time.Duration(secs * float64(time.Second))
	}
	l.fail(key, "must be a duration such as 30s or a number of seconds, got %q", v)
	return def
}

func (l *loader) ratio(key string, def float64) float64 {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	var f float64
	if _, err := fmt.Sscanf(v, "%g", &f); err != nil {
		l.fail(key, "must be a number, got %q", v)
		return def
	}
	if f < 0 || f > 1 {
		l.fail(key, "must be within [0, 1], got %v", f)
		return def
	}
	return f
}

func (l *loader) level(key string, def slog.Level) slog.Level {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(v)); err != nil {
		l.fail(key, "must be one of debug, info, warn, error, got %q", v)
		return def
	}
	return lvl
}

// staticTokens reads either the singular SRS_AUTH_STATIC_TOKEN (paired with
// SRS_AUTH_STATIC_OWNER_ID) or the plural SRS_AUTH_STATIC_TOKENS: a comma
// separated list of entries, each a bare token - falling back to the
// "static" default owner, exactly like the singular pair's own default -
// or one carrying its own owner as "owner=<owner_id>:<token>".
//
// ':' and ',' are both reserved inside a bare entry, for the same reason:
// splitting positionally on either character cannot tell a real delimiter
// from a token that simply happens to contain one, since both produce the
// identical shape and there is nothing left in the string to decide it by
// once the split has already happened. Rather than guess, a bare entry
// containing an unescaped ':' is rejected outright - see the fail call
// below - naming both ways to fix it: escape the colon ("\:") if it is
// really part of the token, or add the "owner=" marker if an owner
// override was intended. A literal comma is written the same way, "\,";
// a literal backslash is "\\". The "owner=" marker itself removes the
// same ambiguity for an owner override without needing escaping: it is
// recognised by a literal prefix no bearer token has a reason to start
// with, not by guessing from whichever delimiter shows up first, and only
// the text after that prefix is ever split, once, on its own first ':' -
// a token after that point may contain any number of further colons with
// no ambiguity, since the boundary is already fixed by the marker.
func (l *loader) staticTokens() map[string]string {
	out := map[string]string{}
	if v, ok := l.raw("AUTH_STATIC_TOKEN"); ok {
		out[v] = l.str("AUTH_STATIC_OWNER_ID", "static")
	}
	v, ok := l.raw("AUTH_STATIC_TOKENS")
	if !ok {
		return out
	}
	for _, raw := range splitStaticTokenList(v) {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		if rest, hasOwner := strings.CutPrefix(entry, "owner="); hasOwner {
			o, t, hasColon := strings.Cut(rest, ":")
			o = strings.TrimSpace(o)
			t = strings.TrimSpace(t)
			if !hasColon || o == "" || t == "" {
				l.fail("AUTH_STATIC_TOKENS", "an owner= entry must be owner=<owner_id>:<token>, got %q", entry)
				continue
			}
			out[unescapeStaticToken(t)] = unescapeStaticToken(o)
			continue
		}
		if hasUnescapedColon(entry) {
			l.fail("AUTH_STATIC_TOKENS", "entry %q contains an unescaped ':'; escape it as \\: for a literal colon in the token, or write owner=<owner_id>:<token> for an owner override", entry)
			continue
		}
		out[unescapeStaticToken(entry)] = "static"
	}
	return out
}

// splitStaticTokenList splits raw on every comma that is not itself
// preceded by a backslash. Escape sequences are left exactly as written in
// each returned entry - "\," stays two characters, not one - because
// deciding what an escape means (a literal delimiter here, a rejected
// unescaped ':' there) depends on which of the two entry shapes staticTokens
// resolves it against; unescapeStaticToken is what finally turns a
// surviving escape into the literal character it names. Splitting on every
// comma outright, the way strings.Split would, consumes an unescaped
// comma before any per-entry logic ever saw the value it belonged to: a
// token that must contain a literal comma would be cut into two shorter,
// independently valid credentials, each authenticating on its own,
// silently, since neither looks malformed by itself.
func splitStaticTokenList(raw string) []string {
	var entries []string
	var cur strings.Builder
	escaped := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		switch {
		case escaped:
			cur.WriteByte('\\')
			cur.WriteByte(c)
			escaped = false
		case c == '\\':
			escaped = true
		case c == ',':
			entries = append(entries, cur.String())
			cur.Reset()
		default:
			cur.WriteByte(c)
		}
	}
	if escaped {
		cur.WriteByte('\\')
	}
	entries = append(entries, cur.String())
	return entries
}

// hasUnescapedColon reports whether s contains a ':' not immediately
// preceded by a backslash. staticTokens uses this to refuse a bare entry
// outright rather than silently deciding, on its behalf, whether a colon
// was meant as a delimiter or as token content.
func hasUnescapedColon(s string) bool {
	escaped := false
	for i := 0; i < len(s); i++ {
		switch {
		case escaped:
			escaped = false
		case s[i] == '\\':
			escaped = true
		case s[i] == ':':
			return true
		}
	}
	return false
}

// unescapeStaticToken resolves the escape sequences staticTokens' own doc
// comment documents - "\,", "\:" and "\\" recover a literal comma, colon
// or backslash - and passes every other byte through unchanged, including
// a backslash followed by a character that names no recognised escape:
// silently dropping an unrecognised escape's backslash would be its own
// silent-truncation bug, the exact class this whole parser exists to
// avoid.
func unescapeStaticToken(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			switch s[i+1] {
			case ',', ':', '\\':
				b.WriteByte(s[i+1])
				i++
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// reasoningSealKeys parses SRS_REASONING_SEAL_KEYS: a comma-separated list
// of id:base64key entries. Every decoded key must be exactly 32 raw bytes
// (AES-256-GCM), checked here, at startup, rather than left for
// internal/sealed.NewSealer to discover on the first request: a wrong
// length fails loudly with the key id that named it and the length it
// actually decoded to, never with the key's own bytes, in either raw or
// base64 form.
func (l *loader) reasoningSealKeys() map[string][]byte {
	v, ok := l.raw("REASONING_SEAL_KEYS")
	if !ok {
		return nil
	}
	out := map[string][]byte{}
	for i, entry := range strings.Split(v, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		id, encoded, hasKey := strings.Cut(entry, ":")
		id = strings.TrimSpace(id)
		encoded = strings.TrimSpace(encoded)
		if id == "" || !hasKey || encoded == "" {
			// entry itself is deliberately never interpolated below: an
			// operator who sets this variable to a bare base64 key with no
			// "id:" prefix at all (the ordinary shape of exactly this
			// mistake) has entry equal to the full key, and this branch is
			// what a malformed value reaches on every single restart of a
			// crash-looping pod. The 1-based position in the comma-separated
			// list is enough for an operator to find the offending entry
			// without this service ever placing key material in a log.
			l.fail("REASONING_SEAL_KEYS", "entry %d must be id:base64key (an id, a colon, then a base64 key); the entry's own text is never included in this error", i+1)
			continue
		}
		if strings.Contains(id, ".") {
			l.fail("REASONING_SEAL_KEYS", "key id %q must not contain %q, it is the sealed token's own separator", id, ".")
			continue
		}
		if _, dup := out[id]; dup {
			l.fail("REASONING_SEAL_KEYS", "key id %q is repeated", id)
			continue
		}
		key, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			l.fail("REASONING_SEAL_KEYS", "key %q is not valid base64", id)
			continue
		}
		if len(key) != reasoningSealKeyLen {
			l.fail("REASONING_SEAL_KEYS", "key %q decodes to %d bytes, want %d (AES-256-GCM)", id, len(key), reasoningSealKeyLen)
			continue
		}
		out[id] = key
	}
	return out
}

// reasoningSealKeyLen mirrors internal/sealed's own key length requirement.
// It is a copied literal, not an import of internal/sealed, the same
// no-sibling-dependency shape internal/translate keeps against
// internal/ids elsewhere in this codebase: this package validates the
// shape of what an operator configured without depending on the package
// that later consumes it, and TestReasoningSealKeysLengthMatchesSealedPackage
// pins the two constants against each other directly rather than trusting
// them to stay equal by inspection.
const reasoningSealKeyLen = 32

func (l *loader) validate(cfg *Config) {
	if cfg.Upstream.BaseURL == "" {
		l.fail("UPSTREAM_BASE_URL", "is required, for example http://upstream:8000/v1")
	} else if u, err := url.Parse(cfg.Upstream.BaseURL); err != nil || u.Scheme == "" || u.Host == "" {
		l.fail("UPSTREAM_BASE_URL", "must be an absolute http or https url, got %q", cfg.Upstream.BaseURL)
	} else if u.Scheme != "http" && u.Scheme != "https" {
		l.fail("UPSTREAM_BASE_URL", "scheme must be http or https, got %q", u.Scheme)
	}

	if cfg.Upstream.APIKeyMode == APIKeyStatic && cfg.Upstream.APIKey == "" {
		l.fail("UPSTREAM_API_KEY", "is required when SRS_UPSTREAM_API_KEY_MODE=static")
	}

	// AuthPassthrough and AuthNone need no companion field and are left out
	// of this switch entirely, on purpose: auth.Passthrough and auth.None
	// both authenticate every request they receive on their own. Static is
	// the third mode with a real implementation, so it earns a companion
	// check instead of a rejection. UpstreamIntrospect and OIDC have no
	// implementation behind them at all - auth.UpstreamIntrospect and
	// auth.OIDC both return auth.ErrNotConfigured unconditionally - so
	// nothing short of refusing to start is honest about a pod configured
	// to run either: letting Load succeed here would produce a process that
	// reports itself ready while every request it answers fails the same
	// way, regardless of whether IntrospectURL or OIDCIssuer is also set.
	switch cfg.Auth.Mode {
	case AuthStatic:
		if len(cfg.Auth.StaticTokens) == 0 {
			l.fail("AUTH_STATIC_TOKENS", "is required when SRS_AUTH_MODE=static")
		}
	case AuthUpstreamIntrospect:
		l.fail("AUTH_MODE", "upstream-introspect has no working implementation in this build; use static, passthrough, or none")
	case AuthOIDC:
		l.fail("AUTH_MODE", "oidc has no working implementation in this build; use static, passthrough, or none")
	}

	if cfg.Postgres.MinConns > cfg.Postgres.MaxConns {
		l.fail("POSTGRES_MIN_CONNS", "must be <= SRS_POSTGRES_MAX_CONNS (%d)", cfg.Postgres.MaxConns)
	}

	if cfg.Redis.URL != "" {
		if u, err := url.Parse(cfg.Redis.URL); err != nil || u.Scheme == "" {
			l.fail("REDIS_URL", "must be a redis:// or rediss:// url, got %q", cfg.Redis.URL)
		}
	}

	if cfg.Tracing.Enabled && cfg.Tracing.Endpoint == "" {
		l.fail("TRACING_ENDPOINT", "is required when SRS_TRACING_ENABLED=true")
	}

	if cfg.APIAddr == cfg.AdminAddr {
		l.fail("ADMIN_ADDR", "must differ from SRS_API_ADDR so metrics and probes stay off the public listener")
	}

	// Sealed reasoning fails loudly here, at startup, exactly like every
	// other cross-field rule in this function, rather than at the first
	// request that happens to need a key: an active id absent from the
	// configured keys, or set with no keys configured at all, must never
	// reach a running process only to be discovered the first time a
	// client asks for reasoning.encrypted_content.
	switch {
	case len(cfg.Reasoning.SealKeys) > 0 && cfg.Reasoning.ActiveSealKey == "":
		l.fail("REASONING_SEAL_ACTIVE_KEY", "is required when SRS_REASONING_SEAL_KEYS is set")
	case len(cfg.Reasoning.SealKeys) > 0:
		if _, ok := cfg.Reasoning.SealKeys[cfg.Reasoning.ActiveSealKey]; !ok {
			l.fail("REASONING_SEAL_ACTIVE_KEY", "names a key id not present in SRS_REASONING_SEAL_KEYS")
		}
	case cfg.Reasoning.ActiveSealKey != "":
		l.fail("REASONING_SEAL_ACTIVE_KEY", "is set but SRS_REASONING_SEAL_KEYS is empty")
	}

	// A walk that stops short of the nearest snapshot can never take the
	// fast path at all, so an operator who leaves this unset gets a bound
	// that always reaches one turn past the worst case instead of a fixed
	// number picked independently of how far apart snapshots actually are.
	if cfg.Store.PrefixWalkDepth <= 0 {
		cfg.Store.PrefixWalkDepth = cfg.Store.SnapshotInterval + 2
	}
}
