# Configuration

Every setting is an environment variable prefixed `SRS_`. There is no
config file and there are no command-line flags. The loader validates
everything at startup and refuses to start on a bad value rather than
degrading into a surprising default later.

`SRS_UPSTREAM_BASE_URL` is the only variable with no default.

## Server

| Variable | Default | Notes |
|---|---|---|
| `SRS_SERVICE_NAME` | `stateful-responses-server` | Reported in logs and metrics |
| `SRS_API_ADDR` | `:8080` | The public API listener |
| `SRS_ADMIN_ADDR` | `:9090` | `/metrics`, `/healthz`, `/readyz`. Separate on purpose: nothing in front of the API should reach them |
| `SRS_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `SRS_LOG_FORMAT` | `json` | `json` or `text` |
| `SRS_MAX_REQUEST_BYTES` | `8388608` | Request body ceiling, minimum 1024 |
| `SRS_REQUEST_TIMEOUT` | `10m` | Whole-request deadline |
| `SRS_MAX_CONCURRENT_STREAMS` | `256` | Per-pod ceiling on in-flight SSE streams; over it the API answers 429 |
| `SRS_DRAIN_TIMEOUT` | `120s` | How long shutdown lets live streams finish |

## Upstream

| Variable | Default | Notes |
|---|---|---|
| `SRS_UPSTREAM_BASE_URL` | none, **required** | Must be an absolute http/https URL, e.g. `http://upstream:8000/v1` |
| `SRS_UPSTREAM_API_KEY_MODE` | `passthrough` | `passthrough` forwards the caller's bearer, `static` presents `SRS_UPSTREAM_API_KEY`, `none` sends nothing |
| `SRS_UPSTREAM_API_KEY` | empty | Required when the mode is `static` |
| `SRS_UPSTREAM_TIMEOUT` | `10m` | |
| `SRS_UPSTREAM_CONNECT_TIMEOUT` | `5s` | |
| `SRS_UPSTREAM_MAX_RETRIES` | `2` | A request is never re-issued once a 2xx exists for it |
| `SRS_UPSTREAM_MAX_IDLE_CONNS_PER_HOST` | `128` | |
| `SRS_UPSTREAM_REASONING_MODE` | `auto` | See below |

### Reasoning mode

How the backend reports thinking is a property of its chat template, not
of a request, so this is fixed per deployment and never inferred per call.

| Value | For a backend that |
|---|---|
| `auto` | Reports either a `reasoning_content` field or inline `<think>` tags; detected between those two |
| `reasoning_content` | Always uses the dedicated JSON field |
| `inline_think` | Emits `<think>` tags in the text stream |
| `inline_think_preseeded` | Pre-seeds the opening think marker on **every** response |

Pick `inline_think_preseeded` explicitly and only when the template truly
always opens a thinking block. It is never a safer `auto`: on a backend
where thinking is toggled per request, a plain answer carries no marker
at all, and this mode would read the entire answer as thinking.

### Private certificate authorities

The server verifies the backend's TLS against the image's own CA bundle.
For a backend behind a private or corporate CA, mount the PEM and extend
the pool - do not replace it:

```
SSL_CERT_DIR=/etc/ssl/certs:/etc/ssl/your-ca
```

Go replaces the default certificate directories when `SSL_CERT_DIR` is
set, so a bundle containing only the private CA and given alone would
leave every public certificate unverifiable. The Helm chart does this
correctly through `upstream.tls.caBundle`.

## Authentication

| Variable | Default | Notes |
|---|---|---|
| `SRS_AUTH_MODE` | `passthrough` | `passthrough`, `static`, `none` |
| `SRS_AUTH_STATIC_TOKENS` | empty | Required when mode is `static`. `token` or `owner=<owner_id>:<token>`, comma-separated; escape a literal colon as `\:` |
| `SRS_AUTH_STATIC_OWNER_ID` | `static` | Owner for entries with no explicit owner |
| `SRS_AUTH_ANONYMOUS_OWNER_ID` | `anonymous` | Owner used when mode is `none` |
| `SRS_AUTH_OWNER_CLAIM` | `sub` | Claim carrying the owner identity |

`passthrough` performs **no verification of its own**: it derives the
owner from a hash of whatever bearer arrives, and any non-empty bearer
becomes a new, isolated tenant. It is correct only behind something that
already turns away callers without a legitimate credential. The server
logs this warning at every startup in that mode.

`upstream-introspect` and `oidc` are recognised names that have no
implementation in this build; the server refuses to start on them rather
than pretending to authenticate.

## Storage

| Variable | Default | Notes |
|---|---|---|
| `SRS_POSTGRES_DSN` | empty | Omit it and the server still runs, serving every turn with `store: false` semantics |
| `SRS_POSTGRES_MAX_CONNS` | `20` | |
| `SRS_POSTGRES_MIN_CONNS` | `2` | Must be `<= MAX_CONNS` |
| `SRS_POSTGRES_STATEMENT_TIMEOUT` | `30s` | |
| `SRS_STORE_RETENTION_DAYS` | `30` | |
| `SRS_STORE_PREFIX_SNAPSHOT_INTERVAL` | `8` | Turns between full prefix snapshots |
| `SRS_STORE_PREFIX_WALK_DEPTH` | derived | How far back to walk for a snapshot; defaults past a full snapshot interval, since a shorter walk can never reach one |
| `SRS_STORE_MAX_CHAIN_DEPTH` | `256` | Bounds `previous_response_id` following, so a branch or cycle costs a bounded number of queries |
| `SRS_STORE_MAX_HISTORY_ITEMS` | `4096` | Bounds a from-items rebuild |
| `SRS_STORE_COMPRESSION` | `zstd` | Validated but not yet enforced: blobs are always zstd |

## Maintenance

| Variable | Default | Notes |
|---|---|---|
| `SRS_JOBS_ENABLED` | `true` | The reaper, partition rollover and retention loops |
| `SRS_JOBS_POLL_INTERVAL` | `2s` | Reaper tick |
| `SRS_JOBS_REAPER_TIMEOUT` | `15m` | How long a turn may stay mid-write before it is considered abandoned |

Leave these on. Every sweep takes a Postgres advisory lock first, so
running them on all replicas is correct and costs one winner per tick.

## Sealed reasoning

| Variable | Default | Notes |
|---|---|---|
| `SRS_REASONING_SEAL_KEYS` | empty | `id:base64key`, comma-separated. Each key must decode to exactly 32 bytes (AES-256-GCM). An id may not contain `.`, the token's own separator |
| `SRS_REASONING_SEAL_ACTIVE_KEY` | empty | Which id new tokens are minted under. Every other id stays valid for opening tokens minted before a rotation |

Generate a key:

```sh
openssl rand -base64 32
```

Off by default, and off end to end: with no key, a request asking for
`reasoning.encrypted_content` gets an ordinary response without that
field rather than an error.

## Cache

| Variable | Default | Notes |
|---|---|---|
| `SRS_REDIS_ENABLED` | `true` | |
| `SRS_REDIS_URL` | empty | Must be `redis://` or `rediss://` |

Redis is dialled at startup when configured, but **nothing in the request
path reads or writes through it today**. Leave it unset.

## Tracing

| Variable | Default | Notes |
|---|---|---|
| `SRS_TRACING_ENABLED` | `false` | |
| `SRS_TRACING_ENDPOINT` | empty | Required when enabled. OTLP over **HTTP**, e.g. `http://collector:4318` |
| `SRS_TRACING_SAMPLE_RATIO` | `0.01` | |

The exporter and tracer provider are wired, but no span is started
anywhere in the request path yet, so enabling this currently exports
nothing. See [api.md](api.md#limitations).
