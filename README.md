# stateful-responses-server

stateful-responses-server implements the [OpenAI Responses API](https://platform.openai.com/docs/api-reference/responses)
in front of any OpenAI-compatible `chat.completions` backend.

The Responses API is stateful by contract: a client can create a response,
retrieve it later, list the items that went into it, and chain a new turn
onto a previous one with `previous_response_id` instead of resending the
whole conversation every time. Most self-hosted or third-party inference
backends only speak the older, stateless `chat.completions` shape and keep
no memory of a conversation between calls. This server is the layer in
between: it accepts Responses API requests, renders and persists the
conversation state itself, and translates each turn into a single
`chat.completions` call against whatever OpenAI-compatible backend sits
behind it - vLLM, sglang, an OpenAI-compatible gateway, or the real OpenAI
API used as a backend.

## What it does

- Implements `POST /v1/responses` (streaming and non-streaming), `GET
  /v1/responses/{id}`, `DELETE /v1/responses/{id}`, and `GET
  /v1/responses/{id}/input_items` (keyset-paginated).
- Chains turns with `previous_response_id`: each new turn's prompt is
  rebuilt from the stored conversation, either from a cached, byte-identical
  rendered prefix or, when that cache is unavailable, from the stored items
  themselves.
- Streams the full Responses API SSE event vocabulary for a turn: response
  lifecycle events, output-item and output-text delta/done pairs, tool
  calls, and both reasoning event families (`reasoning_summary_*` and
  `reasoning_text_*`), depending on how the upstream reports reasoning (see
  `SRS_UPSTREAM_REASONING_MODE` below).
- Supports `store: false`: a turn that opts out of persistence is still
  served correctly for that one request, and reasoning content the client
  needs to echo back on its next turn can optionally be handed back as an
  encrypted, tamper-evident token instead (see "Sealed reasoning" below).
- Runs background maintenance (a reaper for turns a pod died mid-write on,
  monthly partition rollover, and retention-based deletion) as part of the
  same binary, coordinated across replicas with a Postgres advisory lock so
  only one replica performs a given destructive sweep per tick.
- Exposes Prometheus metrics, `/healthz`, and `/readyz` on a separate admin
  listener, with a Grafana dashboard (`grafana/dashboard.json`) and
  alerting rules (`chart/templates/prometheusrule.yaml`) shipped alongside
  the Helm chart.

## What it does not do (yet)

This is a first milestone, and some of the surface it exposes is
deliberately incomplete rather than absent by accident:

- **No multimodal input.** Only text content parts are modelled end to
  end; an `input_image` or `input_file` content part is not represented by
  the request/response types at all, so it cannot currently reach the
  model or be stored correctly. Send text-only input.
- **`/v1/conversations/*` and `POST /v1/responses/{id}/cancel` answer
  `501 Not Implemented`.** The routes exist so a client probing the
  surface gets a shaped error it can distinguish from a wrong base URL,
  not because the feature is close to landing.
- **`SRS_AUTH_MODE=upstream-introspect` and `SRS_AUTH_MODE=oidc` are
  recognised but refused at startup.** Neither has a working
  implementation behind it yet; use `passthrough`, `static`, or `none`.
- **Redis is optional and currently does nothing.** `SRS_REDIS_ENABLED`
  and `SRS_REDIS_URL` are accepted and the server will dial Redis at
  startup if configured, but nothing in the request path reads or writes
  through it today. Leave it disabled.
- **`SRS_STORE_COMPRESSION` is validated but not enforced.** Prefix blobs
  are always zstd-compressed regardless of this setting.

## Running against a real model backend

The server needs at minimum an upstream to talk to. Everything is
configured through `SRS_`-prefixed environment variables; nothing is read
from a config file or command-line flags.

```
SRS_UPSTREAM_BASE_URL=http://your-openai-compatible-backend:8000/v1
```

is the only variable with no default - the server refuses to start
without it. A minimal, non-persistent run:

```sh
make build
SRS_UPSTREAM_BASE_URL=http://localhost:8000/v1 ./bin/stateful-responses-server
```

This serves every request with `store: false` semantics: no
`previous_response_id` chaining, no retrieval, but a fully working
translation of one Responses API turn into one `chat.completions` call.
For the stateful behaviour, add a Postgres database:

```sh
export DATABASE_URL=postgres://user:pass@localhost:5432/stateful_responses?sslmode=disable
make migrate-up
SRS_UPSTREAM_BASE_URL=http://localhost:8000/v1 \
SRS_POSTGRES_DSN="$DATABASE_URL" \
  ./bin/stateful-responses-server
```

By default the server listens on `:8080` (the API) and `:9090` (an admin
listener carrying `/metrics`, `/healthz`, and `/readyz` - kept separate so
nothing in front of the API can reach them). See
`internal/config/config.go` for the full set of `SRS_*` variables this
loader accepts; the ones most deployments actually need to set beyond the
upstream URL are:

| Variable | Purpose |
|---|---|
| `SRS_POSTGRES_DSN` | Enables persistence, `previous_response_id` chaining, and retrieval. Omit it and the server still runs, serving only `store: false` turns. |
| `SRS_AUTH_MODE` | `passthrough` (default, trusts the caller's bearer as its owner identity), `static` (fixed token table via `SRS_AUTH_STATIC_TOKENS`), or `none`. |
| `SRS_UPSTREAM_API_KEY_MODE` / `SRS_UPSTREAM_API_KEY` | How the upstream itself is authenticated: forward the caller's bearer (`passthrough`), present one fixed service credential (`static`), or send none (`none`). |
| `SRS_UPSTREAM_REASONING_MODE` | How reasoning text is read back from the upstream: `auto`, `reasoning_content` (a dedicated JSON field), `inline_think` (`<think>` tags in the text stream), or `inline_think_preseeded` for a backend whose chat template always opens a thinking block itself. This is a property of the backend's chat template, fixed per deployment - never inferred per request. |
| `SRS_REASONING_SEAL_KEYS` / `SRS_REASONING_SEAL_ACTIVE_KEY` | Turns on sealed reasoning (see below). Off by default. |

The Helm chart under `chart/` renders all of this for a Kubernetes
deployment, including a migration Job hook, a PodDisruptionBudget, and an
optional HPA driven by the concurrent-stream gauge rather than CPU (long
lived, mostly idle SSE connections make CPU a poor scaling signal for this
workload). See `chart/values.yaml` for the full set of chart knobs.

## Running locally with no backend at all

`cmd/fakeupstream` is a standalone binary that serves a small set of
scripted `chat.completions` scenarios - selected by the `model` field a
request names, e.g. `fake-truncate` - without calling out to any real
model. It is what the acceptance and integration test suites use as their
upstream, and it is just as usable by hand:

```sh
go run ./cmd/fakeupstream            # listens on :8091 by default
```

In a second terminal, point the server at it. With no `SRS_POSTGRES_DSN`
set, no database is required either:

```sh
make build
SRS_UPSTREAM_BASE_URL=http://localhost:8091 \
SRS_AUTH_MODE=static \
SRS_AUTH_STATIC_TOKENS=owner=local:dev-token \
  ./bin/stateful-responses-server
```

```sh
curl -s http://localhost:8080/v1/responses \
  -H 'Authorization: Bearer dev-token' \
  -H 'Content-Type: application/json' \
  -d '{"model":"fake-text","input":[{"role":"user","content":"hello"}]}'
```

## What it stores, and why

With `SRS_POSTGRES_DSN` set, every stored turn writes to a small set of
partitioned tables (see `migrations/` for the exact schema, and
`internal/store` for the Go-level contract):

- **responses** - one row per turn: status, usage, and enough metadata to
  answer `GET /v1/responses/{id}` without re-deriving anything.
- **items** - the input and output items that made up a turn (messages,
  reasoning items, tool calls and their results), which is what
  `GET /v1/responses/{id}/input_items` and a from-items history rebuild
  both read from.
- **prefix_blobs** - a cache of the exact, byte-identical rendered prompt
  for a conversation up to a given turn. Rebuilding a long conversation's
  prompt from its items on every single turn is wasted work once the
  conversation is more than a few turns deep; a prefix blob lets a new
  turn extend a cached rendering instead of re-rendering the whole
  history. It is a cache, not the source of truth - the items are - and a
  missing or stale blob falls back to a from-items rebuild rather than
  failing the request.
- **jobs** / retention bookkeeping - the tables the background reaper,
  partition maintenance, and retention sweep (see `internal/jobs`) act on.
  `SRS_STORE_RETENTION_DAYS` bounds how long a conversation's rows and
  blobs are kept.

Every read is filtered by `owner_id` inside the SQL itself, never by a
check performed after the row is fetched: a resource that does not exist
and one owned by somebody else are indistinguishable from the outside,
both a 404, so a foreign caller never learns which case it hit.

### Sealed reasoning

When a client sends `store: false` on a turn that includes reasoning, the
server has nothing persisted to hand that reasoning back from on the
client's next turn. A client that requests `include:
["reasoning.encrypted_content"]` and finds `SRS_REASONING_SEAL_KEYS`
configured gets the reasoning text back as an opaque, AES-256-GCM-encrypted
token it can hold and echo back verbatim - readable only by this server,
tamper-evident, and bound to the owner and item it was minted for so it
cannot be replayed under a different identity. It is off by default:
without a configured key, the same request simply gets a normal response
with no `encrypted_content` field, not an error.

## Testing

```sh
make test              # unit tests, race detector on, no external dependencies
make test-integration  # store and client-contract tests against a real Postgres
make acceptance         # drives the built binary with the real OpenAI Python and Node SDKs
make lint               # golangci-lint over the whole module
```

`test-integration` and `acceptance` both need a reachable Postgres; point
`DATABASE_URL` at one (`test-integration` also uses it directly, so make
sure it is migrated - `make migrate-up` first). `acceptance` additionally
bootstraps its own isolated Python virtualenv and Node `node_modules` on
first run, so a Python interpreter and a Node/npm installation need to be
on `PATH`, but nothing needs to be pre-installed by hand.

```sh
export DATABASE_URL=postgres://user:pass@localhost:5432/stateful_responses?sslmode=disable
make migrate-up
make test-integration
make acceptance
```

See `CONTRIBUTING.md` for the full development workflow, including code
generation and the repository's own automated hygiene checks.

## License

Apache License 2.0 - see `LICENSE`.
