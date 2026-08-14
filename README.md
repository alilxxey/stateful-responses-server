# stateful-responses-server

[![CI](https://github.com/alilxxey/stateful-responses-server/actions/workflows/ci.yml/badge.svg)](https://github.com/alilxxey/stateful-responses-server/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A stateful [OpenAI Responses API](https://platform.openai.com/docs/api-reference/responses)
in front of any OpenAI-compatible `/v1/chat/completions` backend.

The Responses API is stateful by contract: create a response, retrieve it
later, list what went into it, and chain the next turn with
`previous_response_id` instead of resending the conversation. Most
self-hosted backends speak only the older, stateless `/v1/chat/completions`
shape and remember nothing between calls. This server is the layer in
between - it owns the conversation state, and translates each turn into a
single `/v1/chat/completions` call against whatever sits behind it.

```mermaid
flowchart LR
    C["OpenAI-compatible clients<br/>Codex, opencode, Claude Code<br/>n8n, Vercel AI SDK"]
    S["stateful-responses-server<br/>:8080 API - :9090 admin"]
    U["OpenAI-compatible backend<br/>vLLM - SGLang - gateway - OpenAI"]
    PG[("PostgreSQL<br/>responses - items - prefix_blobs")]

    C -->|"POST /v1/responses<br/>previous_response_id"| S
    S -->|"one /v1/chat/completions call<br/>per turn"| U
    U -->|"SSE or JSON"| S
    S -->|"Responses API events"| C
    S <-->|"render prefix - persist turn"| PG
```

## Why

- **Backend-agnostic.** Anything that speaks OpenAI `/v1/chat/completions`:
  vLLM, SGLang, an API gateway, or the real OpenAI API. No dependency on
  any particular vendor or proxy.
- **Prompt prefixes are reused, not re-rendered.** Each turn stores the
  byte-identical rendered prompt, so the next turn extends a cached prefix
  instead of rebuilding the whole history. That keeps the backend's own
  prefix/KV cache warm, which is where the latency and cost of a long
  conversation actually live. The blob is a cache, never the source of
  truth: a missing or stale one falls back to a rebuild from items.
- **Durable before the client is told so.** A turn is persisted
  synchronously *before* the terminal event is emitted, on a detached
  context. A client that saw `response.completed` can always retrieve it.
- **Tenant isolation lives in SQL.** Every read is filtered by owner
  inside the query, not checked after the row is fetched. A foreign id and
  a missing id are both a 404, so a caller never learns which it hit.
- **Both reasoning event families.** `reasoning_summary_*` and
  `reasoning_text_*` are emitted per the backend's reporting style,
  because deployed clients read different ones.
- **Sealed reasoning for `store: false`.** Reasoning comes back as an
  AES-256-GCM token bound to its owner and item, replayable by that client
  and opaque to everyone else.
- **Runs itself.** Reaper, monthly partition rollover, and retention run
  in-process, coordinated across replicas by a Postgres advisory lock. No
  sidecar, no CronJob.
- **Observable enough to run.** 38 metrics with bounded label
  vocabularies, a Grafana dashboard and alert rules in the chart,
  structured logs, and OTLP traces that continue a caller's trace and
  carry it on to the backend.

## Quickstart

No backend and no database required - `cmd/fakeupstream` serves scripted
`/v1/chat/completions` scenarios selected by the `model` field:

```sh
go run ./cmd/fakeupstream            # :8091
```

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

Add `SRS_POSTGRES_DSN` to turn on persistence, chaining and retrieval;
without it the server still runs, serving every turn with `store: false`
semantics. Configuration is environment-only, `SRS_`-prefixed, and
`SRS_UPSTREAM_BASE_URL` is the one variable with no default.

| Variable | Purpose |
|---|---|
| `SRS_UPSTREAM_BASE_URL` | Required. The `/v1/chat/completions` backend. |
| `SRS_POSTGRES_DSN` | Enables persistence, chaining and retrieval. |
| `SRS_AUTH_MODE` | `passthrough` (default), `static`, `none`. |
| `SRS_UPSTREAM_API_KEY_MODE` | How the backend is authenticated: `passthrough`, `static`, `none`. |
| `SRS_UPSTREAM_REASONING_MODE` | How the backend reports reasoning. A property of its chat template, fixed per deployment. |

Full reference: [docs/configuration.md](docs/configuration.md).

## Deploying

The Helm chart under `chart/` renders the whole deployment, with Postgres
and Valkey either bundled as subcharts or pointed at managed instances.
Each tagged release publishes both the image and the chart to GHCR:

```sh
helm install srs oci://ghcr.io/alilxxey/charts/stateful-responses-server \
  --set upstream.baseUrl=http://your-backend:8000/v1 \
  --set postgresql.enabled=true
```

Read [the GitOps note](docs/operations.md#deploying-with-a-gitops-controller)
first if Argo CD or Flux will be rendering this. See
[docs/operations.md](docs/operations.md).

## Status

Running in production for one deployment. Deliberately incomplete, rather
than absent by accident: no multimodal input, `/v1/conversations/*` and
`cancel` answer `501`, and Redis is accepted but unused. The full list,
with what each one means for a client, is in
[docs/api.md](docs/api.md#limitations).

## Documentation

- [Architecture](docs/architecture.md) - components, turn lifecycle, storage model
- [Configuration](docs/configuration.md) - every `SRS_*` variable
- [API coverage](docs/api.md) - endpoints, events, limitations
- [Operations](docs/operations.md) - deployment, observability, maintenance

## Development

```sh
make test              # unit, race detector on, no external dependencies
make test-integration  # store and client contracts against a real Postgres
make acceptance        # drives the built binary with the real OpenAI Python and Node SDKs
make lint
```

`test-integration` and `acceptance` need a reachable, migrated Postgres:
point `DATABASE_URL` at one and run `make migrate-up` first. See
`CONTRIBUTING.md` for the full workflow.

## License

Apache License 2.0 - see `LICENSE`.
