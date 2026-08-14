# Architecture

The server accepts Responses API requests, owns the conversation state,
and issues exactly one `/v1/chat/completions` call per turn against an
OpenAI-compatible backend. Nothing about the backend is assumed beyond
that shape.

## Components

```mermaid
flowchart TB
    subgraph edge["Edge"]
        API["api<br/>routing, auth, SSE"]
    end
    subgraph core["Per-turn work"]
        TR["translate<br/>Responses to /v1/chat/completions<br/>and back"]
        UP["upstream<br/>HTTP client, retries"]
        SL["sealed<br/>AES-256-GCM tokens"]
    end
    subgraph state["State"]
        ST["store<br/>owner-filtered SQL"]
        JB["jobs<br/>reaper, partitions, retention"]
    end
    OB["obs<br/>metrics, logs, traces<br/>admin listener"]

    API --> TR --> UP
    API --> SL
    API --> ST
    JB --> ST
    API -.-> OB
    JB -.-> OB
```

| Package | Responsibility |
|---|---|
| `internal/api` | Routing, authentication, request validation, SSE framing, the two create paths |
| `internal/translate` | The Responses <-> `/v1/chat/completions` mapping, prompt rendering, streaming accumulator |
| `internal/upstream` | The backend HTTP client: timeouts, retry policy, connection reuse |
| `internal/store` | Postgres access. Every statement carries the owner filter |
| `internal/jobs` | In-process maintenance loops |
| `internal/sealed` | Sealed reasoning tokens |
| `internal/obs` | Metrics, structured logs, traces, `/healthz`, `/readyz`, the metric label vocabularies |
| `internal/auth` | Owner identity: passthrough, static tokens, or none |
| `internal/ids` | ULID-based ids with typed prefixes (`resp_`, `msg_`, `rs_`), bounded to a length real clients accept |

## A turn

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    participant DB as Postgres
    participant U as Backend

    C->>S: POST /v1/responses (previous_response_id)
    S->>DB: resolve chain, owner-filtered
    DB-->>S: cached prefix, or items to rebuild from
    S->>S: render prompt (prefix + this turn)
    S->>U: one /v1/chat/completions call
    U-->>S: stream or JSON
    S->>DB: persist turn, synchronously
    S-->>C: terminal event only after the write lands
```

The order of the last two steps is the contract: the durable write
happens on a detached context *before* the terminal event, so
`response.completed` never describes a turn that cannot be retrieved. A
client that disconnects mid-stream does not abort the write.

## Prompt prefixes

Rebuilding a long conversation's prompt from its items on every turn is
wasted work, and worse, it perturbs the byte-exact prefix the backend's
own KV cache is keyed on. So each turn stores the rendered prompt as a
blob, and the next turn extends it.

```mermaid
flowchart LR
    T1["turn 1<br/>snapshot"] --> T2["turn 2<br/>delta"] --> T3["turn 3<br/>delta"] --> T4["turn 4<br/>snapshot"]
    T4 --> T5["turn 5<br/>delta"]
```

Resolution walks back from `previous_response_id` to the nearest
snapshot, bounded by `SRS_STORE_PREFIX_WALK_DEPTH`; snapshots are written
every `SRS_STORE_PREFIX_SNAPSHOT_INTERVAL` turns so the walk is always
short. Three rules keep this honest:

- The blob is a **cache**. Items are the source of truth. A missing,
  stale, or unreadable blob falls back to a from-items rebuild rather
  than failing the turn.
- Each blob records a hash of the prefix it claims to be. A rebuilt chain
  that disagrees with that hash increments
  `stateful_responses_prompt_hash_mismatch_total` and the rebuild wins.
- Both the walk and the rebuild are bounded (`SRS_STORE_MAX_CHAIN_DEPTH`,
  `SRS_STORE_MAX_HISTORY_ITEMS`), so a branch, a cycle, or a
  thousand-turn conversation costs a bounded number of queries.

`stateful_responses_prefix_reuse_ratio` reports how much of a rendered
prompt came from cache; `stateful_responses_cached_tokens_ratio` reports
what the backend then said it reused.

## Storage

Five tables, three of them range-partitioned by month with a default
partition as a catch-all:

| Table | Holds | Partitioned |
|---|---|---|
| `responses` | One row per turn: status, usage, and enough metadata to answer a retrieve without re-deriving it | yes |
| `items` | The input and output items of a turn: messages, reasoning, tool calls and their results | yes |
| `prefix_blobs` | The zstd-compressed rendered prompt cache described above | yes |
| `conversations` | Conversation rows (the `/v1/conversations` surface is not implemented yet) | no |
| `jobs` | Maintenance bookkeeping: what ran, when, and what it touched | no |

Writes are idempotent on `(id, created_at)`, so a retried write after a
partial failure converges rather than duplicating.

### Isolation

Every read is filtered by `owner_id` **inside the SQL**, never by a check
after the row is fetched. A response owned by somebody else and one that
does not exist are the same answer, a 404. Under
`SRS_AUTH_MODE=passthrough` the owner is derived from the caller's bearer
by hash, so two callers with different tokens are different tenants
without any user table.

## Streaming

The accumulator turns a `/v1/chat/completions` delta stream into the
Responses event vocabulary: lifecycle events, output-item and
output-text delta/done pairs, tool calls, and both reasoning families.

Reasoning arrives from backends in three different shapes, and which one
a backend uses is a property of its chat template, not of the request.
`SRS_UPSTREAM_REASONING_MODE` pins it per deployment: a dedicated
`reasoning_content` field, inline `<think>` tags, or a template that
pre-seeds the opening marker on every response. `auto` detects between
the first two; the pre-seeded variant must be chosen explicitly, because
guessing it wrong reads an entire ordinary answer as thinking.

Both `reasoning_summary_*` and `reasoning_text_*` are emitted. This is
not redundancy: deployed clients read different families, and a server
that picks one silently renders no thinking at all in the other half of
them.

## Sealed reasoning

With `store: false` there is nothing persisted to hand reasoning back
from on the next turn. A client that asks for
`include: ["reasoning.encrypted_content"]` gets it as an AES-256-GCM
token instead.

- The additional authenticated data binds the token to its owner **and**
  its item id, so it cannot be replayed under another identity or moved
  onto another item.
- The key id is a prefix of the token (`k1.<ciphertext>`), so keys rotate without
  invalidating tokens minted under an older one.
- On a successful open the plaintext replaces the token, and the token is
  cleared, so a stored turn never keeps ciphertext beside the plaintext
  it decrypts to.
- Retrieval reseals. A turn created with `encrypted_content` requested
  hands back a token on **every** later read, not only the create call.
  Otherwise the retrieve endpoint would be a decryption oracle for
  exactly the text the token exists to withhold.

Off by default: with no key configured the same request simply gets a
response with no `encrypted_content` field, not an error.

## Maintenance

Three loops run inside the server binary rather than as separate
CronJobs, so a deployment is one workload:

| Kind | Does |
|---|---|
| `reaper` | Finishes turns a pod died mid-write on, so no row is stuck `in_progress` forever |
| `partitions` | Creates next month's partitions ahead of time, isolating a per-month failure instead of failing the whole sweep |
| `retention` | Deletes rows and blobs past `SRS_STORE_RETENTION_DAYS` |

Every destructive sweep takes `pg_try_advisory_xact_lock` first. The lock
is non-blocking and transaction-scoped: with N replicas ticking at the
same moment, one proceeds and the rest skip that tick rather than
queueing behind it or duplicating the work. Each kind exports its last
success, queue depth, wait and failure counters, so "the sweep silently
stopped running" is an alertable condition rather than an invisible one.

## Shutdown

SSE connections are long-lived, so shutdown drains rather than cuts. On
`SIGTERM` the server stops accepting new streams, lets live ones run to
their terminal event up to `SRS_DRAIN_TIMEOUT`, and refuses new work with
a counted refusal. The chart sets `terminationGracePeriodSeconds` from
that timeout plus a buffer, so the kubelet cannot kill a pod that is
still draining correctly.
