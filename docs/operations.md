# Operations

## Deploying

The chart under `chart/` renders the whole deployment: the server, a
migration Job, a PodDisruptionBudget, an optional HPA, a ServiceMonitor
and alerting rules.

```sh
helm install srs ./chart \
  --set upstream.baseUrl=http://your-backend:8000/v1 \
  --set postgresql.enabled=true \
  --set valkey.enabled=false
```

Postgres and Valkey are each either bundled as a subchart
(`postgresql.enabled` / `valkey.enabled`) or pointed at a managed
instance (`postgres.external` / `redis.external`). Exactly one side
supplies the connection, chosen by the toggle alone, so a value under the
wrong one is never silently combined with the other.

Every credential also accepts `existingSecret`, so nothing has to be an
inline value in a values file.

### Migrations

A pre-install/pre-upgrade Job runs `goose` against the same database
before the new pods roll. It carries the same credentials and the same
Vault annotations as the server. It does **not** need the upstream, and
it does not get the CA bundle mounted.

### Deploying with a GitOps controller

Read this before using the bundled datastores with Argo CD, Flux, or
anything else that renders manifests without a cluster.

The bundled Postgres and Valkey charts generate a random password and
keep it across `helm upgrade` by looking up their own prior Secret.
**That lookup returns nothing wherever manifests are rendered without a
cluster to read.** Every render then produces a fresh random password,
the controller writes it over the live Secret, and the database keeps the
one it was initialised with. The result is a server that authenticates
with a password nothing accepts, from a Secret that looks perfectly
normal.

Two ways out, in order of preference:

1. Set `postgresql.auth.password` and `valkey.auth.password` explicitly,
   or point both at `auth.existingSecret`. The render becomes
   deterministic and the problem is gone rather than contained.
2. Tell the controller not to overwrite those Secrets' data. In Argo CD
   that is `ignoreDifferences` on `/data` plus `RespectIgnoreDifferences`.

If you take route 2, do **not** also enable server-side apply for that
application: under SSA a field the manager owned and stops sending is
removed, so dropping `/data` from the applied manifest can delete the
very keys you meant to preserve.

### Private certificate authorities

For a backend behind a private CA, give the chart the PEM:

```yaml
upstream:
  tls:
    caBundle: |
      -----BEGIN CERTIFICATE-----
      ...
```

or name a ConfigMap that already holds one with
`upstream.tls.existingConfigMap`. Either way the chart extends the
image's certificate pool rather than replacing it. See
[configuration.md](configuration.md#private-certificate-authorities) for
why that distinction matters.

## Scaling

The workload is long-lived, mostly idle SSE connections, which makes CPU
a poor scaling signal. The HPA is driven primarily by the concurrent
stream gauge, with CPU and memory as secondary metrics:

```yaml
autoscaling:
  enabled: true
  streams:
    metricName: stateful_responses_active_streams
    targetAverageValue: "150"
```

Keep the target comfortably below `SRS_MAX_CONCURRENT_STREAMS` (default
256), which is the per-pod hard ceiling where new streams get a 429.

## Shutdown and disruption

`SRS_DRAIN_TIMEOUT` bounds how long shutdown lets live streams reach
their terminal event. The chart derives
`terminationGracePeriodSeconds` from that timeout plus a buffer, so the
kubelet cannot kill a pod that is still draining correctly. Raising the
drain timeout in values raises the grace period with it; do not pin them
apart.

A PodDisruptionBudget keeps voluntary disruption from taking every
replica at once.

## Observability

### Metrics

38 series under the `stateful_responses_` prefix on the admin listener.
The ones worth a dashboard panel:

| Metric | Reads as |
|---|---|
| `requests_total` | Traffic by endpoint, status code and store mode |
| `overhead_seconds` | Server-side wall time by phase. On the streaming path `phase="emit"` includes backend generation time |
| `chunk_cpu_seconds` | CPU spent translating a single chunk: the streaming path's own cost |
| `active_streams` | In-flight SSE streams. Also the HPA signal |
| `stream_terminations_total` | How streams ended. A rising non-terminal share is the interesting one |
| `client_disconnect_midstream_total` | Clients that left before the terminator |
| `prefix_reuse_ratio` | How much of a rendered prompt came from cache |
| `cached_tokens_ratio` | How much of it the backend then said it reused |
| `prompt_hash_mismatch_total` | A rebuilt chain disagreeing with the hash its own head blob recorded. Should be flat at zero |
| `reasoning_unseal_failed_total` | Sealed items that would not open |
| `jobs_last_success_unix_seconds` | Per maintenance kind. Staleness here is the alert that matters |
| `db_pool_connections` | Pool state by phase |

A Grafana dashboard covering all of them is at
`chart/dashboards/stateful-responses-server.json`. The chart ships it as a
ConfigMap labelled `grafana_dashboard: "1"` when `dashboard.enabled` is
set, which the sidecar most Grafana installs run picks up from any
namespace; the raw JSON imports by hand just as well.

### Alerts

`chart/templates/prometheusrule.yaml` ships six rules, off by default
(`prometheusRule.enabled`): p99 overhead, prompt-hash mismatch, the three
maintenance kinds going stale, and non-terminated streams.

They are `PrometheusRule` objects. **Confirm something in your cluster
actually evaluates them.** A Prometheus running in agent mode has no rule
evaluator, and a VictoriaMetrics setup evaluates `VMRule` instead, often
only from a specific namespace and label. A rule object nobody evaluates
looks exactly like working alerting until the day you need it.

### Logs

Structured JSON on stdout, one line per request with method, path,
endpoint template, status, byte count and duration, plus a request id
carried through the turn. `SRS_LOG_FORMAT=text` for local work.

### Tracing

Off by default. `SRS_TRACING_ENABLED=true` plus an OTLP/HTTP endpoint
turns it on:

```sh
SRS_TRACING_ENABLED=true
SRS_TRACING_ENDPOINT=http://collector:4318
SRS_TRACING_SAMPLE_RATIO=0.1
```

An endpoint written as host and port, with no path, has `/v1/traces`
appended for it - the exporter would otherwise POST to `/`, which a
collector answers with 404 while reporting the failure somewhere the
service's own logs never show. The `server started` line prints the
address spans are really posted to, so a silent pipeline is visible at
startup rather than at the first missing trace.

Each request produces a server span named by route template, and each
backend call a client span with `traceparent` propagated onward, so a
trace that arrives here from a caller continues instead of starting
over.

## Maintenance

The reaper, partition rollover and retention sweep run inside the server
process. Nothing needs scheduling externally, and running all replicas
with `SRS_JOBS_ENABLED=true` is correct: each sweep takes a
non-blocking Postgres advisory lock, so one replica per tick proceeds and
the others skip rather than duplicating or queueing.

Watch `jobs_last_success_unix_seconds` per kind. If partition
maintenance stops, writes keep landing in the default partition and
nothing breaks until it is large enough to hurt, which is exactly the
kind of failure worth alerting on early.

`SRS_STORE_RETENTION_DAYS` bounds how long a conversation's rows and
blobs are kept. Retention deletes; there is no archive step.
