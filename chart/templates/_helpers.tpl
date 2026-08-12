{{/*
Name helpers.
*/}}
{{- define "stateful-responses-server.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "stateful-responses-server.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "stateful-responses-server.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "stateful-responses-server.labels" -}}
helm.sh/chart: {{ include "stateful-responses-server.chart" . }}
{{ include "stateful-responses-server.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: stateful-responses-server
{{- with .Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{- define "stateful-responses-server.selectorLabels" -}}
app.kubernetes.io/name: {{ include "stateful-responses-server.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/*
Selector for the serving pods only. The component label keeps migration pods,
which carry the same name and instance, out of every Service and the PDB.
*/}}
{{- define "stateful-responses-server.podSelectorLabels" -}}
{{ include "stateful-responses-server.selectorLabels" . }}
app.kubernetes.io/component: server
{{- end -}}

{{- define "stateful-responses-server.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "stateful-responses-server.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "stateful-responses-server.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag -}}
{{- printf "%s:%s" .Values.image.repository $tag -}}
{{- end -}}

{{/*
Name of the chart-managed Secret holding any inline credentials.
*/}}
{{- define "stateful-responses-server.secretName" -}}
{{- printf "%s-credentials" (include "stateful-responses-server.fullname" .) -}}
{{- end -}}

{{/*
Whether the chart has to create that Secret at all: only inline values that are
not already served by an existingSecret count.
*/}}
{{- define "stateful-responses-server.createSecret" -}}
{{- $create := false -}}
{{- if and .Values.postgres.dsn (not .Values.postgres.existingSecret) -}}{{- $create = true -}}{{- end -}}
{{- if and .Values.redis.enabled .Values.redis.url (not .Values.redis.existingSecret) -}}{{- $create = true -}}{{- end -}}
{{- if and .Values.upstream.apiKey (not .Values.upstream.existingSecret) -}}{{- $create = true -}}{{- end -}}
{{- if and .Values.auth.staticToken (not .Values.auth.existingSecret) -}}{{- $create = true -}}{{- end -}}
{{- if $create -}}true{{- end -}}
{{- end -}}

{{/*
The kubelet must not kill a pod while it is still draining live streams, so the
grace period is always the drain timeout plus a buffer.
*/}}
{{- define "stateful-responses-server.terminationGracePeriodSeconds" -}}
{{- add (int .Values.drain.timeoutSeconds) (int .Values.drain.gracePeriodBufferSeconds) -}}
{{- end -}}

{{/*
Data of the chart-managed Secret. Keys match the existingSecretKey defaults so
that switching a field to an external secret is a name change only.
*/}}
{{- define "stateful-responses-server.secretData" -}}
{{- if and .Values.postgres.dsn (not .Values.postgres.existingSecret) }}
{{ .Values.postgres.existingSecretKey }}: {{ .Values.postgres.dsn | b64enc }}
{{- end }}
{{- if and .Values.redis.enabled .Values.redis.url (not .Values.redis.existingSecret) }}
{{ .Values.redis.existingSecretKey }}: {{ .Values.redis.url | b64enc }}
{{- end }}
{{- if and .Values.upstream.apiKey (not .Values.upstream.existingSecret) }}
{{ .Values.upstream.existingSecretKey }}: {{ .Values.upstream.apiKey | b64enc }}
{{- end }}
{{- if and .Values.auth.staticToken (not .Values.auth.existingSecret) }}
{{ .Values.auth.existingSecretKey }}: {{ .Values.auth.staticToken | b64enc }}
{{- end }}
{{- end -}}

{{/*
A single env block shared by the Deployment and the migration Job. Takes
(dict "ctx" $ "secretName" "override"); the override exists because hook Jobs
run before the regular Secret of the release is applied.
*/}}
{{- define "stateful-responses-server.env" -}}
{{- $ctx := .ctx -}}
{{- $secret := default (include "stateful-responses-server.secretName" $ctx) .secretName -}}
{{- with $ctx -}}
- name: SRS_API_ADDR
  value: ":{{ .Values.ports.api }}"
- name: SRS_ADMIN_ADDR
  value: ":{{ .Values.ports.admin }}"
- name: SRS_LOG_LEVEL
  value: {{ .Values.server.logLevel | quote }}
- name: SRS_LOG_FORMAT
  value: {{ .Values.server.logFormat | quote }}
- name: SRS_MAX_CONCURRENT_STREAMS
  value: {{ .Values.server.maxConcurrentStreams | quote }}
- name: SRS_MAX_REQUEST_BYTES
  value: {{ .Values.server.maxRequestBytes | int64 | quote }}
- name: SRS_REQUEST_TIMEOUT
  value: "{{ .Values.server.requestTimeoutSeconds }}s"
- name: SRS_DRAIN_TIMEOUT
  value: "{{ .Values.drain.timeoutSeconds }}s"
- name: SRS_UPSTREAM_BASE_URL
  value: {{ .Values.upstream.baseUrl | quote }}
- name: SRS_UPSTREAM_API_KEY_MODE
  value: {{ .Values.upstream.apiKeyMode | quote }}
- name: SRS_UPSTREAM_TIMEOUT
  value: "{{ .Values.upstream.timeoutSeconds }}s"
- name: SRS_UPSTREAM_CONNECT_TIMEOUT
  value: "{{ .Values.upstream.connectTimeoutSeconds }}s"
- name: SRS_UPSTREAM_MAX_RETRIES
  value: {{ .Values.upstream.maxRetries | quote }}
- name: SRS_UPSTREAM_MAX_IDLE_CONNS_PER_HOST
  value: {{ .Values.upstream.maxIdleConnsPerHost | quote }}
- name: SRS_UPSTREAM_REASONING_MODE
  value: {{ .Values.upstream.reasoningMode | quote }}
{{- if or .Values.upstream.apiKey .Values.upstream.existingSecret }}
- name: SRS_UPSTREAM_API_KEY
  valueFrom:
    secretKeyRef:
      name: {{ default $secret .Values.upstream.existingSecret }}
      key: {{ .Values.upstream.existingSecretKey }}
{{- end }}
- name: SRS_AUTH_MODE
  value: {{ .Values.auth.mode | quote }}
- name: SRS_AUTH_OWNER_CLAIM
  value: {{ .Values.auth.ownerClaim | quote }}
- name: SRS_AUTH_CACHE_TTL
  value: "{{ .Values.auth.cacheTtlSeconds }}s"
{{- with .Values.auth.introspectUrl }}
- name: SRS_AUTH_INTROSPECT_URL
  value: {{ . | quote }}
{{- end }}
{{- with .Values.auth.oidc.issuer }}
- name: SRS_AUTH_OIDC_ISSUER
  value: {{ . | quote }}
{{- end }}
{{- with .Values.auth.oidc.audience }}
- name: SRS_AUTH_OIDC_AUDIENCE
  value: {{ . | quote }}
{{- end }}
{{- with .Values.auth.oidc.jwksUrl }}
- name: SRS_AUTH_OIDC_JWKS_URL
  value: {{ . | quote }}
{{- end }}
{{- if or .Values.auth.staticToken .Values.auth.existingSecret }}
- name: SRS_AUTH_STATIC_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ default $secret .Values.auth.existingSecret }}
      key: {{ .Values.auth.existingSecretKey }}
{{- end }}
{{- if or .Values.postgres.dsn .Values.postgres.existingSecret }}
- name: SRS_POSTGRES_DSN
  valueFrom:
    secretKeyRef:
      name: {{ default $secret .Values.postgres.existingSecret }}
      key: {{ .Values.postgres.existingSecretKey }}
{{- end }}
- name: SRS_POSTGRES_MAX_CONNS
  value: {{ .Values.postgres.maxConns | quote }}
- name: SRS_POSTGRES_MIN_CONNS
  value: {{ .Values.postgres.minConns | quote }}
- name: SRS_POSTGRES_STATEMENT_TIMEOUT
  value: "{{ .Values.postgres.statementTimeoutSeconds }}s"
- name: SRS_REDIS_ENABLED
  value: {{ .Values.redis.enabled | quote }}
{{- if and .Values.redis.enabled (or .Values.redis.url .Values.redis.existingSecret) }}
- name: SRS_REDIS_URL
  valueFrom:
    secretKeyRef:
      name: {{ default $secret .Values.redis.existingSecret }}
      key: {{ .Values.redis.existingSecretKey }}
{{- end }}
- name: SRS_REDIS_EVENT_BUFFER_TTL
  value: "{{ .Values.redis.eventBufferTtlSeconds }}s"
- name: SRS_STORE_RETENTION_DAYS
  value: {{ .Values.store.retentionDays | quote }}
- name: SRS_STORE_PREFIX_SNAPSHOT_INTERVAL
  value: {{ .Values.store.prefixSnapshotInterval | quote }}
- name: SRS_STORE_COMPRESSION
  value: {{ .Values.store.compression | quote }}
- name: SRS_STORE_MAX_CHAIN_DEPTH
  value: {{ .Values.store.maxChainDepth | quote }}
- name: SRS_STORE_MAX_HISTORY_ITEMS
  value: {{ .Values.store.maxHistoryItems | quote }}
- name: SRS_STORE_PREFIX_WALK_DEPTH
  value: {{ .Values.store.prefixWalkDepth | quote }}
- name: SRS_JOBS_ENABLED
  value: {{ .Values.jobs.enabled | quote }}
- name: SRS_JOBS_WORKERS
  value: {{ .Values.jobs.workers | quote }}
- name: SRS_JOBS_POLL_INTERVAL
  value: "{{ .Values.jobs.pollIntervalSeconds }}s"
- name: SRS_JOBS_REAPER_TIMEOUT
  value: "{{ .Values.jobs.reaperTimeoutSeconds }}s"
- name: SRS_TRACING_ENABLED
  value: {{ .Values.tracing.enabled | quote }}
{{- with .Values.tracing.endpoint }}
- name: SRS_TRACING_ENDPOINT
  value: {{ . | quote }}
{{- end }}
- name: SRS_TRACING_SAMPLE_RATIO
  value: {{ .Values.tracing.sampleRatio | quote }}
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: POD_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
{{- with .Values.extraEnv }}
{{ toYaml . }}
{{- end }}
{{- end -}}
{{- end -}}

{{/*
Label matchers shared by every alerting rule. The job label depends on how the
scrape is set up, so it stays overridable.
*/}}
{{- define "stateful-responses-server.metricSelector" -}}
{{- if .Values.prometheusRule.metricSelector -}}
{{ .Values.prometheusRule.metricSelector }}
{{- else -}}
job=~"{{ include "stateful-responses-server.fullname" . }}.*",namespace="{{ .Release.Namespace }}"
{{- end -}}
{{- end -}}
