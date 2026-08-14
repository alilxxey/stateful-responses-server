# API coverage

The surface is the [OpenAI Responses API](https://platform.openai.com/docs/api-reference/responses).
Official OpenAI SDKs are the intended clients, and the acceptance suite
drives the built binary with the real Python and Node SDKs rather than a
hand-written HTTP client.

## Endpoints

| Endpoint | Status |
|---|---|
| `POST /v1/responses` | Implemented, streaming and non-streaming |
| `GET /v1/responses/{id}` | Implemented |
| `DELETE /v1/responses/{id}` | Implemented |
| `GET /v1/responses/{id}/input_items` | Implemented, keyset-paginated |
| `POST /v1/responses/{id}/cancel` | `501` |
| `/v1/conversations/*` | `501` |

The unimplemented routes exist so a client probing the surface gets a
shaped error it can tell apart from a wrong base URL, not because the
feature is close to landing.

Admin listener, on a separate port: `/healthz`, `/readyz`, `/metrics`.

## Request features

| Feature | Notes |
|---|---|
| `previous_response_id` | Chains a turn onto a stored one. Depth-bounded |
| `store` | `true` persists the turn; `false` serves it correctly and keeps nothing |
| `stream` | Both paths are first-class, not one wrapping the other |
| `include` | `reasoning.encrypted_content` is the supported member |
| `instructions` | Stored and reapplied consistently on retrieval |
| Tool calls | Function calls and their outputs are translated, stored and replayed |
| `usage` | Reported with `cached_tokens` and `reasoning_tokens` details |

## Streaming events

Emitted in the order a client expects, with a terminal event that always
arrives:

```
response.created
response.in_progress
response.output_item.added
response.content_part.added
response.output_text.delta        (repeated)
response.output_text.done
response.content_part.done
response.output_item.done
response.completed | response.incomplete | response.failed
```

Reasoning adds both families, `reasoning_summary_part.added/done`,
`reasoning_summary_text.delta/done` and `reasoning_text.delta/done`;
tool calls add `function_call_arguments.delta/done`.

Both reasoning families are emitted deliberately. Deployed clients read
different ones - some map thinking only from the summary family, others
only from the text family - so emitting one silently renders no thinking
at all in half of them.

## Errors

Errors use the OpenAI error envelope. Two behaviours are worth knowing:

- **A foreign id and a missing id are both `404`.** Ownership is enforced
  in the SQL, and the two cases are deliberately indistinguishable, so a
  caller cannot probe for the existence of somebody else's response.
- **`429` on stream saturation.** Past `SRS_MAX_CONCURRENT_STREAMS` the
  pod refuses new streams rather than degrading every live one.

## Limitations

Deliberately incomplete in this milestone:

- **No multimodal input.** Only text content parts are modelled end to
  end. An `input_image` or `input_file` part is not represented in the
  request types at all, so it can neither reach the model nor be stored
  correctly. Send text-only input.
- **`/v1/conversations/*` and `cancel` answer `501`.**
- **`SRS_AUTH_MODE=upstream-introspect` and `oidc` are refused at
  startup.** The names are recognised; neither has an implementation.
  Use `passthrough`, `static` or `none`.
- **Redis does nothing.** It is dialled when configured, but nothing in
  the request path reads or writes through it. Leave it unset.
- **`SRS_STORE_COMPRESSION` is validated but not enforced.** Prefix blobs
  are always zstd-compressed.
- **Tracing covers the two boundaries, not the phases.** Each request
  gets a server span named by route, and each backend call a client span
  carrying `traceparent` onward. The phases in between - history rebuild,
  translation, persistence - are measured by `overhead_seconds` but are
  not spans of their own yet, so a trace shows how long this service took
  and how much of that was the backend, without decomposing the rest.

### A note on echoing sealed reasoning

The sealed-reasoning round trip works: a token minted for an owner and
item opens again on a later turn, and a token presented under a different
item id is rejected.

Whether the recovered thinking then reaches the model is a property of
the backend's chat template, not of this server. Several current
templates strip prior-turn reasoning while rendering the prompt, in which
case the unsealed text is delivered upstream and dropped there. Measure
it on your own backend by comparing `prompt_tokens` with and without the
reasoning item, rather than by asking the model whether it remembers.
