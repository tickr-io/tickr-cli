# MCP facade contract

## Process authority

`tickr-cli mcp` is an opt-in Data-plane process launched by an MCP client. It is not a Data-plane formation role: neither Tickr Lite nor distributed formation supervision starts, owns, or restarts it.

The MCP facade receives only the root process shutdown signal, stdio streams, immutable API endpoint configuration, and one HTTP client. It receives no repository, Command bus, NATS, Redis, relay, API component, or `tickr-ctx` handle and cannot read or mutate Tickr state except through the API component.

The curated operation catalog exposes exactly twenty-five MCP tools, in order:

1. `register_workflow`
2. `list_workflows`
3. `trigger_workflow`
4. `list_workflow_instances`
5. `get_workflow_instance`
6. `list_task_instances`
7. `get_task_logs`
8. `cancel_workflow_instance`
9. `get_workflow`
10. `get_workflow_calendar`
11. `list_terminal_workflow_instances`
12. `get_signal`
13. `get_workflow_instance_context`
14. `list_workflow_instance_events`
15. `list_task_instance_events`
16. `cancel_task`
17. `replay_workflow_instance`
18. `list_workflow_instance_replays`
19. `patch_workflow_instance`
20. `get_patch_status`
21. `get_patch_source`
22. `list_compaction_quarantine`
23. `redrive_compaction_quarantine`
24. `activate_workflow`
25. `deactivate_workflow`

## Stdio lifecycle

The MCP facade supports protocol version `2025-11-25`. Initialization reports implementation name `tickr-cli` and the release artifact's package version. Once initialized, `tools/list` returns the twenty-five-tool curated catalog; the process does not claim any unregistered operation is available.

Each stdio input line is one JSON-RPC protocol frame. Stdout is reserved exclusively for JSON-RPC output frames. Runtime and protocol diagnostics are emitted through tracing to stderr and never share stdout framing.

A malformed request that retains enough JSON-RPC structure for a response receives a protocol error. Malformed transport input can close the session but cannot panic the process. EOF, MCP-client disconnect, process cancellation, SIGINT, or SIGTERM closes the protocol session and exits without starting or stopping any Data-plane formation.

## Operation catalog and compatibility gate

One closed operation catalog is the registration point for every MCP tool's name, description, annotations, input schema and validator, canonical HTTP method and OpenAPI path requirement, dispatch, and successful-response validator. `tools/list`, tool lookup, `tools/call`, and OpenAPI compatibility validation consume that catalog. It is a curated projection of the API component, not automatic OpenAPI exposure.

The catalog is valid only when every entry has a dispatch and compatibility requirement and no two entries share a tool name or canonical method/path pair. The MCP process refuses an invalid catalog. An unknown tool returns the JSON-RPC method-not-found error before input validation, OpenAPI compatibility HTTP, or operation HTTP.

Before the first accepted tool call, the compatibility gate fetches `GET /api-docs/openapi.json` and requires API major/minor version `0.2`, all twenty-five catalog method/path operations, and every facade-relied-upon parameter. These include calendar `year` and `tz`; terminal-page `workflow_id`, `state`, `scheduled_from`, `scheduled_to`, `cursor`, and `limit`; canonical `limit` on three earlier bounded list operations; Workflow-detail `version`; Workflow-instance context; both scoped Server event route filters; optional string `Idempotency-Key` on Task Cancel; both replay operations; Patch submission, status, and retained-source operations; Compaction-quarantine `state`, `cursor`, and `limit`; and required string `Idempotency-Key` on Compaction redrive with `minLength: 1` and `maxLength: 200`. A missing parameter, wrong location, wrong requiredness, wrong schema type, or wrong required Compaction-redrive bound makes the document incompatible.

Compatibility additionally requires both Workflow-status POST operations to declare HTTP 200 `application/json` as the canonical `WorkflowStatusResponse`, including the `WorkflowStatusApplication` (`Applied` or `Superseded`) and `WorkflowDefinitionStatus` (`Active` or `Inactive`) schemas. A missing path, response reference, required response field, or canonical variant makes the API incompatible before any operation HTTP.

An incompatible document fails accepted tool calls as `incompatible_api` before operation HTTP. An unavailable OpenAPI document fails as `api_unavailable`. Input validation precedes the compatibility gate, so invalid arguments issue neither compatibility nor operation HTTP.

An HTTP route, repository operation, Command, or coordination subject does not become an MCP tool by existing elsewhere in tickr-cli. Protocol dependency types do not cross the MCP module boundary.

## Endpoint, authentication, and secret safety

The API endpoint precedence is command-line value, then `TICKR_MCP_API_ENDPOINT`, then `http://127.0.0.1:6000`. An endpoint cannot contain URL credentials. Plain HTTP is accepted only for `localhost` or a loopback IP address; non-loopback endpoints require HTTPS. Redirects are rejected.

An optional non-empty `TICKR_MCP_API_BEARER_TOKEN` is process configuration, never a tool argument. The facade forwards it as bearer authentication to OpenAPI compatibility and every operation request. Public failures and diagnostics do not expose the bearer token, operation arguments, authored Nickel source, API endpoint, or resolved operation URL.

The facade performs one request per operation and no automatic retries. Timeouts, connection failures, incomplete bodies, and other ambiguous transport outcomes are returned through the shared public error family.

## Workflow registration mutation

`register_workflow` requires a string `nickel_source` and optionally accepts `namespace`; additional arguments fail as `invalid_input`. Nickel source is capped at 524,288 UTF-8 encoded bytes before compatibility or operation HTTP.

The facade sends exactly one `POST /api/workflows/register`. The request body contains the accepted arguments and no invented idempotency value. Registration has no Idempotency-Key semantics and is annotated state-changing, destructive, and non-idempotent.

Successful HTTP 200 and 202 responses must contain the canonical Register response shape. The complete response is preserved under `data`; malformed successful responses fail as `invalid_api_response`.

## Workflow collection read

`list_workflows` is read-only. Its optional `limit` defaults to 50 and accepts only integers from 1 through 200. Invalid, null, out-of-range, or additional arguments fail as `invalid_input` before compatibility or operation HTTP.

After process compatibility has been proved, every invocation issues exactly one fresh `GET /api/workflows?limit=<limit>`. The facade performs no retry, polling, complete-enumeration loop, or live-state cache read.

A successful response requires HTTP 200, a complete JSON array body, and `X-Tickr-Result-Truncated` equal to `true` or `false`. The facade preserves array order and every row field under `data`, retains `http_status`, and projects that header exactly to `meta.truncated`.

Missing or malformed truncation metadata, unreadable bodies, malformed JSON, or non-array bodies fail as `invalid_api_response` without `data`.

## Workflow detail read

`get_workflow` is read-only and requires a valid Workflow identity. Its optional `version` is a positive integer selecting one canonical Workflow version; omission leaves Default-version selection to the API component. Invalid types, identity, version, nulls, or additional arguments fail before compatibility or operation HTTP.

Each accepted call issues exactly one fresh `GET /api/workflows/{workflow_id}`, adding `?version=<version>` only when supplied. The facade performs no polling, follow-up read, retained-state lookup, source transformation, or field projection.

HTTP 200 requires the complete public Workflow-detail shape for the requested Workflow identity and, when supplied, the selected version. The common envelope preserves every response field under `data`, including the complete `workflow_definition`, exact authored `nickel_source`, available versions, and aggregate run fields. Unknown Workflow or version maps to `not_found`; malformed success maps to `invalid_api_response`; API unavailability remains distinct. A result above the common encoded ceiling fails atomically as `response_too_large` without partial Workflow detail or Nickel source.

## Workflow calendar read

`get_workflow_calendar` is read-only and requires a valid Workflow identity and one valid calendar year. Optional `tz` must be a canonical IANA timezone; omission preserves the API component's `UTC` default. Invalid types, identities, years, timezones, nulls, and additional arguments fail before compatibility or operation HTTP.

Each accepted call issues exactly one fresh `GET /api/workflows/{workflow_id}/calendar?year=<year>`, adding `tz` only when supplied. The facade performs no polling, Workflow-instance follow-up read, cache lookup, or calendar reconstruction.

HTTP 200 requires the complete canonical calendar response for the requested year and timezone, including ordered day counts and `live_data_available`. The common envelope preserves every field and day in API order under `data`. Unknown Workflow maps to `not_found`; malformed and oversized successes fail atomically without partial calendar data.

## Terminal Workflow-instance page read

`list_terminal_workflow_instances` is read-only. It accepts optional valid Workflow identity, canonical terminal `state` (`Completed`, `Failed`, or `Cancelled`), RFC 3339 inclusive `scheduled_from` and `scheduled_to` bounds, non-empty opaque `cursor`, and `limit` defaulting to 50 in the range 1 through 100. A supplied lower bound cannot exceed the upper bound. Invalid inputs and additional arguments fail before compatibility or operation HTTP.

Each accepted call issues exactly one fresh `GET /api/runs`, forwarding only supplied filters and cursor and always forwarding the effective limit. The facade treats cursor values as opaque, performs no decoding, traversal, polling, complete-history loop, follow-up read, or sorting.

HTTP 200 requires one canonical terminal page with ordered `items` and nullable `next_cursor`. The common envelope preserves the complete page and future public fields under `data`. Continuation remains API-owned and does not claim snapshot consistency or complete history. Malformed and oversized successes fail atomically without partial items or continuation.

## Signal status read

`get_signal` is read-only and requires one valid Signal identity. Invalid types, identities, nulls, and additional arguments fail before compatibility or operation HTTP.

After compatibility is proved, each accepted call issues exactly one fresh `GET /api/signals/{signal_id}`. The facade performs no polling, follow-up operation read, retained-state lookup, or inferred materialization.

HTTP 200 requires canonical Signal identity, Signal code, and `pending`, `materialized`, or `terminal` status. The common envelope preserves the complete `SignalStatusResponse` under `data`, including applicable `workflow_id`, `workflow_instance_id`, `workflow_instance_code`, `captures_summary`, `applied_count`, `name`, and `matched_workflows` fields for Trigger, Wakeup, and Cancel. Unknown Signal maps to `not_found`; malformed and oversized successes fail atomically without partial Signal status.

## Workflow-instance tickr-ctx scope read

`get_workflow_instance_context` is read-only and requires one valid Workflow-instance identity. Invalid types, identities, nulls, and additional arguments fail before compatibility or operation HTTP.

After compatibility is proved, each accepted call issues exactly one fresh `GET /api/workflows/instances/{workflow_instance_id}/context`. The facade performs no polling, follow-up request, cache lookup, direct `tickr-ctx` read, or retained-state reconstruction.

HTTP 200 requires the complete canonical scope projection: `storage` is `archived` or `live`; `run`, `trigger`, and every gate scope retain `availability`, `complete`, and every ordered entry field. `available` scopes are complete even when their `entries` are empty. `not_retained` scopes are incomplete and empty without being reinterpreted as available-empty. The common envelope preserves the complete response and future public fields under `data` without renaming or clipping.

Unknown Workflow instance maps to `not_found`. API HTTP 503 remains `api_unavailable` with its observed status and required-live-scope message, distinct from absence. Malformed successes map to `invalid_api_response`; oversized successes fail atomically as `response_too_large` without partial scope data.

## Scoped Server event history reads

`list_workflow_instance_events` is read-only and requires one valid Workflow-instance identity. `list_task_instance_events` is read-only and requires valid Workflow-instance and Task-instance identities. Both accept optional inclusive `occurred_after`, exclusive `occurred_before`, repeated `category`, `event_type`, and `attention`, exact Workflow, Edge, Signal, and Patch identities, and one opaque cursor. The Workflow-instance tool additionally accepts an exact Task-instance filter.

After compatibility is proved, every accepted call issues exactly one fresh scoped GET. Workflow-instance history maps to `GET /api/workflows/instances/{workflow_instance_id}/events`. Task-instance history maps to the parent-enforcing `GET /api/workflows/instances/{workflow_instance_id}/tasks/{task_instance_id}/events`. The facade forwards supplied filters in their canonical query locations and does not poll, traverse pages, decode cursors, sort, cache, perform a follow-up read, or post-filter API results.

HTTP 200 requires one canonical fixed-size Server event page. The facade preserves `items`, every Server event field, `matching_count`, `snapshot_high_water`, `older_cursor`, `newer_cursor`, `at_live_head`, API order, and future public fields unchanged under `data`. An empty page remains a successful page. HTTP 503 remains `api_unavailable` with its observed status and is not represented as empty history or a successful degradation field. Malformed pages fail as `invalid_api_response`; oversized pages fail atomically as `response_too_large`.

The facade exposes neither Tenant-wide Server event history nor Activity feeds. Server event publication, persistence, classification, parent isolation, and repository filtering remain owned outside the MCP facade.

## Task Cancel mutation

`cancel_task` requires valid Workflow-instance identity, canonical Task identity, and a non-empty caller-supplied idempotency key. Optional `note` is capped at 4,096 UTF-8 encoded bytes by the MCP facade; this facade-local bound does not change direct HTTP note behavior. Invalid identities, header values, note bounds, nulls, and additional arguments fail before compatibility or operation HTTP.

After compatibility is proved, each accepted call sends exactly one `POST /api/workflows/instances/{workflow_instance_id}/tasks/{task_id}/cancel`. The facade forwards the idempotency key unchanged only as `Idempotency-Key`, sends only the optional `note` in the body, performs no Target lookup or Server access, and never retries automatically after a timeout or other ambiguous transport outcome.

Successful HTTP 200 and 202 responses require the canonical Cancel response with valid Signal identity and valid optional `applied`, `instances_matched`, and `deduplicated` fields. The common envelope preserves the complete response unchanged under `data`. Conflict, invalid input, timeout, unavailable, malformed-response, oversized-response, and safe public-error outcomes remain distinct.

## Workflow-instance replay mutation and reverse-link read

`replay_workflow_instance` requires one valid source Workflow-instance identity and a non-empty caller-supplied idempotency key. It optionally accepts canonical Task identities as `resume_from`, a Workflow-instance `name` capped at 200 characters, and a JSON object of fresh `inputs` for declared Event variables. Its closed schema and deserializer reject replay seed, archived tickr-ctx scope, Task-output injection, arbitrary carried state, null option values, unknown fields, and invalid identities before compatibility or operation HTTP. Source existence, terminality, chained-replay eligibility, Event-variable validation, and fireability remain API component and Conductor decisions.

After compatibility is proved, each accepted call sends exactly one `POST /api/workflows/instances/{source_workflow_instance_id}/replay`. The source identity appears only in the route. The idempotency key appears only as JSON body field `idempotency_key`; the facade sends no `Idempotency-Key` header. The body otherwise contains only supplied `resume_from`, `name`, and `inputs`. The facade performs no source-state preflight, follow-up read, automatic retry, seed minting, tickr-ctx access, or Task-output projection. Explicit same-key retries preserve API-owned identity convergence.

HTTP 202 accepted and HTTP 200 deduplicated responses require valid `replay_instance_id`, non-empty `replay_instance_code`, matching canonical `status`, and valid `doomed` Task identities when accepted. The common envelope preserves the complete response under `data`, including future public fields. Version-unresolvable, invalid input, unavailable, conflict, timeout, malformed, and oversized outcomes remain typed failures without exposing replay arguments.

`list_workflow_instance_replays` is read-only and requires one valid source Workflow-instance identity. After compatibility is proved, every invocation sends exactly one fresh `GET /api/workflows/instances/{source_workflow_instance_id}/replays` with no polling, caching, source-state preflight, follow-up read, client-side sort, or direct repository access. HTTP 200 requires every canonical replay/source identity and code, status, nullable name, `resume_from` Task identity reference, names-only `shadowed_keys`, and RFC 3339 `created_at`; complete newest-first rows and future public fields remain unchanged under `data`. A known source with no replays and an unknown source both remain successful empty lists.

## Workflow-instance Patch mutation and durable reads

`patch_workflow_instance` requires a valid Workflow-instance identity and non-empty authored Nickel Patch source capped at 524,288 UTF-8 bytes. Its closed schema accepts no idempotency key. Facade-invalid identity, empty source, oversize source, null, or additional arguments fail before compatibility or operation HTTP.

After compatibility is proved, each accepted call sends exactly one `POST /api/workflows/instances/{workflow_instance_id}/patch` with the exact source only as JSON `nickel_source`. The tool is annotated destructive and non-idempotent. The facade never retries automatically after timeout or another ambiguous transport outcome and performs no preflight or follow-up read. HTTP 202 requires a valid Patch identity, durable Patch key, and `accepted` status. Canonical HTTP 409 maps to the shared bounded `conflict` error envelope without successful-operation `data`.

`get_patch_status` requires a valid Patch identity. Every call sends one fresh `GET /api/patches/{patch_id}` with no polling, retry, cache, or follow-up. HTTP 200 preserves the complete canonical lifecycle response under `data`: Patch identity, Patch key, Workflow-instance identity and code, lifecycle, applied version, outcome, reason, update time, and future public fields. Unknown Patch maps to `not_found`; malformed responses fail as `invalid_api_response`.

`get_patch_source` requires the durable Patch key returned by accepted submission or status. Every call sends one fresh `GET /api/patches/{patch_key}/source` with no polling, retry, cache, repository access, normalization, or follow-up. HTTP 200 preserves the complete canonical response under `data`: Patch key, Workflow-instance identity and code, applied version, exact retained source, source format, and future public fields. The common encoded-result ceiling is atomic: an oversized source returns `response_too_large` with no partial source or operation `data`.

## Compaction-quarantine inspection and redrive

`list_compaction_quarantine` is read-only and accepts an optional canonical lifecycle `state` (`quarantined`, `redrive-pending`, `redriving`, `recovered`, or `redrive-failed`), optional non-empty opaque `cursor`, and `limit` defaulting to 50 in range 1 through 100. Invalid, null, out-of-range, or additional arguments fail before compatibility or operation HTTP.

Each accepted call sends exactly one fresh `GET /api/compaction/quarantine`, forwarding only supplied lifecycle and cursor values and always forwarding the effective limit. The facade does not decode continuation, traverse pages, poll, sort, cache, read a repository, or inspect formation staging. HTTP 200 requires canonical `items` and nullable `next_cursor`; complete rows preserve quarantine and Tenant identities, optional Workflow-instance identity and code, payload digest, formation source/reference, bounded failure evidence, attempts, observation times, lifecycle, and redrive fields. Exact retained `CompactionEnvelope` bytes are not part of the API projection and never enter the facade.

`redrive_compaction_quarantine` requires a valid quarantine identity and a caller-supplied idempotency key containing 1 through 200 characters and valid as an HTTP header value. After compatibility is proved, each accepted call sends exactly one `POST /api/compaction/quarantine/{quarantine_id}/redrive`, forwards the key only in `Idempotency-Key`, sends no request body, and never retries automatically after timeout or another ambiguous transport outcome. HTTP 202 requested and HTTP 200 same-key deduplicated responses preserve the canonical redrive identity and lifecycle; competing-key `conflict`, `not_found`, unavailable, malformed, and oversized outcomes remain distinct.

The facade receives no Compaction-quarantine repository, Command-bus, relay, or formation-staging handle and cannot transition quarantine lifecycle directly. The API component maps redrive through the canonical `Command`; Conductor remains the sole lifecycle writer and re-stages retained bytes only through the formation-selected Compaction adapter.

## Workflow status mutations

`activate_workflow` and `deactivate_workflow` each require one valid Workflow identity and no other argument. Invalid identities, nulls, and additional arguments fail before compatibility or operation HTTP. Both tools are state-changing, non-destructive, and idempotent.

After compatibility is proved, activation sends exactly one bodyless `POST /api/workflows/{workflow_id}/activate`; deactivation sends exactly one bodyless `POST /api/workflows/{workflow_id}/deactivate`. Neither sends an `Idempotency-Key`, performs a status preflight, retries automatically, polls, or performs a follow-up read. Deactivation prevents later Workflow-instance admission without cancelling existing Workflow instances.

HTTP 200 requires the complete canonical acknowledged status-version response. The application acknowledgement is `Applied` or `Superseded` with a positive `current_version`; `created` is boolean; effect identity and Workflow identity are valid; target status is respectively `Active` or `Inactive`; Workflow version is positive. The common envelope preserves the complete response and future public fields unchanged under `data`. Invalid identity, not-found, conflict, timeout, unavailable, malformed-success, and safe transport-failure outcomes remain distinct without exposing endpoint details.

## Workflow trigger mutation

`trigger_workflow` requires a valid Workflow identity and a non-empty caller-supplied idempotency key. It optionally accepts an RFC 3339 `scheduled_at` timestamp, a JSON-object `inputs` value, and a display `name` of at most 200 characters. Invalid types, identities, header values, timestamps, names, bounds, nulls, or additional arguments fail before compatibility or operation HTTP.

The facade sends exactly one `POST /api/workflows/{workflow_id}/trigger`. It forwards the idempotency key unchanged only as `Idempotency-Key`; the request body contains only supplied `scheduled_at`, `inputs`, and `name` fields. It never invents a key or automatically retries after an ambiguous outcome. A caller can retry explicitly with the same key.

Successful HTTP 200 and 202 responses require a canonical JSON body with a valid `signal_id`, boolean `deduplicated`, and optional RFC 3339 `scheduled_at`. The common operation envelope preserves the body unchanged under `data`.

## Workflow-instance collection read

`list_workflow_instances` requires a valid Workflow identity. Its optional `limit` defaults to 50 and accepts integers from 1 through 200. Optional `date` must be a valid `YYYY-MM-DD` local date and optional `tz` must be an IANA timezone. Additional or invalid arguments fail before HTTP.

Each accepted call issues one fresh `GET /api/workflows/{workflow_id}/instances` with `limit` and only the supplied date/timezone filters. The facade neither polls nor reorders the canonical newest-first projection.

A successful response requires HTTP 200, a complete JSON array, and valid boolean `X-Tickr-Result-Truncated` and `X-Live-Data-Available` headers. The envelope preserves every row and array order under `data` and projects the headers independently to `meta.truncated` and `meta.live_data_available`. Missing or malformed headers and malformed bodies fail atomically as `invalid_api_response`.

## Workflow-instance detail read

`get_workflow_instance` requires one valid Workflow-instance identity and accepts no additional arguments. Each accepted call issues one fresh `GET /api/workflows/instances/{workflow_instance_id}`.

HTTP 200 requires one complete canonical Instance snapshot whose identity matches the requested Workflow instance and whose body decodes as the published Instance snapshot contract. The facade preserves the complete snapshot under `data` without graph clipping. Not-found and live-data-unavailable responses remain distinct shared error outcomes; malformed or identity-mismatched success bodies fail as `invalid_api_response`.

## Task-instance collection read

`list_task_instances` requires one valid Workflow-instance identity. Its optional `limit` defaults to 50 and accepts integers from 1 through 200; additional or invalid arguments fail before HTTP.

Each accepted call issues one fresh `GET /api/workflows/instances/{workflow_instance_id}/tasks?limit=<limit>`. HTTP 200 requires a complete JSON array and valid boolean `X-Tickr-Result-Truncated` and `X-Live-Data-Available` headers. The facade preserves every Task-instance field and API order under `data` and projects the headers independently to `meta.truncated` and `meta.live_data_available`.

## Task Log tail read

`get_task_logs` requires valid Workflow, Workflow-instance, and Task-instance identities. Optional `tail_batches` defaults to 50 and accepts integers from 1 through 200. Optional `before_seq` is a non-negative existing Log sequence boundary. Additional or invalid arguments fail before HTTP.

Each accepted call issues one fresh `GET /api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs` with `tail_batches` and only the supplied `before_seq`. It performs no full-content download, hidden polling, or cursor traversal.

HTTP 200 requires one canonical bounded Log page. The facade preserves batches, sequence metadata, terminal status/reason, earlier-page indication, and marker presence under `data`. Malformed pages fail atomically as `invalid_api_response`.

## Workflow-instance Cancel mutation

`cancel_workflow_instance` requires a valid Workflow-instance identity and a non-empty caller-supplied idempotency key. Optional `note` is capped at 4,096 UTF-8 encoded bytes. Invalid identities, header values, note bounds, nulls, or additional arguments fail before HTTP.

Each accepted call sends exactly one `POST /api/workflows/instances/{workflow_instance_id}/cancel`. The idempotency key is forwarded unchanged only as `Idempotency-Key`; the body contains only the optional `note`. The facade never invents a key or automatically retries. A caller can retry explicitly with the same key.

Successful HTTP 200 and 202 responses require the canonical Cancel result with a valid `signal_id` and valid optional `applied`, `instances_matched`, and `deduplicated` fields. The body is preserved under `data`.

## Common result and error envelope

Every operation result uses the common structured envelope: `ok`, `observed_at`, optional `http_status`, `data` and optional `meta` on success, or `error` on failure. Non-success HTTP responses use the shared public error family and secret-safe message projection. Successful responses are validated by the operation catalog entry before exposure.

Every public error message is bounded to 4,096 UTF-8 bytes. The complete envelope is serialized as compact UTF-8 JSON and measured without the surrounding JSON-RPC transport frame.

An encoded operation envelope of at most 524,288 bytes is returned intact. A larger envelope is atomically replaced by `response_too_large` with `observed_bytes` and `limit_bytes`; it retains `http_status` when an HTTP response was observed and contains no operation `data` or `meta`. Success and failure envelopes use the same finalizer. The facade never emits partial JSON, silently clips fields, or returns partial operation data.

## Verification scenarios

A real `tickr-cli mcp` child process negotiates initialization, reports release protocol versions, lists all twenty-five curated tools in deterministic order, and rejects an unknown tool before any HTTP.

Stdio fake-API scenarios cover all twenty-five schemas, annotations, pre-HTTP validation, compatibility retention, canonical method/path/query/header/body mapping, exactly one operation request, response preservation, common envelopes, encoded-result and public-message bounds, stable errors, endpoint safety, bearer forwarding, secret-safe failures, redirect rejection, and one-shot ambiguous mutation outcomes without automatic retry. Workflow-detail scenarios additionally prove Default-version selection by the API component, explicit version selection, not-found, malformed, unavailable, incompatible-contract, and atomic oversized outcomes while preserving exact Nickel source and future public fields. Workflow-calendar and terminal-page scenarios add canonical filters and opaque continuation.

Signal-status scenarios prove Trigger `pending`, `materialized`, and `terminal`, Wakeup `materialized`, and Cancel `materialized` response preservation; invalid Signal identity and closed-schema rejection before HTTP; canonical compatibility; one fresh GET without follow-up operation reads; not-found, malformed, unavailable, exact-limit, and over-limit common-envelope outcomes.

Workflow-instance context scenarios prove closed identity schema, compatibility-route coverage, one fresh GET without follow-up requests, archived and live storage, retained available and available-empty scopes, unretained incomplete scopes, not-found, required-live-scope 503, malformed responses, exact-limit acceptance, and atomic over-limit refusal while preserving complete canonical and future public fields.

Scoped Server event scenarios prove both parent-scoped routes, all current API-supported filters, older and newer opaque cursors, one fresh GET without follow-up or client-side post-filtering, positive multi-row API order and field preservation, empty pages, unavailable projection, malformed responses, and exact-limit acceptance with atomic over-limit refusal.

Replay scenarios prove closed schemas reject replay seed, archived tickr-ctx scope, Task-output and carried-state fields before HTTP; the exact source route and body-only idempotency-key mapping; one POST without preflight, retry, or follow-up; accepted and explicit same-key deduplicated identities; version-unresolvable and conflict outcomes; newest-first positive, known-empty, and unknown-empty reverse links; compatibility coverage for both routes; unavailable and malformed responses; and exact-limit acceptance with atomic over-limit refusal for both operations.

Patch scenarios prove the authored-source UTF-8 bound, closed schema without idempotency input, destructive non-idempotent annotation, exact one-POST body mapping, no automatic retry after ambiguous transport, bounded `conflict` mapping, accepted Patch identity and Patch key, one fresh complete status and source read, not-found and malformed outcomes, required compatibility operations, future-field preservation, and atomic oversized-source refusal without partial source.

Compaction-quarantine scenarios prove lifecycle filtering, page bounds, default limit, opaque continuation, complete failure/redrive evidence without retained envelope bytes, required bounded header compatibility, exact header-only redrive mapping, same-key requested/deduplicated convergence, competing-key conflict, one-POST ambiguous failure without automatic retry, not-found, unavailable, malformed, and atomic oversized-page outcomes.

Workflow-status scenarios prove both closed identity-only schemas and annotations; both canonical response schemas are required by compatibility; `Applied` and `Superseded` acknowledgements are preserved; activation and deactivation each issue one bodyless POST with no idempotency key, preflight, retry, poll, or follow-up; malformed application, target status, version, Workflow identity, and effect identity are rejected; invalid identity, not-found, conflict, unavailable, and ambiguous transport failures retain closed safe envelopes.

Catalog unit scenarios reject duplicate tool names, duplicate canonical method/path mappings, missing dispatch, and missing compatibility requirements.
