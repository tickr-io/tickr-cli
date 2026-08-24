# MCP facade contract

## Process authority

`tickr-cli mcp` is an opt-in Data-plane process launched by an MCP client. It is not a Data-plane formation role: neither Tickr Lite nor distributed formation supervision starts, owns, or restarts it.

The MCP facade receives only the root process shutdown signal, stdio streams, immutable API endpoint configuration, and an HTTP client. It receives no repository, Command bus, NATS, Redis, relay, API component, or `tickr-ctx` handle and cannot read or mutate Tickr state except through the API component. The curated registry currently exposes `register_workflow`, `list_workflows`, and `trigger_workflow`.

## Stdio lifecycle

The MCP facade supports protocol version `2025-11-25`. Initialization reports implementation name `tickr-cli` and the release artifact's package version. Once initialized, `tools/list` returns the current curated registry containing Register, Workflow-list, and Trigger tools; the process makes no claim that any unregistered operation is available.

Each stdio input line is one JSON-RPC protocol frame. Stdout is reserved exclusively for JSON-RPC output frames. Runtime and protocol diagnostics are emitted through tracing to stderr and never share stdout framing.

A malformed request that retains enough JSON-RPC structure for a response receives a protocol error. Malformed transport input can close the session but cannot panic the process. EOF, MCP-client disconnect, process cancellation, SIGINT, or SIGTERM closes the protocol session and exits without starting or stopping any Data-plane formation.

## Registry boundary

The registry is curated explicitly inside the MCP facade; protocol dependency types do not cross the module boundary. An HTTP route, repository operation, Command, or coordination subject does not become an MCP tool by existing elsewhere in tickr-cli. Adding a tool requires an explicit registry entry and its separately defined authority, input, result, and safety contract.

## Workflow collection read

`list_workflows` is read-only. Its optional `limit` defaults to 50 and accepts only integers from 1 through 200. Invalid, null, out-of-range, or additional arguments fail as `invalid_input` before compatibility or operation HTTP.

After process compatibility has been proved, every invocation issues exactly one fresh `GET /api/workflows?limit=<limit>` through the API component. Compatibility success may be cached for the MCP process lifetime; Workflow rows never are. The facade performs no retry, polling, complete-enumeration loop, or live-state cache read.

A successful response must have HTTP status 200, a complete JSON array body, and `X-Tickr-Result-Truncated` equal to `true` or `false`. The facade preserves array order and every row field under `data`, retains `http_status`, and projects that header exactly to `meta.truncated`.

Non-success HTTP responses use the shared public error family and secret-safe message projection. Missing or malformed truncation metadata, unreadable bodies, malformed JSON, or non-array bodies fail as `invalid_api_response` without `data`. An oversized completed envelope fails atomically as `response_too_large`; it never returns partial Workflow rows.

## Workflow trigger mutation

`trigger_workflow` is state-changing. Its schema requires a valid Workflow identity and a non-empty caller-supplied idempotency key. It optionally accepts an RFC 3339 `scheduled_at` timestamp, a JSON-object `inputs` value, and a display `name` of at most 200 characters. The facade rejects an invalid identity, header value, timestamp, input type, name type, or over-limit name before compatibility checking or operation HTTP.

The facade sends exactly one `POST /api/workflows/{workflow_id}/trigger` for each accepted tool call. It forwards the idempotency key unchanged only as `Idempotency-Key`; the request body contains only supplied `scheduled_at`, `inputs`, and `name` fields. It never invents a key or automatically retries a Trigger request after a timeout, connection failure, incomplete response, or any other ambiguous transport outcome. A caller may retry explicitly with the same key.

A successful Trigger response must have HTTP status 202 and a complete canonical JSON body containing valid `signal_id`, `deduplicated`, and optional RFC 3339 `scheduled_at` fields. The common operation envelope retains `http_status` 202 and preserves the body unchanged under `data`, including signal identity, scheduling time, and deduplication outcome. Non-202 responses and transport failures use the shared public error family; malformed success bodies fail as `invalid_api_response` without `data`.

## Payload boundaries

`register_workflow` accepts a UTF-8 `nickel_source` of at most 524,288 encoded bytes. Larger input fails before HTTP.

Every public error message is bounded to 4,096 UTF-8 bytes, then the complete envelope is serialized as compact UTF-8 JSON and its encoded byte count measured. The measurement covers the structured operation envelope (`ok`, `observed_at`, optional `http_status`, `data` and optional `meta`, or `error`); it does not include the surrounding JSON-RPC transport frame.

An encoded operation envelope of at most 524,288 bytes is returned intact. If it is larger, the MCP facade atomically replaces it with a `response_too_large` error containing `observed_bytes` and `limit_bytes`; it retains `http_status` when an HTTP response was observed and contains no `data` or `meta` from the oversized operation. Success and failure envelopes use the same finalizer. The MCP facade never emits partial JSON, silently clips fields, or returns partial operation data.
## Verification scenarios

A real `tickr-cli mcp` child process negotiates initialization, reports release and protocol versions, lists the curated Register, Workflow-list, and Trigger tools, and returns a JSON-RPC error for an unknown tool without issuing HTTP.

Register scenarios cover exact-limit UTF-8 input, pre-HTTP oversize rejection, exact-limit all-or-error result behavior, multibyte-safe error bounds, canonical 200/202 outcome preservation, authentication forwarding, secret-safe failures, one-shot timeout behavior, and redirect rejection.

Workflow-list scenarios cover schema limits, pre-HTTP invalid-input rejection, one fresh GET per call, requested-limit forwarding, canonical array field and order preservation, exact truncation projection, authentication forwarding, stable error mapping, and atomic malformed or oversized response failure.

Trigger scenarios cover typed required and optional fields, pre-HTTP facade validation, exact idempotency-header forwarding, canonical optional-body mapping, 202 status and payload preservation, deduplication outcomes, authentication and secret-safe error handling, and one-shot ambiguous transport failure without automatic retry.
