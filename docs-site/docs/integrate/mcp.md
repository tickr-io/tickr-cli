---
title: Local MCP clients
description: Launch the opt-in Tickr MCP facade and use its bounded Workflow tools safely.
sidebar_position: 3
---

# Local MCP clients

Tickr ships an opt-in Model Context Protocol (MCP) facade for local stdio clients. The MCP client launches `tickr-cli mcp`; normal Tickr startup does not launch or supervise this process, and the MCP process does not start a Data-plane formation. It connects to an API component that is already available.

The facade exposes exactly eight curated Workflow-operation tools. It is not an automatic projection of the HTTP API.

## Configure a generic local client

MCP clients use different configuration file locations, but a local stdio server entry has the same command, arguments, and environment shape. With the default API endpoint, use:

```json
{
  "mcpServers": {
    "tickr": {
      "command": "<PATH_TO_TICKR_CLI>",
      "args": ["mcp"]
    }
  }
}
```

The default endpoint is `http://127.0.0.1:6000`. Endpoint configuration resolves in this order:

1. `tickr-cli mcp --api-endpoint <URL>`;
2. `TICKR_MCP_API_ENDPOINT`;
3. `http://127.0.0.1:6000`.

The CLI option overrides the endpoint environment variable. For a configured HTTPS endpoint with optional bearer authentication, the equivalent generic entry is:

```json
{
  "mcpServers": {
    "tickr": {
      "command": "<PATH_TO_TICKR_CLI>",
      "args": [
        "mcp",
        "--api-endpoint",
        "https://<API_HOST>:<API_PORT>"
      ],
      "env": {
        "TICKR_MCP_API_BEARER_TOKEN": "<BEARER_TOKEN>"
      }
    }
  }
}
```

`TICKR_MCP_API_BEARER_TOKEN` is the only bearer-token input. It is optional and environment-only: there is no bearer CLI argument or MCP tool argument. Configure the value through the MCP client's secret-aware environment mechanism rather than placing it in `args` or committing it to a shared configuration file.

One MCP process binds to one API component endpoint and therefore one Tenant boundary. It does not select or multiplex Tenants. Launch a separate, explicitly configured process for a different Tenant endpoint.

## Endpoint and transport safety

- Plain `http://` is accepted only for `localhost` or a loopback IP address. Use HTTPS for every non-loopback endpoint.
- HTTPS uses normal platform trust roots and certificate verification. The facade provides no insecure verification bypass.
- HTTP redirects are disabled. A redirect is not followed with credentials or a mutation request.
- Endpoint user information such as `https://<USER>:<PASSWORD>@<API_HOST>` is rejected. Supply only the optional bearer environment value.
- Endpoint URLs, bearer values, request bodies, response headers, and internal diagnostics are excluded from protocol errors and normal diagnostics. Do not expect secrets to be echoed for troubleshooting.

MCP transport is local stdio. Stdout is exclusively newline-delimited JSON-RPC protocol frames; diagnostics go to stderr. Do not merge stderr into stdout or write other process output into the MCP channel.

## Available tools

The initial registry has five read tools and three state-changing tools:

| Tool | Kind | Result and retry contract |
| --- | --- | --- |
| `list_workflows` | Read | Bounded Workflow list. |
| `list_workflow_instances` | Read | Bounded newest-first list for one Workflow; reports live-data availability. |
| `get_workflow_instance` | Read | Complete current Instance snapshot or an explicit error; never a clipped snapshot. |
| `list_task_instances` | Read | Bounded deterministic list for one Workflow instance; reports live-data availability. |
| `get_task_logs` | Read | One bounded tail page for one Task instance. |
| `register_workflow` | Mutation | Has no idempotency-key input or `Idempotency-Key` guarantee. Preserves `Inserted`, `Refreshed`, `NoOp`, and `BuildRequeued` API outcomes. |
| `trigger_workflow` | Mutation | Requires a non-empty caller-supplied `idempotency_key`. |
| `cancel_workflow_instance` | Mutation | Requires a non-empty caller-supplied `idempotency_key`. |

Only these eight names are available. A client should use the read-only and destructive annotations returned by `tools/list` to apply its own mutation policy.

Every read performs one fresh canonical HTTP GET. The facade does not poll, retry, or cache Workflow, Workflow-instance, Instance-snapshot, Task-instance, or Log state. It caches only the API compatibility result for the life of the MCP process. Make another tool call when a later observation is required; do not interpret one result as a subscription.

The facade also never retries mutations automatically. Registration lacks idempotency-key semantics, so an ambiguous failure must be reconciled before another registration attempt. Trigger and Cancel forward the caller's exact idempotency key; if the caller deliberately retries either operation, it must reuse the same key for the same logical request.

## Bounds, truncation, and degradation

`list_workflows`, `list_workflow_instances`, and `list_task_instances` accept `limit` from `1` through `200`, defaulting to `50`. Their `meta.truncated` field reports whether the API component observed more rows than it returned. These are bounded top projections without a cursor, snapshot-consistency guarantee, or complete-enumeration claim.

Workflow-instance and Task-instance lists also return `meta.live_data_available`. When it is false, the result is a degraded archive-backed view, not a complete current view. Instance-snapshot lookup keeps not-found distinct from live-store unavailability and preserves the canonical live or archive `storage` value.

`get_task_logs` reads one bounded tail page. `tail_batches` ranges from `1` through `200` and defaults to `50`; pass the returned sequence boundary as `before_seq` to request an earlier page deliberately. The result preserves `has_earlier`, terminal-marker, sequence, and exit metadata. The facade never switches to full-download mode or follows the Log as it grows.

Every encoded operation envelope has a 512 KiB ceiling. A larger list, Log page, Instance snapshot, or error projection fails atomically with `response_too_large`; the facade does not return partial `data` or silently remove fields. Reduce a list or Log page bound where that tool supports one. An oversized Instance snapshot cannot be narrowed through this MCP release.

Every result includes `observed_at`, a UTC facade observation time for that call. It is not the entity's update, transition, persistence, or completion time. Correlate lifecycle state using the identifiers and timestamps inside the canonical operation data, then make a fresh read when needed.
