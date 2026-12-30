# edl MCP — design and delivery plan

Milestone: **M12 — MCP server for agent management** (✅ local acceptance).
This is the working design behind the M12 contract in
[ROADMAP.md](ROADMAP.md). The protocol reference is MCP revision
**2026-07-28** (per-request metadata, stateless requests) with dual-era
support for the legacy **2025-11-25** `initialize` handshake so current
agents and SDKs can connect.

Authoritative pages: Base Protocol, Versioning and Compatibility,
Streamable HTTP transport, Discovery, Tools, Resources, Subscriptions,
Authorization.

The standalone endpoint is implemented. The API supervisor owns the
bounded session registry. The HTTP handler delegates to an API adapter
to reuse REST validation and field selection. The control role adds fleet reads and permits drain changes only when
`edl_mcp.fleet_admin` is enabled. On a control, the download tools support an optional `node` ID and the
list includes member tasks. Adds accept the HTTP mirror and checksum
options. No implemented operation requires
sampling, elicitation or another client capability.

## 1. Goals

- **Agents manage downloads through MCP.** Discover tools, add/list/
  pause/resume/remove downloads, manage files and limits, read config —
  without hand-rolled REST clients.
- **Exact protocol compliance.** Implement revision 2026-07-28 message
  shapes, per-request metadata, header validation, error codes and
  result types; golden vectors plus a loopback MCP client in tests.
- **State, not polling.** Expose downloads and config as resources, with
  `subscriptions/listen` streams for updates.
- **Safe by default.** Authenticated, loopback-bound, Origin-validated,
  rate-limited, bounded subscriptions; no new Erlang dependencies.
- **Fleet-aware.** When the fleet milestone (M11) is enabled, expose
  read-only fleet resources and gated admin tools.

## 2. Non-goals (M12)

- Prompts, sampling, elicitation, roots (deprecated in this revision),
  logging (deprecated), and the Tasks/Skills/MCP Apps extensions.
- The stdio transport: M12 is Streamable HTTP only. edl is a daemon, and
  a stdio bridge is not planned.
- The deprecated 2024-11-05 HTTP+SSE transport.
- A full OAuth 2.1 authorization server. edl uses a custom bearer-token
  strategy, which the specification permits; OAuth protected-resource
  metadata is a possible later addition.

## 3. Scope and shape

- One MCP endpoint: `POST /mcp` on the existing Cowboy API listener,
  same bind address and port as the REST API. Modern traffic is
  stateless: every request carries `_meta` with protocol version, client
  info and client capabilities. Replies are a single JSON object or a
  request-scoped SSE stream.
- Capabilities advertised: `tools` (static set, `listChanged: false`) and
  `resources` (`listChanged: true`, `subscribe: true`). No prompts.
- `serverInfo` is `{name: "edl", version: <release>}`; `instructions`
  explains the download model and the `edl://` resources.
- Enabling MCP does not widen the API bind: it stays loopback by default
  and inherits the API's TLS/auth posture in fleet mode.

## 4. Protocol compliance

**Messages.** JSON-RPC 2.0 only; UTF-8; request IDs are non-null strings
or integers and unique per outstanding request; notifications carry no
ID; responses echo the request ID and include `resultType`
(`"complete"` in M12). Batching is not used.

**Per-request metadata (modern).** Every request must include
`_meta."io.modelcontextprotocol/protocolVersion"` and
`_meta."io.modelcontextprotocol/clientCapabilities"`; `clientInfo` is
recommended. Missing required fields → `-32602` with HTTP 400. A request
needing an undeclared client capability → `-32021`
(`MissingRequiredClientCapability`) with HTTP 400.

**Version negotiation.** `MCP-Protocol-Version` must match the body's
protocol version; mismatch → HTTP 400 + `-32020` (`HeaderMismatch`).
Unsupported version → HTTP 400 + `-32022`
(`UnsupportedProtocolVersionError`) with
`data.supported = ["2026-07-28", "2025-11-25"]` and `data.requested`.
`server/discover` is implemented and returns `supportedVersions`,
`capabilities`, `serverInfo`, `instructions` and cache hints.

**Streamable HTTP.**

- Single endpoint, POST only. `Accept` must list both `application/json`
  and `text/event-stream`; the server chooses per request.
- Notification POST → `202 Accepted`, no body. Request POST → JSON or
  request-scoped SSE; the final response terminates the stream.
- `GET` and `DELETE` on the modern endpoint → `405 Method Not Allowed`;
  `Mcp-Session-Id` is ignored (not minted) for modern requests;
  `Last-Event-ID` is ignored (streams are not resumable).
- SSE responses set `X-Accel-Buffering: no`; long-lived streams emit
  comment keep-alives.
- Unknown method → HTTP 404 + JSON-RPC `-32601`.

**Headers.** `Mcp-Method` is required on every request; `Mcp-Name` is
required for `tools/call`, `resources/read` and `prompts/get`. Values use
the `=?base64?...?=` sentinel when not plain ASCII; servers decode before
comparing with the body. Mismatch → HTTP 400 + `-32020`.

**Dual-era (legacy).** An `initialize` request selects legacy semantics
for that client: `initialize` → legacy result (protocol version,
capabilities, serverInfo) plus an `Mcp-Session-Id`; the client sends
`notifications/initialized`; legacy `tools/list`, `tools/call`,
`resources/list`, `resources/read`, `resources/subscribe`/
`resources/unsubscribe` and `ping` work against the same engine surface;
the legacy client may open the standalone SSE GET stream and terminate
with DELETE. Modern and legacy clients coexist on the same endpoint.

**Authorization.** Optional per the specification. edl implements a
custom bearer-token strategy: `Authorization: Bearer <token>` on every
request; missing/invalid → 401 with `WWW-Authenticate: Bearer`; tokens
never appear in query strings. Full OAuth 2.1 protected-resource
metadata is out of scope for M12.

## 5. Server surface

### 5.1 Tools

Tool names use lowercase snake_case; every tool has a JSON Schema 2020-12
`inputSchema`, an `outputSchema`, annotations, and returns
`structuredContent` plus a serialized JSON text block.

| Tool | Arguments | Annotations | Purpose |
|---|---|---|---|
| `list_downloads` | — | read-only | list all downloads |
| `get_download` | `id` | read-only | status of one download |
| `add_download` | `url` or `torrent` (base64), `dir?`, `peers?` | open-world | add a download; magnet URLs supported |
| `pause_download` | `id` | idempotent | pause |
| `resume_download` | `id` | idempotent | resume |
| `remove_download` | `id` | destructive | remove (files kept) |
| `get_download_files` | `id` | read-only | BitTorrent file list |
| `set_download_file_priorities` | `id`, `files[{index, priority}]` | idempotent | skip/low/normal/high |
| `set_download_limits` | `id`, `download_limit?`, `upload_limit?` | idempotent | per-download KiB/s |
| `get_config` | — | read-only | global limits/folders |
| `set_config` | `download_dir?`, `remember_last_dir?`, `max_download_rate?`, `max_upload_rate?` | idempotent | update config |
| `list_fleet_nodes` | — | read-only | fleet nodes (fleet enabled only) |
| `get_fleet_node` | `id` | read-only | one node |
| `drain_fleet_node` | `id`, `drained` | destructive | gated by `edl_mcp.fleet_admin` |

Unknown tool → `-32602`. Engine/validation failures → tool execution
errors (`isError: true`, actionable text), not protocol errors.

### 5.2 Resources

| URI | MIME | Notes |
|---|---|---|
| `edl://downloads` | `application/json` | array of summaries |
| `edl://downloads/{id}` | `application/json` | one status; subscribable |
| `edl://config` | `application/json` | global config |
| `edl://fleet/nodes` | `application/json` | fleet only |

`resources/templates/list` advertises `edl://downloads/{id}`. Missing
resource → `-32602` with `data.uri`; never an empty `contents` array.

### 5.3 Subscriptions

- `subscriptions/listen` filters: `resourcesListChanged` (downloads
  added/removed) and `resourceSubscriptions` (specific `edl://downloads/
  {id}` URIs). `toolsListChanged` and `promptsListChanged` are accepted
  but never fire (the tool set is static).
- The server sends `notifications/subscriptions/acknowledged` first, with
  `io.modelcontextprotocol/subscriptionId` equal to the listen request's
  JSON-RPC ID, then `notifications/resources/updated` /
  `notifications/resources/list_changed` on that SSE stream only.
- Closing the stream cancels the subscription. Graceful shutdown sends a
  final `resultType: "complete"` response before closing.
- Bounds: max concurrent subscriptions, max URIs per subscription,
  per-subscriber mailbox; slow subscribers are dropped, never block the
  event bus.

### 5.4 Event mapping

`edl_events` already publishes engine state changes. The MCP layer maps
them: download state change → `resources/updated` for matching
`edl://downloads/{id}`; add/remove → `resources/list_changed`; fleet
node changes → `resources/updated` for `edl://fleet/nodes`. No new event
sources are introduced.

## 6. Security

- **Auth:** a nonempty bearer is mandatory, using `edl_mcp.auth_token` or the API token; 401 with `WWW-Authenticate`; no query-string tokens.
- **Origin:** validate `Origin` when present; invalid → 403 (DNS
  rebinding). Loopback origins are allowed by default; extra origins via
  `edl_mcp.allowed_origins`.
- **Bind:** same listener as the API; loopback by default.
- **Limits:** MCP body cap (1 MB default), per-token rate limit,
  bounded subscriptions, tool-call timeout.
- **Input/output:** validate every argument against the tool schema;
  sanitize outputs; treat tool annotations as untrusted per the spec.
- **Privacy:** resources expose download directories and file names;
  that is operator-consented configuration, never collected
  automatically. Logs never contain tokens.
- **Audit:** log tool calls (name, result class, duration) without
  argument contents.

## 7. Configuration

| Key | Default | Env | Description |
|---|---|---|---|
| `edl_mcp.enabled` | `false` | `EDL_MCP_ENABLED` | serve `/mcp` |
| `edl_mcp.path` | `"/mcp"` | `EDL_MCP_PATH` | endpoint path |
| `edl_mcp.auth_token` | unset (falls back to `edl_api.auth_token`) | `EDL_MCP_TOKEN` | bearer token |
| `edl_mcp.allowed_origins` | `[]` | `EDL_MCP_ALLOWED_ORIGINS` | extra browser origins |
| `edl_mcp.max_body` | `1000000` | `EDL_MCP_MAX_BODY` | request body cap |
| `edl_mcp.rate_limit` | `120` | `EDL_MCP_RATE_LIMIT` | requests per minute |
| `edl_mcp.max_subscriptions` | `16` | `EDL_MCP_MAX_SUBSCRIPTIONS` | concurrent streams |
| `edl_mcp.max_subscription_uris` | `64` | `EDL_MCP_MAX_SUBSCRIPTION_URIS` | URIs per stream |
| `edl_mcp.fleet_admin` | `false` | `EDL_MCP_FLEET_ADMIN` | enable drain/token tools |
| `edl_mcp.legacy_enabled` | `true` | `EDL_MCP_LEGACY` | accept `initialize` clients |

## 8. Module layout

```
apps/base/edl_mcp_core/    pure: edl_mcp_jsonrpc (message codec and
                           validation), edl_mcp_meta (per-request fields),
                           edl_mcp_headers (Mcp-Method/Mcp-Name, base64
                           sentinel), tool/resource definition data
apps/base/edl_mcp/         behavior: edl_mcp_app/sup, edl_mcp_config,
                           edl_mcp_http (Cowboy handler at /mcp: JSON or
                           request-scoped SSE), edl_mcp_server (dispatch:
                           discover/tools/resources), edl_mcp_tools,
                           edl_mcp_resources, edl_mcp_subscriptions
                           (event bus -> streams), edl_mcp_legacy
                           (initialize era and legacy transport rules)
apps/base/edl_api/src/     route /mcp -> edl_mcp_http (after auth/CORS)
```

No new dependencies: Cowboy/Ranch already provide the HTTP and SSE
plumbing, and `json` (OTP 27) handles encoding.

## 9. Delivery plan

- [x] **M12.1 Transport and protocol core.** `/mcp` handler, JSON-RPC
      codec, per-request `_meta` and header validation, version
      negotiation, `server/discover`, `ping`, error codes, notification
      202, GET/DELETE 405. Gate: a loopback modern client discovers the
      server and hits every error path.
- [x] **M12.2 Tools.** Download/config tools with schemas, annotations
      and structured results; engine integration; `isError` mapping.
      Gate: an agent can add/list/pause/resume/remove and manage
      files/limits entirely through `tools/call`.
- [x] **M12.3 Resources and subscriptions.** `edl://` resources and
      templates, `resources/read`, `subscriptions/listen` with
      acknowledged streams and resource updates. Gate: a subscribed
      client receives updates on state changes and list changes without
      polling.
- [x] **M12.4 Legacy era and hardening.** `initialize` handshake,
      `Mcp-Session-Id` and legacy GET/DELETE rules, bearer auth, Origin
      validation, rate limit, body cap, fleet gating. Gate: a legacy
      client completes the handshake and works alongside a modern one.
- [x] **M12.5 Docs and acceptance.** README MCP section, client config
      examples, operations guide, full test pass, secret scan.

Dependencies: M4 (auth) and M6 (protocol dispatch), both done. Fleet
tools/resources track M11.

## 10. Test plan

- **Golden vectors:** JSON-RPC encode/decode, request/response shapes,
  header encoding and base64 sentinel decoding, `_meta` validation,
  error responses.
- **Modern loopback client:** `server/discover`, `tools/list`,
  `tools/call` for every tool, `resources/list`, `resources/templates/
  list`, `resources/read`, `subscriptions/listen` (ack, updates,
  cancellation, graceful closure).
- **Error paths:** unknown tool, unknown resource, invalid arguments,
  missing `_meta`, undeclared capability, header mismatch, unsupported
  version, unknown method, oversize body.
- **Transport:** notification 202, GET/DELETE 405, SSE headers and
  keep-alives, JSON-vs-SSE response selection.
- **Legacy:** initialize result, session id propagation, initialized
  notification, legacy tools/resources, standalone SSE stream.
- **Security:** missing/invalid bearer, disallowed Origin, rate limit,
  fleet admin gating.
- **Docs:** README examples match the served tool list.

## 11. Acceptance

- [x] `server/discover` reports `["2026-07-28", "2025-11-25"]`, tools and
      resources capabilities, and `serverInfo`.
- [x] Every tool in §5.1 works end to end with schema-valid inputs and
      returns `structuredContent` plus text; unknown tools → `-32602`;
      execution failures → `isError: true`.
- [x] `resources/list`, `resources/templates/list` and `resources/read`
      serve the `edl://` resources; missing resources → `-32602` with the
      URI; no empty `contents` for missing resources.
- [x] `subscriptions/listen` acknowledges first, delivers
      `resources/updated` on state changes and `resources/list_changed`
      on add/remove, and cancels when the stream closes.
- [x] Header/body validation: missing or mismatched `MCP-Protocol-
      Version`, `Mcp-Method`, `Mcp-Name` → 400 + `-32020`; base64-sentinel
      names decode correctly; missing `_meta` → `-32602`; unsupported
      version → `-32022` with `supported`; unknown method → 404 +
      `-32601`.
- [x] Transport: notification POST → 202; GET/DELETE → 405; SSE streams
      set `X-Accel-Buffering: no`; request-scoped streams end with the
      final response.
- [x] Legacy `initialize` handshake works; legacy tools/resources and the
      standalone SSE stream work; modern and legacy clients coexist.
- [x] Auth, Origin validation, rate limit and body cap are enforced; fleet
      tools appear only when the fleet is enabled; admin tools are gated.
- [x] Golden vectors pass; `rebar3 eunit`, `rebar3 xref` and gitleaks are
      green; README and operations docs updated.

Out of scope: prompts, sampling/elicitation/roots, logging, MCP
extensions, stdio, OAuth 2.1 authorization server, and the deprecated
HTTP+SSE transport.

## 12. Decisions and open questions

- **Dual-era from the start.** Current agents and SDKs largely still speak
  the initialize-based protocol; a modern-only server would be unusable
  with them. Legacy support is staged (M12.4) but part of M12.
- **Streamable HTTP only.** M12 serves HTTP only. edl is a daemon; stdio
  would require a bridge process and adds no capability for remote
  agents. Revisit only if a local-subprocess use case appears.
- **Custom bearer auth, not OAuth.** The specification makes authorization
  optional and permits custom strategies; edl already has a bearer model.
  Full OAuth resource metadata can be added without breaking clients.
- **Resources over tool-only.** Status is naturally a resource; the
  subscription stream avoids agent polling loops.
- **Fleet admin is opt-in.** Read-only fleet tools appear with M11;
  drain/token operations stay behind `edl_mcp.fleet_admin`.
- Open: whether to adopt the Tasks extension for long-running downloads
  (tools already return IDs immediately, so not needed in M12); whether
  to expose `notifications/message`-style progress (logging is
  deprecated in this revision, so no).
