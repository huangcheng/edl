# edl fleet — design and delivery plan

Milestone: **M11 — Distributed fleet: control plane + nodes** (🚧 in progress).
This is the working design behind the M11 contract in
[ROADMAP.md](ROADMAP.md): the roadmap stays the acceptance contract, this
document carries the protocol shapes, state machines, API changes and
delivery order.

## Implementation evidence

The release provides mTLS control sessions, a persistent registry,
single-use enrollment, heartbeats, reconnect, drain, labels, revocation,
control REST and MCP management, and local and remote root-confined folder browsing.
The control pins the SHA-256 digest of each full client certificate.
This is stricter than identifying an admitted certificate by serial
alone. The initial join token is delivered through a restricted file and
is removed at control startup. The CLI does not print secrets or paths.
See the [operations guide](operations.md#fleet-enrollment).

Static mode uses a separate TLS 1.3 listener with mutual leaf pins. The
release test exercises a private loopback origin, two separate processes,
a single origin GET, independent checksum verification and an opt-out.
A partial copy can advertise checkpointed, hashed chunks once it has
a peer-supplied manifest key. A checksum requirement postpones sharing
until the whole file passes. Until the key exists an origin-only copy
cannot advertise partial data. A missing or disabled peer list never
permits unauthenticated access.

A packaged control and a separate member transfer a file on loopback.
The test verifies the bytes on the member and the offline snapshot after
loss. REST covers label selection and actions. MCP accepts a member ID.
Members publish compact snapshots and task lists. The control tracks up
to 256 snapshots per member, 8 pending calls per session and 128 globally.
The 64 KiB control payload limit includes base64 and serialization overhead.
The packaged test restarts the control with a live member, then with
an offline member, then restarts the member without the task. The control
restores compact placement records and flags missing tasks. The three-process test also exercises direct and relayed BitTorrent
transfer, private torrent exclusion, a rule-selected HTTPS proxy,
remote-only execution, verified fetch-back, live revocation and executor
loss. Tests also resume a pre-existing HTTPS checkpoint through a tunnel,
reject a disallowed port, pause and resume a verified FTP fetch, and
propagate executor task failure while the member stays online.
Two members exchanged an ed2k file directly and through the relay with
public discovery off. They also completed a separate ed2k fetch-back.
The enrollment-only release check passed locally. It creates a fresh
fleet, drains the member and checks its identity and drain setting after
restart. The Windows job runs the same check. Its result is pending.
The queue check restarts a member twice with the controller offline.
It checks an active magnet moved to another directory, a manual pause,
an explicit deletion, completed files and missing checkpoints.

## 1. Goals

- **One fleet, many devices.** Every device runs the same edl release. A
  control plane fronts the fleet; nodes join it and execute downloads
  with their own storage and egress.
- **Place tasks on devices.** A task targets a named node or a label
  selector (OS, arch, region) — e.g. a Linux ISO on the desktop and a
  Windows image on the PC — from one API.
- **Every node is a full peer.** Nodes join public BitTorrent/ed2k swarms
  with their own egress, and additionally exchange pieces with fleet peers
  over an authenticated channel.
- **Delegate egress.** A task whose source is blocked by local network
  policy can run where egress is better: HTTP/HTTPS streams through a
  fleet proxy node, BitTorrent/ed2k executes remotely and fetches back
  verified pieces — the fleet acts as its own egress proxy.
- **No regression.** A single-device install keeps today's behaviour; all
  existing invariants (pure codecs, bounded resources, failure
  containment, untrusted input, path safety) apply to fleet code.

## 2. Non-goals (M11)

- Multiple control planes / HA, leader election, cross-fleet federation.
- Automatic re-delegation, cross-node retries, or fair scheduling beyond
  explicit placement + least-loaded tie-break.
- A fleet web UI (API-first; a dashboard is a later milestone).
- OTP distribution as the control transport (rejected, see §16).
- NAT traversal protocols (UPnP/ICE); the data plane is direct-first with
  a control-relayed fallback, and a tailnet is recommended when available.

## 3. Roles

| Role | `EDL_ROLE` | Runs | API |
|---|---|---|---|
| standalone | `standalone` (default) | today's daemon; no fleet listener | as today |
| control | `control` | control listener, node registry, placement, tokens, relay/proxy, plus a local engine for control-local tasks | full API + `/api/fleet/*` |
| dedicated controller | `control_only` | controller API, events, registry and placement. No local transfer engine or data relay | fleet and remote tasks. Local filesystem and engine settings return 403 |
| node | `node` | local engine + fleet agent; dials the control | loopback only, or disabled |

`standalone` is today's behaviour unchanged: fleet routes answer
`503 fleet_disabled` and `node`/`delegate_*` task fields are rejected with
`400 fleet_disabled`. All other roles require `edl_fleet.enabled = true`.
The `control_only` role suppresses relay even if enabled in configuration.
The controller receives task specifications, including torrent metainfo,
and retains placement state. Workers own the file contents and peer sockets.

## 4. Control mesh

### 4.1 Transport

- A dedicated **mTLS control protocol**, not OTP distribution. The
  control listens on `edl_fleet.control_listen` (default
  `0.0.0.0:37879`); nodes dial `edl_fleet.control_addr` (`host:port`,
  required). TLS uses the fleet CA plus per-node certificates from
  `edl_fleet.tls_dir` (`ca.pem`, `node.pem`, `node-key.pem`, key 0640),
  mutual verification, plaintext refused.
- Why not distribution: dist is a full-trust mesh (any admitted node can
  RPC anything on the control), which is acceptable for server-only
  fleets but wrong for personal devices. The custom protocol carries only
  the message types defined here — least privilege by construction — and
  avoids epmd, cookies and long-name operations on every device.
- Framing is `edl_fleet_wire` (pure): an 8-byte header (type `u16`,
  flags `u16`, length `u32`, big-endian), JSON or ETF control payloads
  (64 KiB cap) and raw binary for data frames (1 MiB cap). Every decoded
  field is validated; unknown frame types are rejected.

### 4.2 Protocol and admission

The worker initiates a single bidirectional connection. Both endpoints
can send requests, responses and notifications while other requests are
pending. Request references correlate replies. JSON remains the format
for initial admission and relay handshakes. If `hello` offers `etf: true`
and `admitted` confirms it, flag 1 selects an uncompressed
[Erlang External Term Format](https://www.erlang.org/doc/apps/erts/erl_ext_dist.html)
payload (minor version 2). Negotiation restarts on reconnect. Flag 0
continues to carry empty frames and JSON, including individual replies
whose ETF representation exceeds 64 KiB. All other flags are invalid.

`edl_fleet_etf` accepts only UTF-8 binary keys and strings, maps with
unique keys, proper lists, finite floats, integers below 2^64 in magnitude,
and the atoms `true`, `false` and `null`. Nesting is limited to 24 levels.
The decoder rejects compressed terms, process identifiers, references,
functions and arbitrary atoms before dispatch. Frame validation and
operation permissions are the same for both encodings.

1. After the TLS handshake the node sends `hello`:
   `#{proto => 1, token, node_id, name, labels, protocols, capacity,
   version}`.
2. The control validates the token (SHA-256 hash, single-use, TTL-bound),
   the hello shape, and the fleet size cap. It replies
   `admitted {session_id, heartbeat_interval}` or
   `rejected {reason}` and closes. No anonymous joins.
3. Heartbeats: `ping`/`pong` every 15 s, 45 s timeout. Reconnect uses
   backoff 1 s → 60 s with jitter.
4. The node starts task sync (§4.3) and snapshot publishing (§6).

Control frames: `hello`, `admitted`, `rejected`, `ping`, `pong`,
`task_start`, `task_stop`, `op`, `op_reply`, `snapshot`, `event`,
`task_list`, `drain`, `undrain`, `peers`, `authorize`, `error`.

Rejection reasons: `invalid_token | expired_token | used_token |
invalid_hello | fleet_full`.

### 4.3 Identity, reconnect, reconciliation

- Node identity survives restarts and renames: a 16-byte random node id
  created once in `<state_dir>/fleet.json`; the control key is the node
  id, the display name is configurable (`EDL_FLEET_NAME`).
- Both sides monitor the session process. On loss the node keeps running
  its tasks locally, stops publishing and reconnects with backoff; the
  control emits `node_lost` and marks that node's tasks `node_offline`
  (stale, not failed).
- On re-`hello` the node sends its persisted task list
  (`{id, spec_digest, state, bytes}`) and the control reconciles:
  - both know the task → resume snapshots;
  - control knows it, node lost it → `error node_task_lost` unless eligible for recovery below,
  - node knows it, control does not → adopt after spec validation and
    emit `task_adopted`.
- The control persists `fleet-nodes.json` and `fleet-tasks.json`; the
  node persists a compact inventory in `fleet-tasks.json`. Both are
  untrusted input on read: validate shape, drop unknown fields.

**Current checkpoint format.** Every 500 ms a disk worker compares the
current compact records and atomically replaces `fleet-tasks.json` on
change. The control validates ownership and field bounds on load. The
member's live engine determines its task list. The identity digest is
lowercase SHA-256 over the JSON array `[protocol,id,dir]` with `null` for a
missing destination. The ID already binds the content hash or canonical URL.
Changes to rates and progress preserve the digest. Unknown tasks are
adopted only after the snapshot matches the announced digest. A mismatch
or missing task remains an error until explicit re-add or matching recovery.
For a missing task, the operator can also forget the stale entry. The
registry requires a connected member, its current inventory without that
ID and no pending start on that connection. This operation never dispatches
a command to the member. The next checkpoint omits the forgotten entry.

The **Delete local files** option in History requires a connected worker
advertising `delete_history` (v0.8.4 or later). The controller supplies
the original folder and filename of a fully received direct HTTP task.
The worker deletes the regular file at that exact location, including
any replacement or resized file. A missing file or folder counts as
success. Links, directories, live claims and access failures keep the
entry. The controller clears the entry only on worker acknowledgement.

The older two-step API remains available for clients requiring a
size and metadata check.

For a single missing direct HTTP task with all bytes received, a worker
advertising `history_files` can also delete the file. The operator
selects the original node and task. The controller supplies the recorded
folder, filename and size. The worker checks those details and returns a
file fingerprint. Confirmation requires the same owner and fingerprint,
a fresh inventory with no such task, and a regular single-link file
within the worker's download roots. Live claims and conflicting records
prevent deletion. Only a matching acknowledgement clears the entry.
Check the displayed location carefully. The initial check cannot detect a
same-size replacement made before the dialog opens.

The controller stores up to 256 eligible records in `fleet-history.bin`
with authenticated encryption and a local `fleet-history.key`. Protect
both files as sensitive state. Restore requires the matching node, task,
byte count and destination digest in the compact ledger. Missing or
invalid history metadata leaves only the ordinary ledger entry.

When both sides advertise `local_queue`, the worker restores direct jobs
before connecting. Fleet waits for current snapshots before marking the
worker ready for an update. An inventory and matching snapshot can replace
a prior direct assignment at a different destination on that worker.
Delegated placements retain their original checks.

The worker records up to 256 recent explicit removals in an encrypted
local journal. Re-adding an ID clears its removal. Fleet drops only absent
direct entries on the reporting worker. An older member, a lost journal
or an expired receipt can leave a missing history entry for manual review.
The controller never creates a new job to fill a gap in a local queue.

The compact record omits URLs, paths and metainfo. Placement metadata
includes the executor and rule identity. Tunnel grants expire on control
restart.

**Optional recovery for workers without `local_queue`.** The control accepts
a private 32-byte random key through `EDL_FLEET_REPLAY_KEY_FILE`.
The default is off. A successful direct start may add one authenticated,
encrypted request to the control's checkpoint. The member inventory and
public snapshots never include it. Each entry uses OTP AES-256-GCM with
a new 12-byte nonce and a 16-byte tag. Associated data binds the format,
controller, member, task, destination digest and egress policy. Restore
pins the resolved destination and requires a valid 64 KiB start frame.
Requests with private HTTP headers and multipart torrent uploads are
excluded from replay.
At most 256 entries are retained across the fleet.

Only the first inventory after authenticated reconnect can trigger
recovery. A missing task receives one attempt, serially per member,
subject to normal admission and timeouts. Live deletions, mismatched
digests, drained nodes, delegated or adopted tasks, pauses, terminal
states and control-side file selection or rate changes suppress replay.
Changed rules, an unusable key or rejection leave `node_task_lost`.
The checkpoint is asynchronous. Stop or remove through control and let
it checkpoint before taking a node offline. Protect the ledger against
rollback, since restoring an older copy can restore older intent.

### 4.4 Drain

`PATCH /api/fleet/nodes/:id {"drained": true}` marks the node, notifies
it and removes it from placement; running tasks continue. `false`
reverses it. Events `node_drained` / `node_undrained`. No auto-disconnect
in M11.

### 4.5 Revocation

A join token is single-use, but a node's certificate and persisted id
would otherwise be admitted for as long as the CA is trusted. The
control keeps a persisted deny-list (`node_id`, certificate serial,
revoked at): `PATCH /api/fleet/nodes/:id {"revoked": true}` adds to it,
disconnects the node, emits `node_revoked` and refuses its next hello.
Hello and heartbeat frames carry the deny-list version, so data listeners
drop a revoked member without a restart and a running transfer with it is
stopped (`fleet_transfer_failed`; verified chunks stay valid). In
static-peer mode (§7) revocation is removing the fingerprint from every
peer's `edl_fleet.peers`.

CA key loss means no node can join until a new CA is minted and every
node re-joins; existing certificates keep working meanwhile. A
compromised CA means a new CA, re-joining every node, and treating every
prior fleet transfer as exposed.

## 5. Task placement

`POST /api/downloads` gains:

| Field | Meaning |
|---|---|
| `node` | owner node id or name (explicit placement) |
| `node_labels` | owner selector; all labels must match |
| `delegate_to` | executor node id or name (explicit delegation) |
| `delegate_labels` | executor selector |
| `delegate_mode` | `proxy` (HTTP/HTTPS) or `transfer` (BT/ed2k); default by protocol |
| `fetch_back` | transfer mode only; default `true` |
| `seed_to_fleet` | HTTP/FTP only; overrides `edl_fleet.seed_to_fleet` for this task — `false` keeps a private artifact out of fleet sharing (§7) |
| `checksum` | HTTP/FTP only; expected `sha256:<hex>` of the file; verified on completion and the anchor for any fleet-sourced chunk (§7) |
| `mirrors` | HTTP/HTTPS only; extra source URLs for the same representation; a mirror is used only while it presents the same size and validator as `url` (§7) |

Rules:

- `node` xor `node_labels`; `delegate_to` xor `delegate_labels`. Owner
  and delegation fields are independent: delegation picks an executor for
  a task that still belongs to its owner.
- Without an owner field, a dedicated controller selects an eligible
  worker using an empty label selector. Other roles run the task locally.
  Without delegation or a matching egress rule, the owner executes the task.
- Candidates must be online, not drained, protocol-capable and under
  capacity. Tie-break: fewest active tasks relative to capacity, then
  lowest node id.
- Errors: unknown id → `404 node_not_found`; selector with no candidate →
  `409 no_node_match`; drained/offline executor → `409 node_drained` /
  `409 node_offline`; unsupported protocol → `400 protocol_unsupported`.
- Rule-based delegation: when no delegation field is set,
  `edl_fleet.egress_rules` (§8) may select an executor; the matched rule
  is recorded on the task.

### 5.1 Folder picker: browsing a node's filesystem

Placement needs a `dir` on the target device, so the dashboard must list
that node's directories without exposing arbitrary filesystem access.

- **Endpoints.** `GET /api/fs` (local or control-local) and
  `GET /api/fleet/nodes/:id/fs` (remote node). Without `path` they return
  `{roots, default_dir}`; with `path` they return
  `{path, parent, entries, truncated}` where an entry is
  `{name, path, dir, size?, mtime?}`, directories first.
- **Worker defaults.** `POST /api/fleet/nodes/:id/default_folder` accepts
  one `path`. The controller checks it with `fs_list` and saves it in the
  member registry. Roots responses include `default_pinned: true` and
  `default_dir`, which is null if the folder is outside the advertised
  roots. The controller checks the saved folder before assigning a new
  task without an explicit `dir`. Existing and recovered tasks keep their
  destinations. Revocation clears the stored preference.
- **Native workers.** On portable workers from v0.6.0 without explicit
  roots, the hello capability `host_filesystem` lets a paired controller
  request `fs_list` with `host=true`. Roots include ready volumes and
  shortcuts. Listings contain directories only. The `mkdir` operation
  accepts an absolute parent `path` and one validated `name` and returns
  `created` with that name. The worker account controls read and write
  access. Explicit fleet roots limit browsing and download destinations.
  Revocation blocks both operations and new task assignments.
- **Configured roots.** The default request browses only within `edl_fleet.fs_roots`; the default
  is `edl_engine.allowed_dirs` when set, otherwise the node's
  `download_dir`. `path` must be absolute; it is canonicalized (symlinks
  resolved) and rejected unless it stays inside a root. Traversal, symlink
  escapes and non-existent paths are rejected (`400 invalid_path`,
  `403 outside_roots`, `404 not_found`).
- **Forwarding.** The control validates that the node is online and
  forwards an `fs_list` operation over the control session with a 5 s
  timeout; the node performs the listing and enforces the roots itself.
  The control validates the response shape and never trusts a
  node-supplied path outside the requested directory. `fs_max_entries`
  (default 500) caps the listing and sets `truncated`.
- **Privacy.** Entries expose names, types, sizes and mtimes only — never
  file contents. Browse calls are rate-limited; denied traversal attempts
  are logged without the full path. The dashboard keeps recent folders
  per node in the operator's browser only.
- **UI.** The picker is bound to a node (or the local daemon): roots and
  the default folder first, breadcrumb/up navigation, directories first,
  client-side filter, virtualized list, recent folders and an offline-node
  state. Paths are opaque strings from the response; the client never
  builds paths itself.

A fleet task record is `{id, owner, executor, delegated, delegate_mode,
fetch_back, delegation_rule, spec, created_at}`. `id` stays the
protocol-derived id; the fleet key is `{owner, id}`.

## 6. Status federation and forwarded operations

- Nodes publish the same compact snapshots as today to the control over
  the session: on state change and at most 2 Hz, as `snapshot` frames.
- The control keeps an `edl_fleet_tasks` ETS table:
  `{{Owner, Id}, #{task := ..., summary := ...}}`. `GET /api/downloads`
  merges control-local and remote snapshots in one pure ETS read; every
  item carries `node` (owner), `delegated_to`, `delegate_mode`, `origin`,
  `fetch_back`.
- `GET /api/downloads/:id?node=<id>`; without `node` the id must be
  unique across the fleet, else `409 ambiguous_id`.
- A worker may advertise `auto_update: true` in `hello`. Only capable
  members receive the `update` operation. Its arguments are a stable
  `version`, lowercase hexadecimal `sha256`, byte `size`, byte `offset` and
  base64 `data`. The controller sends consecutive 45,000-byte chunks,
  shortening only the last one. The worker accepts one transfer at a time
  with a 2 MiB limit and a 60-second deadline. Offset zero starts a new
  transfer. Each reply has status `receiving` or, after final verification,
  `restarting`. A new authenticated hello reports the installed version.
- Pause/resume/remove/file-selection/limits are forwarded as `op` frames
  with a 2 s timeout; the node applies them through its normal session
  API and replies `op_reply`. Timeout or node down →
  `503 node_unavailable`; the task is not modified.
- Node-originated events are re-published with `node` set:
  `state_changed`, `piece_completed`, `download_completed`,
  `download_removed`, `error`. Fleet adds `node_joined`, `node_lost`,
  `node_drained`, `node_undrained`, `node_revoked`, `task_delegated`,
  `task_adopted`, and the data-channel events `fleet_transfer_started`
  (`direction: serve | fetch`), `fleet_transfer_finished`,
  `fleet_transfer_failed`, `fleet_peer_dropped` (served a bad chunk),
  `fleet_denied` (authorization refused).

## 7. Fleet-private piece exchange

- **Public swarms first.** Every node runs the normal protocol stacks
  (trackers, DHT, PEX, ed2k servers/Kad) over its own egress and seeds
  completed files publicly.
- **Availability map.** The control derives `node → {hash_type, hash,
  role}` from snapshots (`seeding | leeching`; hash = BT info-hash or
  ed2k root hash) and answers `peers` requests with
  `[{node_id, addr, data_port}]`.
- **Direct first, relay fallback.** A node missing pieces connects
  directly to a fleet peer's mTLS data listener. If direct connectivity
  fails (the common home-NAT case), it asks the control for a relayed
  peer; both endpoints connect to the control's data listener with
  `role: relay` and a shared session id, and the control pipes bytes
  between them. Relay is bounded (4 MiB window), rate-limited, never
  persisted, and only between admitted members. `edl_fleet.relay_enabled`
  (default true) controls it; a tailnet makes relay unnecessary.
- **BT over the data channel.** A fleet peer speaks the standard
  BitTorrent wire protocol with a fleet peer-ID prefix (`-EDFL01-`);
  existing peer/torrent code performs handshake, requests, piece
  verification and choking. No new piece logic.
- **ed2k over the data channel.** A managed member advertises a completed
  file as `ed2k:<32 lower-case hex digits>` when fleet seeding is enabled.
  HELLO, requests, hashsets, upload slots and verified blocks use the
  existing eDonkey peer process over TLS. The serving socket is scoped to
  the authorized root. Public source exchange and callbacks are disabled
  on that socket. Public listening can stay disabled.
- **Generic artifacts.** HTTP/FTP results are shared and fetched with
  `edl_fleet_wire`: a framed chunk protocol with a manifest (`size`,
  `chunk_size` 1 MiB, SHA-256 per chunk) plus the node's chunk have-map.
  Used for fetch-back (§8) and, when `edl_fleet.seed_to_fleet` is true
  and the task did not opt out (`seed_to_fleet: false`), for fleet
  sharing of HTTP/FTP files — completed ones in full, partial ones chunk
  by chunk: a chunk is advertised only after it is written and hashed,
  and after a restart unconfirmed chunks are re-hashed before they are
  advertised again. The manifest digest is the content key: the receiver
  verifies every chunk against it and trusts it only because its
  producer fetched the bytes from the origin over TLS, or because the
  task's `checksum` anchors it. A peer that serves a bad chunk is
  dropped (`fleet_peer_dropped`).
- **Chunk scheduler and source policy.** `edl_http_download` plans fixed
  per-connection ranges today; it moves to a 1 MiB chunk work queue with
  a persisted per-chunk have-map, and one worker per source (origin,
  mirror, fleet peer) pulls the next pending chunk that source has.
  Sources are **fleet-first with demotion**: a fleet peer that has a
  chunk serves it, origin and mirrors fill the gaps and are the
  permanent fallback, and a peer whose measured throughput stays below
  the origin's for a bounded interval is demoted and its pending chunks
  reassigned — a wrong choice costs one chunk. A mirror is used only
  while it presents the same size and validator as `url`. Because the
  origin is always a source, two nodes pulling from each other cannot
  deadlock. The scheduler ships first without any fleet as `mirrors`.
- **Authorization.** The data listener is mTLS with the fleet CA as the
  only trust anchor (never system roots); plaintext and unknown CAs are
  refused. The handshake carries node id + task/hash id, and the serving
  node binds the claimed node id to the connection certificate (SAN): a
  claim that does not match the certificate is dropped. It checks the
  requester is an admitted member and, for fetch-back, that it is the
  task owner — via a short `authorize` frame to the control, cached for
  the connection but never longer than the heartbeat timeout. Without an
  answer the fetch fails closed (`fleet_denied`); member-to-member
  sharing may continue on cached membership within the same bound.
- **Bounds.** `max_fleet_peers_per_torrent` (4), `max_transfers_per_node`
  (4), transfer window 4 MiB, chunk 1 MiB, handshake timeout 10 s, all
  through the existing rate limiter.
- **Private torrents.** Never enter the availability map and are never
  served over the fleet channel (BEP-27 semantics).
- **Static-peer mode (no control plane).** For a LAN or tailnet fleet
  without a control node, `edl_fleet.peers` lists `host:port` plus a
  pinned certificate fingerprint per peer. The data listener verifies the
  leaf against the pin, so the pin is the node's identity, the list is
  the membership and removing an entry is the revocation (§4.5). No
  tokens, `authorize` frames, relay or availability map beyond the list.
  mTLS stays mandatory: boot refuses a peer list without
  `edl_fleet.tls_dir`, and plaintext is never a fallback.

## 8. Delegated egress

**Rules.** `edl_fleet.egress_rules` is an ordered list; the first match
wins:

```
#{match => #{host_suffix => "example.com"}, node => "overseas-1"}
#{match => #{url_prefix => "https://mirror.example/"}, labels => #{region => "eu"}}
#{match => #{tracker_host => "tracker.example"}, node => "overseas-1"}
```

`tracker_host` matches BitTorrent announce hosts (and `url-list` hosts);
the other two match HTTP/FTP URLs. Rules apply only when no explicit
delegation field is present. Configure via sys.config or
`EDL_FLEET_EGRESS_RULES_FILE` (JSON). Every match is recorded
(`delegation_rule`) and emitted in `task_delegated` — delegation is
auditable, never silent.

**Proxy mode (`delegate_mode: "proxy"`, default for HTTP/HTTPS).** The
task stays on the owner; the executor serves a TCP tunnel over its data
listener (`tunnel_open {host, port}` → executor dials the target →
`tunnel_ready` → raw bytes). The owner's HTTP client connects through the
tunnel, so storage, progress and resume stay local and the bytes cross
the restricted leg exactly once. The tunnel uses the same direct-or-
relayed data path as §7. Tunnels are member-authorized, capped per node,
idle-timed out (60 s) and restricted to `edl_fleet.proxy_ports`
(default 80, 443) in M11; FTP uses transfer mode until its data
connections can be tunnelled safely.

**Transfer mode (`delegate_mode: "transfer"`, default for BT/ed2k).** The
executor downloads with its own egress and reports snapshots like any
node. `fetch_back` (default `true`) delivers the artifact to the owner:

- **BT:** the owner pulls pieces from the executor over the fleet data
  channel and verifies their hashes.
- **ed2k:** the owner fetches chunks into a staging file and verifies
  the full link hash and optional AICH before renaming.
- **HTTP/FTP:** the executor serves `edl_fleet_wire` chunks with a
  manifest; the owner verifies each chunk (SHA-256) and the final size,
  writes through its storage worker, and records `delegated_from` in its
  state file. Progress is normal `downloading` with
  `phase: "fetch_back"`.
- Interruptions resume at chunk granularity; the manifest must match
  (task id, size, chunk-hash digest) or the owner restarts the fetch.
- Executor loss → owner task `error delegate_lost`; no automatic
  re-delegation in M11.

The control plane never originates or stores file bytes; it relays
node-to-node data only as the bounded fallback in §7.

## 9. API surface

New routes (control role; bearer auth and CSRF rules unchanged):

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/fleet` | fleet summary: enabled, role, node/task counts |
| GET | `/api/fleet/nodes` | node list |
| GET | `/api/fleet/nodes/:id` | labels, protocols, capacity, state, tasks |
| PATCH | `/api/fleet/nodes/:id` | labels, `drained`, `revoked` (§4.5) |
| POST | `/api/fleet/tokens` | mint a single-use join token |
| GET | `/api/fleet/tokens` | outstanding tokens (hashes only) |

Download changes: new fields in §5; list/detail gain `node`,
`delegated_to`, `delegate_mode`, `origin`, `fetch_back`; `?node=`
disambiguation; forwarded actions. New error codes in the shared shape:
`fleet_disabled` 503, `node_not_found` 404, `no_node_match` 409,
`node_drained` 409, `node_offline` 409, `ambiguous_id` 409,
`node_unavailable` 503, `protocol_unsupported` 400.

**Fleet-mode transport requirement:** the control API leaves loopback, so
it must be served over TLS — either `edl_api.tls_cert` / `tls_key`
directly or an explicit `edl_api.trusted_proxy` (reverse proxy terminates
TLS, API binds a private address). `edl_api.require_auth` is forced on in
fleet mode; boot refuses plaintext or unauthenticated fleet control.

OpenAPI is updated; eunit asserts every route/method served by
`edl_api_http` appears in the document and vice versa (existing M4 rule).

## 10. Configuration

| Key | Default | Env | Description |
|---|---|---|---|
| `edl_fleet.enabled` | `false` | `EDL_FLEET_ENABLED` | fleet mode |
| `edl_fleet.role` | `standalone` | `EDL_ROLE` | `standalone | control | node` |
| `edl_fleet.control_addr` | — | `EDL_CONTROL_ADDR` | control `host:port` (node role) |
| `edl_fleet.control_listen` | `0.0.0.0:37879` | `EDL_FLEET_CONTROL_LISTEN` | control listener bind |
| `edl_fleet.data_port` | `37880` | `EDL_FLEET_DATA_PORT` | mTLS data listener |
| `edl_fleet.data_bind` | `0.0.0.0` | `EDL_FLEET_DATA_BIND` | data listener bind address; bind the fleet interface where possible |
| `edl_fleet.tls_dir` | `./fleet` | `EDL_FLEET_TLS_DIR` | CA/cert/key directory |
| `edl_fleet.labels` | `[]` | `EDL_FLEET_LABELS` | `k=v,k=v` |
| `edl_fleet.name` | node name | `EDL_FLEET_NAME` | display name |
| `edl_fleet.token_ttl` | `600` | `EDL_FLEET_TOKEN_TTL` | seconds |
| `edl_fleet.max_nodes` | `64` | `EDL_FLEET_MAX_NODES` | fleet size cap |
| `edl_fleet.max_tokens` | `100` | `EDL_FLEET_MAX_TOKENS` | outstanding tokens |
| `edl_fleet.max_tasks_per_node` | `8` | `EDL_FLEET_MAX_TASKS_PER_NODE` | placement capacity |
| `edl_fleet.max_fleet_peers_per_torrent` | `4` | `EDL_FLEET_MAX_FLEET_PEERS` | fleet peers per torrent |
| `edl_fleet.max_transfers_per_node` | `4` | `EDL_FLEET_MAX_TRANSFERS` | concurrent data-channel transfers |
| `edl_fleet.fs_roots` | `[]` | `EDL_FLEET_FS_ROOTS` | browsable roots; default `allowed_dirs`, else `download_dir` |
| `edl_fleet.fs_max_entries` | `500` | `EDL_FLEET_FS_MAX_ENTRIES` | cap per directory listing |
| `edl_fleet.relay_enabled` | `true` | `EDL_FLEET_RELAY` | control-relayed data fallback |
| `edl_fleet.proxy_enabled` | `true` | `EDL_FLEET_PROXY` | HTTP/HTTPS tunnel proxy mode |
| `edl_fleet.proxy_ports` | `[80, 443]` | `EDL_FLEET_PROXY_PORTS` | tunnel target ports |
| `edl_fleet.seed_to_fleet` | `true` | `EDL_FLEET_SEED_TO_FLEET` | serve fleet peers |
| `edl_fleet.peers` | `[]` | `EDL_FLEET_PEERS` | static-peer mode: `host:port@sha256:<fingerprint>,…`; empty = control-discovered peers only |
| `edl_fleet.fetch_back` | `true` | `EDL_FLEET_FETCH_BACK` | default for transfer delegation |
| `edl_fleet.replay_key_file` | unset | `EDL_FLEET_REPLAY_KEY_FILE` | controller-only 32-byte key file for opt-in legacy recovery |
| `edl_fleet.egress_rules` | `[]` | `EDL_FLEET_EGRESS_RULES_FILE` | ordered delegation rules |

All keys get sys.config defaults, README config-table rows and `EDL_*`
overrides per the M5 rule. Fleet mode also requires the `edl_api` TLS/auth
settings described in §9.

## 11. Module layout

```
apps/base/edl_fleet_core/    pure: edl_fleet_wire (frame encode/decode),
                             token hash/TTL check, hello validation,
                             label/selector and egress-rule matching,
                             chunk manifest, fleet peer-ID prefix
apps/base/edl_fleet/         behavior: edl_fleet_sup, edl_fleet_ctl
                             (control listener + sessions),
                             edl_fleet_node (dial/reconnect/task sync),
                             edl_fleet_registry (node table + tokens),
                             edl_fleet_dispatch (placement + forwarded
                             ops), edl_fleet_data (mTLS listener),
                             edl_fleet_relay (bounded pipe),
                             edl_fleet_proxy (tunnel), edl_fleet_transfer
                             (chunk fetch/serve)
apps/base/edl_api/src/       edl_api_fleet.erl (+ fleet routes in
                             edl_api_http)
```

`edl_engine` stays protocol-agnostic: `edl_fleet_node` drives it through
the existing session API; fleet code never reaches into torrent/peer
processes except by starting normal downloads. Pure modules carry golden
vectors; behavior modules are tested on a loopback fleet.

Join tooling ships with the release: `edl fleet init` (CA, control cert,
first token), `edl fleet issue --name <node>` (node cert from the CA) and
`edl fleet join --control <host:port> --token <t>` (write the node
config/identity). Without it, per-device certificate bootstrapping is the
main adoption blocker.

## 12. Failure model and bounds

| Failure | Behaviour |
|---|---|
| Node crash / session loss | `node_lost`; tasks `node_offline` (stale); local tasks keep running; re-hello reconciles |
| Control crash | nodes reconnect with backoff; control reloads nodes/tasks from JSON; hello re-admits |
| Direct data path blocked | relay fallback through the control, bounded and rate-limited; if relay is disabled the transfer waits for direct reachability |
| Executor lost mid-fetch/tunnel | owner `error delegate_lost`; chunk progress kept for manual retry |
| Token store lost | outstanding tokens invalid; mint new ones; admitted nodes stay |
| Slow node | forwarded ops time out at 2 s → 503; snapshots bounded ≤ 2 Hz; no coordinator blocking |
| Hostile hello / frame / task spec | rejected at the boundary; never crashes registry or node |
| Data-channel abuse | mTLS + member/owner authorization; per-connection, per-node and relay caps; rate limiter; proxy ports allow-listed |
| Member revoked mid-transfer | transfer stopped `fleet_transfer_failed`; verified chunks stay valid, the source is replaced |
| Control unreachable during a fetch | owner-authorized fetch-back fails closed (`fleet_denied`); member sharing continues on cached membership within the heartbeat timeout |
| API exposure | fleet mode refuses plaintext or unauthenticated control API |

No unbounded queues: task tables, token tables, snapshot maps, relay
windows and transfer windows are capped; every monitor `DOWN` is handled;
fire-and-forget workers are monitored.

## 13. Delivery plan

- [x] **M11.1 Mesh, registry and tooling.** Roles, mTLS control protocol,
      tokens, hello/heartbeat, reconnect, drain, `/api/fleet/*`,
      persistence, `edl fleet init|issue|join`. Gate: a 3-node loopback
      fleet joins/loses/rejoins with stable identity; bad/expired/used
      tokens rejected, plaintext refused, tooling produces a working
      fleet from scratch.
- [ ] **M11.1 Windows enrollment (deferred).** Verify the same join flow
      with a Windows node.
- [x] **M11.2 Placement and federation.** Owner/executor resolution,
      capacity tie-break, task records, snapshot merge, forwarded ops,
      folder picker (`/api/fs` and `/api/fleet/nodes/:id/fs` with
      root-confined `fs_list` forwarding), SSE events, error codes,
      OpenAPI, control-API TLS + enforced auth. Gate: a task targeted at
      node B runs there; a user can browse node B's directories within its
      roots; control list/status/actions work; node loss isolated;
      plaintext API refused.
- [x] **M11.3a HTTP chunk scheduler + mirrors (no fleet).** The 1 MiB
      chunk work queue with persisted have-map in `edl_http_download`;
      `mirrors` on `POST /api/downloads` with size + validator equality;
      chunk-granularity resume; task `checksum` verified on completion.
      Gate: two in-test mirrors (one throttled) interleave chunks by
      throughput; a kill resumes with only missing chunks refetched; a
      mirror whose validator differs is dropped; resume state in the old
      segment format restarts cleanly.
- [x] **M11.3b Static-peer data plane.** mTLS data listener with pinned
      fingerprints, `edl_fleet_wire` serve/fetch with manifest and
      have-maps (partial copies serve), fleet-first source policy,
      seed_to_fleet per task, private-torrent exclusion, `fleet_*`
      events. Needs no control plane. Gate: node B completes an HTTP
      download from node A with the origin unreachable; a partially
      downloaded A serves its chunks; a tampered chunk is rejected and
      the peer dropped; an unlisted fingerprint is refused.
- [x] **M11.3c Control-discovered exchange.** Availability map with
      have-maps, `authorize` frames and membership caching, BT-over-fleet
      peers (`-EDFL01-`), relay fallback, revocation on the data channel.
      Needs M11.1. Gate: node B completes a BT download from node A with
      no public peers; pieces verified; the same via relay with direct
      connectivity blocked; a revoked certificate is refused; private
      torrent never served.
- [x] **M11.4 Delegated egress.** Egress rules, explicit delegation,
      proxy mode for HTTP/HTTPS, transfer/fetch-back for BT/ed2k,
      resumable chunks, failure semantics. Gate: a rule-matched HTTPS task
      streams through the executor tunnel with local storage/resume; a BT
      task delegates and fetches back verified; interruption resumes;
      executor loss → `delegate_lost`.
- [x] **M11.5 Hardening and docs (local acceptance).** Bounds/rate-limit review, security
      pass, README fleet/config sections, operations guide, packaged
      restart and recovery tests, `rebar3 eunit` and `rebar3 xref` green.
      The Windows enrollment check is tracked separately above.

Dependencies: M11.1–M11.2 need only M4/M6 (both done) and can proceed in
parallel with M7–M9; the fleet must not starve protocol completeness.
M11.3a needs only M6 and M11.3b only M11.3a plus the fleet TLS material,
so the data plane may land before or alongside M11.1–M11.2; M11.3c and
M11.4 need M11.1. M11.3c's BT path is independent of M7–M9; its ed2k path
uses the M8 peer and upload queue.

### 13.1 M11.1 work breakdown

**Scope.** The control mesh only: roles, mTLS control protocol, token
admission, heartbeat, reconnect, drain, node registry and persistence,
`/api/fleet/*`, standalone rejection of placement fields, and join
tooling. Placement, snapshots, the data channel, relay and proxy stay in
M11.2–M11.4.

**New code map**

| App | Module | Responsibility |
|---|---|---|
| `edl_fleet_core` | `edl_fleet_wire` | frame codec: 8-byte header, type table, length caps |
| | `edl_fleet_tokens` | token id/secret generation, SHA-256 hash, format/expiry checks |
| | `edl_fleet_hello` | hello validation, normalization and bounds |
| `edl_fleet` | `edl_fleet_app` / `edl_fleet_sup` | role-based startup; `standalone` starts no processes |
| | `edl_fleet_config` | env parse/validate; `control`/`node` require `enabled` + `tls_dir` |
| | `edl_fleet_tls` | server/client TLS options from CA/cert/key files |
| | `edl_fleet_registry` | node ETS table, token store, admission, heartbeat, drain/labels, events, persistence |
| | `edl_fleet_ctl` | ranch `ranch_ssl` listener (one per control) |
| | `edl_fleet_ctl_session` | `ranch_protocol`: hello/admission, frame loop, ping/pong, drain delivery |
| | `edl_fleet_node` | client: identity, dial, hello, heartbeat, reconnect/backoff, task-sync stub |
| | `edl_fleet_store` | JSON persistence (`fleet-nodes.json`, node `fleet.json`), validated on read |
| | `edl_fleet` | facade used by the API and tooling |
| | `edl_fleet_cli` | `init`, `issue`, `join`, `token` commands |
| `edl_api` | `edl_api_fleet*` | summary, nodes and tokens handlers, routes, OpenAPI |
| `edl_daemon` | — | `sys.config` defaults, `edl_config` env mappings, release app list, CLI wiring |

**Frame types (M11.1)**

| Type | Value | Direction | Payload |
|---|---|---|---|
| `hello` | 1 | node → control | JSON hello (schema below) |
| `admitted` | 2 | control → node | `{session_id, heartbeat_interval, heartbeat_timeout}` |
| `rejected` | 3 | control → node | `{reason}` |
| `ping` / `pong` | 4 / 5 | both | empty |
| `task_list` | 12 | node → control | inventory array or negotiated `{tasks, removed}` object |
| `drain` / `undrain` | 13 / 14 | control → node | empty |
| `error` | 17 | both | `{code, message}` |

Placement uses `task_start` 6 and `op` 8 with a 32-hex request reference
and arguments. `op` includes the action. `op_reply` 9 echoes the reference
with either a result or an error. Members send `snapshot` 10 and `event`
11. The authenticated session determines the owner. A task list currently
contains ID, identity digest, state and byte count.

Assigned exchange frames include `peers` 15, `authorize` 16,
`data_hello` 18, `chunk` 21,
`manifest` 22, `data_error` 23, `relay_open`/`relay_ready` 24–25,
`chunk_request` 26 and `manifest_request` 27 (M11.3b).

Worker 0.8.16 advertises `discovery_health`. For `peer_network` and
`peer_details`, a controller can request this flag alongside `discovery`,
`failure_counts` and `ed2k_controls` when all four are supported. The
BitTorrent reply then includes the address-free `discovery.health`
counters described in the [REST API](../README.md#peer-networks).
Replies to earlier controllers omit these counters. The controller checks
the shape, nonnegative counts and the upper bounds on replies and failures.

Workers from 0.8.5 advertise `peer_details`. This read-only action takes
`{id}` and returns the same bounded snapshot as `peer_network` with
`ip`, `client`, `available` and `units` in each row. The controller
accepts numeric addresses only, limits client labels to 64 UTF-8 bytes
and checks counts. Managed Fleet transports always omit their address.
A controller requesting details from an older member falls back to
`peer_network`. A current worker still serves anonymous responses to
older controllers. No geolocation traffic passes over the mesh.

Workers from 0.8.0 optionally advertise `peer_network` in hello. The
controller issues a read-only `op` with action `peer_network` and `{id}`
only to a supporting member. The reply is a typed snapshot of anonymous
connections and discovery counters, capped at 100 rows inside one
control frame. The controller checks every returned field and discards
the response after serving the request. No additional peer discovery or
external connections are initiated. See the [REST API](../README.md#peer-networks).

Workers from 0.8.14 advertise `local_queue` in hello. A controller
supporting removal receipts advertises it in admitted. With mutual
support, `task_list` can wrap the same inventory array in `tasks` and
include up to 256 recently removed task IDs in `removed`, newest first.
Receipts use the remaining frame space after the full inventory. Without
negotiation the member sends the original array. A controller can send
`remember_credentials: true` only to a worker with `local_queue` for an
eligible [private transfer](../README.md#private-https-downloads).

Workers from 0.7.0 advertise the optional boolean fields `http_headers`
and `torrent_parts` in hello. Missing flags mean unsupported. Private
HTTPS starts carry the validated header map only to the chosen worker.
The control refuses a start requiring an unsupported feature with 409.

In 0.8.18 the controller includes `web_seed_stats` in `admitted`. The worker
then includes `web_seed_count` in BitTorrent snapshots and `web_seeds` in
peer reports. These are numbered HTTP sources with no URLs or peer
identities. The controller accepts up to 64 sources with at most four
active. Workers omit both fields when the capability is absent.

Worker 0.8.17 advertises `etf` and `review_files`. The latter permits metadata-only
startup and paused file selection. A worker lacking it cannot accept a
review request. The controller uses a row `offset` on `files` and
`set_files`, starting at zero. The worker returns `files` and a boolean
`more`. Follow-up pages use read-only `files` and strictly increasing
original indexes. The caller permits up to 128 pages and 10,000 entries.
Above 3,000 changes the initial `set_files` carries `packed`, a base64
sequence of four-byte records (24-bit big-endian index followed by one
byte for skip 0, low 1, normal 2 or high 3). The entire selection is
applied together. The dashboard checks the full reply before resuming.

If an encoded torrent exceeds one frame, the control sends contiguous
`torrent_part` frames (type 28) and one final `task_start`. Each part
contains `ref`, `size`, `offset` and `data`. Size and zero-based offset
count bytes of base64. Each part carries 60,000 bytes except the last,
which carries the remainder. The total is capped at 20,000,000 bytes.
The final start repeats the reference and includes `type` set to
`torrent`, empty `data`, and `torrent_size` equal to the total in its
arguments. A session accepts only one contiguous sequence. A gap,
duplicate, interleaved frame or size mismatch aborts the sequence.
Disconnect discards pending parts. Only a complete start goes through
the regular torrent validation and placement path.

**Hello schema**

| Field | Type | Bounds |
|---|---|---|
| `proto` | integer | `1` |
| `token` | string | 64 lowercase hex characters |
| `node_id` | string | 32 lowercase hex characters |
| `name` | string | 1–64 printable bytes |
| `labels` | object | ≤ 32 entries, key/value 1–64 bytes |
| `protocols` | array | subset of `bittorrent`, `http`, `https`, `ftp`, `ed2k` |
| `capacity` | integer | 1–64 |
| `version` | string | ≤ 32 bytes |

**Session rules**

- `hello` must be the first frame, within 10 s of TLS setup; control
  frames are capped at 64 KiB.
- Admission validates the token hash (single-use, TTL on the control
  clock), the hello shape and the fleet cap; it replies `admitted` or
  `rejected` and closes.
- Heartbeat: the control sends `ping` every 15 s and closes after 45 s
  without `pong`; interval and timeout travel in `admitted` so tests can
  shorten them.
- The node reconnects with 1 s → 60 s exponential backoff plus jitter;
  identity persists in `<state_dir>/fleet.json` (16-byte random id,
  created once).
- Unknown frame types or malformed payloads produce an `error` frame and
  a close; they never crash the listener or registry.
- Drain is registry state plus a `drain` frame; it does not disconnect
  the node.

**Registry record** (public ETS `edl_fleet_nodes`):
`#{id, name, labels, protocols, capacity, version, connected, drained,
pid, connected_at, last_seen, tasks}`. Tokens live only in the registry
state as `hash => {id, expires_at, used}`; they are never persisted or
returned by the API.

**Persistence**

- `state_dir/fleet-nodes.json`: identity, labels, protocols, capacity and
  drain flag per node; atomic write (temp file + rename), validated on
  load, unknown fields dropped.
- Node `state_dir/fleet.json`: node id + display name.
- The token store is deliberately not persisted: a control restart
  invalidates outstanding tokens, and admitted nodes re-hello.

**API (M11.1)**

| Method | Path | Success | Errors |
|---|---|---|---|
| GET | `/api/fleet` | `{enabled, role, nodes, connected_nodes, tokens}` | 503 `fleet_disabled` |
| GET | `/api/fleet/nodes` | `{nodes: [...]}` | 503 `fleet_disabled` |
| GET | `/api/fleet/nodes/:id` | node object | 404 `node_not_found`, 503 `fleet_disabled` |
| PATCH | `/api/fleet/nodes/:id` | updated node (`labels`, `drained`) | 400 validation, 404, 503 |
| POST | `/api/fleet/tokens` | `{id, token, expires_at}` | 503 `fleet_disabled` |
| GET | `/api/fleet/tokens` | `{tokens: [{id, expires_at}]}` | 503 `fleet_disabled` |

- Standalone role: every `/api/fleet*` route answers 503
  `fleet_disabled`; `POST /api/downloads` carrying `node`, `node_labels`,
  `delegate_to`, `delegate_labels`, `delegate_mode` or `fetch_back`
  answers 400 `fleet_disabled`.
- Control role refuses to boot unless the API is TLS-terminated
  (`edl_api.tls_cert`/`tls_key` or `edl_api.trusted_proxy`) and auth is
  enforced (`edl_api.require_auth` forced on).
- OpenAPI gains `FleetSummary`, `FleetNode` and `FleetToken` schemas; the
  API test asserts every fleet route/method is documented and vice versa.

**Config (M11.1 keys)**

| Key | Default | Env |
|---|---|---|
| `edl_fleet.enabled` | `false` | `EDL_FLEET_ENABLED` |
| `edl_fleet.role` | `standalone` | `EDL_ROLE` |
| `edl_fleet.control_addr` | — | `EDL_CONTROL_ADDR` |
| `edl_fleet.control_listen` | `"0.0.0.0:37879"` | `EDL_FLEET_CONTROL_LISTEN` |
| `edl_fleet.data_port` | `37880` | `EDL_FLEET_DATA_PORT` |
| `edl_fleet.tls_dir` | `"./fleet"` | `EDL_FLEET_TLS_DIR` |
| `edl_fleet.state_dir` | `"./state"` | `EDL_STATE_DIR` (shared) |
| `edl_fleet.labels` | `[]` | `EDL_FLEET_LABELS` |
| `edl_fleet.name` | node name | `EDL_FLEET_NAME` |
| `edl_fleet.token_ttl` | `600` | `EDL_FLEET_TOKEN_TTL` |
| `edl_fleet.max_nodes` | `64` | `EDL_FLEET_MAX_NODES` |
| `edl_fleet.max_tokens` | `100` | `EDL_FLEET_MAX_TOKENS` |

`data_port` is reserved in M11.1 (the data listener arrives in M11.3b);
`control_addr` is required for the node role.

**Tooling**

- `edl fleet init [--dir <tls_dir>]` — creates the CA, the control
  certificate/key and the first token; writes the control identity;
  refuses to overwrite existing key material.
- `edl fleet issue --name <node>` — signs a node certificate from the CA
  and prints the bundle path.
- `edl fleet join --control <host:port> --token <token>` — checks
  reachability and the token, writes the node identity/config, and does
  not start the daemon.
- Certificate generation uses the `openssl` binary; if it is absent the
  command prints the equivalent commands and exits non-zero without
  leaving partial state. No new Erlang dependency.

**Test matrix**

| Layer | Tests |
|---|---|
| Pure | frame golden vectors (encode/decode, split frames, oversize, unknown type); token hash/format/expiry; hello valid/invalid/bounds |
| Mesh | loopback control + 2 nodes over mTLS with test-generated certs (no committed keys): join, labels/capacity, kill → offline, reconnect → same identity, heartbeat timeout, token single-use/expired, drain/undrain |
| API | standalone 503s and placement-field 400; control-role GET/PATCH/POST over `httpc`; OpenAPI fleet parity |
| Tooling | `init`/`issue`/`join` end-to-end against a test control; refusal to overwrite an existing CA |
| Platform | manual Windows node join checklist (service account, paths, firewall) |

**Sequencing**

1. Apps/skeleton + config/env + `sys.config` + release wiring.
2. `edl_fleet_core` codecs + golden vectors.
3. Registry + persistence + events.
4. Control listener/session (mTLS, admission, heartbeat) + node agent
   (reconnect).
5. API routes + OpenAPI + standalone rejection + API TLS/auth
   enforcement.
6. CLI `init|issue|join`.
7. Loopback integration tests + tooling tests.
8. Windows node checklist, README/operations docs, full
   `rebar3 eunit`/`xref`/gitleaks run.

**Exit criteria for M11.1.** A 3-node loopback fleet joins, is lost and
rejoins with stable identity; the token lifecycle is enforced; plaintext
is refused; `/api/fleet/*` works in control role and 503s in standalone;
tooling produces a working fleet from scratch; a Windows node completes
the join flow; compile, eunit and xref are green.

### 13.2 M11.3a work breakdown

**Local evidence.** Tests cover a throttled mirror, a different ETag,
a shifted range, a missing ETag, worker death, checksum mismatch and
legacy and v2 checkpoints. The scheduler issues bounded, monitored
per-range jobs and serializes checkpoint commits before publishing
progress. Ranged tasks currently cap the have-map at 2,097,152 chunks.
Weak ETags cannot authorize If-Range under [RFC 9110 §13.1.5](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.5).

**Scope.** `edl_http` only, plus the API boundary: the 1 MiB chunk work
queue replacing fixed per-connection ranges, `mirrors` and `checksum` on
`POST /api/downloads`, state-file v2 with a persisted have-map, and the
docs. No fleet code: TLS, the data listener, manifests, have-map
advertising and fleet peers arrive in M11.3b. FTP keeps its coordinator.
A supplied SHA-256 digest and positive SIZE select its fleet manifest.
The worker appends available chunks in sequence, falls back to REST at
the first gap and checks the entire file before advertising it. Mirrors
are HTTP/HTTPS only.

**Fixed decisions**

- Chunk = 1 MiB, the same unit the M11.3b manifest uses, so per-chunk
  hashing can be added to the writer without re-cutting files. Files
  below 1 MiB, origins without range support and unknown sizes stay on
  the single-stream path unchanged (no mirrors there: sameness cannot be
  verified without size and validator).
- Progress is derived from the have-map: `downloaded` is the sum of the
  lengths of completed chunks; bytes of an interrupted chunk are not
  counted and the chunk is refetched whole.
- `connections` keeps its meaning — total concurrent range requests
  across all sources — clamped 1–16 as today. Mirrors are capped at 8
  per task (constant, not a knob).
- A mirror is usable only when its probe returns the same size and the
  same non-empty ETag as the origin; otherwise it is dropped for the
  task before any range request. An origin without an ETag therefore
  downloads from the origin alone.
- Source choice among usable sources is round-robin over pending chunks;
  throughput-aware preference and demotion are M11.3b concerns, where a
  slow peer is a real case.
- `checksum` is `sha256:<64 hex>`, verified over the completed file in
  a monitored worker. A mismatch is a terminal `error` with
  `{checksum_mismatch, {expected, actual}}`: the state file is removed
  (nothing to resume) and the data file is kept for inspection.

**Code map**

| App | Module | Change |
|---|---|---|
| `edl_api` | `edl_api_downloads` | `opts_from/1`: `mirrors` (array of http/https URL binaries, 1–8, no credentials) and `checksum`; errors `{bad_mirrors, _}` / `{invalid_checksum, _}` |
| | `edl_api_json` | both new reasons → 400 |
| | OpenAPI document | `mirrors`, `checksum` on the download request; `chunks`, `mirrors` on status |
| `edl_engine` | `edl_engine`, `edl_engine_session` | pass-through only; a test asserts both fields reach the child spec unchanged |
| `edl_http` | `edl_http_download` | chunk planner, source registry, `{next_chunk}` grant protocol, state v2 + legacy conversion, checksum worker, status fields |
| | `edl_http_test_server` | per-connection delay option and a request counter per path, if absent |
| `edl_daemon` | — | none (no new config keys) |

**Worker protocol (replaces one worker per fixed range)**

- One worker per usable source, at most `connections` in total. A worker
  asks `{next_chunk, Source}` and receives `{ok, Index, Offset, Len}` or
  `none`; it streams `Range: bytes=Offset-(Offset+Len-1)` with
  `If-Range`, writes at `Offset` through the existing rate-limit
  `{grant, Bytes}` calls, and reports `{chunk_done, Index, Bytes}` or
  `{chunk_error, Index, Reason}`.
- A completed chunk is marked in `done` and persisted immediately (one
  JSON write per MiB). An errored chunk returns to the pending set with
  the existing per-segment backoff (1 s base, ×2, cap 30 s, 5 tries)
  and is retried on any usable source; after the last try the task
  fails as today.
- A worker `DOWN` re-queues exactly the chunk it held: no chunk may stay
  in flight after a crash (engine invariant). Pause stops workers and
  keeps the have-map; resume re-probes the origin, re-validates
  mirrors and continues with pending chunks only.
- Reports from a worker no longer in `workers` are stale and ignored,
  as today.

**State file v2** (`<state_dir>/<id>.json`)

| Field | Meaning |
|---|---|
| `v` | `2` |
| `url_hash`, `file`, `size`, `validator`, `connections` | as today |
| `chunk_size` | `1048576` |
| `chunks` | total chunk count |
| `done` | sorted list of completed chunk indices |

Legacy files (no `v`) are converted on load: every chunk fully inside a
done segment is done, other chunks are pending, and `downloaded` is
recomputed from the have-map. Size or validator change restarts from
zero as today. The file is written atomically (temp file + rename).

**Status fields**: `chunks` (total) replaces `segments`; `done` is the
completed-chunk count; `mirrors` is the number of usable mirrors; the
rest is unchanged.

**Sequencing**

1. API boundary and OpenAPI. Gate: `mirrors`/`checksum` reach the child
   spec; malformed shapes → 400 over `httpc`; OpenAPI parity test green.
2. State v2 and legacy conversion. Gate: a v1 fixture resumes with the
   covered chunks done; a v2 round-trips; a truncated file restarts.
3. Chunk planner, worker protocol and retry, single source. Gate: the
   existing HTTP suite passes unchanged in behaviour; a killed worker's
   chunk is refetched and completes; pause/resume mid-chunk loses only
   that chunk.
4. Mirror probing and the source registry. Gate: with a throttled mirror
   the faster source serves strictly more chunks; a mirror with another
   ETag receives no range request; an origin without ETag uses no
   mirror; a mirror that fails mid-task has its chunks reassigned.
5. Checksum worker. Gate: a matching `checksum` completes; a wrong one
   ends in `error` with the state file gone and the data file kept.
6. README (options, status fields, resume semantics, the no-ETag rule),
   operations notes, full `rebar3 eunit` per app, `xref`, gitleaks.

**Test matrix**

| Layer | Tests |
|---|---|
| API | field validation for both options; 400 shapes; OpenAPI parity |
| Coordinator | v1→v2 conversion; have-map progress; retry/backoff; worker `DOWN` re-queue; pause/resume; stale reports ignored |
| Multi-source | two in-test servers, one throttled: interleaving and skew; ETag mismatch isolation; no-ETag origin; mirror loss mid-task |
| Integrity | checksum pass/fail; state-file removal on mismatch |
| Regression | single-stream mode, unknown size, no range support, rate limit, stale validator restart |

**Exit criteria for M11.3a.** Two mirrors interleave chunks with the
faster one serving more; a kill resumes with only missing chunks
refetched; a mirror with a differing validator is never requested; a
wrong `checksum` fails the task; a v1 state file restarts cleanly; the
HTTP suite passes standalone; compile, eunit and xref are green.

### 13.3 M11.3b work breakdown

**Scope.** Static-peer mode end to end: the frame codec subset, the
`edl_fleet` app skeleton (TLS, data listener, share registry, chunk
serve/fetch, identity command), manifest production in `edl_http`, the
fleet source kind with fleet-first scheduling, config and docs. No
control plane, relay, `authorize` frames, live peer updates or
BT-over-fleet (M11.3c); no lazy hashing of files completed before this
slice (deferred).

**Fixed decisions**

- **Identity.** Each node owns a self-signed leaf certificate
  (`<tls_dir>/node.crt`, `node.key` mode `0600`, directory `0700`)
  generated by `edl fleet identity`; its SAN is the node id (16 random
  bytes, hex, persisted in `<state_dir>/fleet.json`). The fingerprint is
  `sha256:<hex>` over the DER leaf. The certificate outlives restarts;
  regenerating it changes the node's identity and every peer list.
- **The pin is the trust.** Both ends verify with `verify_fun` on the
  leaf fingerprint: the client accepts exactly the pinned fingerprint of
  the peer it dialed; the server accepts a client whose fingerprint is a
  configured peer and fails the handshake otherwise (`unknown_peer`).
  No system roots, no CA, no plaintext; the CA-signed variant arrives
  with M11.1 and reuses the same session code.
- **Peers.** `edl_fleet.peers` entries are `host:port@sha256:<hex>`
  (1–64 entries). The list is read at boot; revocation is editing it and
  restarting (live updates arrive with M11.3c). A node with an empty
  list still listens, so peers that list it can fetch.
- **Artifact key and alias.** The content key is the manifest digest
  `sha256:<hex>` computed over the concatenation of the per-chunk
  SHA-256 values. The alias is `{url_hash, size, validator}` from the
  producing task; a downloader looks up by alias after its own probe
  and only when the origin presented a non-empty ETag.
- **Trust of the digest in static mode.** The first peer to answer a
  `manifest_request` supplies the digest; every further peer that has
  the artifact must agree (an odd one out is dropped,
  `fleet_peer_dropped`), and a task `checksum`, when given, is checked
  at completion as in M11.3a. This is weaker than a control-vouched map
  (M11.3c) and is documented as such in README.
- **Have-maps.** The downloader pushes `{chunk_done, Id, Index, Hash}`
  to the share registry as chunks complete; the registry answers
  `manifest` with an RLE-compressed have-bitmap. Artifacts are capped at
  2 TiB (2²¹ chunks); a chunk is served only if it is in the have-map.
- **Serve-time verification.** A served chunk is hashed on read (one
  `file:pread` per chunk from a per-artifact descriptor cached for
  30 s idle); a hash mismatch answers `data_error{corrupt_chunk}`,
  withdraws the artifact from the registry and emits
  `fleet_transfer_failed` — bit rot is detected, not propagated.
- **Policy.** Fleet-first with demotion: per-source throughput is an
  EWMA over 30 s; a fleet source below the origin's rate for 30 s is
  demoted for 60 s and its pending chunks reassigned. At most
  `max_fleet_peers` (4) fleet sources per task and
  `max_transfers_per_node` (4) connections served at once; fetched
  bytes pass the task's download limiter through the existing
  `{grant, Bytes}` calls, served bytes pass the upload limiter.
- **Opt-out.** `seed_to_fleet: false` writes no manifest and registers
  nothing. `remove` deletes `<state_dir>/<id>.manifest` with the state
  file.

**Encoding used by the static implementation.** The data socket uses
the control envelope with independent per-type size limits. JSON field
names follow the table below. An RLE run is a zero-based
`[first,count]` pair. Runs are strictly ordered, non-adjacent and bounded
by file size. The hello key is the SHA-256 of the compact JSON array
`[url_hash,size,validator]`, prefixed with `sha256:`. The URL hash is
lowercase SHA-256 hex. The manifest key is the content digest. Chunk
payloads contain a big-endian unsigned 32-bit index, 32 raw digest bytes
and the remaining bytes as data. Each worker currently uses one session
per request. The server supports sequential requests on a session.

**Frame subset** (types reserved in §13.1)

| Type | Value | Direction | Payload | Cap |
|---|---|---|---|---|
| `data_hello` | 18 | both | `{proto: 1, node_id, key}` | 1 KiB |
| `manifest_request` | 27 | requester → server | `{alias}` | 1 KiB |
| `manifest` | 22 | server → requester | `{key, size, chunk_size, have (RLE)}` | 64 KiB |
| `chunk_request` | 26 | requester → server | `{index}` | 64 B |
| `chunk` | 21 | server → requester | `{index, sha256, data}` | 1 MiB + 64 B |
| `data_error` | 23 | either | `{code}` | 1 KiB |

Per-chunk hashes travel with the chunks; the requester checks each
against `sha256` and the composition against the key.

**Session rules**

- `data_hello` within 10 s of TLS setup, else close. The server checks
  the client certificate pin before reading any frame; `node_id` must
  equal the certificate SAN on both ends.
- Unknown alias → `data_error{unknown_key}`; artifact not shared or
  opted out → the same answer (no existence oracle).
- Up to 4 `chunk_request` in flight per connection (the 4 MiB window);
  60 s idle timeout; ≤ 4 connections per peer address; ≤ 16 pending
  handshakes; every frame length checked before allocation.
- Every `DOWN`, socket error and malformed frame ends the transfer and
  frees its slot; a requester re-queues the chunk on another source.

**Code map**

| App | Module | Responsibility |
|---|---|---|
| `edl_fleet_core` | `edl_fleet_wire` | frame codec: header, type table, length caps; golden vectors |
| | `edl_fleet_manifest` | pure: chunk math, RLE have-map codec, digest composition, alias/key validation |
| `edl_fleet` | `edl_fleet_app` / `edl_fleet_sup` | role-based start; `standalone` starts the data plane only when `enabled` |
| | `edl_fleet_config` | env parse/validate; peers need `tls_dir` with `node.crt`/`node.key`, else boot refuses |
| | `edl_fleet_tls` | `client_opts(Pin)`, `server_opts(Pins)`, `fingerprint/1` |
| | `edl_fleet_peers` | peer table, liveness (down for 60 s after a failed dial) |
| | `edl_fleet_data` | `ranch_ssl` listener, pre-auth and per-address caps |
| | `edl_fleet_data_session` | `ranch_protocol`: handshake, frame loop, serve path, fd cache |
| | `edl_fleet_client` | dial, `manifest_request`, `chunk_request` pipeline |
| | `edl_fleet_share` | registry: manifests, have-maps, alias index; subscribes to `edl_events`; scans `state_dir` at boot |
| | `edl_fleet_cli` | `identity` command; prints the `host:port@sha256:` line; refuses to overwrite |
| `edl_http` | `edl_http_download` | SHA-256 per chunk in the worker, manifest write at completion, have-map push, fleet source kind, demotion policy |
| `edl_engine` | `edl_engine_session` | `remove` deletes the manifest; passes `seed_to_fleet` through |
| `edl_api` | status, OpenAPI | `fleet_peers` field; no new routes |
| `edl_daemon` | — | `sys.config` defaults, `edl_config` env rows, release app list |

**Config (M11.3b keys)**

| Key | Default | Env |
|---|---|---|
| `edl_fleet.enabled` | `false` | `EDL_FLEET_ENABLED` |
| `edl_fleet.peers` | `[]` | `EDL_FLEET_PEERS` |
| `edl_fleet.tls_dir` | `"./fleet"` | `EDL_FLEET_TLS_DIR` |
| `edl_fleet.data_bind` | `"0.0.0.0"` | `EDL_FLEET_DATA_BIND` |
| `edl_fleet.data_port` | `37880` | `EDL_FLEET_DATA_PORT` |
| `edl_fleet.seed_to_fleet` | `true` | `EDL_FLEET_SEED_TO_FLEET` |
| `edl_fleet.max_fleet_peers` | `4` | `EDL_FLEET_MAX_FLEET_PEERS` |
| `edl_fleet.max_transfers_per_node` | `4` | `EDL_FLEET_MAX_TRANSFERS` |

**Sequencing**

1. Apps skeleton, config, boot rules, `edl fleet identity`. Gate:
   `enabled` with peers but no certificate refuses to boot with a clear
   reason; a fleet-disabled daemon starts nothing new; `identity`
   prints a stable fingerprint and never overwrites.
2. `edl_fleet_wire` and `edl_fleet_manifest` with golden vectors. Gate:
   vectors for every frame, RLE round-trips, oversize and unknown types
   rejected without a crash, digest composition verified against a
   fixed-vector manifest.
3. TLS, listener and handshake. Gate: two loopback nodes complete
   `data_hello`; an unlisted fingerprint is refused in both directions;
   plaintext is refused; pending-handshake and per-address caps hold.
4. Manifest production. Gate: a completed download writes a manifest
   whose digest recomputes; the have-map equals the done chunks
   mid-download; `seed_to_fleet: false` leaves no manifest or registry
   entry; `remove` deletes the manifest; a restarted node reloads
   manifests from `state_dir`.
5. Serve path. Gate: a client obtains a manifest and chunks; a chunk
   corrupted on disk yields `data_error{corrupt_chunk}` and withdrawal;
   caps and the upload limiter hold under churn; fds are reused across
   chunks of one artifact.
6. Client, fleet source kind and policy. Gate: node B completes an
   HTTP download from node A with the origin unreachable; a partial A
   serves only done chunks; a tampered chunk is dropped and refetched
   from the origin; a slow peer is demoted; two peers with different
   digests drop the odd one; `fleet_*` events are emitted.
7. README (static-peer mode, identity command, config rows, the trust
   statement), operations notes, full `rebar3 eunit` per app, `xref`,
   gitleaks.

**Test matrix**

| Layer | Tests |
|---|---|
| Pure | frame golden vectors; RLE codec; digest composition; alias validation |
| TLS/session | loopback handshake; pin refusal both ways; plaintext refusal; hello timeout; caps |
| Manifest | digest recompute; live have-map; opt-out; remove; boot scan |
| Serve | manifest + chunk fetch; corrupt chunk; fd reuse; transfer caps; rate limiter |
| Fetch | origin unreachable completes; partial copy; tamper → drop + refetch; demotion; digest disagreement; `checksum` anchor |
| Regression | fleet-disabled daemon behaves exactly as before; HTTP suite standalone |

**Exit criteria for M11.3b.** With no control plane, node B completes an
HTTP download from node A while the origin is unreachable; a partial
copy serves only written-and-hashed chunks; a tampered or bit-rotted
chunk is rejected and the peer dropped; an unlisted fingerprint and
plaintext are refused in both directions; a private (`seed_to_fleet:
false`) artifact is never served; compile, eunit and xref are green per
app.

### 13.4 M11.3c work breakdown

**Implementation notes.** The managed listener is opt-in. A dedicated
snapshot carries the data port and up to 256 shared entries, including
up to 128 active torrents. Only the HTTP alias digest crosses the
control channel. Torrent keys use `bt:` and the active 40-hex wire hash.
The control uses its observed member address. A conflict suppresses
alias resolution. An advertised digest still requires trust in the
publisher. An independent task checksum is the stronger anchor.

The server verifies membership and the presented pin before sending a
manifest or accepting a BT handshake. HTTP checks each chunk again.
No affirmative reply is cached across connections. Fetch-back
authorization requires an active placement matching the owner, executor and task. A tunnel grant also binds the target host and port. A live control session
is mandatory. Revocation closes the socket and notifies the socket
owner. The relay uses two additional mTLS sockets on the control port
to reuse existing enrollment and firewall configuration. Frame 24
requests an advertised key. Frame 25 pairs the other authenticated
endpoint by reference and confirms both identities. A broker holds
at most 64 pairs, four per member. Each socket owner forwards one
active-once read at a time in 16 KiB writes under the control upload
budget. The relay shares the control listener's connection budget.
The relay can observe plaintext and never writes payloads to disk.


**Scope.** Control-discovered exchange on top of M11.1 (hello,
membership, `snapshot`, `peers`, `authorize`) and the M11.3b data
plane: the availability map with aliases, control-vouched artifact
keys, `authorize` with bounded caching and fail-closed fetch-back,
BT-over-fleet, relay fallback for the data channel, live revocation.
General ed2k exchange uses the same authenticated directory and relay.
A delegated result uses an owner-only alias (§13.6).

**Fixed decisions**

- **Map from snapshots.** A node's `snapshot` gains
  `shared: [{key, alias, complete}]`; the control builds
  `key → [{node_id, addr, data_port, role}]` and `alias → key` from it.
  Private torrents and `seed_to_fleet: false` tasks never appear.
  `peers {key | alias | info_hash}` answers that list; alias resolution
  happens at the control, so with a control present a downloader never
  trusts a peer-supplied digest (the M11.3b first-answering rule applies
  only in static-peer mode). A peer whose manifest digest disagrees with
  the control's key is dropped (`fleet_peer_dropped`).
- **`authorize`.** Requester → control `{key, purpose: fetch_back | share}`;
  reply `member | owner | denied{revoked | not_member | not_owner}`. The
  serving node caches the answer per connection, never longer than the
  heartbeat timeout (45 s); no answer within 5 s → `fleet_denied` and the
  fetch fails closed for both purposes.
- **BT-over-fleet.** A non-private torrent asks `peers {info_hash}` when
  it becomes active and with each 15-minute announce cycle. Fleet nodes
  are injected as `seed_peers` entries tagged `{fleet, NodeId, Addr,
  Port, Pin}`, capped by `max_fleet_peers_per_torrent` (4) inside the
  existing `max_peers` budget. Fleet peers use the `-EDFL01-` peer-ID
  prefix (BEP-20) so logs and PEX can tell them apart; wire protocol,
  piece verification and choke logic are unchanged.
- **Transport.** `edl_bt_peer` gains `transport => tcp | fleet`. A fleet
  peer dials `ssl:connect` to the peer's data port with
  `edl_fleet_tls:client_opts(Pin)`, exchanges `data_hello
  {proto 1, node_id, key = info_hash}`, then runs the BT handshake on
  the same socket. Inbound, `edl_fleet_data_session` verifies the pin
  and membership (`authorize share`), reads the 68-byte BT handshake
  with the public listener's checks (known info_hash, sane reserved
  bytes), then hands the socket to `edl_bt_peer:start_inbound/2` with
  `transport => fleet`.
- **Private torrents.** `private` → no `peers` query, no injection; the
  data session answers `data_hello` for a private info_hash with
  `data_error{unknown_key}` (no existence oracle); DHT and PEX stay off
  as today.
- **Relay.** After two failed direct dials the requester asks the
  control `relay_open {peer_node, key}` → `relay_ready`, after which
  data frames are tunnelled through the control. The control authorizes
  both ends as members, enforces the 4 MiB window and the per-node relay
  cap (4), stores no bytes, and tears the relay down with the transfer.
  BT-over-fleet runs over relay unchanged (the transport hides it).
- **Live revocation.** The control pushes `event {node_revoked}` on the
  node channel; `edl_fleet_peers` drops the entry, active sessions with
  that node are closed (`fleet_transfer_failed`) and cached
  authorizations for it are discarded. Static-peer mode keeps boot-time
  revocation.
- **Policy unchanged.** Fleet-first with demotion; the map only supplies
  candidates.

**Code map**

| App | Module | Responsibility |
|---|---|---|
| `edl_fleet_core` | `edl_fleet_ctl` codec | `snapshot.shared`, `peers` reply with role, `authorize` payloads; golden vectors |
| `edl_fleet_ctl` | `edl_fleet_ctl_srv` | map maintenance from snapshots, alias → key, `peers` answers, `authorize` evaluation, relay forwarding, revocation push |
| `edl_fleet` | `edl_fleet_ctl` client | `peers`/`authorize` calls with 5 s timeout and the ≤ 45 s cache |
| | `edl_fleet_share` | map sync: candidates per key/alias/info_hash, digest cross-check, revocation application |
| | `edl_fleet_data_session` | `authorize` on hello, BT routing after `data_hello`, relay termination |
| | `edl_fleet_relay` | client side of `relay_open`/`relay_ready` |
| `edl_bt` | `edl_bt_peer` | `transport` option: `ssl:connect`, `ssl` socket messages, `Transport:send/setopts/close` |
| | `edl_bt_torrent` | fleet candidate injection with the private gate and the `peers` cadence |
| `edl_engine` | `edl_engine_session` | wiring: torrent gets a fleet-candidate provider, the HTTP task a map-backed resolver |
| `edl_api` | status, OpenAPI | `fleet_peers` semantics; `node_revoked` already specified |
| `edl_daemon` | — | release app list |

**Sequencing**

1. Control codec and map. Gate: vectors for every new payload; a node
   snapshot populates the map; private and opted-out fixtures never
   appear; `authorize` answers per membership, ownership and revocation.
2. Node-side client, cache and fail-closed. Gate: control down →
   `fleet_denied` within 5 s for both purposes; a cached answer expires
   at 45 s.
3. Map-backed resolver for HTTP tasks. Gate: B resolves alias → key →
   nodes through the control; a peer with another digest is dropped.
4. BT transport and inbound routing. Gate: two loopback nodes exchange a
   torrent over the fleet channel with pieces verified; an unlisted pin
   is refused; the public listener's behaviour is unchanged.
5. Fleet peer injection and the private gate. Gate: fleet peers connect
   within the 4-peer cap; a private torrent sends no `peers` request
   (fake control records calls) and its info_hash is refused on the data
   channel.
6. Relay. Gate: with direct dials blocked, B completes via relay; the
   control stores no bytes; the window and per-node cap hold; both ends
   authorized.
7. Live revocation, README and operations notes, full `rebar3 eunit` per
   app, `xref`, gitleaks. Gate: revoking A closes its sessions on B and
   C within one heartbeat with `fleet_transfer_failed`; re-dial refused.

**Test matrix**

| Layer | Tests |
|---|---|
| Pure | control codec vectors; `shared` validation; `authorize` shapes |
| Map | snapshot → map; alias → key; private/opt-out exclusion; role changes |
| Authorization | member/owner/denied; 5 s fail-closed; 45 s expiry; revoked |
| BT-over-fleet | loopback swarm with pieces verified; pin refusal; inbound routing; `-EDFL01-` prefix; cap |
| Private gate | no `peers` request; `unknown_key` on data channel |
| Relay | completion with direct blocked; no bytes at control; window; cap; teardown |
| Revocation | sessions closed within a heartbeat; `fleet_transfer_failed`; re-dial refused |
| Regression | fleet-disabled daemon; public BT listener; HTTP suite standalone |

**Exit criteria for M11.3c.** Node B completes a BT download from node
A with no public peers and pieces verified; the same works via relay with
direct connectivity blocked; a revoked certificate is refused on
reconnect and on the data channel; a private torrent never queries or
serves; a control-down node fails closed within 5 s; compile, eunit and
xref are green per app.

### 13.5 M11.2 work breakdown

**Scope.** Placement and federation on top of the M11.1 mesh (§5, §6,
§9): owner/executor resolution, task records keyed `{owner, id}`, the
snapshot ETS table and list/detail merge, forwarded operations, SSE
federation, the folder picker (§5.1), the new error codes and fleet-mode
transport enforcement. No data channel, no delegation execution (rules
and modes are M11.4; the fields are accepted and resolved here).

**Fixed decisions**

- **Resolution is pure** (`edl_fleet_place`): inputs are the request
  fields, the node table (online, drained, protocols, capacity, active
  tasks) and the rules list. Explicit id or name → lookup, unknown →
  `404 node_not_found`. Selector → all labels match, online, not
  drained, protocol-capable, active < capacity; no candidate →
  `409 no_node_match`. Tie-break: fewest active relative to capacity,
  then lowest node id. Drained or offline explicit target →
  `409 node_drained` / `409 node_offline`; executor missing the
  protocol → `400 protocol_unsupported`.
- **Self-delegation collapses.** An explicit or rule-resolved executor
  equal to the owner is a plain local task: no `delegated`, no
  `task_delegated`, no rule recorded. `task_delegated` is emitted for
  every real delegation (rule or explicit) and the record stores
  `delegation_rule` (index and match key, never the URL).
- **The control is the only writer of task records** in
  `fleet-tasks.json`; the M11.1 reconciliation carries the placement
  fields. The fleet key is `{owner, id}`; `id` stays protocol-derived.
- **Snapshots.** The control's `edl_fleet_tasks` ETS holds
  `{{Owner, Id}, #{summary, placement}}`; `GET /api/downloads` reads
  the local registry and the table in one pass — no calls — and adds
  `node`, `delegated_to`, `delegate_mode`, `origin`, `fetch_back`. On
  `node_lost` the node's tasks stay listed, marked `node_offline`.
  `GET /api/downloads/:id?node=<id>`; an id that is not unique without
  `node` → `409 ambiguous_id`. SSE events from nodes are re-published
  with `node` set; with the fleet enabled, control-local events carry
  the control's node id too.
- **Forwarded operations.** `op` frames carry
  `{action: pause | resume | remove | files | limits, args}`; the node
  applies them through its normal session API and answers `op_reply`.
  The control waits 2 s; timeout or node down → `503 node_unavailable`
  and the task is not modified. Response shapes match local actions.
- **Folder picker.** `GET /api/fs` and
  `GET /api/fleet/nodes/:id/fs`; roots are `edl_fleet.fs_roots`, else
  `edl_engine.allowed_dirs`, else the download directory. Paths are
  absolute, canonicalized after resolving symlinks, and confined to a
  root at the node itself; `fs_list` is forwarded over the session with
  a 5 s timeout; the control validates the response shape and never
  trusts a returned path. `fs_max_entries` (500) caps listings; browse
  calls are rate-limited; denied traversal is logged without the full
  path.
- **Transport enforcement.** In fleet mode the control API requires
  TLS (`edl_api.tls_cert`/`tls_key`) or an explicit
  `edl_api.trusted_proxy`, and `edl_api.require_auth` is forced on;
  boot refuses plaintext or unauthenticated fleet control. A
  fleet-managed node's API stays loopback-only.
- No new config keys beyond §10 (`edl_fleet.fs_roots`,
  `edl_fleet.fs_max_entries`).

**Code map**

| App | Module | Responsibility |
|---|---|---|
| `edl_fleet_core` | `edl_fleet_place` | pure resolution: candidates, tie-break, error terms, self-delegation collapse |
| | `edl_fleet_ctl` codec | `op`/`op_reply`, `fs_list` payloads, snapshot envelope with placement fields |
| `edl_fleet_ctl` | `edl_fleet_ctl_srv` | task records with placement, op forwarding with the 2 s timeout, snapshot ETS, `node_lost` marking |
| | `edl_fleet_ctl_api` | placement on `POST /api/downloads`, `GET /api/fleet/nodes/:id/fs`, error mapping |
| | `edl_fleet_sse` | re-publish node events with `node` set |
| `edl_fleet` | `edl_fleet_ops` | apply forwarded ops via the session API, reply `op_reply` |
| | `edl_fleet_fs` | root-confined listing with canonicalization and caps |
| | snapshot publisher | placement fields in the snapshot |
| `edl_api` | `edl_api_downloads`, `edl_api_json`, OpenAPI | merged list/detail, `/api/fs`, `?node=`, new error codes and routes |
| `edl_engine` | `edl_engine_session` | op entry points reused by forwarded ops; snapshot fields |
| `edl_daemon` | — | config, env rows |

**Sequencing**

1. Pure resolution with unit vectors. Gate: selectors, every error
   term, tie-break order, self-delegation collapse.
2. Task records, snapshot ETS, merged list/detail, `?node=`,
   `ambiguous_id`, SSE `node`. Gate: loopback control + 2 nodes: remote
   tasks appear with placement fields; duplicate id across nodes is
   ambiguous; `node_lost` marks tasks `node_offline`; a node's events
   arrive with `node` set; one node's loss isolates cleanly.
3. Forwarded operations. Gate: each action applied on node B through
   the control API over `httpc`; a hung node returns 503 within the
   timeout and leaves the task unchanged.
4. Folder picker. Gate: traversal, symlink escape, missing path →
   `400 invalid_path` / `403 outside_roots` / `404 not_found`; listing
   capped with `truncated`; the control does not trust node paths.
5. Transport enforcement and OpenAPI. Gate: boot refuses plaintext or
   unauthenticated fleet control; node API loopback-only; route/field
   parity test green.
6. README (placement fields, error codes, federation, folder picker),
   operations notes, full per-app eunit, `xref`, gitleaks.

**Test matrix**

| Layer | Tests |
|---|---|
| Pure | selectors, tie-break, error terms, self-delegation, rule hook stub |
| Records/merge | `{owner, id}` records, snapshot merge, `?node=`, `ambiguous_id`, `node_offline` marker |
| Ops | each forwarded action, 2 s timeout → 503 without mutation, node down |
| FS | roots resolution, traversal, symlink escape, entry cap, rate limit, logging rule |
| Transport | TLS/trusted-proxy enforcement, forced auth, loopback-only node API, OpenAPI parity |
| Regression | standalone mode unchanged; existing download API suites |

**Exit criteria for M11.2.** A task placed by id or selector lands on
the right node with the documented error codes for every failure; the
fleet list merges remote and local snapshots in one ETS read; every
forwarded action works or fails with `node_unavailable` without side
effects; the folder picker cannot escape its roots; fleet mode refuses
plaintext control; compile, eunit and xref are green per app.

### 13.6 M11.4 work breakdown

The implemented proxy uses an isolated OTP HTTP client profile and a
temporary authenticated loopback forwarder. The control keeps at most
64 live grants per owner. Restart clears them. The executor accepts
only configured destination ports. Redirects, mirrors and URL userinfo
are disabled for proxy tasks. Managed fetch-back runs between two members.
It accepts HTTP or FTP files from one byte through 2 TiB and public
torrent metainfo. The directory supplies the executor digest for file
verification. An independent user checksum is stronger than trusting the
executor. A magnet lacks a confirmed privacy flag. Use remote-only
placement for magnets. For ed2k links the owner stages a resumable
copy and verifies its size, MD4 root and optional AICH digest in a
worker before renaming it.

**Scope.** Delegated egress (§8): `egress_rules` matching, `delegate_mode`
defaults and validation, the proxy tunnel for HTTP/HTTPS, transfer mode
with fetch-back for HTTP/FTP, BT and ed2k, resumable fetch-back,
delegate-loss semantics and delegation audit. FTP uses transfer mode.

**Fixed decisions**

- **Rules** (`edl_fleet_egress`, pure): ordered, first match wins;
  `host_suffix` matches a URL host on a label boundary, `url_prefix`
  matches the start of the URL, `tracker_host` matches announce and
  `url-list` hosts. Rules apply only without an explicit delegation
  field; a match resolving to the owner is a no-op. The JSON file
  (`EDL_FLEET_EGRESS_RULES_FILE`) is validated at boot. Every decision
  is recorded: `delegation_rule` on the task, `task_delegated` emitted.
- **Modes.** Default `proxy` for HTTP/HTTPS, `transfer` for BT/ed2k/FTP;
  an explicit `delegate_mode` must be valid for the protocol (`proxy`
  only for HTTP/HTTPS, else `400`). An executor lacking the protocol is
  `400 protocol_unsupported` (M11.2 resolution).
- **Proxy tunnel.** The owner task stays local. Each origin connection
  opens `tunnel_open {host, port}` to the executor over the
  direct-or-relayed data path; the executor checks membership
  (`authorize`, purpose `tunnel`), the `edl_fleet.proxy_ports`
  allow-list (default 80, 443), dials with a 5 s timeout, answers
  `tunnel_ready` or `tunnel_error`, then pipes bytes. The owner pipes
  each tunnel through a **loopback forwarder** (one ephemeral listener
  per tunnel); the HTTP client dials the forwarder, so TLS stays
  end-to-end at the owner with the real destination hostname and no
  TLS-over-TLS layering. Tunnels: 4 per node, 60 s idle timeout, torn
  down with the connection, never persisted; a tunnel error follows the
  normal connection retry and chunk re-queue.
- **HTTP/FTP transfer.** The executor downloads normally; its shared
  fetch-back artifact is keyed by the task and authorized as `owner`
  only. The owner adds a local task with `delegated_from` in its state,
  expects the manifest `{task id, size, chunk-hash digest}` from the
  control record, verifies every chunk and the final digest, and
  resumes at chunk granularity from its persisted have-map. Progress is
  `downloading` with `phase: "fetch_back"`. A manifest mismatch
  restarts the fetch.
- **BT transfer.** The owner runs its normal torrent; the executor is
  injected as a fleet seed peer (M11.3c machinery) authorized as owner,
  with public peers still allowed. Piece hashes verify as usual; no
  manifest.
- **Delegate loss.** Fetch errors retry with backoff; the control's
  `node_lost` for the executor puts the owner task in
  `error delegate_lost`. No automatic re-delegation in M11; a reconnect
  within the heartbeat window lets an active fetch continue.

**Code map**

| App | Module | Responsibility |
|---|---|---|
| `edl_fleet_core` | `edl_fleet_egress` | pure rule matching |
| | `edl_fleet_ctl` codec | `tunnel_open`/`tunnel_ready`/`tunnel_error` payloads, `tunnel` authorize purpose |
| `edl_fleet_ctl` | `edl_fleet_ctl_srv` | rule hook at placement, `task_delegated`, executor loss → `delegate_lost` |
| `edl_fleet` | `edl_fleet_tunnel` | request a tunnel, loopback forwarder, teardown |
| | `edl_fleet_data_session` | executor side: allow-list check, target dial, byte pipe |
| | `edl_fleet_share` | fetch-back registry keyed by task, owner-only authorization |
| `edl_http` | `edl_http_download` | per-connection `{tunnel, ...}` dial option, `delegated_from` in state, fetch-back source in the scheduler |
| `edl_bt` | `edl_bt_torrent` | fleet candidate provider returns the executor seed for delegated tasks |
| `edl_engine` | `edl_engine_session` | delegation context through the session API |
| `edl_api` | OpenAPI | `phase`, `origin`, `delegated_from` in status |

**Sequencing** (1–2 need M11.2; 3–4 need M11.3b; 5 needs M11.3c)

1. Rules engine and placement hook. Gate: matching vectors (suffix
   boundary, prefix, tracker host, first match); rules only without an
   explicit field; owner-resolving rule is a no-op; `task_delegated`
   carries the rule; record stores the rule, never the URL.
2. Mode defaults and validation. Gate: default per protocol; invalid
   explicit mode → 400; unsupported protocol → 400.
3. Proxy tunnel. Gate: an HTTPS target reachable only from the
   executor downloads through the tunnel with local storage and resume;
   a port outside the allow-list is refused; an idle tunnel closes at
   60 s; the tunnel works over relay; TLS verification runs at the
   owner.
4. HTTP/FTP transfer and fetch-back. Gate: executor downloads, owner
   fetches chunks and verifies each and the digest; kill-and-resume
   refetches only missing chunks; a manifest mismatch restarts; status
   shows `phase: "fetch_back"`; a non-owner cannot fetch the artifact.
5. BT transfer and delegate loss. Gate: the owner completes with no
   public peers while the executor seeds; executor loss marks the task
   `error delegate_lost`; a reconnect within the window continues an
   active fetch.
6. README and operations notes (rules syntax, proxy ports, modes),
   full per-app eunit, `xref`, gitleaks.

**Test matrix**

| Layer | Tests |
|---|---|
| Pure | rule matching vectors; mode validation |
| Tunnel | allow-list, caps, idle timeout, relay path, TLS at the owner, forwarder teardown |
| Fetch-back HTTP | chunk verify, digest verify, resume, mismatch restart, phase field, owner-only |
| Fetch-back BT | delegated seed, completion without public peers, executor loss, reconnect |
| Audit | `task_delegated` with rule, record contents |
| Regression | standalone and non-delegated fleet tasks unchanged |

**Exit criteria for M11.4.** Rules select executors audibly; an HTTPS
download runs through the proxy tunnel with local storage; HTTP/FTP
fetch-back completes and is resumable with verified chunks; BT
fetch-back completes with the executor as the only peer; executor loss
yields `error delegate_lost`; compile, eunit and xref are green per
app.

### 13.7 Later-stage task lists

- **M11.2 Placement and federation.** Owner/executor resolution with
  capacity tie-break; task records keyed `{owner, id}`; snapshot merge in
  ETS; forwarded ops with a 2 s timeout; SSE federation with `node` set;
  new error codes; API TLS/auth enforcement verified end to end.
- **M11.3a Chunk scheduler.** Chunk work queue and persisted have-map in
  `edl_http_download`; `mirrors` with validator equality; chunk resume;
  `checksum` on completion.
- **M11.3b Static-peer data plane.** Pinned-fingerprint mTLS data
  listener; `edl_fleet_wire` serve/fetch; manifest + have-maps;
  fleet-first source policy; seed_to_fleet per task; `fleet_*` events.
- **M11.3c Control-discovered exchange.** Availability map with
  have-maps; `authorize` + membership cache; BT-over-fleet peers with the
  fleet peer-ID prefix; bounded control relay; revocation on the data
  channel; private-torrent exclusion.
- **M11.4 Delegated egress.** Egress rules and `delegate_mode`; proxy
  tunnel for HTTP/HTTPS; transfer + fetch-back for BT/ed2k; resumable
  chunks; delegate-loss semantics.
- **M11.5 Hardening and docs.** Bounds and rate-limit review; security
  pass; README fleet/config sections; operations guide; full acceptance
  run and secret scan.

## 14. Test plan

- **Mesh:** loopback fleet (control + 2 nodes) over the mTLS control
  protocol with certs generated at test setup (no committed private
  keys); token lifecycle; hello/frame validation; heartbeat timeout;
  reconnect/reconciliation; drain; join tooling end-to-end.
- **Placement:** selectors, tie-break, every error code; forwarded
  actions; folder picker within roots (traversal, symlink escape,
  missing path, entry cap); SSE events; node-down isolation.
- **Scheduler:** two in-test mirrors (one throttled) interleave chunks by
  throughput; kill-and-resume refetches only missing chunks; a mirror
  with a different validator is dropped; a wrong `checksum` fails the
  task.
- **Exchange:** BT fleet-peer download with hash verification; relay
  path exercised with direct connectivity disabled; static-peer mode
  with no control (pinned fingerprints, unlisted fingerprint refused);
  a partial copy serves only written-and-hashed chunks; generic chunk
  transfer with manifest tamper detection; a demoted slow peer's chunks
  are reassigned; private-torrent exclusion; bounds under churn.
- **Delegation:** egress-rule matching (host suffix, URL prefix, tracker);
  proxy tunnel for HTTPS (local storage/resume, port allow-list);
  fetch-back verified and resumable; BT delegation; executor loss.
- **Security:** unauthorized data-channel fetch/tunnel rejected; node API
  loopback-only when fleet-managed; plaintext control/data refused;
  plaintext or unauthenticated control API refused.
- **Docs:** README config table matches code; OpenAPI route parity test.

## 15. Security and privacy review

- **Least privilege:** the control protocol carries only defined message
  types — no remote code execution surface, unlike OTP distribution.
- Fleet links are mTLS; admission needs a single-use token; the control
  API keeps bearer auth, CSRF origin checks, body caps and, in fleet
  mode, TLS.
- The node-local API is loopback-only (or disabled) when fleet-managed.
- Task specs, labels, selectors, rules, frames, snapshots and persisted
  JSON are untrusted input: validate shape and ranges at both ends.
- Relay and proxy surfaces are member-authorized, port-restricted,
  time-bounded and rate-limited; the control stores no file bytes.
- No machine-specific data is collected automatically beyond operator
  labels; logs never contain tokens, cookies or private keys.
- Delegation is explicit and audited (`delegation_rule`, `task_delegated`);
  the feature stays neutral — no built-in blocklists or circumvention
  specifics — so it remains a general "run this where egress is better"
  capability.

### 15.1 Threat model and controls

| Threat | Control |
|---|---|
| Rogue peer on the LAN / tailnet | mTLS with the fleet CA as the only trust anchor; plaintext refused; handshake timeout; a pre-auth connection cap; separate listener and caps from the public BitTorrent listener, which is unauthenticated by design |
| Unauthenticated flood on the data port | Pre-auth connections counted and capped; after handshake, transfers per node (`max_transfers_per_node`) and the rate limiter |
| Stolen device / certificate reuse | Deny-list pushed on hello and heartbeat (§4.5); static-peer mode: remove the pin |
| Member reads artifacts it should not | Membership is read access to every shared `seed_to_fleet` artifact — stated, not implied; per-task opt-out; fetch-back owner-authorized |
| Identity spoofing inside the channel | Node id bound to the connection certificate; static mode: the pin is the identity, no claims accepted |
| Poisoned or substituted content | Per-chunk SHA-256 against a manifest trusted only via origin TLS or the task `checksum`; URL aliases require size and validator equality; bad-chunk peer dropped |
| Metadata leakage | The availability map and `peers` answers expose what nodes hold to the operator and members; URLs stay hashed; keys `0600`, `tls_dir` `0700`, never in snapshots or API output |
| Abuse without visibility | `fleet_transfer_*`, `fleet_peer_dropped`, `fleet_denied` events (§6) |
| Exposure on personal devices | Fleet ports bind the fleet interface where possible, are never port-forwarded, and never share a port or cap with the public listener |

### 15.2 Residual risks (accepted)

- A compromised admitted member can read any shared artifact and serve
  arbitrary bytes for its own chunks — bounded by per-chunk verification,
  not prevented.
- The control operator sees the fleet's download metadata.
- A peer that answers slowly is a liveness problem bounded by per-chunk
  timeouts and demotion, not a confidentiality one.

## 16. Decisions and open questions

- **Control transport: custom mTLS protocol, not OTP distribution.**
  Personal devices change the threat model: dist grants every admitted
  node RPC over the whole control node, which is fine for a server-only
  fleet but not for laptops and desktops. A framed, typed protocol gives
  least privilege, one framing codec shared with the data channel, no
  epmd/cookie/long-name operations, and the same behaviour on Windows.
  Fleet semantics (roles, hello admission, drain, reconnect) are kept.
- **Not the Erlang cookie, a fleet PSK or a hand-rolled key exchange.**
  The distribution cookie is one shared secret granting full RPC over
  every node (no least privilege, no per-node identity, no revocation)
  over a cleartext channel whose remedy (`inet_tls`) needs certificates
  anyway. A PSK keeps the cookie's defects minus the cleartext. Pinned
  self-signed certificates are the no-CA variant (static-peer mode); a
  hand-rolled handshake would invent a format for no gain over `ssl`.
- **Delegated results:** proxy mode for HTTP/HTTPS (task stays local,
  bytes cross the restricted leg once, resume preserved); transfer +
  fetch-back for BT/ed2k, where a remote swarm peer cannot be proxied
  cleanly. `delegate_mode` overrides the default; `fetch_back: false`
  keeps the artifact remote in transfer mode.
- **Data plane:** direct-first with a bounded, rate-limited control relay
  fallback; a tailnet is recommended when available and makes relay
  unnecessary.
- **Control API:** TLS and enforced auth are mandatory in fleet mode;
  boot refuses otherwise.
- **Prioritization:** M11 is a second product track; M11.1–M11.2 may run
  in parallel with M7–M9 but must not displace DHT/magnet/ed2k/v2.
- Open: FTP over the proxy (deferred until data connections can be
  tunnelled safely); egress-rule precedence when both `tracker_host` and
  `host_suffix` match (first rule wins today); whether drained nodes
  should auto-exit after a grace period (no, in M11).
