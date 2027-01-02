# edl development plan

Stage-by-stage specs for the milestones in [README § Roadmap](../README.md#roadmap).
The README is the index; this file is the contract for each stage: scope,
protocol requirements, module work, concurrency rules and acceptance
criteria.

Status: ✅ done · 🚧 in progress · ⬜ planned · 💤 optional

## Milestone audit

The checklists below record local acceptance evidence. Unchecked criteria
still require implementation or verification. A local pass does not
establish a hosted CI result or interoperability with a reference client.

| Stage | Evidence and outstanding work |
| --- | --- |
| M1–M2 | Existing codec and loopback suites cover the initial download path. |
| M3–M4 | Loopback checks cover slot rotation, churn, a live 128 MiB resume check, sustained pacing and file-selection boundaries. |
| M5 | Health, ping, remote console, log filtering, rotation and shutdown passed locally with an explicit node name. An offline Linux container passed compilation, xref, release packaging, service unit verification and the entire packaged test including health and shutdown. The Windows service scripts passed syntax checks. A disposable VM routed its bounded crash output into a pipe in the log directory. Hosted CI and manual Windows service checks remain outstanding. |
| M6–M7 | Loopback coverage includes interrupted URL transfers, IPv6 FTP, trackerless metadata and private discovery rules. |
| M8 | Direct transfers, low-ID callbacks, partial sharing, final AICH verification, SX1/SX2, Kad source exchange, API and SSE are integrated. An isolated aMule transfer checks compressed blocks and signed credits. |
| M9 | Fast, v2 and hybrid tracker and DHT transitions work on loopback. The packaged daemon downloaded v2-only and hybrid files and a trackerless v2 magnet from libtorrent. |
| M10 | Web seeds, IPv6 DHT, tracker and peer transport and explicit FTPS have loopback coverage. FTPS checks require TLS 1.2 session ID and TLS 1.3 ticket reuse across ports. uTP has loopback loss and fallback tests. An encrypted aria2 download passes. Credit accounting, persistence and queue promotion pass locally. BitTorrent negotiation matches an independent fixed transcript. Native part migration and eMule peer obfuscation pass locally. Server stream login, Kad TCP callbacks and a verified UDP callback from a separate helper pass on loopback. Public NAT traversal remains unverified. |
| M11–M13 | The mesh, placement, remote actions and folders, HTTP mirrors and dual-era MCP have loopback coverage. Compact restart records support reconciliation. Static peers exchange HTTP and checksummed FTP data over mTLS. Two members exchange verified torrents directly and through a relay. The release covers HTTPS delegation, fetch-back and executor loss. The release also covers direct and relayed ed2k exchange. Encrypted restart of active direct assignments is opt-in. The enrollment-only test verifies drain persistence on restart locally. Windows enrollment awaits verification. The separate dashboard passed native and Compose browser workflows. |

## Ground rules (all stages)

- **Pure codecs, effectful behavior.** Encoding/decoding/parsing lives in
  `*_core` apps and stays free of I/O, clocks and randomness, so every wire
  format is golden-vector testable. Processes, sockets and disk live in
  behavior apps.
- **Dependencies:** OTP 27+ stdlib plus `cowboy`/`ranch`/`cowlib` only.
  JSON is the stdlib `json` module. Anything else needs a written
  justification here first.
- **Concurrency model:** one coordinator process per download; one process
  per peer/socket/connection; disk I/O and hashing in a storage worker, not
  in the coordinator or the session. No blocking network calls inside a
  `gen_server` handler.
- **No nested blocking calls.** `edl_engine_session` must never serially
  `gen_server:call` workers with long timeouts. Status is a snapshot that
  workers publish to the `edl_downloads` ETS registry; `list/0` is a pure
  ETS read. Direct worker calls are short and per-request only.
- **Failure containment:** a crashing peer or download must not affect
  other downloads or the daemon. Peers are unlinked + monitored; downloads
  are `temporary` supervisor children; the session re-adopts surviving
  children after a restart; every fire-and-forget worker is monitored or
  catches its own failures.
- **Config:** every tunable has a `sys.config` default, is documented in
  the README config table, and gets an `EDL_*` environment override in M5.
- **Done means:** eunit coverage (golden vectors for codecs, loopback
  integration for behavior), `rebar3 compile`, `rebar3 xref` and
  `rebar3 eunit` clean, README/API docs/config updated, CI green.

Canonical download states used by the API and events from M3 onward:

```
metadata → checking → downloading → seeding (BT/ed2k) | completed (HTTP/FTP)
                     ↘ paused ↙            ↘ error ↙
```

`metadata` only exists for magnet downloads (M7). `remove` stops the
workers and drops resume metadata but keeps downloaded files.

---

## M1–M2 — Walking skeleton (✅ done)

BitTorrent v1 works end to end: bencode, metainfo (single/multi-file,
exact byte-span info-hash), magnet parse, wire codec (message IDs 0–8),
HTTP/UDP tracker codecs, peer-ID convention, piece math, SHA-1 piece
verify, announcer, storage, torrent + peer processes, engine session,
Cowboy REST + SSE, event bus, release, systemd unit skeleton, 37 eunit
tests including a real loopback download with resume.

Known debts carried into M3/M4:

- `edl_bt_torrent:init/1` hash-checks the whole file set synchronously, so
  `add` blocks the session (and all API calls) for the duration.
- `edl_engine_session:list/0` serially `gen_server:call`s every torrent
  with a 30 s timeout from inside the session handler — one busy torrent
  stalls everyone.
- `do_announce/2` uses `spawn_monitor` but discards the monitor and never
  handles `DOWN`; an announcer crash leaves `announce_in_flight = true`
  forever.
- No inbound listener; every peer is unchoked; piece selection is
  first-fit with no endgame; upload serving reads from disk synchronously
  in the torrent process.
- If the session crashes, its in-memory torrent map is lost while the
  supervised torrent children survive — they are never re-adopted.

---

## M3 — BitTorrent hardening (✅ acceptance tests)

**Goal:** a correct BEP-3 v1 client that accepts incoming peers, uses
standard choking / rarest-first / endgame scheduling, serves uploads
asynchronously, and fixes the concurrency debts above.

### Spec

**1. Inbound peer listener** (✅ landed with the review fixes)

- New `edl_bt_listener` gen_server under `edl_engine_sup`, bound to
  `edl_engine.listen_port` (`0` = ephemeral; the actual bound port is
  exposed by the session and used in announces and status).
- Per accepted socket, a short-lived handshake reader (68 bytes, 10 s
  timeout) decodes the handshake with `edl_bt_wire:decode_handshake/1`,
  looks up the torrent by info-hash in the registry, and either starts an
  inbound `edl_bt_peer` (handing over the socket and buffered bytes) or
  closes. Unknown info-hash, invalid handshake, self-connect (own peer ID)
  and timeout all close the socket.
- Caps: `max_peers_per_torrent` covers inbound + outbound; max 128 pending
  handshakes; per-source-IP connection cap (default 4).

**2. Choking and interest** (✅ landed)

- Per-peer half-state tracked explicitly: `am_choking`, `am_interested`,
  `peer_choking`, `peer_interested`; per-peer byte counters with rates
  measured over each choke interval.
- Upload-slot algorithm re-evaluated every 10 s: keep `upload_slots`
  (default 4) peers unchoked — when leeching rank interested peers by
  bytes downloaded from them, when seeding rank by bytes they downloaded
  from us (stable tie-break). One optimistic slot rotates every 30 s over
  choked interested peers. Everyone else interested gets `choke`; choking
  drops that peer's queued requests and frees its slots in `active`.
- Requests are served only while `am_choking = false`.
- Interest messages only on change: `interested` when the peer has a piece
  we lack, `not_interested` otherwise (including when seeding).

**3. Piece scheduling** (✅ landed)

- Rarest-first selection over availability across connected peers,
  unfinished pieces first, at most `max_active = 6` open pieces per torrent.
- Endgame when the remaining missing blocks <= 32: duplicate the last
  requests across peers; on first receipt send `cancel` to the other
  requesters; tolerate duplicate `piece` messages.
- Honour `max_outstanding = 32` per peer; incoming `cancel` removes a
  pending request.

**4. Upload serving** (✅ landed)

- Upload block reads run asynchronously in a bounded worker set (cap 64),
  so the torrent coordinator never blocks on disk. Requests are validated
  (index/have/bounds/length <= 16 KiB) and invalid requests ignored.
- If a piece fails hash verification on disk, clear `have` for it, log,
  and let it be re-requested.

For BEP-3 public downloads, retain up to 50 unused addresses from the
latest successful tracker reply. Refill vacant slots after transport
fallback, honoring the peer cap and retry cooldown. Clear the list on
pause, completion or hybrid fallback. Private and unclassified swarms do
not retain spare addresses (BEP-27).

Worker 0.8.18 extends the M3 web seed checks.

- [x] Report BEP-17 and BEP-19 HTTP activity separately from swarm peers.
  Loopback transfers cover received bytes, verification failures, retry
  delays and pause/resume. Fleet omits URLs and negotiates reporting with
  the controller.

Worker 0.8.16 adds the following M3 and M7 checks.

- [x] A stalled public swarm can request additional peers under
  [BEP-3](https://www.bittorrent.org/beps/bep_0003.html) by continuing
  through its [BEP-12](https://www.bittorrent.org/beps/bep_0012.html)
  tracker tiers. Bound fallback to one unused tracker per early search,
  preserve the regular timer on failure and respect tracker minimums.
  A loopback test covers a failed backup followed by a working peer.
  No extra requests for private torrents or unknown metadata.
- [x] Count initial queries, replies and routing contacts during
  [BEP-5](https://www.bittorrent.org/beps/bep_0005.html) lookups.
  Correlate replies across address families, ignore stale results
  and negotiate the extended report through Fleet.

Worker 0.8.12 adds the following M3 and M7 checks.

- [BEP-12](https://www.bittorrent.org/beps/bep_0012.html) keeps the
  metainfo tier boundaries. Shuffle within tiers once and promote each
  successful tracker inside its own tier. Try alternate URLs immediately
  on failure and apply the retry delay after exhausting the list.
- [BEP-27](https://www.bittorrent.org/beps/bep_0027.html) keeps private
  transfers on one tracker until failure. Drop peers and cached addresses
  before switching. When a magnet authenticates private metadata, retire
  all pre-verification connections and restrict outgoing peers to the tracker.
- [BEP-3](https://www.bittorrent.org/beps/bep_0003.html) announce results
  belong to a single worker and timer. A late result cannot replace the
  new `started` event on resume. Direct peer retries share the existing
  connection limits and cooldowns during metadata and payload retrieval.
- [BEP-5](https://www.bittorrent.org/beps/bep_0005.html) lookups and
  locally served peers are withdrawn on pause, removal and swarm changes
  for both address families. Remote nodes expire prior announcements on
  their own schedule.
- The peer scheduler sizes its piece window from available request slots,
  piece length and pending writes. The normal floor is six pieces and the
  ceiling is 24. A 16 MiB payload budget reduces both for large pieces,
  allowing one oversized piece. Tests cover a shrinking window, a peer
  with disjoint pieces and the request limits advertised by peers.

### BitTorrent reliability lab

The 0.8.10 worker adds these M3 and M7 regression checks.

- BEP-3 scheduling releases abandoned reservations on disconnect, choke,
  timeout and rejection. A disjoint replacement peer can use a slot even
  when all six old pieces are incomplete. BEP-6 response tracking survives
  a choke. The adaptive queue respects BEP-10 `reqq`, configured rate
  limits and the existing 32-request bound.
- One idle public peer can rotate per sweep at capacity. The worker
  retains active uploads, pending requests, Fleet streams and private
  connections. Older Fleet controllers receive the original response.
- Fast resume uses the existing authenticated checkpoint format in the
  shared core. Storage workers bind the bitmap to the torrent, file
  layout, file stamps and content samples. Cache misses use full
  verification. The legacy ownership migration always hashes the data.

The optional lab uses test-only packages in a disposable image. It compares
three clients against the same generated private torrent, local tracker
and libtorrent seeder. The container needs an internal bridge for comparison
because Transmission rejects loopback peers. No ports are published.

```sh
docker build -f packaging/bt-lab.Dockerfile -t edl-bt-lab .
network=$(docker network create --internal edl-bt-comparison)
docker run --rm --network "$network" -e BT_LAB_BRIDGE=1 --memory 1g --cpus 2 edl-bt-lab --rounds 3 --mib 64 --limit 4
docker network rm "$network"
docker run --network none --memory 1g --cpus 1 edl-bt-lab --seconds 86400 --mib 16 --limit 2 --hold 90
```

Each timed transfer ends when the output digest matches. The reported
median includes peer setup from the first tracker contact. This controlled
test measures completion on a single local seed. Public swarms can have
very different latency, reachability and upload limits. Endurance cycles
alternate pause/resume, restart with checkpoint validation, and seed
disconnection. The process checks the bytes again after the seeding hold.
Only an exit status of zero with the final endurance summary counts as a pass.

**5. Concurrency debts (must land in M3)** (✅ landed: async hash check, ETS status snapshots, session re-adoption, announce monitoring, batched peer messages)

- `edl_bt_torrent:init/1` returns immediately; the storage worker runs the
  resume hash check in the background; state is `checking` until done,
  then `downloading`/`seeding`. Announces and peer connections start only
  after checking. `add` returns as soon as the child is started.
- Registry `edl_downloads` — named public ETS owned by the session:
  `{Id, Pid, Protocol, InfoHash}` and `{{status, Id}, Summary}`. Workers
  publish a compact snapshot on every state change and at most twice per
  second; `list/0` reads ETS only; `status/1` reads ETS and takes details
  with a short call (2 s timeout). The session handler makes no torrent
  calls inline.
- On session restart, it re-adopts existing children from
  `supervisor:which_children(edl_engine_torrent_sup)` and rebuilds the
  registry.
- Announce workers always send a result (`try ... catch`) and the torrent
  handles the monitor `DOWN` to clear `announce_in_flight`; a tracker
  crash must never wedge announcing. Announce hardening: follow HTTP 3xx
  (max 2). UDP connect and announce retry identical packets after
  15 · 2^n seconds (n starts at 0, at most eight sends per phase).
  We deliberately truncate the [BEP-15](https://www.bittorrent.org/beps/bep_0015.html)
  ladder at 59 seconds per phase to bound tracker failover. Sends at
  0, 15 and 45 seconds keep each fresh connection ID within its 60-second
  client lifetime.
- `edl_bt_peer` batches all messages decoded from one TCP read into one
  `{peer_msgs, Pid, [Msg]}` message to the torrent.

### Acceptance

- [x] Two edl instances over loopback (in-test seeder + leecher): inbound
      handshake → download → verify → seed; resume after restart works.
- [x] Unit tests: rarest-first ordering, endgame duplication + cancel,
      choke/unchoke rotation (deterministic clock), slot accounting,
      invalid request handling.
- [x] `add` of a large torrent returns immediately (`checking` in status)
      and `GET /api/downloads` answers while hashing runs.
- [x] A tracker that raises/times out does not stop later announces.
- [x] Peer churn loop: no leaked peer processes or timers; mailbox bounded.
- [x] `rebar3 eunit` and `rebar3 xref` green.

Out of scope: rate limits and API changes (M4), extension protocol / DHT /
PEX (M7), encryption (M10).

---

## M4 — API maturity (✅ acceptance tests)

**Goal:** the HTTP API is safe to expose beyond a trusted loopback, fully
documented, and exposes bandwidth limits and BitTorrent file selection.

### Spec

**Auth**

- `edl_api.auth_token` (string; unset/empty = disabled, log a startup
  warning). `Authorization: Bearer <token>` on every `/api/*` route except
  `GET /api/health`. SSE (`GET /api/events`) also accepts `?token=<token>`
  because EventSource cannot set headers.
- Compare with `crypto:hash_equals/2`; 401 JSON error plus
  `WWW-Authenticate: Bearer`.
- Token read once at startup; `EDL_API_TOKEN` env override (M5) is the
  preferred deployment path so it never sits in sys.config.

**CORS**

- `edl_api.cors_origins` list (default `[]` = no CORS headers). Exact
  origin match; `OPTIONS` preflight answered before auth; expose
  `Authorization` and `Last-Event-ID`; methods per route.

**Errors and status**

- One error shape everywhere:
  `{"error":{"code":"...","message":"..."}}`. Mapping: `not_found` → 404,
  `already_exists` → 409, parse/validation → 400, `unavailable` → 503.
- Status payload documented in OpenAPI and includes: `id`, `protocol`,
  `name`, `state`, `progress`, `downloaded`, `uploaded`, `left`,
  `rate_down`, `rate_up`, `peers` (connected count + per-peer summary),
  `error`, plus protocol-specific fields. States as in the canonical list
  above.

**Bandwidth limits**

- `edl_rate_limit`: pure token bucket with injectable clock; units KiB/s;
  `0` = unlimited.
- Global: `edl_engine.max_download_rate`, `max_upload_rate` across all
  downloads and protocols.
- Per download: `PATCH /api/downloads/:id` with
  `{"download_limit": n, "upload_limit": n}`.
- Global runtime config: `GET /api/config`, `PATCH /api/config` with
  `{"max_download_rate": n, "max_upload_rate": n}`.
- Enforcement: BitTorrent peer sockets (pace outgoing sends with a
  queue + timer; throttle incoming by gating `{active, once}` on tokens);
  HTTP/FTP workers use the same limiter (the coordinator grants each
  chunk). ed2k applies shared budgets per file. Limits changed globally apply to downloads
  added afterwards; per-download limits apply at once. Omitted keys in a
  per-download PATCH keep their value.

**File selection (BitTorrent)**

- `GET /api/downloads/:id/files` →
  `{"files":[{"index":0,"path":"...","length":n,"priority":"normal"}]}`.
- `PATCH /api/downloads/:id/files` with
  `{"files":[{"index":1,"priority":"skip"}]}` — partial update, returns
  the new list. Priorities: `skip | low | normal | high`.
- A piece is skipped only if every file it overlaps is `skip`; boundary
  pieces shared with a selected file stay selected. Changes apply only to
  blocks not yet requested. Restoring a file omitted at startup first
  rechecks the new layout. Piece↔file mapping is pure logic in `edl_bt_metainfo`.
- The optional `review_files` flow holds a verified BEP-9 magnet or uploaded
  torrent before opening destination files. Loopback tests check explicit
  confirmation, empty selections, queue restart, BEP-3 shared boundaries,
  hidden skipped output and subsequent re-selection. The dashboard opens
  this review by default. Fleet pages large file lists with up to 10,000
  real entries and applies the selection in one command.

**SSE**

- Document every event in OpenAPI: `state_changed`, `piece_completed`
  (BT), `download_completed`, `download_added`, `download_removed`,
  `error`. Data is one JSON object with `type` + `id` + type-specific
  keys. Send a comment heartbeat every 15 s.

**OpenAPI**

- `docs/openapi.json` (OpenAPI 3.1 as JSON — stdlib-decodable, no YAML
  dependency), shipped in `edl_api/priv` and served at
  `GET /api/openapi.json`.
- Eunit checks it decodes and that every route/method served by
  `edl_api_http` appears in the document and vice versa.

### Acceptance

- [x] 401/200 matrix for REST and SSE; health stays open; constant-time
      comparison.
- [x] CORS preflight test; no CORS headers when the list is empty.
- [x] Rate limiter unit tests with a fake clock; integration: capped
      transfer stays within ±10 % of the cap; 0 = unlimited.
- [x] File selection: skipping one file of a multi-file torrent avoids its
      exclusive pieces, boundary pieces still fetched, live toggle works.
- [x] `GET`/`PATCH /api/config` round-trip and validation.
- [x] OpenAPI covers all routes; README endpoint table updated.

---

## M5 — Daemon packaging (hosted CI and Windows verification pending)

**Goal:** install as a managed service on Linux and Windows with real
logging, environment configuration and remote diagnostics.

### Spec

**systemd**

- Rework `packaging/systemd/edl.service`: `Type=exec`,
  `ExecStart=/opt/edl/bin/edl foreground`, `User=edl`, `Group=edl`,
  `EnvironmentFile=-/etc/edl/edl.env`, `Restart=on-failure`,
  `RestartSec=5`, `LimitNOFILE=65536`, `WorkingDirectory=/var/lib/edl`,
  `NoNewPrivileges=true`, `PrivateTmp=true`, `ProtectSystem=strict`,
  `ProtectHome=read-only`, `ReadWritePaths=/var/lib/edl /var/log/edl`.
- `packaging/install.sh`: create the `edl` user, `/opt/edl`, state,
  downloads and log directories (0750), install unit and env template.
- Fix `Documentation=` URL (currently a `your-org` placeholder).

**Windows service**

- `packaging/windows/install-service.ps1` and `uninstall-service.ps1`:
  register the release with `erlsrv` (name, work dir, args, log redirect,
  start mode automatic), start/stop helpers. Replace the untested
  "`bin/edl install` uses erlsrv" claim in the README with the scripts.
- Requirements: service account has write access to download/state/log
  dirs; stop drains gracefully; verify install → health check → stop →
  uninstall manually on Windows.

**Logging**

- OTP logger with a rotating file handler (`logger_disk_log_h`):
  `log/edl.log`, 10 MB × 5 files, level from `edl.log_level` (default
  `info`); console handler kept for development shells; crash dump
  (`ERL_CRASH_DUMP`) redirected into the log dir.
- `edl_daemon.log_dir` default `./log`.

**Environment configuration**

- New `edl_config` module applied at daemon boot: env var > sys.config >
  defaults. Variables: `EDL_DOWNLOAD_DIR`, `EDL_STATE_DIR`,
  `EDL_LISTEN_PORT`, `EDL_MAX_PEERS_PER_TORRENT`, `EDL_API_IP`,
  `EDL_API_PORT`, `EDL_API_TOKEN`, `EDL_LOG_DIR`, `EDL_LOG_LEVEL`.
- README config table gains a "env" column.

**Release / remote ops**

- `bin/edl ping` and `remote_console` require a named node. The project
  supplies no `vm.args`. [relx generates a default](https://rebar3.org/docs/deployment/releases/)
  with a node name. Operators replacing those arguments must provide
  `-name` or `-sname`.
- `docs/operations.md`: install paths, service management, drop-in for
  extra writable dirs, log locations, data layout, upgrade/rollback,
  remote console.

### Acceptance

- [x] Local Linux run of `systemd-analyze verify`, release startup,
      `/api/health` and shutdown in a disposable container.
- [ ] Confirm those same steps on the hosted Linux CI job.
- [ ] Windows service install/start/stop/uninstall verified manually and
      documented (deferred).
- [x] Log file created, rotated at the configured size, level honored;
      crash dump lands in log dir.
- [x] Eunit tests for `edl_config` env precedence; README config table
      matches the code.
- [x] `ping`, `remote_console` and `stop` pass with the explicit node name
      supplied by `packaging/test-release.py`.

---

## M6 — HTTP/HTTPS + FTP (✅ done)

**Goal:** URL-based downloads with resume and segmentation, and a generic
protocol layer so `{"url": ...}` works for HTTP, HTTPS, FTP, FTPS and ed2k.

### Spec

**Generic protocol dispatch**

- `edl_engine_session` stops speaking torrents directly. A protocol
  handler module (e.g. `edl_http_download`, `edl_ftp_download`,
  `edl_bt_torrent`, later `edl_ed2k_download`) provides:
  - `parse(Input) -> {ok, #{id, protocol, ...}} | {error, Reason}` (pure
    validation/canonicalization);
  - `child_spec(Spec, Opts, Config)` for the dynamic supervisor.
- All workers respond to common `gen_server` calls: `status`, `pause`,
  `resume`; write snapshots to `edl_downloads`; emit events.
- `POST /api/downloads` accepts JSON `{"url": "..."}` and dispatches on
  scheme: http/https → HTTP handler, ftp → FTP handler, ed2k → ed2k
  (M8), magnet → BitTorrent metadata flow (M7). Raw `.torrent` and
  base64 JSON stay as-is. Optional `dir`, `filename` for http/ftp.
- IDs: BT = 40-hex info-hash; HTTP/FTP = 40-hex SHA-1 of the canonical
  URL (scheme/host lowercased, default port dropped, fragment stripped);
  ed2k = 32-hex root hash (M8). Duplicate id → 409.

**HTTP/HTTPS**

- `edl_http_client`: minimal HTTP/1.1 over `gen_tcp`/`ssl` — request
  builder, status/header parser; handles `Content-Length`,
  `Content-Range`, `Accept-Ranges`, `ETag`, `Last-Modified`, `Location`
  (redirects ≤ 5, relative resolution; the implementation follows httpc's
  built-in limit of 4 — a deliberate deviation, see the acceptance list),
  `Content-Disposition` filename,
  chunked transfer-encoding, TLS `verify_peer` + system CAs + SNI +
  hostname check (same policy as the announcer).
- `edl_http_download` coordinator: probe with `HEAD` (fall back to a
  ranged GET if HEAD is rejected). If size is known and 206/`Accept-Ranges`
  is supported → segmented mode; otherwise → single-stream mode.
- Segmented mode: split into `edl_http.connections` (default 4, clamp
  1–16) ranges of at least 1 MiB each; one `edl_http_segment` worker per
  range owning its socket, requesting `Range: bytes=A-B`, validating 206
  + matching `Content-Range`, writing at the file offset via the
  download's writer process, verifying received length. Per-segment
  retry with shared exponential backoff (1 s base, ×2, cap 30 s,
  eight retries per range by default). Pending chunks retry before
  new ranges. A failed range restarts at its chunk boundary.
- Single-stream mode: one GET, sequential writes, chunked/unknown size
  supported, no resume.
- Resume state: `<state_dir>/<id>.json` (`edl_engine.state_dir`,
  default `./state`) with url, validators, size, segment map
  (`start,end,done`). On resume: if size/validator changed, restart from
  zero; else request each segment's undownloaded suffix with
  `If-Range`; a 200 answer means stale validator → restart.
- Data file `<dir>/<filename>`; filename precedence: `filename` option >
  `Content-Disposition` (`filename*`) > URL basename > id; sanitized with
  the shared `edl_path` helpers (no separators, `..`, NUL). Preallocate
  with `file:preallocate/2` when size is known, ignoring unsupported
  filesystems.
- Disk writes go through a per-download writer process (same pattern as
  M3 storage); progress snapshots ≤ 2 Hz; completion emits
  `state_changed` + `download_completed`; `remove` deletes the state file
  and keeps the data file.

**FTP**

- `edl_ftp_client`: small passive-mode client over `gen_tcp` rather than
  `inets:ftp` — we need explicit `REST` offsets, progress events and
  controllable timeouts (decision: drop the earlier "FTP via inets"
  shorthand). Supports login (URL userinfo or `anonymous`), `TYPE I`,
  `SIZE`, `MDTM`, `EPSV` with `PASV` fallback, `REST`+`RETR`, multi-line
  replies, 30 s control timeout / 60 s data idle timeout.
- `edl_ftp_download` coordinator: size via `SIZE`; single connection by
  default, optional parallel ranges via `edl_ftp.connections` (default 1)
  using independent control connections when `SIZE` is known and REST
  works; resume/state schema shared with HTTP (validator = size + MDTM
  when present).
- FTPS (AUTH TLS) is out of scope for M6 (M10).

### Acceptance

- [x] In-test HTTP server covers plain GET, ranged 206, ETag and a
      range-ignoring server: full download, segmented download (streamed
      to disk before completion), resume after a failed probe, stale
      validator restarts cleanly, pause during a pending probe, 404
      status, rate limit (`apps/http/edl_http/test`).
- [x] HTTP requests retry transient probe, stream and range failures.
      Loopback tests cover backoff, server delays, pause, retry exhaustion,
      recovery and permanent failures. Fleet reports bounded diagnostics.
- [x] HTTP body streams use a 30-second idle timeout. A loopback test
      checks a continuously progressing range lasting over 30 seconds and
      an idle sequential response (`stream_deadlines/1`).
- [x] Chunked transfer-coding (single stream, size unknown until the end),
      redirects (a relative `Location` is followed to its target; a loop is
      `{probe, {http_status, 302}}` after httpc's limit of 4, where this
      spec said 5: the client's built-in redirect handling is kept rather
      than reimplemented for one more hop), and `Content-Disposition`
      naming (`filename*` over `filename`, after the `filename` option and
      before the URL basename; unusable names fall back to the URL)
      (`edl_http_download_tests`: `disposition_names/1`, `redirects/1`,
      `chunked_body/1`).
- [x] Kill and restart during sequential and segmented HTTP and FTP
      (`kill_resume/1` in both download suites). Verify the exact bytes,
      HTTP Range requests and FTP REST offset.
- [x] IPv6 FTP over loopback, with EPSV success and refusal covered by
      the regular EUnit job (RFC 2428 §3). Hosted CI has not been run here.
- [x] HTTPS test with a local CA: `verify_peer` stays on, an untrusted CA
      ends in a TLS alert, and the same certificate is accepted once its
      root is named in `edl_engine.https_ca_file` (hostname included;
      `edl_http_download_tests:tls_verification/1`).
- [x] In-test minimal FTP server (login, TYPE I, SIZE, EPSV/PASV, REST,
      RETR): download with size/progress, PASV fallback, truncated transfer
      → error → resume, PASV bounce refused, rate limit, killed worker
      (`apps/ftp/edl_ftp/test`).
- [x] `POST /api/downloads {"url": ...}` for http/https/ftp works; status
      and SSE carry the right `protocol`; duplicate URL → 409; bad scheme
      → 400.
- [x] A stalled probe leaves the API responsive and an independent
      download completes (`edl_api_http_tests:session_restart_url/1`).
- [x] `rebar3 eunit`, `rebar3 xref` green.

---

## M7 — DHT + magnet (BEP-5/42, BEP-10, BEP-9, BEP-11) (✅)

**Goal:** magnet-only downloads and trackerless operation.

### Spec

**Extension protocol (BEP-10)**

- Handshake bit `reserved[5] & 0x10`; wire message id 20:
  `{extended, ExtId, Payload}`. `ExtId = 0` is the extended handshake
  (bencoded dict: `m`, `p`, `v`, `reqq`, `metadata_size`, `ipv4`/`ipv6`).
- Per-torrent local extension-name → id table sent in our handshake; the
  peer's table is stored per peer and used to route incoming messages;
  unknown ids and payloads are ignored, never crash the peer.
- `m` advertises `ut_metadata` and `ut_pex` once implemented.
- Peer `reqq` caps our outstanding requests: `min(32, reqq)`.

**ut_metadata (BEP-9)**

- Extension `ut_metadata`; metadata is the raw bencoded `info` dict,
  split into 16 KiB pieces; messages: request `{msg_type:0, piece:n}`,
  data `{msg_type:1, piece:n, total_size}` + raw piece appended, reject
  `{msg_type:2, piece:n}`. Max metadata size 4 MiB.
- Magnet flow: start the torrent in `metadata` state from the info-hash;
  gather peers from magnet trackers, `x.pe`, and DHT (below); fetch all
  metadata pieces, spreading requests across peers and retrying on
  reject/timeout; assemble; verify `SHA-1(metadata) == info_hash`; build
  metainfo from the exact bytes via a new `edl_bt_metainfo:from_info/1`
  entry point; then normal `checking → downloading`. Cache raw metadata in
  `<state_dir>/<id>.info` (verified on load).
- Serve metadata requests for our torrents (bounded).
- API: `POST {"magnet": "..."}` or `{"url": "magnet:..."}`; status state
  `metadata` with `metadata_pieces`/`metadata_total`.

**Magnet parsing**

- `btih` 40-hex and 32-char base32; repeated `tr`; `dn`; `x.pe` peer
  addresses; `ws` stored for M10; `btmh` supported by M9.

**PEX (BEP-11)**

- Extension `ut_pex`; exchange `added`/`dropped` (and `added.f` flags),
  50 entries max per message, minimum interval 60 s; incoming peers pass
  through `maybe_connect` (dedupe, `max_peers`).
- Disabled entirely for `private => true` torrents.

**DHT (BEP-5 + BEP-42)**

- Worker v0.8.15 follows [BEP-5](https://www.bittorrent.org/beps/bep_0005.html)
  iterative lookup after cold DNS bootstrap. A bounded reserve replaces
  failed candidates in the closest eight. Loopback tests cover a resolved
  bootstrap and an unreachable set hiding the only peer source. The
  [BEP-42](https://www.bittorrent.org/beps/bep_0042.html) contact checks
  and private torrent exclusions remain in force.
- Public downloads with free peer slots keep their discovery retry active
  when connected peers withhold data. Requested blocks and verified pieces
  reset the backoff. A loopback tracker test covers both an empty swarm
  and a connected, choking peer. The large-torrent picker compares rarity
  using byte-indexed bitmaps and stops counting missing blocks once the
  endgame threshold is exceeded.
- Worker v0.8.9 retries discovery for a public download with no peers.
  BEP-3 permits a request for more peers between regular tracker announces.
  The worker observes the minimum interval, backs off, and uses BEP-5
  `get_peers` without extra `announce_peer` publications. It keeps a bounded
  DHT reserve when connection slots fill. The retry excludes private torrents
  and unknown metadata under BEP-27. Loopback tests exercise tracker recovery,
  minimum intervals and peer limits.
- Worker v0.8.7 enables DHT by default for public torrents on native
  installs, Fleet upgrades and Docker. Packaged worker tests cover the
  previous native launcher's forced disable and local opt-out. The BEP-27
  private-torrent exclusion and control-only server isolation still apply.
- App `edl_bt_dht` under `edl_engine_sup`; config `edl_dht.enabled`
  (default true), `edl_dht.port` (default: the BT listen port), bootstrap
  nodes (default `router.bittorrent.com:6881`, `router.utorrent.com:6881`,
  `dht.transmissionbt.com:6881`).
- Pure: `edl_bt_krpc` (bencode KRPC: ping, find_node, get_peers,
  announce_peer, errors; compact node info 26 bytes; a get_peers response
  keeps both `values` and `nodes`) and `edl_bt_dht_table` (160-bit XOR
  metric, bucket size 8, splitting, closest-K, refresh, stale buckets).
- `edl_bt_dht_node`: routing table, transaction table (timeout 2 s with
  one retry, α = 3, K = 8), iterative lookup, token = first 8 bytes of
  SHA-1(secret ‖ IP) with secret rotation every 5 min (accept previous),
  announced-peer store with a 15 min TTL, bootstrap through the routers
  (hostnames resolved off the gen_server), BEP-42 enforcement on every
  query and `nodes` entry (local addresses exempt), node ID per BEP-42
  (CRC32C of the masked address, IPv4 and IPv6 alike; generated from the
  configured `external_ip`, random until one is known), persisted in the
  state dir.
- Torrent integration: non-private torrents do periodic `get_peers`
  (start + before announces) and `announce_peer` with the listen port and
  token; answer `get_peers` for active torrents with connected peers and a
  token; `announce_peer` feeds a TTL peer cache used by `maybe_connect`.
  Private torrents perform no DHT lookups/announces; a magnet that turns
  out private stops DHT use.

**M7 status (2026-12-29):** every M7 acceptance item is ticked. Review
leftovers were closed on the way: `remaining_blocks` is cached per
block-pick round, served blocks come from a pool of long-lived readers
instead of a descriptor per block, and HTTP redirects/chunked/
`Content-Disposition` have tests. M6 also covers HTTPS with a local CA, crash
recovery and IPv6 FTP in the regular test suite.

**DHT status (2026-12-29):** codec, table, IDs and the node process have
landed with loopback tests (`edl_bt_dht_node_tests`: three-node bootstrap,
announce with tokens, token enforcement, full-bucket ping). The node is
started by `edl_engine_sup` behind `edl_dht.enabled` / `edl_dht.port` /
`edl_dht.bootstrap` / `edl_dht.external_ip` (`EDL_DHT_*`); torrents look
peers up and announce through it (never when private, BEP-27), answer
get_peers with their connected peers, set the DHT handshake bit and feed
`dht_port` to the node; a trackerless magnet download through a loopback
DHT passes (`edl_engine_tests:dht_test_`). The BEP-42 `ip` field is read from
every reply and published in our own: three distinct responders must agree
on the node's external address before a compliant ID is generated and
persisted (at most one change per 10 minutes; a local address is never
adopted), and queries from non-compliant IDs are serviced as the BEP
requires, only without a place in the routing table.

### Acceptance

- [x] Golden vectors: extended handshake, ut_metadata request/data/reject
      (`edl_bt_ext_tests`); metadata piece math; KRPC ping/find_node/
      get_peers/announce_peer and compact node info (`edl_bt_krpc_tests`);
      BEP-42 IDs (`edl_bt_dht_id_tests`); PEX messages (`edl_bt_ext_tests`).
- [x] Loopback DHT cluster (3 nodes): bootstrap, get_peers finds the
      announcing peer, announce_peer token enforced, full-bucket ping and
      replacement, ID persistence (`edl_bt_dht_node_tests`).
- [x] Trackerless magnet download through loopback DHT + test peer
      (`edl_engine_tests:dht_test_`).
- [x] In-test peer serving metadata: magnet → verified metadata →
      download completes; cache reused after remove + re-add
      (`edl_engine_tests:magnet_test_`, API `review_followups/1`).
- [x] Hash-mismatch rejection: metadata that does not hash to the
      info_hash is discarded and five failed fetches become a
      `metadata`/`hash_mismatch` error; a junk metadata piece is refused
      for that piece and fetched elsewhere
      (`edl_engine_tests:metadata_hash_mismatch_test_`, `metadata_junk_piece_test_`).
- [x] PEX added/dropped exchange (`edl_bt_ext` codecs, torrent-side
      exchange at most once a minute, seed flag, 50-entry cap); a private
      torrent sends no PEX, makes no DHT queries and advertises no DHT bit
      (`edl_engine_tests:pex_test_`, `private_torrent_test_`).
- [x] Magnet add via API (`{"magnet": ...}` or `"url": "magnet:..."`),
      `metadata` state with metadata progress fields. Every transition
      reaches the event bus — metadata → checking → downloading → seeding
      is asserted on the bus (`edl_engine_tests:magnet_test_`; entering
      `metadata` and `checking` are now published) and `/api/events` is
      exercised as a real chunked stream (`edl_api_http_tests:sse_transitions/1`).

---

## M8 — ed2k (✅ local acceptance tests)

**Goal:** eDonkey2000/eMule protocol family as first-class downloads:
server + direct peer transfers, Kad sources, source exchange, sharing.

New pure app `apps/ed2k/edl_ed2k_core` mirroring `edl_bt_core`; behavior
app `apps/ed2k/edl_ed2k` provides the network processes. Working design
and delivery order: [ED2K.md](ED2K.md).

Worker 0.8.11 adds operator controls to M8. The API merges link and explicit
IPv4 sources, accepts additional sources without recreating the transfer
and reports server login and Kad routing health. Public listening and
sharing remain opt-in per worker. Fleet negotiates these operations with
`ed2k_controls`. HTTP loopback tests cover paused source injection, file
verification, live discovery changes and rollback on a busy port. Older
workers retain their original peer reports.

### 8.1 Codecs and hashing (offline)

- `edl_ed2k_link`: parse/encode file links
  (`ed2k://|file|name|size|md4root|/` plus optional `h=` AICH root, `p=`,
  sources) and server links (`ed2k://|server|ip|port|/`); reject malformed
  and path-hostile names.
- `edl_ed2k_hash`: part size 9,728,000 bytes; per-part MD4 (16 B); root =
  MD4(concat part hashes); AICH SHA-1 tree with 184,320-byte blocks and
  part hashes; incremental hashing for resume; known-answer vectors plus
  self-consistency tests.
- `edl_ed2k_wire`: eD2k TCP framing — protocol byte (`0xE3` eDonkey,
  `0xC5` eMule, `0xD4` zlib-packed), 4-byte little-endian length
  (`payload + 1`, the opcode is inside), opcode byte — with codecs for
  the messages M8 uses: server login/reject/ID-change/offers/
  source-request/found-sources/callback; client hello/file-request/
  file-answer/hashset-request/hashset/request-parts/sending-parts/
  queue-rank/end-of-download. Message constants verified against the
  aMule reference sources while implementing (0xE3, not 0xE0).
- `edl_ed2k_kad`: Kad UDP message codec (128-bit IDs;
  bootstrap/hello/request/response/search/search-result/publish/
  publish-ack; contact and source entry serialization).

### 8.2 Server + client transfers

- `edl_ed2k_server`: one process per configured server
  (`edl_ed2k.servers`, default empty) with backoff reconnect; login
  (16-byte client hash persisted in the state dir, TCP port, nickname);
  track assigned client ID (high/low ID); rotate to the next server when
  rejected; keepalive; periodically publish wanted hashes and re-ask
  sources; parse found sources into download source tables; honor
  callback requests.
- `edl_ed2k_download`: coordinator per file — `metadata → checking
  (resume part hashes) → downloading → seeding`; part/block math
  (9.7 MB parts, 180 KiB blocks); source table (server/Kad/peer
  exchange) with dedupe, per-source state and backoff; scheduling spreads
  requests across sources, prefers completing parts, caps in-flight
  blocks per source (default 3). A per-download storage worker verifies
  each part with MD4 and checks the optional AICH root at finalization.
- `edl_ed2k_peer`: per-connection process — connect + hello exchange,
  request file metadata, hashset exchange, queue protocol (mirror peers
  queue us: track rank/wait time and retry; we queue remote peers FIFO
  with configurable slots), block request/response, completion ack.
  Upload side answers file requests for shared/complete files, sends the
  hashset, serves blocks on a free slot, bounds-checked.
- Files: `<dir>/<name>.part` while downloading, renamed to
  `<dir>/<name>` after verification; resume state
  `<state_dir>/<id>.json`; path sanitized.
- API: `POST {"url":"ed2k://|file|..."}` → id = 32-hex MD4 root; status:
  `protocol: ed2k`, state, parts/parts_have, sources
  (total/connected), downloaded/uploaded/left, rate. Common
  pause/resume/remove and rate limits.

### 8.3 Kad + source exchange + sharing

- [x] Worker 0.8.16 uses little-endian host-order IPv4 integers in Kad2
  bootstrap and routing contacts, following aMule's
  [UDP listener](https://github.com/amule-project/amule/blob/master/src/kademlia/net/KademliaUDPListener.cpp)
  and [address conversion](https://github.com/amule-project/amule/blob/master/src/NetworkFunctions.h).
  Golden vectors and a raw UDP referral verify the address and port.
  The dashboard can import trusted contacts locally using the
  [nodes.dat layout](https://github.com/amule-project/amule/blob/master/src/kademlia/routing/RoutingZone.cpp)
  and [individual server links](https://github.com/amule-project/amule/blob/master/src/ED2KLink.cpp).
  Public discovery and sharing remain opt-in.

- `edl_ed2k_kad_node`: UDP socket, persisted 128-bit node ID,
  eMule-compatible Kademlia routing table, iterative lookup, bootstrap
  from `edl_ed2k.kad_bootstrap` host:port entries; publish sources for
  active/complete downloads, find sources for active hashes, answer
  searches/publishes for files we have, contact validation with hello.
- Source exchange: eMule source-exchange request/response between
  connected peers of the same file with conservative caps per exchange
  and per peer; sources feed the source table.
- Sharing: completed downloads remain available for upload while seeding;
  optional shared directory (`edl_ed2k.shared_dir`) served on request;
  no credit system (M10).

### 8.4 Integration and tests

- Engine protocol dispatch (M6) recognises ed2k links; SSE events; config
  table; README.

### Acceptance

- [x] Known-answer tests for link parsing, MD4 part/root hash, AICH tree,
      wire framing, Kad codec.
- [x] In-test ed2k server + two edl peers over loopback: download, queue
      wait, resume after restart, corrupted part rejected and re-requested.
- [x] Loopback Kad cluster (3 nodes): publish source → find sources.
- [x] API add via ed2k link; status/pause/resume/remove; SSE events.
- [x] `rebar3 eunit`, `rebar3 xref` green.

**Implementation audit.** The engine supervises an opt-in IPv4
listener, share index, rotating server link and Kad node. SX2 negotiates
version 4 with a 50-entry local cap. AICH is checked before the final
rename. SX1 versions 1–4 and negotiated compression follow aMule
[KnownFile.cpp](https://github.com/amule-project/amule/blob/master/src/KnownFile.cpp)
and [UploadDiskIOThread.cpp](https://github.com/amule-project/amule/blob/master/src/UploadDiskIOThread.cpp).
Loopback tests cover segmented plain and zlib packets, successful upload
accounting, and changing a shared upload limit during a request.
A combined loopback test covers server discovery, queueing,
corruption and resume between edl peers. The isolated
[aMule test](../packaging/test-amule.py) checks compression and signed
credits. Extended server callbacks have encrypted loopback coverage.
[Migration and Kad reachability](M10.md#7-ed2k-extras-after-m8) cover E1
split imports, automatic helper selection, translated port voting and a
buddy-assisted loopback transfer. Public NAT results remain unverified.
Bounded restrictive Kad keyword
queries have codec and loopback coverage.
Single-word searches and optional filename publication have golden
vectors and a three-node test with the publisher offline. The same-server
[callback test](ED2K.md#24-source-model) checks one-use ownership and
rejects a different server endpoint. Partial sources use the
[aMule part map](https://github.com/amule-project/amule/blob/master/src/PartFile.cpp#L1372)
and [verified range check](https://github.com/amule-project/amule/blob/master/src/UploadClient.cpp#L286).
AICH transfers wait for the full tree before publication. Partial-file
recovery is unimplemented. `OP_AICHREQUEST` and `OP_AICHANSWER` are
defined but have no encoder, decoder or exchange.

Out of scope: eMule credits, native `.part.met` import/export, protocol
obfuscation, NAT traversal (M10).

---

## M9 — BitTorrent extras: BEP-6 + BEP-52 (✅ acceptance tests)

Working design and delivery order: [BT_EXTRAS.md](BT_EXTRAS.md).

### 9.1 Fast extension (BEP-6)

- Negotiation: `reserved[7] & 0x04`; use fast messages only when both
  sides set it.
- Wire: add ids 13 suggest piece, 14 have all, 15 have none, 16 reject
  request, 17 allowed fast.
- Behavior: when negotiated, seeding peers may send `have all` (instead of
  a bitfield) and piece-less peers `have none`; handle both. We must send
  `reject request` for every request we will not serve (choked, missing
  piece, invalid); `allowed fast` pieces may be requested while choked
  (still bounded by `max_outstanding`); `suggest piece` is a scheduling
  hint; while choking a peer we still serve its allowed-fast set; we may
  send `suggest` to steer.
- Tests: codec vectors, negotiation on/off, reject emitted, have_all/none
  interop, allowed-fast request while choked.

The [BEP-6 specification](https://www.bittorrent.org/beps/bep_0006.html)
requires one initial availability message and defines a deterministic
allowed-fast set. These supersede the earlier proposal for replacement
availability and periodic rotation. The engine tests cover both directions
of choked transfer, rejects, unnegotiated messages and duplicate availability.

### 9.2 BitTorrent v2 / hybrid (BEP-52)

The [BEP-52 upgrade path](https://www.bittorrent.org/beps/bep_0052.html)
allows joining both swarms. The engine selects one at a time. It prefers
v1 and switches to v2 on a sweep without peers, writers or an outstanding
announce. Storage reconstructs alignment bytes for v1 verification. V2
wire requests exclude padding. File trees are limited to 4,096 files and
the bencode decoder’s 32-level nesting limit, with at most 1,048,576 pieces and 1 MiB of hashes per layer.
Loopback tests cover both swarms and a multi-file magnet that recovers
from a bad proof and a corrupt piece. The optional `libtorrent` Python binding in
`packaging/test-release.py` provides an independent seeder and metainfo
generator. It exercises v2, hybrid and public v2 magnet downloads with
discovery disabled, compares each task ID and verifies the output bytes.
It is test-only. No Python code is shipped in the daemon. A separate isolated tracker and libtorrent DHT node check the v1 to
truncated v2 announce transition.

- Metainfo: accept `meta version` 2 — `file tree` (nested dict, leaves
  `{"": {"length", "pieces root"}}`), `piece layers` top-level dict (file
  root hash → concatenated 32-byte SHA-256 piece hashes), piece length a
  power of two ≥ 16 KiB, per-file piece alignment/padding per BEP-52;
  SHA-256 piece verification; v2 info-hash = SHA-256 of the raw info span
  (32 B). Hybrids carry both: expose `info_hash` (v1, 20 B) and
  `info_hash_v2` (32 B); `id` = v1 hex when present, else 64-hex v2.
- Magnet: `xt=urn:btmh:1220<64 hex>` (multihash); hybrid magnets may
  carry both `btih` and `btmh`; v2-only magnet metadata via ut_metadata
  over the v2 info-hash.
- Wire: add hash request (21), hashes (22), hash reject (23) per BEP-52;
  new pure module `edl_bt_v2_hash` for the per-file Merkle tree and proof
  verification; torrent fetches/stores per-file piece layers from
  metainfo or peers on demand, verifying proofs up to the trusted pieces
  root.
- Download/seeding: v2 swarm hashes pieces per file (SHA-256); hybrid
  peers prefer the v1 swarm when both sides support v1 and fall back to
  v2; tracker/DHT announce for v2 follows BEP-52 (including its info-hash
  truncation rules — verify against the BEP during implementation).
- File selection (M4) maps naturally to per-file pieces in v2.

### Acceptance

- [x] Golden vectors for fast messages; v2 info-hash, file tree, piece
      layers, Merkle proofs, hash request/hashes/reject.
- [x] Hybrid metainfo parses with both hashes; v2-only metainfo parses.
- [x] In-test v2 seeder/leecher completes a download using hash requests;
      hybrid interoperates over both swarms.
- [x] v2 magnet metadata fetch works; `btmh` accepted.
- [x] `rebar3 eunit`, `rebar3 xref` green.

---

## M10 — Optional transports and extras (✅ local acceptance tests)

The delivery checklist is in [M10.md](M10.md).

The HTTP client verifies web-seed response ranges and lengths before
the torrent worker checks each piece. A loopback HTTP tracker verifies the truncated v2 hash and returns
`peers6`. The TCP listener uses separate
IPv4 and IPv6 sockets sharing one admission process. The UDP tracker
codec selects its address width from the socket family. [BEP-32](https://www.bittorrent.org/beps/bep_0032.html)
uses independent IPv4 and IPv6 socket owners and routing tables. Each
has a distinct BEP-42 ID because the ID is address-bound. IPv6 lookup,
announcement, mixed compact values and the 1024-byte reply cap have tests. FTPS uses explicit TLS with no plaintext fallback.
See [BEP-19](https://www.bittorrent.org/beps/bep_0019.html),
[BEP-17](https://www.bittorrent.org/beps/bep_0017.html),
[BEP-7](https://www.bittorrent.org/beps/bep_0007.html),
[BEP-15](https://www.bittorrent.org/beps/bep_0015.html) and
[RFC 4217](https://www.rfc-editor.org/rfc/rfc4217).

- **uTP (BEP-29):** transport behaviour for peer connections
  (`tcp | utp`); LEDBAT congestion control, framing/ack/timeout state
  machine with TCP fallback. Ephemeral TCP and UDP ports are reserved
  together. If UDP cannot bind, edl warns and runs without uTP.
- **MSE/PE:** encrypted peer connections (DH key exchange, RC4 stream,
  payload obfuscation); `edl_engine.encryption = disabled | enabled |
  required`; plaintext fallback for `enabled`.
- **Web seeds:** metainfo `url-list` (BEP-19 GetRight style; BEP-17
  Hoffman for single-file) and magnet `ws`; ranged HTTP requests mapped
  to pieces via the M6 client; every piece verified; falls back to peers.
  Allowed for private torrents.
- **IPv6:** tracker `peers6` (BEP-7), IPv6 peer connections, dual-stack
  listener, IPv6 DHT.
- **ed2k extras:** eMule credits, `.part.met` import/export, protocol
  obfuscation, firewall check, NAT traversal. AICH partial-file recovery
  remains open. edl reads and writes an inline hashset for 0xE0.
  aMule's current [writer](https://github.com/amule-project/amule/blob/master/src/PartFile.cpp#L832-L840)
  also includes it for [0xE0](https://github.com/amule-project/amule/blob/master/src/include/common/DataFileVersion.h#L32-L34).
  Import and export with real aMule 0xE0 files remain unverified.
  Tests cover 0xE1 split imports and 0xE2 large-file round trips.
- **FTPS:** AUTH TLS for the FTP client.

---

## M11 — Distributed fleet: control plane + nodes (Windows enrollment deferred)

Control sessions negotiate Erlang External Term Format over the existing
bidirectional mutual TLS connection. Both formats use the same command
allowlist and frame budget. Codec vectors and TLS loopback tests exercise
native messages and the JSON upgrade path in both directions.

Workers from v0.8.3 can check and delete one fully received direct HTTP
file from History after task loss. The release test restarts both roles
and exercises stale confirmation, changed files, worker deletion and
list-only cleanup. From v0.8.4 workers support direct cleanup by saved
path and name, including an already absent file. See [Fleet recovery](FLEET.md).

**Goal:** one fleet of devices running the same release: a control plane
places downloads on nodes, nodes join over an authenticated mTLS control
mesh, contribute to public BitTorrent/ed2k swarms, exchange pieces with
fleet peers (direct, with a control-relayed fallback), and execute
delegated downloads for nodes whose local network policy blocks a source
— proxying HTTP/HTTPS and fetching back verified BT/ed2k artifacts.

Working design, message shapes and delivery order:
[docs/FLEET.md](FLEET.md). Depends on M4 and M6 (both done); the ed2k
fleet path uses M8.

Worker 0.8.5 adds optional address, software and availability fields to
the on-demand peer view. BitTorrent uses BEP 3 piece advertisements,
BEP 6 HAVE_ALL and HAVE_NONE, BEP 10 client strings and BEP 20 product
prefixes. ed2k follows aMule BaseClient.cpp, ClientSoftware.h and
DownloadClient.cpp for CT_EMULE_VERSION and OP_FILESTATUS. No peer
wire formats or discovery behavior change. The dashboard build pins
the CC0 data-only package `@ip-location-db/geo-whois-asn-country`
to resolve country flags without sending addresses to external services.
The worker and controller need no new runtime dependencies.

Worker 0.8.0 adds on-demand, anonymous peer diagnostics for BitTorrent
and ed2k. The release test exercises the read-only operation across Fleet
using both protocols. Peer wire behavior is unchanged.

Worker 0.7.0 adds negotiated support for multipart torrent placement
and private HTTPS request headers. The release test covers a large
generated torrent, a retried range, same-origin redirects and removal
of headers on a change of origin. See the [control protocol](FLEET.md)
for the frame limits and restart behavior.

### Spec

**1. Roles**

- One release, role from `EDL_ROLE`: `standalone` (default, today's
  behaviour), `control` (control listener, fleet API, node registry,
  placement, tokens, relay/proxy, plus a local engine for control-local
  tasks) and `node` (local engine + fleet agent; local API loopback-only
  or disabled). A single device runs control + node without a fleet.
- New apps: `apps/base/edl_fleet_core` (pure: wire framing, tokens, hello
  validation, selector/egress-rule matching, chunk manifest) and
  `apps/base/edl_fleet` (behavior: control listener, node agent,
  registry, dispatch, data listener, relay, proxy, transfers). Fleet API
  handlers in `edl_api`.

**2. Control mesh (authenticated mTLS, least privilege)**

- A dedicated framed mTLS control protocol — not OTP distribution, which
  grants every admitted node RPC over the control. The control listens on
  `edl_fleet.control_listen` (default `0.0.0.0:37879`); nodes dial
  `edl_fleet.control_addr`; fleet CA + per-node certs in
  `edl_fleet.tls_dir`; plaintext refused.
- Admission: the control mints single-use, TTL-bound join tokens
  (`POST /api/fleet/tokens`, hashed at rest); a node's `hello` carries
  token, persisted node id, labels, protocols, capacity and version.
  Bad/expired/used token or invalid hello → reject + disconnect; no
  anonymous joins.
- Stable node identity across restarts; heartbeat 15 s with a 45 s
  timeout; reconnect with 1 s → 60 s backoff; both sides monitor the
  session. On loss the node keeps its tasks running and the control marks
  them `node_offline` (stale); re-hello reconciles task lists and resumes
  snapshots.
- `PATCH /api/fleet/nodes/:id` supports labels and `drained` (drain
  blocks placement, running tasks continue). Events: `node_joined`,
  `node_lost`, `node_drained`, `node_undrained`, `task_adopted`.

**3. Task placement**

- `POST /api/downloads` gains `node` / `node_labels` (owner) and
  `delegate_to` / `delegate_labels` (executor), plus `delegate_mode` and
  `fetch_back`. Omitted owner → local; omitted delegation → executor =
  owner.
- Candidates must be online, not drained, protocol-capable and under
  capacity; tie-break by load then node id. Errors: `node_not_found` 404,
  `no_node_match` / `node_drained` / `node_offline` 409,
  `protocol_unsupported` 400.
- Fleet task key `{owner, id}`; task records and node identities persist
  as JSON in the state dir and are validated on read.
- Folder picker: `GET /api/fs` and `GET /api/fleet/nodes/:id/fs` list a
  node's directories within `edl_fleet.fs_roots` (default `allowed_dirs`,
  else `download_dir`); paths are canonicalized, traversal and symlink
  escapes rejected, entries capped (`fs_max_entries`, default 500), and
  remote listings are forwarded as `fs_list` operations with a 5 s
  timeout. Entries expose names, types, sizes and mtimes only.

**4. Status federation and forwarded operations**

- Nodes publish the existing compact snapshots (≤ 2 Hz) over the control
  session; the control merges them with control-local state in one ETS
  read. `GET /api/downloads` items carry `node`, `delegated_to`,
  `delegate_mode`, `origin`, `fetch_back`; `?node=` disambiguates ids,
  else `409 ambiguous_id`.
- Pause/resume/remove/file-selection/limits are forwarded with a 2 s
  timeout; timeout or node down → `503 node_unavailable` without
  modifying the task. Node events are re-published with `node` set;
  fleet events added: `task_delegated`.

**5. Fleet-private piece exchange**

- Every node joins public swarms over its own egress (trackers, DHT, PEX,
  ed2k servers/Kad) and seeds completed files publicly.
- The control maintains an availability map (node → info-hash / ed2k root
  hash) and answers peer queries. A node missing pieces connects to a
  fleet peer's mTLS data listener and runs the standard BitTorrent wire
  protocol with a fleet peer-ID prefix (`-EDFL01-`); existing peer code
  verifies every piece. ed2k uses its M8 peer protocol over the same
  authenticated channel, with one authorized root per socket.
- Direct-first with a bounded, rate-limited **control relay fallback**
  for NATed nodes (`edl_fleet.relay_enabled`); the control never
  persists relayed bytes.
- HTTP/FTP artifacts use a framed chunk protocol with a SHA-256 manifest
  (1 MiB chunks, 4 MiB window); `edl_fleet.seed_to_fleet` (default true)
  enables serving fleet peers. Private torrents never enter the map and
  are never served over the fleet channel (BEP-27).
- HTTP/FTP downloads use a 1 MiB chunk scheduler fed by the origin,
  `mirrors` and fleet peers (fleet-first with demotion; the origin is the
  permanent fallback); a chunk is served only once written and hashed,
  so partial copies serve. The scheduler ships first as `mirrors` without
  any fleet.
- Static-peer mode (no control): `edl_fleet.peers` lists `host:port` with
  pinned certificate fingerprints — the pin is the identity, the list the
  membership, mTLS still mandatory, no relay. HTTP/FTP sharing is per
  task (`seed_to_fleet` overrides the global flag); the manifest digest
  is the content key, anchored by origin TLS or the task `checksum`.
- Bounds: max 4 fleet peers per torrent, 4 transfers per node, relay
  window 4 MiB, handshake timeout 10 s, all transfers through the
  existing rate limiter.

**6. Delegated egress (proxy and transfer)**

- Ordered `edl_fleet.egress_rules` (`host_suffix`, `url_prefix`,
  `tracker_host` → node or labels) select an executor when no explicit
  delegation is given; the matched rule is recorded and emitted in
  `task_delegated`. Delegation is never silent.
- **Proxy mode** (default for HTTP/HTTPS): the task stays on the owner
  and streams through a member-authorized tunnel on the executor's data
  listener (direct or control-relayed); storage, progress and resume stay
  local; tunnel targets are port-restricted (`edl_fleet.proxy_ports`,
  default 80/443).
- **Transfer mode** (default for BT/ed2k): the executor downloads with
  its own egress; `fetch_back` (default true) delivers pieces/artifacts
  to the owner with normal hash/chunk verification and chunk-granularity
  resume (`phase: "fetch_back"`). `fetch_back: false` keeps it remote.
- Executor loss → `error delegate_lost`; no automatic re-delegation. The
  control relays data only as the bounded fallback above.

**7. Security and bounds**

- Least-privilege control protocol (typed frames only, no RPC surface);
  fleet traffic is mTLS-only; join tokens are single-use and expire.
- The fleet CA is the only trust anchor (no system roots); every data
  frame's node id is bound to the connection certificate; revoked nodes
  (persisted deny-list pushed on hello) are refused on reconnect and on
  the data channel; a fetch that cannot be authorized fails closed.
- In fleet mode the control API must be TLS (`edl_api.tls_*` or a trusted
  reverse proxy) with auth enforced; boot refuses plaintext or
  unauthenticated fleet control.
- A fleet-managed node binds its local API to loopback or disables it.
- Task specs, labels, selectors, rules, frames and persisted JSON are
  validated at both ends; task, token, snapshot, relay and transfer
  structures are capped; every monitor `DOWN` is handled.

### Acceptance

- [x] Three-node loopback fleet over the mTLS control protocol: token
      join, hello labels/capacity, kill → `node_lost`, restart → same
      identity re-admitted; drain/undrain honoured by placement; join
      tooling (`edl fleet init|issue|join`) produces a working fleet.
- [x] Optional [Docker worker pairing](operations.md#docker-worker-pairing)
      with a locally generated worker key, dashboard approval, explicit
      online issuance and a certificate-bound grant. The dashboard supports
      Python and PowerShell installers for Linux containers. The Docker test
      verifies worker identity, bind-mount writes and the folder browser
      after restart with either installer.
- [x] [Native Linux and macOS setup](operations.md#native-linux-and-macos-workers)
      with a shared OTP package, a user service, and a configurable download
      root. Foreground enrollment and restart passed on a portable OTP host.
      Live user-service startup on each platform remains to be verified.
- [x] Dedicated `control_only` role with worker-only placement, no transfer
      services or relay on the controller, and no local fallback when
      workers are unavailable. The combined `control` role remains available.
- [x] [Native Windows installer](operations.md#native-windows-worker) with
      a portable runtime, operator-approved package delivery and sign-in
      task. PowerShell on a portable OTP host passed pairing, reconnect,
      download and checksum rejection tests.
- [x] [Additional download locations](operations.md#additional-download-locations)
      for paired native workers. Restart, multiple roots and browser
      navigation passed on a portable host. The Windows task migration and
      rollback use a simulated scheduler in tests.
- [x] [Worker file name conflicts and dashboard preferences](operations.md#file-name-conflicts)
- [x] [Worker removal and opt-in file deletion](operations.md#removing-downloads-and-workers)
      with persistent revocation, owner capability checks, exclusive file
      creation tracking, loopback API and browser tests.
- [x] [Worker version reporting and update notices](operations.md#worker-updates)
      across reconnects. The dashboard compares each worker's last reported
      version with the deployed stable release and excludes revoked devices.
- [x] [Installation-aware worker updates](operations.md#worker-updates)
      with optional platform and installation method in the worker greeting,
      offline persistence and authenticated downloads for existing workers.
- [x] [Operator-triggered application updates](operations.md#worker-updates)
      for portable and Docker workers over Fleet with version checks, SHA-256
      verification, restart, reconnect and rollback tests.
- [x] Preserve direct torrent, magnet, ed2k, HTTP and FTP queues across
      restarts. Use the same recovery for Fleet updates, resume previously
      running transfers, preserve manual pauses and block unsafe updates.
      Verify FTP restart ordering and unsupported-command fallback against
      RFC 3659 section 5.3 and RFC 959 section 4.2.
- [ ] Confirm the portable runtime, per-user permissions, sign-in task
      and reconnect on an actual Windows x64 host.
- [x] Worker-owned updates and offline recovery. Preserve running intent
      through installation and rollback, reconcile local deletions and
      destination changes on reconnect, and offer per-download encrypted
      recovery for direct authenticated HTTPS and FTPS transfers.
- [x] On legacy workers with recovery enabled, restarting both roles replays a missing active
      direct task. The completed task stays lost. The member checkpoint
      excludes replay data. Changed keys and altered entries fail closed.
- [x] A task targeted at node B from the control API executes on B;
      control list/status/actions work; node loss is isolated.
- [x] Folder picker: browsing a node's directories works within its
      roots, defaults to its download dir, rejects traversal and symlink
      escapes, caps entries, and falls back to the local daemon in
      standalone mode.
- [x] Label-selector placement and load tie-break; unknown node → 404; no
      match → 409; drained/offline nodes never selected.
- [x] Fleet-private exchange: node B completes a BT download from node A
      with no public peers; pieces hash-verified; the same works with
      direct connectivity blocked via the control relay; private torrents
      never exchanged.
- [x] Chunk scheduler and static-peer data plane: two mirrors interleave
      by throughput and resume refetches only missing chunks; a mirror
      with a differing validator is dropped; node B completes an HTTP
      download from node A with the origin unreachable and no control
      plane; a partial copy serves only written-and-hashed chunks.
- [x] Delegation: a rule-matched HTTPS task streams through the executor
      tunnel with local storage/resume; a BT task delegates and fetches
      back verified, resumable chunks; `fetch_back: false` keeps it
      remote; executor loss → `delegate_lost`.
- [x] Bad/expired/used tokens rejected; plaintext control/data refused;
      unauthorized fetch/tunnel rejected; plaintext or unauthenticated
      control API refused; node API loopback-only.
- [x] Revocation and anchoring: a revoked node's certificate is refused
      on reconnect and on the data channel; static-peer mode refuses an
      unlisted fingerprint; a tampered manifest chunk is rejected and the
      serving peer dropped.
- [x] Golden vectors for framing, tokens, selectors, rule matching and
      manifests; `rebar3 eunit`, `rebar3 xref` green; README fleet/config
      sections and operations docs updated.

Out of scope: multi-control-plane HA, cross-fleet federation, automatic
re-delegation, NAT-traversal protocols (direct + relay only), and
scheduling beyond explicit/selector placement.

---

## M12 — MCP server for agent management (✅ acceptance tests)

**Goal:** expose edl to AI agents as a Model Context Protocol server
(revision 2026-07-28, Streamable HTTP) with dual-era legacy support:
tools for download, config and fleet management, `edl://` resources, and
subscription streams for state changes — authenticated, loopback-bound
and spec-exact.

Working design and delivery order: [docs/MCP.md](MCP.md). Depends on M4
and M6 (both done); fleet tools and resources track M11.

### Spec

**1. Transport and protocol**

- A single `POST /mcp` endpoint on the existing Cowboy listener. Each
  request is its own POST answered with one JSON object or a
  request-scoped SSE stream; notification POST → `202 Accepted`;
  `GET`/`DELETE` → `405`; modern requests have no session; SSE responses
  set `X-Accel-Buffering: no`.
- JSON-RPC 2.0 with non-null unique request IDs; every result carries
  `resultType` (`"complete"` in M12).
- Per-request `_meta`: `io.modelcontextprotocol/protocolVersion` and
  `clientCapabilities` are required (missing → HTTP 400 + `-32602`); a
  request needing an undeclared client capability → `-32021`.
- Headers: `MCP-Protocol-Version` must match the body (mismatch → 400 +
  `-32020`); `Mcp-Method` is required on every request and `Mcp-Name` on
  `tools/call`/`resources/read`, with `=?base64?...?=` sentinel decoding;
  mismatches → `-32020`.
- Version negotiation: `supportedVersions` is
  `["2026-07-28", "2025-11-25"]`; an unsupported version → `-32022` with
  `supported`/`requested`; `server/discover` returns versions,
  capabilities, `serverInfo` and `instructions`.
- Dual-era: a legacy `initialize` request selects 2025-11-25 semantics for
  that client (`Mcp-Session-Id`, `notifications/initialized`, legacy
  `GET`/`DELETE` and standalone SSE stream); modern and legacy clients
  coexist on the endpoint.

**2. Server surface**

- Capabilities: `tools` (static set, `listChanged: false`) and
  `resources` (`listChanged: true`, `subscribe: true`); no prompts;
  `serverInfo` is `{name: "edl", version}`.
- Tools: `list_downloads`, `get_download`, `add_download` (URL or base64
  torrent), `pause_download`, `resume_download`, `remove_download`,
  `get_download_files`, `set_download_file_priorities`,
  `set_download_limits`, `get_config`, `set_config`; fleet tools
  (`list_fleet_nodes`, `get_fleet_node`, `drain_fleet_node`) appear when
  the fleet is enabled, with admin operations gated. Every tool has a
  JSON Schema 2020-12 input/output schema, annotations, and returns
  `structuredContent` plus a text block.
- Resources: `edl://downloads`, `edl://downloads/{id}`, `edl://config`,
  `edl://fleet/nodes`; `resources/templates/list` advertises the download
  template; a missing resource → `-32602` with `data.uri`, never an
  empty `contents`.
- Subscriptions: `subscriptions/listen` accepts `resourcesListChanged`
  and `resourceSubscriptions`; the server sends
  `notifications/subscriptions/acknowledged` first with the subscription
  ID, then `notifications/resources/updated` and
  `notifications/resources/list_changed` on that stream; closing the
  stream cancels; graceful shutdown sends a final response. Streams are
  bounded (count, URIs, mailbox).
- Errors: unknown tool → `-32602`; engine/validation failures → tool
  results with `isError: true`; unknown method → HTTP 404 + `-32601`.

**3. Security**

- Bearer-token auth on every request (custom strategy permitted by the
  specification); missing/invalid → `401` with `WWW-Authenticate`; tokens
  never travel in query strings.
- `Origin` validation (invalid → `403`), loopback bind by default, MCP
  body cap, per-token rate limit, bounded subscriptions, tool-call
  timeouts.
- Validate every tool argument against its schema; sanitize outputs;
  treat annotations as untrusted; audit-log tool calls without argument
  contents.

**4. Config and modules**

- `edl_mcp.*` keys with `EDL_MCP_*` overrides: `enabled` (default
  `false`), `path`, `auth_token` (falls back to `edl_api.auth_token`),
  `allowed_origins`, `max_body`, `rate_limit`, `max_subscriptions`,
  `max_subscription_uris`, `fleet_admin`, `legacy_enabled`.
- New apps: `apps/base/edl_mcp_core` (pure: JSON-RPC codec, `_meta`
  validation, header codec with base64 sentinel, tool/resource
  definitions) and `apps/base/edl_mcp` (behavior: `/mcp` handler,
  dispatch, tools, resources, subscriptions, legacy era). The route is
  mounted in `edl_api` after auth/CORS. No new dependencies.

### Acceptance

- [x] A loopback modern client completes `server/discover`, `tools/list`
      and `tools/call` for every tool, `resources/list`,
      `resources/templates/list`, `resources/read` and
      `subscriptions/listen` (acknowledged first, updates and list changes
      delivered, cancellation works).
- [x] Header/body validation: missing or mismatched
      `MCP-Protocol-Version`/`Mcp-Method`/`Mcp-Name` → 400 + `-32020`;
      base64-sentinel names decode; missing `_meta` → `-32602`;
      unsupported version → `-32022` with `supported`; unknown method →
      404 + `-32601`.
- [x] Transport: notification POST → 202; GET/DELETE → 405; JSON and SSE
      response modes both work; request-scoped streams end with the final
      response.
- [x] A legacy `initialize` client gets a session and completes the
      legacy tool/resource flows while a modern client works concurrently.
- [x] Auth, Origin validation, rate limit and body cap are enforced; fleet
      tools appear only when the fleet is enabled and admin tools stay
      gated.
- [x] Golden vectors for JSON-RPC, headers and `_meta`; `rebar3 eunit`,
      `rebar3 xref` and gitleaks green; README and operations docs updated.

Out of scope: prompts, sampling/elicitation/roots, logging, MCP
extensions (Tasks/Skills/Apps), stdio transport, an OAuth 2.1
authorization server, and the deprecated HTTP+SSE transport.

---

## M13 — Dashboard client: FastAPI + React (✅ local acceptance tests)

**Goal:** a separate client application for humans: a Python FastAPI
backend-for-frontend (credential custody, session auth, SSE fan-out,
fleet-aware aggregation) plus a React SPA (overview, downloads, fleet,
settings, events) consuming only edl's public REST + SSE API. Not part of
the daemon release; MCP is not used for UI data.

Working design and delivery order: [docs/DASHBOARD.md](DASHBOARD.md).
Depends on M4 and M6 (both done); fleet views track M11 and degrade
gracefully without it; M12 is not required.

### Spec

**1. Architecture**

- Browser (React SPA) → FastAPI BFF over HTTPS with an HttpOnly session
  cookie and CSRF token → edl daemon or control plane over REST + SSE,
  with the edl bearer token held server-side.
- The BFF is stateless apart from signed sessions; it shapes UI-friendly
  responses, maps upstream errors and fans out one shared upstream SSE
  subscription to many browsers with bounded per-client queues. edl
  remains the source of truth.
- The SPA is served by the BFF in the default single-container
  deployment; fleet endpoints 503 on a standalone daemon and the UI hides
  fleet views cleanly.

**2. Backend (FastAPI)**

- Python 3.12+, FastAPI, Uvicorn, httpx, Pydantic v2, sse-starlette;
  endpoints for session, downloads (list/add/status/actions/files/limits),
  config, fleet nodes, SSE events, health and version.
- Login with the edl token or a dashboard password; signed HttpOnly
  `SameSite=Strict` sessions; CSRF on every mutation; reverse-proxy
  authentication as an alternative mode.
- Upstream errors mapped to 404/409/400/503, unexpected failures to a
  sanitized 502; rate-limited login and mutations; no tokens in URLs,
  logs or responses.

**3. Frontend (React)**

- React + TypeScript (strict) + Vite, TanStack Query/Router, Tailwind CSS
  v4 + shadcn/ui, Recharts, Zustand, zod + react-hook-form, Vitest +
  Testing Library, Playwright.
- Pages: Overview, Downloads (list/detail/add/actions/files/limits),
  Fleet (nodes, labels, drain/undrain), Settings, Events.
- One SSE hook feeds query invalidation; optimistic pause/resume with
  rollback; loading/empty/error states throughout.
- Design standards: one shared column-track grid per page, equal-size
  cards per row, tables scroll inside their container, drawers go
  full-width on narrow screens, and a responsive sweep at
  1900/1440/1280/1024/768 with no horizontal overflow.

**4. Security and packaging**

- Token custody server-side only; CSP, no inline scripts; loopback/private
  bind by default with TLS at the reverse proxy.
- Separate repository; multi-stage Docker image (Node build → Python
  runtime serving the SPA and API); compose with edl for end-to-end
  tests.

### Acceptance

- [x] A user can log in, add a URL/torrent download, watch live progress,
      pause/resume/remove, manage file priorities and limits, and edit
      global config entirely through the UI.
- [x] Fleet views list nodes, labels and capacity and drain/undrain when
      M11 is enabled; they are hidden cleanly on a standalone daemon.
- [x] Sessions are HttpOnly with CSRF-protected mutations; the edl token
      never appears in browser storage, URLs, logs or the bundle.
- [x] SSE updates arrive without manual refresh; reconnect and recovery
      work after upstream restarts; slow clients do not block others.
- [x] The responsive sweep passes on every page with no horizontal
      overflow; cards share column tracks and equal heights.
- [x] Backend contract tests, frontend component tests and Playwright E2E
      pass; Docker images build; README and docs updated.

Out of scope: download logic, MCP-based UI data, multi-user RBAC, native
mobile apps, and bundling into the edl release.

---

## Spec coverage map

| Spec | Stage |
|---|---|
| BEP-3 core protocol, tracker, peer wire | M1–M2 ✅, hardened in M3 |
| BEP-15 UDP tracker, BEP-20 peer ID, BEP-23 compact peers | M1–M2 ✅ (BEP-15 retransmits in M3) |
| OpenAPI 3.1, CORS, bearer auth, rate limits | M4 |
| HTTP/1.1 ranged GET, chunked, TLS; RFC 959 FTP (REST) | M6 |
| BEP-12 tracker tiers and stalled public discovery | M3, M7 |
| BEP-10 extension protocol | M7 |
| BEP-9 ut_metadata, BEP-11 PEX | M7 |
| BEP-5 DHT + BEP-42 security | M7 |
| eD2k/eMule server + client protocol, AICH, MD4 | M8 (8.1–8.2) final AICH verification only, partial-file recovery open |
| eMule Kad, source exchange, sharing | M8 (8.3) |
| BEP-6 fast extension | M9.1 TCP negotiation, canonical sets and loopback tests |
| BEP-52 BitTorrent v2 / hybrid | M9.2 file trees, dual digests, proof exchange, magnet cache and fallback tested on loopback |
| BEP-17/19 web seeds | M10.1 HTTP ranges and piece requests |
| BEP-7, BEP-15 and BEP-11 IPv6 | M10.2 peer discovery and TCP peer sockets |
| RFC 4217 FTPS | M10.4 explicit control and data TLS, strict TLS 1.2 session ID and TLS 1.3 ticket reuse |
| BEP-32 IPv6 DHT | M10.3 loopback and wire vectors |
| BEP-29 uTP, MSE/PE | M10 opt-in, loopback and encrypted aria2 transfer. Independent negotiation vectors verified |
| eMule credits | M10.7 verified parts, persistent totals and weighted upload queue. Native migration and peer obfuscation tested. Server obfuscation, extended callbacks, Kad reachability and buddy transfer tested on loopback. aMule signed credit transfer passed |
| Fleet control, placement, remote actions and browsing | M11.1–2 loopback, compact restart reconciliation and opt-in encrypted replay for active direct assignments |
| HTTP mirrors, fixed chunks and SHA-256 verification | M11.3a |
| Pinned static HTTP data channel | M11.3b loopback mTLS, manifests, partial availability and opt-out |
| Control-discovered exchange, relay and delegation | M11.3c–4 direct and relayed BitTorrent and ed2k exchange, HTTPS proxy resume, HTTP/FTP/ed2k fetch-back and loss handling |
| MCP server for agent management (2026-07-28, dual-era) | M12 single-node tools, HTTP, subscriptions and legacy sessions. Fleet tools follow the control role and admin flag. |
| Dashboard client: FastAPI BFF + React SPA | M13 separate repository, native standalone, fleet and Compose tests |
