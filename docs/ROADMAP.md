# edl development plan

Stage-by-stage specs for the milestones in [README § Roadmap](../README.md#roadmap).
The README is the index; this file is the contract for each stage: scope,
protocol requirements, module work, concurrency rules and acceptance
criteria.

Status: ✅ done · 🚧 next · ⬜ planned · 💤 optional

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

## M3 — BitTorrent hardening (🚧 next)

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

**2. Choking and interest**

- Per-peer half-state tracked explicitly: `am_choking`, `am_interested`,
  `peer_choking`, `peer_interested`; per-peer byte counters and rolling
  20 s rates.
- Upload-slot algorithm re-evaluated every 10 s: keep `upload_slots`
  (default 4) peers unchoked — when leeching rank interested peers by
  bytes downloaded from them, when seeding rank by bytes they downloaded
  from us (random tie-break). One optimistic slot rotates every 30 s over
  choked interested peers. Everyone else interested gets `choke`; choking
  drops that peer's queued requests and frees its slots in `active`.
- Requests are served only while `am_choking = false`.
- Interest messages only on change: `interested` when the peer has a piece
  we lack, `not_interested` otherwise (including when seeding).

**3. Piece scheduling**

- Selection moves into a pure `edl_bt_select` module: rarest-first over
  availability across unchoked peers (only pieces the peer advertises,
  random tie-break), unfinished pieces before new pieces, at most
  `max_active = 6` open pieces per torrent.
- Endgame when the remaining missing blocks <= 32: duplicate the last
  requests across peers; on first receipt send `cancel` to the other
  requesters; tolerate duplicate `piece` messages.
- Honour `max_outstanding = 32` per peer; incoming `cancel` removes a
  still-queued upload request.

**4. Upload serving**

- Per-peer FIFO request queue (cap 250; will follow the peer's `reqq`
  from M7); validate index/have/bounds/length (<= 16 KiB) and ignore
  violations; queued requests are cancellable.
- Reads are asynchronous: `edl_bt_storage` becomes a per-torrent
  `gen_server` owning file descriptors; the torrent sends
  read/write/hash-check requests and receives results as messages. The
  coordinator never blocks on disk.
- If a piece fails hash verification on disk, clear `have` for it, log,
  and let it be re-requested.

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
  (max 2), BEP-15 retransmit schedule (15 · 2^n s, max 8 tries).
- `edl_bt_peer` batches all messages decoded from one TCP read into one
  `{peer_msgs, Pid, [Msg]}` message to the torrent.

### Acceptance

- [ ] Two edl instances over loopback (in-test seeder + leecher): inbound
      handshake → download → verify → seed; resume after restart works.
- [ ] Unit tests: rarest-first ordering, endgame duplication + cancel,
      choke/unchoke rotation (deterministic clock), slot accounting,
      invalid request handling.
- [ ] `add` of a large torrent returns immediately (`checking` in status)
      and `GET /api/downloads` answers while hashing runs.
- [ ] A tracker that raises/times out does not stop later announces.
- [ ] Peer churn loop: no leaked peer processes or timers; mailbox bounded.
- [ ] `rebar3 eunit` and `rebar3 xref` green.

Out of scope: rate limits and API changes (M4), extension protocol / DHT /
PEX (M7), encryption (M10).

---

## M4 — API maturity (⬜)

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
  HTTP/FTP/ed2k workers use the same limiter API.

**File selection (BitTorrent)**

- `GET /api/downloads/:id/files` →
  `{"files":[{"index":0,"path":"...","length":n,"priority":"normal"}]}`.
- `PATCH /api/downloads/:id/files` with
  `{"files":[{"index":1,"priority":"skip"}]}` — partial update, returns
  the new list. Priorities: `skip | low | normal | high`.
- A piece is skipped only if every file it overlaps is `skip`; boundary
  pieces shared with a selected file stay selected. Changes apply only to
  blocks not yet requested; un-skipping resumes immediately. Piece↔file
  mapping is pure logic in `edl_bt_metainfo`.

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

- [ ] 401/200 matrix for REST and SSE; health stays open; constant-time
      comparison.
- [ ] CORS preflight test; no CORS headers when the list is empty.
- [ ] Rate limiter unit tests with a fake clock; integration: capped
      transfer stays within ±10 % of the cap; 0 = unlimited.
- [ ] File selection: skipping one file of a multi-file torrent avoids its
      exclusive pieces, boundary pieces still fetched, live toggle works.
- [ ] `GET`/`PATCH /api/config` round-trip and validation.
- [ ] OpenAPI covers all routes; README endpoint table updated.

---

## M5 — Daemon packaging (⬜)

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

- `vm.args`: `-sname edl`, cookie sourced from a file with restrictive
  permissions; `bin/edl ping`, `remote_console`, `stop` documented.
- `docs/operations.md`: install paths, service management, drop-in for
  extra writable dirs, log locations, data layout, upgrade/rollback,
  remote console.

### Acceptance

- [ ] `systemd-analyze verify` on the unit in a CI job; a Linux job starts
      the release, hits `/api/health`, stops it.
- [ ] Windows service install/start/stop/uninstall verified manually and
      documented.
- [ ] Log file created, rotated at the configured size, level honored;
      crash dump lands in log dir.
- [ ] Eunit tests for `edl_config` env precedence; README config table
      matches the code.
- [ ] Ping/remote_console/stop work against a running release.

---

## M6 — HTTP/HTTPS + FTP (⬜)

**Goal:** URL-based downloads with resume and segmentation, and a generic
protocol layer so `{"url": ...}` works for http, https, ftp (and ed2k once
M8 lands).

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
  (redirects ≤ 5, relative resolution), `Content-Disposition` filename,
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
  retry with exponential backoff (1 s base, ×2, cap 30 s, 5 tries,
  jitter), re-requesting only the missing suffix.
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

- [ ] In-test HTTP server covers plain GET, ranged 206, chunked,
      redirects, `Content-Disposition`, ETag, and a range-ignoring server:
      full download, segmented download, kill-and-resume in each mode,
      stale validator restarts cleanly, pause/resume.
- [ ] HTTPS test with a local CA: `verify_peer` on, untrusted cert rejected.
- [ ] In-test minimal FTP server (login, TYPE I, SIZE, EPSV/PASV, REST,
      RETR): download, resume, pause/resume.
- [ ] `POST /api/downloads {"url": ...}` for http/https/ftp works; status
      and SSE carry the right `protocol`; duplicate URL → 409; bad scheme
      → 400.
- [ ] A slow/stalled download does not block API or other downloads.
- [ ] `rebar3 eunit`, `rebar3 xref` green.

---

## M7 — DHT + magnet (BEP-5/42, BEP-10, BEP-9, BEP-11) (⬜)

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
  addresses; `ws` stored for M10; `btmh` rejected until M9.

**PEX (BEP-11)**

- Extension `ut_pex`; exchange `added`/`dropped` (and `added.f` flags),
  50 entries max per message, minimum interval 60 s; incoming peers pass
  through `maybe_connect` (dedupe, `max_peers`).
- Disabled entirely for `private => true` torrents.

**DHT (BEP-5 + BEP-42)**

- App `edl_bt_dht` under `edl_engine_sup`; config `edl_dht.enabled`
  (default true), `edl_dht.port` (default: the BT listen port), bootstrap
  nodes (default `router.bittorrent.com:6881`, `router.utorrent.com:6881`,
  `dht.transmissionbt.com:6881`).
- Pure: `edl_bt_krpc` (bencode KRPC: ping, find_node, get_peers,
  announce_peer, errors; compact node info 26 bytes) and
  `edl_bt_dht_table` (160-bit XOR metric, bucket size 8, splitting,
  closest-K, refresh).
- `edl_bt_dht_node`: routing table, transaction table (timeout 2 s with
  one retry, α = 3, K = 8), iterative lookup, token = truncated
  SHA-1(secret ‖ IP) with secret rotation every 5 min (accept previous),
  node ID per BEP-42 (IPv4: first 21 bits of SHA-1(ip) fixed + random;
  IPv6: random), persisted in the state dir.
- Torrent integration: non-private torrents do periodic `get_peers`
  (start + before announces) and `announce_peer` with the listen port and
  token; answer `get_peers` for active torrents with connected peers and a
  token; `announce_peer` feeds a TTL peer cache used by `maybe_connect`.
  Private torrents perform no DHT lookups/announces; a magnet that turns
  out private stops DHT use.

### Acceptance

- [ ] Golden vectors: extended handshake, ut_metadata request/data/reject,
      PEX messages, KRPC ping/find_node/get_peers/announce_peer, compact
      node info.
- [ ] Loopback DHT cluster (3 nodes): bootstrap, get_peers finds the
      announcing peer, announce_peer token enforced, table split/closest.
- [ ] In-test peer serving metadata: magnet → verified metadata →
      download completes; hash mismatch rejected; cache reused after
      restart.
- [ ] PEX added/dropped exchange; private torrent sends no PEX and makes
      no DHT queries.
- [ ] Trackerless magnet download through loopback DHT + test peer.
- [ ] Magnet add via API; state transitions visible over SSE.

---

## M8 — ed2k (⬜)

**Goal:** eDonkey2000/eMule protocol family as first-class downloads:
server + direct peer transfers, Kad sources, source exchange, sharing.

New pure app `apps/ed2k/edl_ed2k_core` mirroring `edl_bt_core`; behavior
app `apps/ed2k/edl_ed2k` replaces the placeholder module.

### 8.1 Codecs and hashing (offline)

- `edl_ed2k_link`: parse/encode file links
  (`ed2k://|file|name|size|md4root|/` plus optional `h=` AICH root, `p=`,
  sources) and server links (`ed2k://|server|ip|port|/`); reject malformed
  and path-hostile names.
- `edl_ed2k_hash`: part size 9,728,000 bytes; per-part MD4 (16 B); root =
  MD4(concat part hashes); AICH SHA-1 tree with 184,320-byte blocks and
  part hashes; incremental hashing for resume; known-answer vectors plus
  self-consistency tests.
- `edl_ed2k_wire`: eD2k TCP framing — protocol byte (`0xE0` eDonkey,
  `0xC5` eMule, `0xD4` zlib-packed), opcode byte, 4-byte little-endian
  length — with codecs for the messages M8 uses: server login/reject/
  ID-change/offers/source-request/found-sources/callback; client hello/
  file-request/file-answer/hashset-request/hashset/request-parts/
  sending-parts/queue-rank/end-of-download; source exchange. Message
  constants verified against the eMule protocol reference while
  implementing.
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
  blocks per source (default 3); verifies parts (MD4, plus AICH when
  available) before marking; writes through a per-download storage worker.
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

- [ ] Known-answer tests for link parsing, MD4 part/root hash, AICH tree,
      wire framing, Kad codec.
- [ ] In-test ed2k server + two edl peers over loopback: download, queue
      wait, resume after restart, corrupted part rejected and re-requested.
- [ ] Loopback Kad cluster (3 nodes): publish source → find sources.
- [ ] API add via ed2k link; status/pause/resume/remove; SSE events.
- [ ] `rebar3 eunit`, `rebar3 xref` green.

Out of scope: eMule credits, native `.part.met` import/export, protocol
obfuscation, NAT traversal (M10).

---

## M9 — BitTorrent extras: BEP-6 + BEP-52 (⬜)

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

### 9.2 BitTorrent v2 / hybrid (BEP-52)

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

- [ ] Golden vectors for fast messages; v2 info-hash, file tree, piece
      layers, Merkle proofs, hash request/hashes/reject.
- [ ] Hybrid metainfo parses with both hashes; v2-only metainfo parses.
- [ ] In-test v2 seeder/leecher completes a download using hash requests;
      hybrid interoperates over both swarms.
- [ ] v2 magnet metadata fetch works; `btmh` accepted.
- [ ] `rebar3 eunit`, `rebar3 xref` green.

---

## M10 — Optional transports and extras (💤)

- **uTP (BEP-29):** transport behaviour for peer connections
  (`tcp | utp`); LEDBAT congestion control, framing/ack/timeout state
  machine; outbound attempts then TCP fallback.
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
  obfuscation, firewall check, NAT traversal.
- **FTPS:** AUTH TLS for the FTP client.

---

## Spec coverage map

| Spec | Stage |
|---|---|
| BEP-3 core protocol, tracker, peer wire | M1–M2 ✅, hardened in M3 |
| BEP-15 UDP tracker, BEP-20 peer ID, BEP-23 compact peers | M1–M2 ✅ (BEP-15 retransmits in M3) |
| OpenAPI 3.1, CORS, bearer auth, rate limits | M4 |
| HTTP/1.1 ranged GET, chunked, TLS; RFC 959 FTP (REST) | M6 |
| BEP-10 extension protocol | M7 |
| BEP-9 ut_metadata, BEP-11 PEX | M7 |
| BEP-5 DHT + BEP-42 security | M7 |
| eD2k/eMule server + client protocol, AICH, MD4 | M8 (8.1–8.2) |
| eMule Kad, source exchange, sharing | M8 (8.3) |
| BEP-6 fast extension | M9 (9.1) |
| BEP-52 BitTorrent v2 / hybrid | M9 (9.2) |
| BEP-29 uTP, MSE/PE, BEP-17/19 web seeds, IPv6 | M10 💤 |
