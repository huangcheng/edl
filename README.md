# edl

**edl** is a multi-protocol downloader in Erlang/OTP: BitTorrent (`.torrent`
and magnet), ed2k, HTTP/HTTPS and FTP — one daemon, one API.

The protocols are all "distribution native" — swarms, segmented transfers,
unreliable peers — and so is Erlang: one lightweight process per transfer /
peer / connection, with supervision and fault isolation for free. A crashing
peer never takes down a download; a crashing download never takes down the
daemon.

Headless by design: it runs as a daemon/service and exposes an HTTP API
(REST + Server-Sent Events) so any web GUI — à la
[rclone-web](https://github.com/rclone/rclone-web) — can be built on top.

**Status: walking skeleton, BitTorrent v1 core working end to end**
(announce → connect → handshake → request → verify → write → seed, with
resume-from-disk). ed2k / HTTP / FTP are scaffolded as protocol handlers and
land in upcoming milestones (see [Roadmap](#roadmap)).

Both BitTorrent and the eDonkey Network are required, first-class protocol
families. See [AGENTS.md](AGENTS.md) for the strict conformance rules.

## Architecture

rebar3 umbrella; apps grouped by protocol family (`apps/<group>/<app>`,
discovered via `project_app_dirs`):

```
apps/
├── base/          protocol-agnostic infrastructure
│   ├── edl_core/      hex helpers, event bus (shared basics)
│   ├── edl_engine/    download session, registry, supervision
│   ├── edl_api/       Cowboy REST + SSE (stdlib `json`; only dep: cowboy)
│   └── edl_daemon/    top-level release application
├── bittorrent/    BitTorrent protocol family
│   ├── edl_bt_core/   pure spec layer: bencode (BEP-3), metainfo v1, magnet,
│   │                  wire codec, piece math, HTTP+UDP tracker codecs
│   ├── edl_bt/        behavior: torrent + peer processes, announcer, storage
│   └── edl_bt_dht/    BEP-5 Kademlia + BEP-42: KRPC codec, routing table, node
├── http/          edl_http/   HTTP/HTTPS downloads: ranged segmented transfers
├── ftp/           edl_ftp/    FTP downloads: EPSV/PASV with REST resume
└── ed2k/          edl_ed2k/   eDonkey2000 handler (placeholder, M8)
```

Process model:

```
edl_engine_sup
├── edl_events            pubsub feeding the API's SSE stream
├── edl_engine_session    download registry, engine config, peer id
├── edl_bt_dht_node       BEP-5 DHT node (UDP socket, routing table, lookups); edl_dht.enabled
└── edl_engine_torrent_sup
    └── edl_bt_torrent (×N)  announce loop · piece state · request scheduling
        └── edl_bt_peer (×M)  socket owner, wire codec; monitored, unlinked
```

Fault tolerance: transfers are `temporary` children (a crashing one is
removed, never restart-looped); peers are unlinked and monitored; the
session survives both.

## Requirements

- Erlang/OTP 27+ (developed on OTP 29; uses the stdlib `json` module)
- rebar3

## Build & test

```sh
rebar3 compile
rebar3 eunit        # unit, loopback integration and API tests
rebar3 xref
```

Golden test vectors per BEP (bencode, handshake bytes, message frames,
bitfields, tracker/UDP packets) plus an integration test that downloads a
torrent over loopback TCP from an in-test seeder, verifies every piece, and
re-adds it to prove resume-from-disk.

Agent-oriented build, architecture and safety rules live in
[AGENTS.md](AGENTS.md).

### Secret scanning

Gitleaks scans the full git history in CI on every push and pull request.
A local pre-commit hook scans staged changes.

```sh
# install gitleaks (choose one)
winget install Gitleaks.Gitleaks   # Windows
brew install gitleaks              # macOS
# Linux: download a release binary from https://github.com/gitleaks/gitleaks/releases

# one-time local setup
git config core.hooksPath .githooks

# manual scan of the full history
gitleaks git --config .gitleaks.toml --redact --no-banner --verbose
```

Use `.gitleaksignore` only for verified false positives, with an
explanation; never disable a rule or add a broad allowlist to hide a real
finding.

## Run

```sh
rebar3 shell
1> application:ensure_all_started(edl_daemon).

# release
rebar3 release
_build/default/rel/edl/bin/edl console   # foreground
_build/default/rel/edl/bin/edl start     # daemon (erlsrv on Windows)
```

A systemd unit for Linux lives in `packaging/systemd/`.

The release's start script changes into the release root, so relative
defaults (`./downloads`, `./log`, `./state`) would point into the install
directory: give `EDL_DOWNLOAD_DIR`, `EDL_LOG_DIR` and `EDL_STATE_DIR`
absolute paths (the unit and the Docker image do).

### Live test in Docker

```sh
docker build -f packaging/docker/Dockerfile -t edl:live .
docker run --rm --entrypoint escript edl:live /opt/edl-live/live-test.escript
```

The image builds the release on `erlang:27` and runs it as the `edl`
user; the test boots the daemon inside the container, serves an origin
over loopback from the test process itself, and checks health, `/api/config`,
a 3 MiB HTTP download against its sha256, the SSE stream during the
download, the 409 for a duplicate, a magnet in the `metadata` state,
404/400 answers, that removing a download keeps its data file, and a
clean SIGTERM shutdown. Nothing is published to the host. The same image
runs the daemon when the entrypoint is left alone:

```sh
docker run --rm -p 127.0.0.1:37878:37878 edl:live
```

Inside the container the daemon binds the API on all interfaces so that
the published port reaches it, runs with the DHT node disabled (no
outbound traffic), and sets `edl_api.host_check = loopback` so the
DNS-rebinding `Host` check stays in force on a non-loopback bind: a
browser request whose `Host` is not a loopback name (or in
`edl_api.allowed_hosts`) is refused. Publish the port on the host's
loopback only, and set `EDL_API_TOKEN` if anything beyond that is
exposed.

## Configuration

`apps/base/edl_daemon/config/sys.config`:

| Key | Default | Meaning |
|---|---|---|
| `edl_engine.download_dir` | `"./downloads"` | default download directory |
| `edl_engine.remember_last_dir` | `true` | remember an explicit per-download `dir` as the next default |
| `edl_engine.listen_port` | `6881` | BT listen port (0 = ephemeral; actual port is advertised) |
| `edl_engine.max_peers_per_torrent` | `30` | BT peer connection cap |
| `edl_engine.upload_slots` | `4` | BT upload slots used by the choking algorithm |
| `edl_engine.state_dir` | `"./state"` | resume state for URL downloads |
| `edl_engine.http_connections` | `4` | segmented HTTP/HTTPS connections |
| `edl_engine.https_ca_file` | unset | extra CA bundle (PEM or DER) trusted on top of the host's store for HTTPS downloads and tracker announces |
| `edl_engine.allowed_dirs` | `[]` | directories `download_dir` and the API `dir` option may write to (paths are normalised, so `..` cannot escape); empty = unrestricted |
| `edl_engine.max_download_rate` | `0` | global download limit in KiB/s (0 = unlimited); applies to downloads added after a change |
| `edl_engine.max_upload_rate` | `0` | global upload limit in KiB/s (0 = unlimited; BitTorrent); applies to downloads added after a change |
| `edl_dht.enabled` | `true` | run a BitTorrent DHT node (BEP-5/42): trackerless peer discovery for non-private torrents |
| `edl_dht.port` | `edl_engine.listen_port` | UDP port of the DHT node (0 = ephemeral; falls back to an ephemeral port when busy) |
| `edl_dht.bootstrap` | `router.bittorrent.com:6881`, `router.utorrent.com:6881`, `dht.transmissionbt.com:6881` | routers contacted when the routing table is thin |
| `edl_dht.external_ip` | unset | the node's public IPv4 address: the node ID is generated per BEP-42 for it (persisted under `state_dir`). Unset means a random ID until three DHT responders agree on the address (BEP-42 `ip` field), when a compliant ID is generated; strict public nodes may ignore a random ID until then |
| `edl_api.ip` | `{127,0,0,1}` | API bind address |
| `edl_api.port` | `37878` | API port (outside common ephemeral ranges) |
| `edl_api.host_check` | `auto` | DNS-rebinding `Host` check for browser requests: `auto` enforces it only on a loopback bind, `loopback` on any bind (containers binding `0.0.0.0` behind a loopback-published port), `off` never; `edl_api.allowed_hosts` still applies when set |
| `edl_api.max_body` | `20000000` | maximum request body bytes; larger uploads get 413 |
| `edl_api.auth_token` | unset | when set, all `/api/*` routes except `/api/health` require `Authorization: Bearer <token>`; SSE also accepts `?token=`. A value of any other type than string/binary refuses every request |
| `edl_api.cors_origins` | `[]` | browser origins allowed to use the API from another site (exact match, or `"*"`); empty = same-origin only. Allow-listed origins may also mutate |
| `edl_api.allowed_hosts` | `[]` | Host names a browser request may carry; empty = `localhost`, `127.0.0.1`, `::1` when the listener is on loopback, any when it is not. Set it for a reverse proxy |
| `edl_daemon.log_dir` | `"./log"` | rotating log directory |
| `edl_daemon.log_level` | `info` | logger level |

Environment variables override these at startup: `EDL_DOWNLOAD_DIR`,
`EDL_LISTEN_PORT`, `EDL_MAX_PEERS_PER_TORRENT`, `EDL_UPLOAD_SLOTS`,
`EDL_ALLOWED_DIRS`, `EDL_MAX_DOWNLOAD_RATE`, `EDL_MAX_UPLOAD_RATE`,
`EDL_REMEMBER_LAST_DIR`, `EDL_STATE_DIR`, `EDL_HTTP_CONNECTIONS`, `EDL_HTTPS_CA_FILE`,
`EDL_DHT_ENABLED`, `EDL_DHT_PORT`, `EDL_DHT_EXTERNAL_IP`,
`EDL_DHT_BOOTSTRAP` (comma-separated `host:port`),
`EDL_API_IP`, `EDL_API_PORT`, `EDL_API_HOST_CHECK`,
`EDL_API_ALLOWED_HOSTS` (comma-separated), `EDL_API_TOKEN`,
`EDL_API_CORS_ORIGINS`, `EDL_API_MAX_BODY`, `EDL_LOG_DIR`, `EDL_LOG_LEVEL`.
See [docs/operations.md](docs/operations.md) for service installation and
remote-console usage.

### Download folders

Every download accepts an optional `dir` (`POST /api/downloads` JSON or the
engine `dir` option), so a client can let the user choose a folder for each
task. When `dir` is omitted, the current `download_dir` is used. If
`edl_engine.remember_last_dir` is `true` (the default), an explicitly chosen
folder becomes the new default for the next task; set it to `false` to keep
using the configured default. `GET`/`PATCH /api/config` reads and updates
`download_dir` and `remember_last_dir` at runtime.

> ⚠️ The API runs **without authentication by default** — keep it on
> loopback, set `edl_api.auth_token`, or put it behind a trusted reverse
> proxy. Browser-originated requests are CSRF-checked (same-origin or
> `cors_origins`-listed only) and, on a loopback listener, must carry a
> loopback `Host` (DNS-rebinding defence; declare a proxy in
> `allowed_hosts`).

## HTTP API

Protocol-neutral: everything is a *download*; the `protocol` field says
which handler owns it.

| Method | Path | Description |
|---|---|---|
| GET | `/api/health` | liveness probe |
| GET | `/api/openapi.json` | OpenAPI 3.1 description |
| GET/PATCH | `/api/config` | download folder and global bandwidth limits (KiB/s; 0 = unlimited; applies to downloads added afterwards) |
| GET | `/api/downloads` | list all downloads with status (503 when the engine is down) |
| POST | `/api/downloads` | add a download (JSON below, raw `.torrent` body, or a magnet link); 409 when it already exists |
| GET/PATCH | `/api/downloads/:id` | status / per-download limits (`download_limit`, `upload_limit`; omitted keys keep their value; `upload_limit` is BitTorrent only) |
| DELETE | `/api/downloads/:id` | remove download (files are kept; URL resume state is dropped) |
| GET/PATCH | `/api/downloads/:id/files` | BitTorrent file priorities (`skip`/`low`/`normal`/`high`) |
| POST | `/api/downloads/:id/pause` | pause |
| POST | `/api/downloads/:id/resume` | resume |
| GET | `/api/events` | Server-Sent Events stream |

Add a BitTorrent download:

```sh
# JSON: base64 .torrent
curl -X POST http://127.0.0.1:37878/api/downloads \
     -H 'Content-Type: application/json' \
     -d '{"torrent": "<base64>", "dir": "/path/to/downloads"}'

# or the raw .torrent file
curl -X POST http://127.0.0.1:37878/api/downloads \
     -H 'Content-Type: application/x-bittorrent' \
     --data-binary @file.torrent

# or a URL (HTTP/HTTPS or FTP)
curl -X POST http://127.0.0.1:37878/api/downloads \
     -H 'Content-Type: application/json' \
     -d '{"url": "https://example.com/file.zip", "dir": "/path/to/downloads"}'
```

Optional `"peers": [["1.2.3.4", 6881]]` seeds explicit BitTorrent peers.

Magnet links (BitTorrent v1) start a download without a `.torrent`:
`{"magnet": "magnet:?xt=urn:btih:..."}` (or `"url"` set to the magnet).
The metadata is fetched from peers over the extension protocol (BEP-10 /
BEP-9 ut_metadata), verified against the info hash, cached in the state
directory and then downloaded like any torrent. Until it arrives the
download is in state `metadata` with `metadata_have` / `metadata_pieces`
progress; peers come from the magnet's `tr` trackers, `x.pe` addresses,
the DHT (BEP-5, when `edl_dht.enabled`) and the `peers` option.

`id` is the lowercase hex info_hash for BitTorrent, or the SHA-1 hex of the
canonical URL (scheme/host lower-cased, default port and fragment dropped)
for HTTP/HTTPS/FTP, so spellings of one resource share one download. URL
downloads stream to disk chunk by chunk, honour the download rate limit,
follow redirects (up to httpc's limit of four; a loop is an error), take
chunked bodies of unknown length in one stream, and re-probe on resume (a
changed size/ETag restarts from zero). The file name comes from the
`filename` option, else the response's `Content-Disposition` (`filename*`
over `filename`), else the URL's last path component; it is always reduced
to a plain path component, and a resumed download keeps its path.

Events (SSE) — why SSE instead of WebSocket or WebRTC: the push traffic is
strictly server→client; commands are plain REST request/response, so a
bidirectional channel buys nothing. `EventSource` gives free auto-reconnect,
and you can debug it with `curl -N`:

```sh
curl -N http://127.0.0.1:37878/api/events
# data: {"type":"download_added","id":"...","protocol":"bittorrent"}
# data: {"type":"state_changed","id":"...","state":"downloading",...}
# data: {"type":"piece_completed","id":"...","piece":7}
# data: {"type":"download_completed","id":"...","protocol":"bittorrent",...}
# data: {"type":"download_removed","id":"...","reason":"removed"}
# every protocol emits download_added / state_changed / download_completed
```

## Protocol / BEP coverage

| Area | Status |
|---|---|
| BEP-3 core protocol (metainfo, tracker, peer wire) | ✅ |
| BEP-23 compact tracker peer lists | ✅ |
| BEP-15 UDP tracker protocol | ✅ |
| BEP-20 peer ID conventions (`-ED0001-…`) | ✅ |
| Magnet URI parsing (v1 xt) | ✅ |
| BEP-5 / BEP-42 DHT + security | ✅ trackerless peer discovery; the node ID follows the external address once three responders agree on it |
| BEP-10 extension protocol · BEP-9 ut_metadata | ✅ magnet-only downloads from tracker/seed peers |
| BEP-11 PEX | ✅ once a minute per peer, seed flag, never for private torrents |
| BEP-6 fast extension · BEP-52 BitTorrent v2 | ⬜ M9 |
| HTTP/HTTPS downloads | ✅ M6 (streamed, segmented, resume, redirects, chunked, Content-Disposition; no web seeds) |
| FTP downloads | ✅ M6 (EPSV/PASV, REST resume, rate limit) |
| ed2k (server + Kad) | ⬜ M8 |

Spec-alignment strategy: golden test vectors per BEP (byte-exact codecs)
plus an in-test seeder for wire-level interop; interop runs against real
clients (e.g. transmission-daemon) are planned for CI.

## Current limitations (honest list)

- The DHT node ID is random until `edl_dht.external_ip` is set or three
  DHT responders agree on the node's public address (BEP-42 `ip` field);
  strict public nodes may ignore a random ID until then.
  Fast-extension codecs are present but not wired into transfers.
- **ed2k has link/hash codecs only**; the server, peer, Kad and transfer
  layers are not implemented yet (M8).
- **BEP-52 BitTorrent v2 / hybrid is not implemented** (M9).
- **Single node only**: there is no control plane or device fleet yet
  (M11); each daemon runs independently.
- **No MCP server yet**: agents must use the REST API (M12).
- **No dashboard yet**: humans use the REST API directly (M13).
- **HTTPS to origins/tracker needs a system CA store**; without one the
  request fails instead of running unverified.
- **Add returns immediately**: file layout creation and resume hash-checking
  run in the background (`state: "checking"` until it finishes; a failed
  check is reported as `state: "error"` and retried by `resume`).
- **Resume re-hashes files** at startup (no fast-resume state file yet).
- **Bandwidth limits apply to new downloads** when changed globally; use the
  per-download endpoint for running ones. Upload limits are BitTorrent only.
- **API without TLS**: terminate TLS at a reverse proxy for remote use.
- **Windows service**: scripts are provided in `packaging/windows/`; verify
  on a real Windows host before deployment.

## Roadmap

Detailed stage plans, specs and acceptance criteria:
**[docs/ROADMAP.md](docs/ROADMAP.md)**.

1. ✅ **M1-2 walking skeleton** — BT v1 codecs, trackers, peer wire,
   download/verify/store/resume, REST+SSE, release.
2. ✅ **M3 BitTorrent hardening** — inbound listener, choke/interest,
   rarest-first + endgame, async upload serving, concurrency fixes.
3. ✅ **M4 API maturity** — bearer auth, OpenAPI 3.1, CORS, bandwidth and
   file-selection endpoints.
4. ✅ **M5 daemon packaging** — systemd, Windows service scripts, logging,
   env config, remote attach docs.
5. ✅ **M6 HTTP/HTTPS + FTP** — ranged GET with resume, segmented downloads,
   passive-mode FTP with progress; `{"url": ...}` API.
6. **M7 DHT + magnet** — BEP-5/42 DHT, BEP-10 extension protocol,
   BEP-9 ut_metadata, BEP-11 PEX; magnet-only downloads.
7. **M8 ed2k** — link/hash codecs, server + peer wire downloads, Kad,
   source exchange, sharing.
8. **M9 BitTorrent extras** — BEP-6 fast extension, BEP-52 v2/hybrid.
9. **M10 optional** — uTP, MSE/PE encryption, web seeds, IPv6, ed2k extras.
10. **M11 distributed fleet** — control plane + nodes over an authenticated
    mTLS control mesh, task placement per device, fleet-private piece
    exchange with a relay fallback, delegated egress (HTTP/HTTPS proxy,
    verified fetch-back). Design: [docs/FLEET.md](docs/FLEET.md).
11. **M12 MCP server** — agent management over MCP 2026-07-28 (Streamable
    HTTP, dual-era legacy support): download/config/fleet tools,
    `edl://` resources and subscription streams. Design:
    [docs/MCP.md](docs/MCP.md).
12. **M13 dashboard client** — separate FastAPI backend-for-frontend +
    React SPA for human management (downloads, fleet, settings, live
    events). Design: [docs/DASHBOARD.md](docs/DASHBOARD.md).

## Development notes

- Protocol spec layers (`edl_bt_core`) stay pure — no I/O, no clocks — so
  every codec is golden-vector testable; side effects live in behavior apps
  (`edl_bt`).
- `info_hash` is computed over the **exact byte span** of the `info` dict in
  the source `.torrent` (never a re-encode), per BEP-3.
- Path components from metainfo are sanitized (no `..`, separators, or
  NUL) before touching the filesystem.
- Dependencies: only `cowboy` (pulls `ranch`/`cowlib`). JSON uses the
  OTP 27+ stdlib `json` module.
