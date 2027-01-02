# edl

**edl** is a multi-protocol downloader in Erlang/OTP: BitTorrent (`.torrent`
and magnet), ed2k, HTTP/HTTPS and FTP/FTPS — one daemon, one API.

The protocols are all "distribution native" — swarms, segmented transfers,
unreliable peers — and so is Erlang: one lightweight process per transfer /
peer / connection, with supervision and fault isolation for free. A crashing
peer never takes down a download; a crashing download never takes down the
daemon.

Headless by design: it runs as a daemon/service and exposes an HTTP API
(REST + Server-Sent Events) so any web GUI — à la
[rclone-web](https://github.com/rclone/rclone-web) — can be built on top.

BitTorrent v1, v2 and hybrid torrents, HTTP/HTTPS and FTP/FTPS support end-to-end downloads.
The ed2k implementation supports direct IPv4 file transfers, server
discovery, source exchange and opt-in Kad source discovery. See
[limitations](#current-limitations-honest-list) before enabling sharing.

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
│   ├── edl_bt_core/   pure spec layer: bencode (BEP-3), metainfo v1/v2, magnet,
│   │                  wire codec, piece math, HTTP+UDP tracker codecs
│   ├── edl_bt/        behavior: torrent + peer processes, announcer, storage
│   └── edl_bt_dht/    BEP-5 Kademlia + BEP-42: KRPC codec, routing table, node
├── http/          edl_http/   HTTP/HTTPS downloads: ranged segmented transfers
├── ftp/           edl_ftp/    FTP/FTPS downloads with REST resume
└── ed2k/
    ├── edl_ed2k_core/  links, hashing, eDonkey/eMule and Kad2 codecs
    └── edl_ed2k/       transfers, servers, sharing and Kad source lookup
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
the published port reaches it. DHT is enabled for public torrents by
default. Set `EDL_DHT_ENABLED=false` to disable it. The image sets
`edl_api.host_check = loopback` so the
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
| `edl_bt.utp` | `false` | Prefer uTP for peers advertising it via PEX. If the shared IPv4 UDP port is busy, edl logs a warning and disables uTP for that run. TCP remains available. |
| `edl_engine.encryption` | `disabled` | Peer obfuscation mode, one of `disabled`, `enabled` or `required` |
| `edl_bt.listen_ipv6` | `true` | Also listen on IPv6 when available. Both families share the pending handshake and torrent peer caps. uTP falls back to IPv4-only when the shared IPv6 UDP port is busy or IPv6 is unavailable. |
| `edl_bt.web_seeds` | `true` | Allow HTTP(S) web seeds from metainfo and public magnets |
| `edl_ftp.starttls` | `false` | Request an optional TLS upgrade for `ftp://` URLs. Use `ftps://` to require encryption |
| `edl_engine.max_peers_per_torrent` | `30` | BT peer connection cap |
| `edl_engine.upload_slots` | `4` | BT upload slots used by the choking algorithm |
| `edl_engine.state_dir` | `"./state"` | resume state for URL downloads |
| `edl_engine.http_connections` | `4` | segmented HTTP/HTTPS connections |
| `edl_engine.https_ca_file` | unset | extra CA bundle (PEM or DER) trusted on top of the host's store for HTTPS, FTPS and tracker announces |
| `edl_engine.allowed_dirs` | `[]` | directories `download_dir` and the API `dir` option may write to (paths are normalised, so `..` cannot escape); empty = unrestricted |
| `edl_engine.max_download_rate` | `0` | global download limit in KiB/s (0 = unlimited); applies to downloads added after a change |
| `edl_engine.max_upload_rate` | `0` | global upload limit in KiB/s (0 = unlimited; BitTorrent); applies to downloads added after a change |
| `edl_ed2k.listen_port` | `0` | TCP port, also UDP when Kad is enabled. Zero disables public inbound sockets |
| `edl_ed2k.servers` | `[]` | list of `{Host, Port}` pairs for server discovery with a nonzero listen port |
| `edl_ed2k.shared_dir` | unset | optional binary directory to index for uploads when listening |
| `edl_ed2k.server_obfuscation` | `false` | Require stream negotiation on all configured server ports |
| `edl_ed2k.kad_firewall_checks` | `false` | Check TCP listener reachability and enable Kad callbacks |
| `edl_ed2k.kad_udp_helper` | `[]` | One TCP endpoint outside the routing table, or `auto` to select a fresh Kad helper |
| `edl_ed2k.kad_buddy` | `disabled` | `request` a callback relay or `serve` one after reachability checks |
| `edl_ed2k.secure_ident_file` | unset | dedicated aMule-format identity for signed credit accounting |
| `edl_ed2k.obfuscation` | `false` | eMule peer stream negotiation for clients with known hashes |
| `edl_ed2k.credits` | `true` | weight waiting time by verified contributions when listening |
| `edl_ed2k.upload_slots` | `10` | simultaneous upload slots (1–1000) |
| `edl_ed2k.max_inflight_blocks` | `3` | per-source pending block cap |
| `edl_ed2k.kad_enabled` | `false` | enable UDP Kad2 direct sources with a nonzero listen port |
| `edl_ed2k.kad_keywords` | `false` | also publish completed filenames to Kad for keyword lookup |
| `edl_ed2k.kad_bootstrap` | `[]` | list of `{Host, Port}` pairs for Kad bootstrap |
| `edl_dht.enabled` | `true` | run a BitTorrent DHT node (BEP-5/42): trackerless peer discovery for non-private torrents |
| `edl_engine.native_dht` | `true` | portable native worker DHT setting since v0.8.7, including workers updated through Fleet |
| `edl_dht.ipv6` | `true` | Run a second BEP-32 node when IPv6 listening is enabled and a global IPv6 address is available. Separate BEP-42 IDs persist in `dht.id` and `dht6.id`. |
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
`EDL_LISTEN_PORT`, `EDL_ENCRYPTION`, `EDL_BT_UTP`, `EDL_BT_LISTEN_IPV6`, `EDL_BT_WEB_SEEDS`, `EDL_FTP_STARTTLS`,
`EDL_MAX_PEERS_PER_TORRENT`, `EDL_UPLOAD_SLOTS`,
`EDL_ALLOWED_DIRS`, `EDL_MAX_DOWNLOAD_RATE`, `EDL_MAX_UPLOAD_RATE`,
`EDL_REMEMBER_LAST_DIR`, `EDL_STATE_DIR`, `EDL_HTTP_CONNECTIONS`, `EDL_HTTPS_CA_FILE`,
`EDL_ED2K_LISTEN_PORT`, `EDL_ED2K_SERVERS`, `EDL_ED2K_SHARED_DIR`,
`EDL_ED2K_OBFUSCATION`, `EDL_ED2K_SERVER_OBFUSCATION`, `EDL_ED2K_CREDITS`, `EDL_ED2K_UPLOAD_SLOTS`, `EDL_ED2K_MAX_INFLIGHT_BLOCKS`,
`EDL_ED2K_KAD_ENABLED`, `EDL_ED2K_KAD_FIREWALL_CHECKS`, `EDL_ED2K_KAD_UDP_HELPER` (`auto` or TCP `host:port`),
`EDL_ED2K_KAD_BUDDY`, `EDL_ED2K_SECURE_IDENT_FILE`,
`EDL_ED2K_KAD_KEYWORDS`, `EDL_ED2K_KAD_BOOTSTRAP` (both ed2k endpoint lists
use comma-separated `host:port` entries),
`EDL_BT_FAST_RESUME`, `EDL_DHT_ENABLED`, `EDL_DHT_IPV6`, `EDL_DHT_PORT`, `EDL_DHT_EXTERNAL_IP`,
`EDL_DHT_BOOTSTRAP` (comma-separated `host:port` or `[IPv6]:port`),
`EDL_API_IP`, `EDL_API_PORT`, `EDL_API_HOST_CHECK`,
`EDL_API_ALLOWED_HOSTS` (comma-separated), `EDL_API_TOKEN`,
`EDL_API_CORS_ORIGINS`, `EDL_API_MAX_BODY`, `EDL_LOG_DIR`, `EDL_LOG_LEVEL`.
See [docs/operations.md](docs/operations.md) for service installation and
remote-console usage.

### Peer networks

Open **Download details → Peer network** for BitTorrent or ed2k.
On public torrents, the worker keeps up to 50 unused tracker addresses
and 50 DHT addresses. With room for more peers, it searches again after
about a minute without a requested block or a verified piece. This also
covers connected peers that keep the worker choked. Repeated searches
back off to five minutes. The worker respects tracker minimum intervals
and uses the torrent's existing trackers. Extra DHT lookups do not publish
extra announcements. Private torrents keep their existing tracker policy.

The optional BitTorrent `discovery` object includes `tracker_peers` and
`dht_peers` (addresses returned by each source, null before a response),
`attempts` and `handshake_failures` (outbound attempts and failures before
handshake completion since start or resume), and `next_retry` (seconds
until the next early search is eligible, null when inactive). The worker
checks eligibility every 15 seconds. An address may appear in both sources.

Worker 0.8.10 adds `discovery.failures` with counts for `timeout`, `refused`,
`unreachable`, `closed`, `protocol` and `other`. Each failed attempt counts
once, using the final cause after transport fallback. `discovery.rotations`
counts idle connections retired to make room for new peers. Older workers
and controllers can still exchange the original discovery summary.

Worker 0.8.17 adds metadata-first torrent review, selective output and
negotiated Erlang control messages. Update the controller first. Older
workers stay connected using JSON and require an update before reviewing
new torrents in the dashboard.

Worker 0.8.16 continues a stalled public torrent's tracker search even
when the last tracker replied successfully. Each early search can try one
unused URL in the torrent's tier order. It respects per-tracker minimum
intervals and keeps the regular announce scheduled if the backup fails.
This does not add trackers or change private torrent discovery.

The optional BitTorrent `discovery.health` object contains counters only.

| Field | Meaning |
| --- | --- |
| `tracker_fallbacks`, `fallback_failures` | Backup attempts during stalls and failed backup requests since start or resume |
| `dht_queries`, `dht_replies` | Initial queries sent and successful replies in the latest lookup, summed across reporting address families. Retransmissions do not increase the query count. |
| `dht_nodes` | Routing table entries at the end of the lookup, across reporting families |
| `dht_busy` | At least one DHT node could not start this lookup because its queue was full |

Wait for a non-null `dht_peers` before interpreting lookup counters. Zero
replies can indicate network trouble even with routing contacts. Replies
with no addresses mean those nodes did not supply peers for this torrent.
Older Fleet peers continue to use the original discovery summary.

The worker starts with eight requests per peer. It adjusts the window using
delivered bytes and response times, up to 32 requests, the remote queue
limit and the configured rate budget. A disconnect frees empty pieces
immediately. When all six pieces are occupied, the worker can replace an
unrequested partial piece if no willing peer offers it and another piece
is available. At capacity, a public download may replace one idle peer per
sweep after two minutes without payload. Active uploads, outstanding requests
and Fleet connections are protected.

The read-only endpoint is `GET /api/downloads/{id}/peers`.
Use `?node=<owner-id>` when the same task exists on several workers.
During delegated fetch-back the controller asks the executor for its peers.

The response includes `protocol`, `total`, `connected`, `connecting` and `rows`.
Counts describe the whole snapshot. Up to 100 rows are returned, prioritizing
pending blocks and connected peers. Each row includes an anonymous number,
connection state, transport, direction, pending block count and received
bytes. These counters measure traffic and can include data later discarded
by verification. Peer numbers are temporary labels.

* BitTorrent reports seed count, tracker count and status, seconds until
  the next announce when scheduled, DHT, PEX and the private flag (unknown
  while fetching metadata). Rows also show sent bytes, whether the peer
  has all pieces and both sides’ interest and choke flags.
* In 0.8.18, BitTorrent status adds `web_seed_count`, the number of
  configured HTTP sources. The peer endpoint lists them separately in
  `web_seeds`, outside the peer counts and `rows`. A torrent can receive
  data while `connected` is zero. Each source has a `number`, `kind`
  (`piece` for [BEP 17](https://www.bittorrent.org/beps/bep_0017.html)
  or `file` for [BEP 19](https://www.bittorrent.org/beps/bep_0019.html)),
  `active`, `received` and `retry_in` (seconds or null). The byte counter
  covers payload received during the current task process, including data
  rejected by verification. Source URLs stay on the worker. Older workers
  omit the fields, so a missing list means the sources are unknown.
* ed2k reports download sources, including queued, retrying and dropped
  counts, Kad configuration and server attachment. Rows include queue
  rank when known, seconds until a retry or slot timeout, failure count
  and bad parts. Upload traffic is accounted for at task level.
  Starting with 0.8.11 the optional `discovery` object reports `listening`,
  `server_state`, `server_attempts` (failures since login), `kad_state` and
  `kad_contacts`. A server client can be attached while disconnected or
  logging in. These health counters contain no endpoint addresses.

A missing or unsupported task returns 404. A connected worker without
the `peer_network` capability returns 409. An unavailable worker returns
503. Add `details=true` to this GET to request the following fields on
worker v0.8.5 or later. Without that option the endpoint stays anonymous.
Older workers return their existing summary.

| Field | Meaning |
| --- | --- |
| `ip` | Numeric peer address, or `null` for a managed Fleet connection or unavailable address. |
| `client` | Reported software and version when known. A BitTorrent peer ID prefix may identify only the product. |
| `available`, `units` | Advertised pieces or data parts held and total. Unknown counts are `null`. Equal positive counts indicate a complete source. |

The dashboard requests details when you open the peer panel. Its local
country index adds a two-letter `country` code for the flag when available.
Country estimates describe the network address. Software labels and
availability are peer claims. A full copy does not imply a free upload slot.
Restrict access to trusted operators. Peer IDs, nicknames, user hashes,
tracker URLs and raw errors are excluded. Checkpoints and the event stream
omit peer lists.

### Recovering the queue after a restart

Keep the worker’s state directory and download folders across upgrades,
reboots and container replacements. Starting with v0.8.13 the engine saves
direct torrents, magnets, ed2k links and ordinary HTTP(S) and FTP(S) jobs
locally. Running jobs resume automatically. A manual pause survives a
restart, and removing a task also removes its queue entry. A completed
URL transfer stays completed. A failed transfer returns paused for review.

The worker encrypts each source and its settings in a separate checkpoint.
Protect the state directory, including its local keys, like the original
download requests. A lost key or damaged record affects only that job.
For HTTP and FTP the `restartable` field indicates whether the source is
eligible for automatic recovery. Delegated transfers need a live session.

From v0.8.14 a worker advertising `local_queue` owns the queue during
updates too. It saves the running state before pausing for installation
and resumes eligible jobs when its engine starts, even while Fleet is
offline. Fleet synchronizes the current queue on reconnect. A task removed
locally while offline disappears from Fleet when the worker reports the
removal. An unexplained absence remains visible for recovery. See
[worker updates](docs/operations.md#worker-updates) for older versions
and the connection check during a trial upgrade.

### Private HTTPS downloads

For a GET that requires login, send `http_headers` as a JSON object in
`POST /api/downloads`. Supported names are `authorization` (Bearer only),
`cookie` (name/value pairs), `accept`, `accept-language`, `user-agent`,
`referer` and `origin`. Names are case insensitive. Values must be
printable ASCII, up to 16 KiB combined. Use a trusted HTTPS connection to
the API. The source must be an HTTPS URL without embedded credentials.

On a dedicated controller, set `node` explicitly. Select a trusted worker
advertising `http_headers` (0.7.0 or later). Unsupported workers return
409 before dispatch. Label selection, delegated downloads, mirrors and
Fleet sharing are unavailable with private headers.

The worker applies the headers to HEAD, GET, byte ranges and retries.
It follows up to five HTTPS redirects and permanently drops imported
headers on the first change of host or port. If HEAD returns 403, 405
or 501, the worker tries a sequential GET. Status omits the source URL
and headers. By default the worker keeps imported headers and URL login
details in memory only. Resubmit these downloads after a worker restart.

To allow recovery, set `remember_credentials` to `true` on an individual
direct HTTPS request with imported headers or an FTPS URL with login
details. Select a worker advertising `local_queue` when using Fleet.
This option excludes mirrors, delegation and sharing. The worker encrypts
the request in its queue and stores the key in the same state directory.
Anyone able to read both can recover the credentials. Protect backups too.
Removing the download deletes both local files. Expired credentials still
require a new request. The controller never replays these credentials.

### HTTP client identification

Worker 0.8.1 and later send `User-Agent: edl` by default on HTTP and
HTTPS probes, downloads, range requests, mirrors and web seeds. A custom
User-Agent replaces the default on the original HTTPS site. After a
change of origin the worker uses its default again.

### HTTP retries and connection limits

The optional HTTP/HTTPS creation fields `connections` (1–16) and
`max_retries` (0–10) override the worker defaults for one download.
Zero retries disables automatic retries. The default is eight retries
per range and three per probe or sequential stream. Only temporary
network errors and HTTP 408, 425, 429, 500, 502, 503 and 504 responses
trigger automatic retries against the origin. A failed mirror or peer
can fall back to another source.

Backoff starts at one second and doubles up to 30 seconds. A longer
numeric `Retry-After` is honored up to a day. A longer wait stops the task.
The worker defers new requests for this file, finishes outstanding writes
and retries missing ranges first. It halves parallelism on a setback and
adds one slot after every eight successful chunks until the configured
limit is reached. Pause cancels a pending retry. Resume resets the retry
budget and checks the source again.

Status includes `active_requests` and `connection_limit`. During backoff,
`retry_attempt` is one-based and `retry_delay` gives the scheduled interval
in seconds. During backoff or failure, `http_issue` contains an HTTP status
code or a short category. Fleet omits raw error messages.

### Slow HTTP downloads

HTTP and HTTPS downloads allow 30 seconds of inactivity while waiting
for each part of a streamed response. A slow range can take longer than
30 seconds in total as long as data keeps arriving. Segmented progress
counts complete, checkpointed chunks, so the displayed speed can drop to
zero between updates.

### Download folders

Every download accepts an optional `dir` (`POST /api/downloads` JSON or the
engine `dir` option), so a client can let the user choose a folder for each
task. For local downloads without `dir`, the current `download_dir` is used. If
`edl_engine.remember_last_dir` is `true` (the default), an explicitly chosen
folder becomes the new default for the next task; set it to `false` to keep
using the configured default. `GET`/`PATCH /api/config` reads and updates
`download_dir` and `remember_last_dir` at runtime.

For a Fleet worker, choose **Browse → Set as default** to save the current
folder for future downloads on that worker. Fleet remembers the choice
across restarts. **Use this folder** overrides a saved default for just the
current download. To change the default, open another folder and select
**Set as default** again. Active downloads keep their original destination.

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
| GET | `/api/fs` | Folder picker roots, or a capped listing with `?path=` inside a configured root |
| GET | `/api/fleet` | Control summary. Fleet routes return 503 on standalone daemons |
| GET | `/api/fleet/nodes` | Controller role and workers with connection state, last reported `version`, `install_method` and `platform`, capacity, protocols and labels |
| POST | `/api/fleet/nodes/:id/update` | Send only `{"version":"0.5.0"}` to install the controller's configured package on a connected member advertising `auto_update` and `update_ready`. Fleet pauses running jobs and resumes them after reconnect. Returns 202 while restarting, 409 if unavailable. [Worker updates](docs/operations.md#worker-updates) |
| GET | `/api/fleet/nodes/:id/fs` | Browse configured roots or supply `?path=`. Add `host=true` on a native member advertising `host_filesystem` to list volumes and browse directories under the worker account. |
| POST | `/api/fleet/nodes/:id/default_folder` | Send `{"path":"<absolute-folder>"}` to save a per-worker default. Returns `default_dir` and `default_pinned: true`. Subsequent roots requests include both fields. |
| POST | `/api/fleet/nodes/:id/folders` | Create one directory on a connected `host_filesystem` worker. Send `path` (absolute parent) and `name` (one component). Returns 201 with `created` or 409 on conflict. |
| POST | `/api/fleet/nodes/:id/choose_folder` | Send `{}` to a connected native Windows worker advertising `choose_folder`. The local user approves folders. Returns `{"path":null}` on cancel or the first approved path. Refresh roots to see all grants. See [download locations](docs/operations.md#additional-download-locations). |
| GET/PATCH | `/api/fleet/nodes/:id` | Inspect a member, change `drained` or `labels`, or permanently set `revoked` |
| GET/POST | `/api/fleet/tokens` | List unused enrollment IDs or mint a single-use token returned once |
| GET/POST | `/api/fleet/pair` | Check pairing availability or sign an approved worker key and return a certificate-bound enrollment grant |
| GET | `/api/openapi.json` | OpenAPI 3.1 description |
| GET/POST | `/api/ed2k` | Inspect or replace public discovery settings on a standalone or download-capable server. A control-only server returns 403. |
| GET/POST | `/api/fleet/nodes/:id/ed2k` | Inspect or replace the selected worker's ed2k settings. Requires the `ed2k_controls` capability. |
| POST | `/api/downloads/:id/sources` | Add direct sources to a live or paused ed2k task. Send `peers` and select the owner with `?node=` for Fleet tasks. |
| GET/PATCH | `/api/config` | download folder and global bandwidth limits (KiB/s; 0 = unlimited; applies to downloads added afterwards) |
| GET | `/api/downloads` | list all downloads with status (503 when the engine is down) |
| POST | `/api/downloads` | add a download (JSON below, raw `.torrent` body, or a magnet link); 409 when it already exists |
| GET/PATCH | `/api/downloads/:id` | status / per-download limits (`download_limit`, `upload_limit`; omitted keys keep their value; `upload_limit` applies to BitTorrent and ed2k) |
| POST | `/api/downloads/:id/keep_both` | Resolve a pending name conflict with a numbered copy. Select the owner with `?node=`. Returns 409 if no decision is pending. |
| POST | `/api/downloads/:id/overwrite` | Explicitly replace matching files for a pending conflict on the selected worker. Returns 409 for a stale decision. |
| POST | `/api/downloads/:id/remove_files` | Remove the task and its files on the owning worker, skipping missing files. Supply `?node=` for a particular owner. A 409 keeps the entry. Worker v0.8.7 reports `delete_busy`, `delete_unowned`, `delete_shared`, `delete_changed` or `delete_denied` when known. Other failures use `delete_failed`. |
| DELETE | `/api/downloads/:id` | Remove a live download and its URL resume state, keeping files. For a confirmed missing Fleet task only the queue record is removed. |
| POST | `/api/downloads/:id/recover?node=<owner>` | Submit only `{"torrent":"<base64>"}` for a missing direct torrent. Checks the info hash and reuses the saved worker and folder. Returns 400 for a mismatch or 409 for a changed assignment. |
| POST | `/api/downloads/:id/forget` | Clear a missing Fleet entry. Supply `?node=` to identify its owner. Returns 409 if the task is present or its absence cannot be confirmed. No worker or file operations are performed. |
| POST | `/api/downloads/:id/delete_history?node=:owner` | Delete the local file at the saved folder and name on its original worker, then clear the entry. An already missing file succeeds. An unsafe target or failed deletion returns 409. |
| POST | `/api/downloads/:id/check_history?node=:owner` | Ask the original worker to check one fully received, missing HTTP download. Returns its recorded dir, name, size and a file proof. |
| POST | `/api/downloads/:id/remove_history?node=:owner` | Permanently delete the checked worker file and remove the history entry. Pass the proof as the X-EDL-File-Check header. A stale check or unsafe target returns 409. |
| GET/PATCH | `/api/downloads/:id/files` | BitTorrent file priorities (`skip`/`low`/`normal`/`high`) |
| POST | `/api/downloads/:id/pause` | pause |
| POST | `/api/downloads/:id/resume` | resume |
| GET | `/api/events` | Server-Sent Events stream with 15-second keepalives that reset the HTTP idle timeout |

For new JSON downloads, set `collision` to `keep_both`, `ask`, `skip` or
`overwrite`. The dashboard defaults to `keep_both`. A worker chooses the
final name, including HTTP response filenames and magnet metadata, before
writing. See [file conflicts](docs/operations.md#file-name-conflicts).
Requests without the field retain the existing protocol resume and seeding
behavior. Older workers return 409 `collision_unavailable` through an
updated controller when an explicit policy is requested.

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

# or a URL (HTTP/HTTPS or FTP/FTPS)
curl -X POST http://127.0.0.1:37878/api/downloads \
     -H 'Content-Type: application/json' \
     -d '{"url": "https://example.com/file.zip", "dir": "/path/to/downloads"}'
```

For HTTP and HTTPS, `mirrors` accepts one to eight additional HTTP(S)
URLs without credentials. The origin must support byte ranges and return
a strong ETag. Each mirror must report the same ETag and size. Use
`checksum` with `sha256:` followed by 64 hex digits to verify the file
independently of those headers. During verification the state is
`checking`. A mismatch leaves the data for inspection, removes the
checkpoint and reports `checksum_mismatch`.

Ranged files of at least 1 MiB use 1 MiB chunks. `chunks` gives the
total, `done` the saved count, and `mirrors` the number of usable
additional sources. Only committed chunks count toward progress.
Resume can change the number of connections. A changed size or ETag
invalidates progress. Smaller, unknown-length and non-range downloads
use a single stream and report zero chunks.

For ed2k, POST a file link in the JSON `url` field. For example,
`{"url":"ed2k://|file|abc.bin|3|a448017aaf21d8525fc10ae87aa6729d|/"}`.
The ID is the lowercase 32-digit MD4 root. Duplicate roots return 409.
Use a direct `|/|sources,<IPv4>:<port>|/` suffix or configure discovery.
Without sources a download waits for peers. The optional `p=` hashset
is checked against the root, and `h=` requires a matching Base32 AICH
root before rename. Status includes `parts`, `parts_have` and
`sources` with `total`, `connected` and `dropped`. Removal retains data
files. Re-adding checks existing parts against a verified hashset.
Peers negotiate SX1/SX2 and compressed blocks. A listening high-ID client
can request a callback for a low-ID source on the same server. A low-ID
client can dial back to serve verified data. For ed2k, `uploaded` counts
payload bytes sent during this session. `download_rate` and `upload_rate`
sample uncompressed payload bytes per second. All peers uploading the
same download share its `upload_limit` in KiB/s.

With a listener, edl records verified contributions and successful uploads
for up to 10,000 peer hashes in `ed2k-credits.json` under the state directory.
The eMule credit ratio weights waiting time. A claimed user hash grants
no file access. Set `EDL_ED2K_CREDITS=false` to disable accounting and
use FIFO scheduling. With `EDL_ED2K_SECURE_IDENT_FILE`, only peers that
prove their key earn credit. Use a separate legacy identity solely for
this protocol. Protect the state directory as private data.

**Finding ed2k sources.** With worker 0.8.11 or later, the optional
`peers` array of IPv4 address and port pairs is merged with the link's
sources at creation. The dashboard shows **Waiting for sources** when
a downloading task has no remaining candidates. The API state stays
`downloading` for compatibility. Retry timers need a known source.

Open **Download details → Peer network → Add direct sources** to supply
addresses to the same task. The API accepts `{"peers":[["<IPv4>",4662]]}`
with 1–256 entries and returns `{"added":1}` for one new source. Duplicate
addresses are ignored. The worker checks the 500-source limit before
applying the batch. A paused download stays paused. Added sources belong
to the live task and are not written into the original link.

**Public discovery settings.** In **Settings → Worker download settings**
choose a worker and expand **ed2k discovery**. Supply trusted ED2K server
or Kad bootstrap endpoints, one per line, and choose a listening port.
For a container, publish TCP and, if using Kad, UDP on the same port.
The dashboard also accepts individual ed2k server links and imports a
trusted eMule or aMule `nodes.dat` file locally. Review the endpoints
and explicitly save to enable discovery. No bootstrap service is contacted
by the importer. The file's IDs and UDP keys stay in the browser.

The JSON API replaces the configuration in one request. For example
`{"listen_port":4662,"servers":[["<host>",4661]],"kad_bootstrap":[]}`
enables server discovery. Each list accepts up to 20 host and port pairs.
Use a listening port from 1024 through 65535. An empty list disables
that discovery method. To disable both, send
`{"listen_port":0,"servers":[],"kad_bootstrap":[]}`.

Changes apply to all ed2k tasks on that worker. The worker saves the
profile in `ed2k-discovery.json` under its state directory and refreshes
its listeners without restarting downloads. A port conflict returns 409
and restores the previous profile. GET includes `health` and `editable`.
When the deployment manages discovery or sets a shared directory, the
dashboard cannot replace those settings. A saved port that is busy at
startup leaves discovery offline until the operator reapplies settings.

**Sharing is opt-in.** Setting a nonzero ed2k listen port accepts TCP
connections on all IPv4 interfaces. It shares completed ed2k downloads
and verified parts of active downloads. AICH links wait for the complete
tree check. Pausing withdraws partial uploads. With Kad enabled, an active
partial source may be published once it can serve verified data.
Only point `shared_dir` at files intended for publication. Server and Kad
discovery disclose file identifiers to other nodes. Enabling
`kad_keywords` also sends completed filenames and sizes to Kad peers.
Disabling it stops future publication after restart. Existing remote
entries can persist until expiry. Traffic is plaintext by default.
With `EDL_ED2K_OBFUSCATION=true`, incoming connections can use eMule
stream obfuscation. Outgoing peer connections use it when source
exchange supplies a supported user hash. This does not authenticate
peers or protect confidential data. To use obfuscated server ports, set
`EDL_ED2K_SERVER_OBFUSCATION=true` and list only those ports in
`EDL_ED2K_SERVERS`. Negotiation failures close the connection.
Kad discovery remains plaintext. UDP firewall replies use obfuscation. For offline native resume files see [part migration](docs/operations.md#native-ed2k-migration).

Optional `"peers": [["1.2.3.4", 6881]]` seeds explicit BitTorrent peers.

Magnet links start a download without a `.torrent`:
`{"magnet": "magnet:?xt=urn:btih:..."}` (or `"url"` set to the magnet).
For v2 use `xt=urn:btmh:1220<64 hex digits>`. Hybrid magnets can
supply both topics. The daemon checks both hashes when both are present.
It prefers v1 for hybrids and tries v2 when the peer set is empty at
a maintenance sweep. A v2-only magnet selects the v2 swarm directly.

The metadata is fetched from peers over the extension protocol (BEP-10 /
BEP-9 ut_metadata), verified against the info hash, cached in the state
directory and then downloaded like any torrent. Until it arrives the
download is in state `metadata` with `metadata_have` / `metadata_pieces`
progress; peers come from the magnet's `tr` trackers, `x.pe` addresses,
the DHT (BEP-5, when `edl_dht.enabled`) and the `peers` option.

To review files before starting, include `"review_files":true` in a
BitTorrent JSON request. The default remains immediate download. With
review enabled the worker resolves a magnet using its normal peer sources.
A magnet with no responsive metadata peers can stay in `metadata`. Once
verified, the task reports `review_files: true`, `state: "paused"` and a
nonzero `pieces` count. A supplied torrent can reach this state immediately.
The worker has yet to open destination files or request payload blocks.

Read `GET /api/downloads/:id/files` and use the returned indexes. Padding
entries are hidden. Send a `PATCH` to that path with, for example,
`{"files":[{"index":0,"priority":"normal"},{"index":1,"priority":"skip"}]}`.
Unchanged entries keep their priorities. Confirm at least one priority even
to accept all defaults. Then `POST /api/downloads/:id/resume`. An empty
selection returns 409. Review and priorities survive a queue restart.
For a Fleet task, append `?node=<owner-id>` to all three requests.
The worker and controller must both support review. An unsupported worker
returns 409. Review is unavailable for delegated downloads.

The worker downloads and verifies whole pieces. If a piece crosses into a
skipped file, the worker keeps the overlap in private state instead of
creating that file under the destination. It removes this temporary data
with the task. Progress and completion reflect the wanted pieces. The
torrent size, verified byte count, tracker state and advertised availability
continue to describe the complete swarm layout.

For BitTorrent, `id` is the lowercase hex v1 hash when present, otherwise
the full 64-digit v2 hash. Status includes `info_hash_v2` and
`meta_version` (2) for v2 and hybrid downloads. `info_hash` remains
the v1 hash for hybrids and the first 20 bytes of SHA-256 for v2-only
downloads. Magnet downloads verify peer-supplied piece layers against the
file roots and revalidate cached layers before reuse.

The worker follows tracker tiers in `announce-list`. It shuffles each tier
once, tries higher tiers first and moves a successful tracker to the front
of its tier. If all trackers fail, the worker waits a minute before retrying.
For a private torrent the worker stays with the working tracker until it
fails, then disconnects its peers before switching. Only the private
tracker can supply outgoing peer addresses. Manual peers, DHT, PEX and
Fleet peer discovery are disabled once the private flag is known.

While a magnet's metadata is unknown, discovery can use its trackers,
direct peers and DHT. If the metadata identifies a private torrent, the
worker discards those connections and starts fresh with the tracker.
Use the original private `.torrent` to keep discovery private from the start.
A failed direct peer handshake becomes eligible for retry after one minute
on the next 15-second sweep, even with tracker announcements disabled.
Pausing withdraws locally served DHT peers and cancels pending lookups.
Resuming starts a fresh announce.

Web seeds can supply missing pieces via BEP-19 `url-list`, magnet
`ws`, or single-file BEP-17 `httpseeds`. The daemon contacts up to four
seeds concurrently, verifies every piece and backs off for five minutes
after three failures. Private torrents use only web seeds supplied by the
original metainfo. Disable `edl_bt.web_seeds` to prevent those requests.

Use `ftps://` for explicit TLS on port 21. The client requires `AUTH TLS`
before login, verifies the server certificate, and requires `PBSZ 0` and
`PROT P` for data. A server refusal or a failed handshake ends the task.
Plain `ftp://` sends credentials and data in cleartext by default. With
`edl_ftp.starttls` enabled it can still proceed in cleartext if the
server rejects the upgrade. Both schemes report `protocol` as `ftp`.
On resume the worker requests the saved file offset using `REST` directly
before `RETR`. A 500 or 502 reply starts a new transfer from zero after
the server accepts `RETR`. Other restart errors stop the attempt.

For HTTP/HTTPS/FTP/FTPS, `id` is the SHA-1 hex of the
canonical URL (scheme/host lower-cased, default port and fragment dropped)
so spellings of one resource share one download. URL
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

## Fleet control

The default role is standalone. The optional control listener accepts
mutually authenticated TLS sessions. First enrollment requires a
single-use token. Reconnects require the same node identity and client
certificate. A revoked identity cannot rejoin. The control HTTP API
requires a bearer token and TLS or an explicitly trusted private proxy.
The [operations guide](docs/operations.md#fleet-enrollment) describes
certificate creation, enrollment and limits.

For a **dedicated controller**, set `EDL_FLEET_ENABLED=true` and
`EDL_ROLE=control_only` along with the normal controller TLS and API
settings. Run each download worker with `EDL_ROLE=node`. Only workers
download, store and seed files. The controller starts no download session,
peer listeners, DHT, eDonkey services or file relay. It handles control
traffic including URLs, torrent metadata, placement records and status.
Worker-to-worker transfers require a direct connection.

In this mode, `/api/fleet` and `/api/fleet/nodes` report
`role: "control_only"`. Local `/api/fs` and `/api/config` operations
return `403 control_only`. Use the worker folder picker and configure
download defaults on each worker. Changing the server role requires a
restart. Existing local files and jobs are not migrated.

| Key | Default | Environment override |
| --- | --- | --- |
| `edl_fleet.enabled` | false | `EDL_FLEET_ENABLED` |
| `edl_fleet.role` | standalone | `EDL_ROLE` |
| `edl_fleet.peers` | empty | `EDL_FLEET_PEERS`, comma-separated pinned static peers |
| `edl_fleet.data_enabled` | false | `EDL_FLEET_DATA_ENABLED` enables managed member exchange |
| `edl_fleet.relay_enabled` | true | `EDL_FLEET_RELAY` permits fallback through the control |
| `edl_fleet.replay_key_file` | unset | `EDL_FLEET_REPLAY_KEY_FILE` enables [encrypted recovery](docs/operations.md#fleet-tasks-and-http-resume) of active direct assignments |
| `edl_fleet.egress_rules_file` | unset | `EDL_FLEET_EGRESS_RULES_FILE` selects ordered JSON rules |
| `edl_fleet.proxy_ports` | 80, 443 | `EDL_FLEET_PROXY_PORTS` restricts executor destinations |
| `edl_fleet.data_bind` | loopback | `EDL_FLEET_DATA_BIND` |
| `edl_fleet.data_port` | 37880 | `EDL_FLEET_DATA_PORT` |
| `edl_fleet.seed_to_fleet` | true for HTTP, checksummed FTP and ed2k sharing | `EDL_FLEET_SEED_TO_FLEET` |
| `edl_fleet.max_fleet_peers` | 4 | `EDL_FLEET_MAX_FLEET_PEERS` |
| `edl_fleet.max_transfers_per_node` | 4 | `EDL_FLEET_MAX_TRANSFERS` |
| `edl_fleet.control_listen` | loopback, port 37879 | `EDL_FLEET_CONTROL_LISTEN` |
| `edl_fleet.control_addr` | from join | `EDL_CONTROL_ADDR` |
| `edl_fleet.tls_dir` | `./fleet` | `EDL_FLEET_TLS_DIR` |
| `edl_fleet.pairing_address` | disabled | `EDL_FLEET_PAIRING_ADDRESS` sets the worker-reachable control address and opts in to [online issuance](docs/operations.md#docker-worker-pairing) |
| `edl_fleet.name` | edl | `EDL_FLEET_NAME` |
| `edl_fleet.labels` | empty | `EDL_FLEET_LABELS` as comma-separated key=value pairs |
| `edl_fleet.token_ttl` | 600 seconds | `EDL_FLEET_TOKEN_TTL` |
| `edl_fleet.max_nodes` | 64 | `EDL_FLEET_MAX_NODES` |
| `edl_fleet.max_tokens` | 100 | `EDL_FLEET_MAX_TOKENS` |
| `edl_fleet.max_tasks_per_node` | 8 advertised slots | `EDL_FLEET_MAX_TASKS_PER_NODE` |
| `edl_fleet.fs_roots` | allowed directories, otherwise the download directory | `EDL_FLEET_FS_ROOTS` |
| `edl_fleet.fs_max_entries` | 500 | `EDL_FLEET_FS_MAX_ENTRIES` |
| `edl_api.tls_cert`, `edl_api.tls_key` | unset | `EDL_API_TLS_CERT`, `EDL_API_TLS_KEY` |
| `edl_api.trusted_proxy` | false | `EDL_API_TRUSTED_PROXY` |

### Static HTTP peers

When fleet is enabled with the standalone role, the daemon requires a
static identity. Follow [the setup guide](docs/operations.md#static-http-peers).
Both ends pin the other's leaf certificate. A peer can obtain data for a
matching URL hash, size and strong ETag. This includes downloads from
private origins. Set `"seed_to_fleet":false` on the HTTP download to opt
out of sharing or disable seeding globally. Removing the download
withdraws it and deletes the manifest while keeping the data file.

**Only configure peers you trust.** The first responding peer supplies the
manifest digest. Chunk hashes and a composed digest detect inconsistent
content. A peer that invents both data and hashes can still supply false
content. Supply `"checksum":"sha256:<hex>"` from an independent trusted
source to verify the whole file. A fresh download needs the origin for
its validator. A resumed task with a saved validator can use peers alone.

### Managed peer exchange

Enrolled members can opt in to HTTP, FTP, ed2k and BitTorrent exchange with
`EDL_FLEET_DATA_ENABLED=true`. This also allows other admitted members
to retrieve eligible content. HTTP sharing uses the same opt-out as
static peers. FTP and FTPS require a caller-supplied SHA-256 checksum
and a positive SIZE response. The worker checks the final file before
sharing. An ed2k member can share completed files even when its public
listener is off. Disable ed2k seeding to the fleet with
`EDL_FLEET_SEED_TO_FLEET=false`. BitTorrent requires verified non-private metadata. A
torrent uses at most four fleet connections within the existing peer
budget. `fleet_peers` counts these connections, including pending dials.
They never appear in public PEX. See the [operations guide](docs/operations.md#managed-data-connections)
for certificate requirements and relay behavior.

### Delegating downloads

On the control API, specify an enrolled owner using `node` or
`node_labels` and a second member using `delegate_to` or `delegate_labels`.
For automatic selection see [egress rules](docs/operations.md#egress-rules).
Set `EDL_FLEET_DATA_ENABLED=true` on both members for proxy and fetch-back.

* HTTP and HTTPS default to `delegate_mode: "proxy"`. The owner retains
  storage, checkpoints and HTTPS verification. The executor connects
  only to the granted host and port. Redirects, URL credentials and
  mirrors are unavailable on this path.
* In `"transfer"` mode, `fetch_back` defaults to true. The executor
  downloads the file. The owner verifies HTTP and FTP chunks or public
  BitTorrent pieces. The owner needs a complete public torrent file
  for BitTorrent fetch-back. For ed2k, the owner checks the size,
  MD4 root and any AICH digest in the link before promoting the staged
  file. Magnets and private torrents support remote-only transfer with `fetch_back: false`.
* The status fields `node`, `origin`, `delegated_to`, `delegate_mode`,
  `fetch_back` and `delegation_rule` describe placement. During active
  fetch-back, `phase` is `"fetch_back"`. Actions address the owner.
  A lost executor produces `delegate_lost` without automatic reassignment.

### Control placement

On the control API, add `"node":"<member-id-or-name>"` or
`"node_labels":{"role":"worker"}` to a JSON download request. A selector
chooses the least loaded eligible member. Without either field,
`control_only` selects the least loaded eligible worker or returns
`409 no_node_match`. The combined `control` role defaults to local
execution and merges member snapshots with its own downloads.
Each worker opens one bidirectional control connection over mutual TLS.
Peers that both advertise `etf` use the Erlang External Term Format for
control messages. Older versions continue using JSON. No additional
listener or distributed Erlang configuration is needed. See the
[Fleet protocol](docs/FLEET.md#42-protocol-and-admission).

Use `?node=<owner-id>` for detail, files, pause, resume, limits and removal.
Ambiguous IDs return 409. An unknown target returns 404. A drained,
offline or full target returns 409. An unreachable member returns 503 for
actions and its last snapshot shows `node_offline`. Workers advertising
`torrent_parts` (0.7.0 or later) accept torrents larger than a single
64 KiB control frame. The encoded torrent is limited to 20,000,000 bytes
and the complete API request must fit `edl_api.max_body`. Older workers
return 409 for multipart starts. Resubmit a multipart torrent if the
worker restarts and reports it missing.

With a portable native worker from v0.6.0, enrollment or upgrading gives
the controller access to browse directories and place downloads anywhere
the worker account has permission. Previously shared locations are shortcuts.
Use a dedicated account, explicit `edl_fleet.fs_roots` or Docker mounts
to restrict access. Revoking a member disconnects it and prevents rejoining
with the same identity. It leaves files and local software in place.

The folder picker returns `roots` and `default_dir` without a path.
An absolute path returns `path`, `parent`, `entries` and `truncated`.
Directory names and paths are private operator data. Restrict the roots
and keep the API private. Traversal returns 400, escapes return 403 and
missing directories return 404. The listing limit is 120 calls per minute.

## Model Context Protocol

Set `EDL_MCP_ENABLED=true` and provide a nonempty `EDL_MCP_TOKEN` or
`EDL_API_TOKEN` through the service environment. Restart edl. Connect
a Streamable HTTP client to the API listener at `/mcp` with bearer
authentication in the Authorization header. Query-string tokens are
ignored. MCP is off by default and fails closed without a token.

The [2026-07-28 transport](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http)
supports discovery, 11 download and configuration tools, JSON resources
at `edl://downloads`, `edl://downloads/{id}` and `edl://config`, and
request-scoped SSE subscriptions. Legacy 2025-11-25 clients can initialize
a session on the same route. Removing a download keeps the data files.
The token grants write access and exposes names and folders. Keep the
listener on loopback or behind a trusted TLS proxy.

See the [operations guide](docs/operations.md#agent-access) for limits and
[the MCP contract](docs/MCP.md) for tool inputs and event filters.

## Peer transports

With `EDL_BT_UTP=true`, allow UDP as well as TCP on the peer port.
If DHT was configured for the same UDP port, it advertises a separate
automatically assigned port. A failed outbound uTP stream can retry over TCP.

`EDL_ENCRYPTION=enabled` tries MSE/PE first and allows a new plaintext
connection if negotiation fails. `required` refuses plaintext in both
directions and requires RC4 support in the runtime. Unrecognized environment
values select `required`. MSE/PE is legacy traffic obfuscation. It cannot
authenticate a peer or protect against active interception. This setting
only applies to BitTorrent peers.

## Protocol / BEP coverage

| Area | Status |
|---|---|
| BEP-3 core protocol (metainfo, tracker, peer wire) | ✅ |
| [BEP-12 multitracker](https://www.bittorrent.org/beps/bep_0012.html) | Ordered tiers, shuffle, promotion and failover |
| [BEP-27 private torrents](https://www.bittorrent.org/beps/bep_0027.html) | Tracker-only peer discovery and isolation on failover |
| BEP-23 compact tracker peer lists | ✅ |
| BEP-15 UDP tracker protocol | ✅ |
| BEP-20 peer ID conventions (`-ED0001-…`) | ✅ |
| Magnet URI parsing (btih and btmh) | ✅ |
| BEP-5 / BEP-42 DHT + security | ✅ trackerless peer discovery; the node ID follows the external address once three responders agree on it |
| BEP-10 extension protocol · BEP-9 ut_metadata | ✅ magnet-only downloads from tracker/seed peers |
| BEP-11 PEX | ✅ once a minute per peer, seed flag, never for private torrents |
| BEP-6 fast extension | Loopback and aria2 transfers |
| BEP-29 uTP | Opt-in IPv4 and IPv6 streams, selective ACKs, congestion control and TCP fallback |
| MSE/PE | Opt-in peer obfuscation with an optional aria2 release test |
| BEP-52 BitTorrent v2 | M9 v2 and hybrid transfers, hash proofs and magnet layer cache |
| BEP-17/19 web seeds | HTTP(S) piece and file requests with hash verification |
| BEP-7/15 IPv6 tracker and peers | Compact peers6, IPv6 UDP tracker and TCP sockets. BEP-32 dual-stack DHT |
| HTTP/HTTPS downloads | ✅ M6 (streamed, segmented, resume, redirects, chunked, Content-Disposition) |
| FTP/FTPS downloads | EPSV/PASV, REST resume, rate limit and explicit TLS |
| ed2k | M8 direct transfers, server discovery, SX1/SX2, Kad2 source lookup and publication |

Spec-alignment strategy: golden test vectors per BEP (byte-exact codecs)
plus an in-test seeder and release checks with aria2 and libtorrent.
The [isolated BitTorrent lab](docs/ROADMAP.md#bittorrent-reliability-lab)
compares transfers with qBittorrent and Transmission and exercises restarts.

## Current limitations (honest list)

- The DHT node ID is random until `edl_dht.external_ip` is set or three
  DHT responders agree on the node's public address (BEP-42 `ip` field);
  strict public nodes may ignore a random ID until then.
- **ed2k** supports direct IPv4 and same-server low-ID callbacks.
  An isolated aMule transfer exercises compression and signed credits.
  [Kad checks and buddy callbacks](docs/M10.md#7-ed2k-extras-after-m8)
  have loopback coverage. Public NAT behavior remains unverified.
  The migration tool imports classic, large-file and split metadata.
- **BitTorrent v2** accepts up to 4,096 files, 1,048,576 pieces and
  1 MiB of piece hashes per file. Hybrid downloads use one swarm at a
  time. Tracker and DHT fallback have loopback tests. The release test also downloads v2, hybrid and v2 magnet payloads from libtorrent when its Python binding is available.
- **FTPS** uses explicit TLS. The packaged release passes a loopback
  server that requires TLS 1.2 session ID reuse across control and data
  connections and a separate test that requires TLS 1.3 ticket resumption.
- **Fleet control** supports enrollment, health, labels, drain and revocation. Placement and remote actions work while connected. Compact placement records survive restart. Missing tasks need an explicit re-add unless eligible for opt-in recovery. Managed proxy and fetch-back require two enrolled members. Static FTP exchange requires a checksum and the origin’s SIZE response.
- MCP fleet management requires the control role. Drain changes also require explicit MCP admin permission.
- **Dashboard** runs as a separate FastAPI and React application. See [the dashboard guide](docs/DASHBOARD.md) for deployment and acceptance checks.
- **HTTP and HTTPS** need the system CA bundle on minimal installations
  where OTP initializes trust during HTTP probes. HTTPS always verifies
  the peer. `EDL_HTTPS_CA_FILE` adds trusted roots.
- **Add returns immediately**: file layout creation and resume hash-checking
  run in the background (`state: "checking"` until it finishes; a failed
  check is reported as `state: "error"` and retried by `resume`).
- **BitTorrent fast resume** is enabled by default. Pause, completion and
  clean shutdown can save an authenticated piece bitmap under the configured
  state directory. Reopening the same torrent and layout checks file metadata
  and sampled bytes before reuse. The cache holds up to 256 entries and
  supports up to 4,096 files and 1,048,576 pieces per torrent. Missing,
  damaged or mismatched records fall back to full hashing. The cache cannot
  detect every external edit that preserves metadata and sampled bytes.
  Set `EDL_BT_FAST_RESUME=false` to always hash all pieces. The cache does
  not restore the queue by itself.
- **Bandwidth limits apply to new downloads** when changed globally; use the
  per-download endpoint for running ones. Upload limits apply to BitTorrent and ed2k.
- **API without TLS**: terminate TLS at a reverse proxy for remote use.
- **[Worker setup](docs/operations.md#worker-installation)** — Fleet supports
  native and Docker workers on Linux, macOS and Windows. Choose a host
  download directory or use Docker-managed storage. For a paired native
  worker, use the [installer](docs/operations.md#additional-download-locations)
  in Fleet to share another directory. Fleet displays each
  worker's version and [release notices](docs/operations.md#worker-updates).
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
4. 🚧 **M5 daemon packaging** — systemd, Windows service scripts, logging,
   env config, remote attach docs. The Linux release passed in a container.
   Hosted CI remains unconfirmed and Windows checks are deferred.
5. ✅ **M6 HTTP/HTTPS + FTP** — ranged GET with resume, segmented downloads,
   passive-mode FTP with progress; `{"url": ...}` API.
6. ✅ **M7 DHT + magnet** — BEP-5/42 DHT, BEP-10 extension protocol,
   BEP-9 ut_metadata, BEP-11 PEX; magnet-only downloads.
7. ✅ **M8 ed2k** — link/hash codecs, server + peer wire downloads, Kad,
   source exchange, sharing.
8. ✅ **M9 BitTorrent extras** — BEP-6 fast extension, BEP-52 v2/hybrid.
9. ✅ **M10 optional** — web seeds, IPv6 transport and explicit FTPS are integrated. uTP and MSE/PE are opt-in. Peer obfuscation, credits and native part migration have tests. Server obfuscation has a loopback login test. Kad TCP, UDP and buddy callbacks pass on loopback. The aMule test verifies signed credits.
10. **M11 distributed fleet** — control plane + nodes over an authenticated
    mTLS control mesh, placement, static HTTP/FTP peers and managed exchange.
    Relay, delegation and encrypted recovery have packaged loopback tests. Native Windows verification is pending. See [docs/FLEET.md](docs/FLEET.md).
11. ✅ **M12 MCP server** — agent management over MCP 2026-07-28 (Streamable
    HTTP, dual-era legacy support): download and configuration tools,
    `edl://` resources and subscription streams. Design:
    [docs/MCP.md](docs/MCP.md).
12. ✅ **M13 dashboard client** — separate FastAPI backend-for-frontend +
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
