---

# edl ed2k — design and delivery plan

Milestone: **M8 — ed2k** (🚧 in progress). This is the working design behind
the M8 contract in [ROADMAP.md](ROADMAP.md): the roadmap stays the
acceptance contract, this document carries the architecture, the rules
that are ours to decide, and the delivery order.

## 1. What is fixed here and what is not

- **Fixed here:** the app split, process model, download state machine,
  trust anchor, source model and caps, upload/sharing rules, untrusted-
  input budgets, resource bounds, API shape and the delivery slices.
- **Not fixed here:** every opcode, flag bit and field layout. Those come
  from the eMule protocol reference at implementation time and are
  recorded in one constants header per codec with the message name each
  value belongs to, covered by golden vectors captured from the
  reference. No protocol constant is copied from memory or from this
  document (AGENTS.md: never invent formats).
- Already in the tree and kept: part size 9,728,000 bytes, AICH block
  184,320 bytes, per-part MD4, root = MD4 over the concatenated part
  hashes (a single-part file is identified by its own part hash), link
  parsing and encoding.

## 2. Architecture

### 2.1 Apps

| App | Modules | Responsibility |
|---|---|---|
| `edl_ed2k_core` (new, pure) | `edl_ed2k_link`, `edl_ed2k_hash`, `edl_md4` (moved) | link codec, part/AICH hashing, MD4 |
| | `edl_ed2k_wire` (new) | eD2k framing and the server/client message codecs M8 uses |
| | `edl_ed2k_kad` (new) | Kad UDP message codec, contact and source entries |
| `edl_ed2k` (behavior) | `edl_ed2k_server` | one process per configured server |
| | `edl_ed2k_download` | one coordinator per file |
| | `edl_ed2k_peer` | one process per client connection, both directions |
| | `edl_ed2k_store` | per-download storage worker (`.part` writes, part verification reads) |
| | `edl_ed2k_share` | shared-file index by root hash, upload queue |
| | `edl_ed2k_kad_node` | UDP socket owner, routing table, lookups, publishes |
| | `edl_ed2k_listen` | inbound TCP listener and callback acceptance |

Pure codecs perform no I/O, clock reads or randomness; behavior apps
depend on their codec app, as with BitTorrent.

### 2.2 Process model

Mirrors the BitTorrent rules so the engine's invariants hold unchanged:

- One `gen_server` per download, one per server link, one per peer
  socket, one Kad node. Peers are unlinked and monitored; downloads are
  `temporary` supervisor children; the session owns the public
  `edl_downloads` registry and receives status snapshots, so list and
  status never make nested blocking calls.
- Disk I/O and hashing run in the storage worker or a monitored
  resume-check worker (`state: "checking"`); coordinators never block.
- Every monitor `DOWN` is handled and clears the in-flight blocks the
  process held; a crashing peer, server link or download never affects
  the others.
- Bounded everywhere: source table, connected peers, in-flight blocks,
  pending handshakes, upload queue, subscriber mailboxes.

### 2.3 Download state machine

`metadata → checking → downloading → seeding`, with `paused` and
`error` reachable from any active state.

1. **metadata.** The link yields `name`, `size`, root hash and the
   optional AICH root. The id is the 32-hex root hash; the same root
   added twice is `already_exists`.
2. **checking.** If `<dir>/<name>.part` exists, the worker hashes it
   part by part; a part counts as present only when its MD4 matches the
   corresponding hashset entry. The hashset is not known until a peer or
   the server-provided source answers it, so checking of an existing
   file waits for the first trustworthy hashset (§3.2) and otherwise
   starts from zero.
3. **downloading.** Blocks are requested per source, written at their
   offsets through the storage worker. A part is marked done when its
   MD4 matches. The optional AICH root is checked at finalization.
   Failed parts are requested from other sources. A source is dropped
   after supplying three bad parts.
4. **seeding.** Every part verified and the composed root hash equals
   the link's: the `.part` file is renamed to `<dir>/<name>`, the
   download enters the shared index and keeps serving.

Resume state lives in `<state_dir>/<id>.json` (parts done, bytes, name,
size, root hash, AICH root); both the file and the record are validated
on load as untrusted input.

### 2.4 Source model

- **Channels:** sources found via a server, via Kad, and via source
  exchange from connected peers. All land in one table keyed by
  `{address, port}` with the providing channel and a per-source state.
- **Caps (constants unless noted):** 500 sources per file, 20 connected
  at once, `edl_ed2k.max_inflight_blocks` per source (default 3), one
  outstanding file request per source.
- **Backoff:** a source that answers "queued" with a rank is retried
  after `max(30 s, rank × 30 s)` capped at 15 min; a source that fails
  is retried with the engine's usual backoff; three bad parts drop it.
- **Low ID.** A low client ID from a server means we cannot accept
  inbound connections; sources with a low ID are reached by asking a
  server both sides share for a callback. With `edl_ed2k.listen_port`
  `0` callbacks are impossible and only outbound connections are used.
  A high-ID client binds a pending callback to its server login, low ID,
  source port, file and owner. Up to 32 requests remain valid for 30
  seconds. A low-ID client can return up to 16 concurrent upload calls.
  Both greetings include the server endpoint per
  [aMule BaseClient.cpp](https://github.com/amule-project/amule/blob/master/src/BaseClient.cpp#L959).
  For legacy peers the decoder also accepts a missing tail. Such a hello
  cannot claim a pending callback. The request ID follows
  [the same-server branch](https://github.com/amule-project/amule/blob/master/src/BaseClient.cpp#L1432)
  and the return address follows
  [ServerSocket.cpp](https://github.com/amule-project/amule/blob/master/src/ServerSocket.cpp#L482).
  The [extended callback](https://github.com/amule-project/amule/blob/master/src/ServerSocket.cpp#L508-L545)
  includes the remote user hash and [connection options](https://github.com/amule-project/amule/blob/master/src/BaseClient.cpp#L2965-L2971).
  Truncated extensions are rejected. Required obfuscation fails closed
  if disabled. Loopback tests verify an encrypted callback and refusal.

The [standalone SX2 handler](https://github.com/amule-project/amule/blob/master/src/ClientTCPSocket.cpp#L1387-L1413)
in aMule checks a length that excludes the version and options. When the
peer advertises multipackets, edl uses the [multipacket branch](https://github.com/amule-project/amule/blob/master/src/ClientTCPSocket.cpp#L1098-L1138)
for SX2. Other peers retain standalone requests. The isolated
`packaging/test-amule.py` test transfers a compressed file and checks
signed credits with disposable identities. See the Linux CI job for
the read-only container invocation.

### 2.5 Upload and sharing

- Only entries in the shared index are served. The listener includes
  active downloads with verified MD4 parts, completed downloads and
  `edl_ed2k.shared_dir` when set. The directory index is
  built by a worker that hashes shared files at start (root hash →
  path); nothing is ever served by client-supplied path.
- Requests follow the protocol's queue: when all `edl_ed2k.upload_slots`
  (default 10) are taken, the requester receives its rank; slots are
  handed out FIFO. Blocks are served bounds-checked against the indexed
  size through the upload rate limiter.
- For partial downloads the index holds a monitored owner and a store
  process. The owner checks the entire range against verified parts before
  granting upload credit. Pausing withdraws the entry. AICH transfers wait
  until final verification. The part count follows
  [KnownFile.cpp](https://github.com/amule-project/amule/blob/master/src/KnownFile.cpp#L440)
  and part availability is least significant bit first. Direct Kad
  [source publication](https://github.com/amule-project/amule/blob/master/src/SharedFileList.cpp#L1103)
  begins after admission to the share index and alternates with lookups.

### 2.6 Untrusted input and budgets

- Every TCP frame: protocol byte, opcode and 32-bit length are read
  first; a frame longer than 1 MiB is dropped before any allocation.
  Zlib-packed frames (protocol byte `0xD4`) are inflated with a 1 MiB
  output budget — a small compressed frame may not expand without
  bound. Unknown opcodes are skipped by length, never fatal.
- Kad datagrams: 64 KiB cap, every field length-checked; contacts with
  invalid addresses are discarded.
- File names from links and messages pass the same path validation the
  BitTorrent storage applies before any file is created or renamed.
- Hashsets and part sizes are validated against the link's `size`
  before use (§3.2).

## 3. Trust and verification

### 3.1 Trust anchor

A link provides an MD4 root and optionally an AICH root. Each verified
part contributes to the AICH tree using the split rules in aMule
[`SHAHashSet.cpp`](https://github.com/amule-project/amule/blob/master/src/SHAHashSet.cpp).
Each part starts a fresh set of 180 KiB leaves. A link gives only the
root, so a mismatch is detectable after all parts have been checked.
The file keeps its partial name and the download enters the error state.
Partial-file recovery via `OP_AICHREQUEST` and `OP_AICHANSWER` is not
implemented.

### 3.2 Hashset acceptance

A peer's hashset is accepted only when its part count matches the link's
size and MD4 over the concatenated part hashes equals the root hash (a
single-part file: the one part hash equals the root). An accepted
hashset is remembered; a peer presenting a different hashset is dropped.
Checking of an existing `.part` file uses the first accepted hashset.

### 3.3 Transport

Public eDonkey traffic is observable. [M10.7](M10.md) adds optional
peer and server stream obfuscation. Neither authenticates the sender.
Credit totals affect queue priority only. A delegated ed2k transfer uses
the authenticated fleet data channel and the owner verifies the file
against its original link.

## 4. API and configuration

- `POST /api/downloads {"url": "ed2k://|file|..."}` → id = root hash.
- Status: `protocol: "ed2k"`, `state`, `parts`, `parts_have`,
  `sources: {total, connected, dropped}`, `downloaded` and `left`.
  Pause, resume, remove and download limits are wired through the engine.
  Upload accounting and rate reporting still need work.
- Config keys: `edl_ed2k.servers`, `edl_ed2k.listen_port`,
  `edl_ed2k.upload_slots`, `edl_ed2k.max_inflight_blocks`,
  `edl_ed2k.kad_enabled`, `edl_ed2k.kad_keywords`, `edl_ed2k.kad_bootstrap`,
  `edl_ed2k.shared_dir`. Each gets a `sys.config` default, a README
  config-table row and an `EDL_*` override.

## 5. Delivery order

Dependencies: M8.1 → M8.2 → M8.3 → M8.4; M8.5 needs M8.1 and may run in
parallel with M8.3/M8.4; M8.6 last.

- [x] **M8.1 Pure core.** Move the pure modules into `edl_ed2k_core`;
      `edl_ed2k_wire` and `edl_ed2k_kad` with the constants headers and
      golden vectors captured from the reference. Gate: known-answer
      vectors per message, framing vectors for all three protocol bytes,
      oversize frames and zlib bombs rejected, malformed Kad datagrams
      rejected without a crash.
- [x] **M8.2 Server link.** `edl_ed2k_server`: login with the persisted
      client hash, ID tracking, keepalive, rejection → rotate to the next
      server, publishing wanted hashes, found-sources into the source
      table, callback requests. An in-test loopback server implements the
      subset. Gate: login/high-ID/low-ID/rejection paths over loopback;
      sources parsed and deduplicated; a dead server reconnects with
      backoff and never fails a download.
- [x] **M8.3 Transfers.** `edl_ed2k_download`, `edl_ed2k_peer`,
      `edl_ed2k_store`: the state machine, hashset acceptance, block
      requests, part verification, queue handling, resume check. Gate:
      an in-test peer serves a small multi-part file end to end; a
      corrupted part is rejected and re-requested; a wrong hashset drops
      the peer; a queued source is retried by rank; a restart keeps
      verified parts.
- [x] **M8.4 Upload and sharing.** `edl_ed2k_share`, `edl_ed2k_listen`,
      the upload side of `edl_ed2k_peer`: index, slots, bounds-checked
      serving, callback acceptance. Gate: a second in-test client
      downloads from edl; a request beyond the indexed size is refused;
      the queue hands out slots FIFO; the index is rebuilt at start.
- [x] **M8.5 Source exchange and Kad.** Source-exchange messages between
      connected peers with caps; `edl_ed2k_kad_node` with bootstrap,
      lookup, publish and find-sources. Gate: a three-node loopback Kad
      cluster publishes and finds a source; exchange caps hold; Kad
      being down never fails a download.
- [x] **M8.6 Integration.** Engine dispatch for ed2k links, API, SSE
      events, config table, README, release app list. Gate: add via link
      over `httpc`, status/pause/resume/remove, SSE transitions; every
      app's suite standalone; compile, eunit, xref green.

### Current integration coverage

The API and SSE path is active. The runtime defaults to outbound direct
sources. A configured TCP port also enables the upload index and configured
server connection. Kad is a separate opt-in using the same port over UDP.
An additional opt-in publishes up to 16 distinct filename words per
completed download. The node indexes at most 4,096 keyword/file pairs
for 24 hours. It validates names and the target word before indexing.
`edl_ed2k_kad_node:find_keyword/2` returns results asynchronously as
`{ed2k_kad_files, Word, Files}`. It requests the first page for a single
word. The three-argument form accepts the encoded restrictive search
tree. Both the index and the receiving node evaluate it. The decoder
accepts up to 1,024 bytes, 63 terms and 24 levels. It implements
[Boolean and numeric operators](https://github.com/amule-project/amule/blob/master/src/kademlia/net/KademliaUDPListener.cpp#L780-L950)
and [filename matching](https://github.com/amule-project/amule/blob/master/src/kademlia/kademlia/Entry.cpp#L214-L269).
Only indexed fields can match. Additional publisher tags are discarded.
See aMule [word splitting](https://github.com/amule-project/amule/blob/master/src/kademlia/kademlia/SearchManager.cpp#L241),
[hash conversion](https://github.com/amule-project/amule/blob/master/src/kademlia/kademlia/Kademlia.cpp#L500)
and [UDP searches and publication](https://github.com/amule-project/amule/blob/master/src/kademlia/net/KademliaUDPListener.cpp#L873).

Loopback tests cover direct Kad2 sources, keyword indexing, SX1 and SX2. Plain fragments
advance the file offset. Packed fragments repeat the block start and
total packed length. The receiver caps accumulated bytes and fragments,
then verifies the exact inflated length before passing data to storage.
The uploader meters successful payload bytes per download and applies
one budget across its active sockets. For interoperability gaps see [M8](ROADMAP.md#m8--ed2k-).

## 6. Test matrix

| Layer | Tests |
|---|---|
| Pure | link vectors; MD4 part/root vectors; AICH vectors; wire framing for all protocol bytes; message codecs; Kad codec; zlib budget |
| Server link | login, ID change, rejection rotation, keepalive timeout, found-sources parsing, callback request |
| Transfers | end-to-end multi-part download; corrupt part; wrong hashset; queue rank wait; resume after restart; bad-source drop |
| Upload | index build; slot queue; bounds; callbacks |
| Kad / exchange | publish → find on three loopback nodes; exchange caps; Kad-down resilience |
| API | add via link; status fields; pause/resume/remove; SSE; 409 on duplicate root |

## 7. Exit criteria

Known-answer tests for link parsing, hashing, framing and the Kad codec;
a loopback server and two peers complete a download with queue wait,
resume and corrupt-part rejection; a loopback Kad cluster publishes and
finds sources; the API path works over `httpc`; no peer, server or Kad
input can crash a coordinator or exceed a budget; compile, eunit and
xref green per app.
