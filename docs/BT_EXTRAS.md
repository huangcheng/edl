---

# edl BitTorrent extras — BEP-6 and BEP-52 design and delivery plan

Milestone: **M9 — BitTorrent extras: BEP-6 + BEP-52** (✅ local acceptance). This
is the working design behind the M9 contract in
[ROADMAP.md](ROADMAP.md): the roadmap stays the acceptance contract, this
document carries the architecture, the decisions that are ours, and the
delivery order.

## 1. Current implementation

The TCP peer and listener negotiate Fast. The wire codec implements
messages 13–17 and 21–23. The v2 implementation validates the raw info
hash, file alignment, piece layers and Merkle proofs. Storage handles
short file tails and virtual hybrid padding. Layer and leaf replies use
monitored workers with two requests per peer and eight per torrent.
Hybrid fallback runs at a maintenance sweep with no peers, pending writes
or tracker request. It reuses verified pieces and starts discovery with
the truncated v2 hash. Only one swarm is active at a time.

The engine tests exercise both hybrid wire lengths and fallback, proof
serving after a restart, a changed file, and cache reuse. The HTTP suite
resumes a v2 magnet from authenticated metadata. A multi-file test replaces a peer that sends a bad proof and retries a
corrupt piece. The packaged daemon downloads v2 and hybrid files and a
v2 magnet from libtorrent on loopback. A separate test decodes tracker requests for
v1 start, v1 stop and truncated v2 start. It checks both hashes against
[libtorrent DHT announce alerts](https://libtorrent.org/reference-Alerts.html#dht-announce-alert)
from an isolated node with public bootstrap disabled.

## 2. What is fixed here and what is not

- **Fixed here:** the negotiation and state rules that are ours, the v2
  data model and layout abstraction, piece-layer storage and trust, the
  hybrid policy, untrusted-input bounds, the delivery slices.
- **Not fixed here:** message ids, field layouts, the exact Merkle proof
  format and the announce truncation rules — those come from BEP-6 and
  BEP-52 at implementation time, in the pure codec with golden vectors;
  the roadmap already requires the truncation rules to be re-checked
  against the BEP.

## 3. Fast extension (BEP-6)

- **Negotiation.** We set the fast bit (reserved byte 7, 0x04) on every
  connection, inbound and outbound. Fast messages are used only when
  both sides set it; receiving a fast message from a peer that did not
  negotiate it is a protocol error and drops the connection. Non-fast
  peers see exactly today's behaviour.
- **Have-all / have-none.** Against a fast peer a complete seed sends
  `have_all` instead of a full bitfield (empty: `have_none`); the
  bitfield stays for non-fast peers. Inbound, the existing handling
  applies; a second initial availability message closes the connection
  as required by BEP-6.
- **Reject.** While a peer is fast, every request we will not serve is
  answered with `reject`: choked (unless the piece is in the peer's
  allowed-fast set), missing piece, or invalid range. Outbound, a
  `reject` clears the matching in-flight request immediately instead of
  waiting for the request timeout; an unsolicited reject closes the connection. This is the main source of stuck-request bugs — one test
  covers the exact round trip.
- **Allowed fast.** While choking a peer we keep an allowed-fast set for
  it using the canonical BEP-6 IPv4 algorithm (up to 10 pieces).
  The set stays fixed for the connection. Peers may request these pieces
  while choked, subject to the outstanding request limit.

- **Suggest.** `suggest` is a scheduling hint only: an outbound request
  for a suggested piece is chosen first among equals. A suggest for an
  invalid index is ignored. Outbound hints are optional and remain open.
- No new configuration keys: the extension is negotiated per
  connection.

## 4. BitTorrent v2 / hybrid (BEP-52)

### 4.1 Data model

- `edl_bt_metainfo` gains a v2 build: `meta version` 2 with `file tree`
  (nested dict, leaf `{"": {length, pieces root}}`), `piece length` a
  power of two ≥ 16 KiB (≤ the existing 128 MiB bound), `piece layers`
  at top level. The normalized metainfo map gains: `meta_version`,
  `info_hash_v2` (SHA-256 over the raw info span, 32 B), `files` with
  per-file `pieces_root` and length, and `piece_layers`
  (`root → [32-byte hashes]`). Hybrids carry both `info_hash` and
  `info_hash_v2`. `id` stays the v1 hex when present, else the 64-hex v2
  hash.
- **Layout.** Downloads are grounded in a piece layout: v1 is the
  global byte space over the concatenated files (today's model); v2 is
  per file, each file padded to a whole piece, pieces never spanning
  files, each file verified with SHA-256 against its own piece layer and
  `pieces root`. Storage keeps byte addressing by file and offset; the
  coordinator maps `(layout, piece) → file ranges`. The on-disk files
  are identical either way; only the piece geometry differs.
- **Piece layers.** A v2 file's layer (concatenated 32-byte piece
  hashes) comes from the metainfo when present, otherwise from peers via
  the hash messages (21–23) and is verified against the file's
  `pieces root` before any byte of it is used. Fetched layers are
  persisted in `<state_dir>/<id>.layers` (validated on load) so a
  restart does not refetch. A layer that fails verification drops the
  peer and is refetched.
- **Piece length and blocks.** v2 block size for the hash protocol is
  16 KiB; the piece size is the torrent's piece length. Hash requests
  are bounded: at most 2 outstanding per peer, only within the piece
  count, and a `hashes` frame over 64 KiB is a protocol error.
- **Trust.** The only external anchor is `info_hash_v2`: the raw info
  span hashes to it, the file tree yields each file's `pieces root`,
  layers verify against those roots and pieces against the layers. A
  hybrid magnet carrying both `btih` and `btmh` must match both when the
  metadata arrives; a mismatch is rejected, as is a metadata blob that
  hashes to only one of them.

### 4.2 Swarm policy

- **Hybrid.** Prefer the v1 swarm — the existing engine, broadest
  compatibility — and fall back to the v2 swarm when v1 peers or
  metadata are not available; the download runs on one swarm at a time
  (piece geometry is not mixed). While on v1, the v2 hash is still
  exposed for announce and status.
- **v2-only.** Runs on the v2 swarm; metadata for a magnet arrives via
  ut_metadata keyed by the info-hash; layers are fetched via the hash
  messages.
- **Wire.** Where the wire carries 20 bytes only — handshake, tracker
  announce, DHT, ut_metadata key — the v2 hash is truncated to its first
  20 bytes per BEP-52. Hybrid discovery uses the active swarm hash.
  The loopback transition test observes the v1 start and stop, the
  truncated v2 start, and both announcements on a second DHT node.
- **Magnet.** `xt=urn:btmh:1220<64 hex>` is accepted; a magnet may carry
  `btih`, `btmh` or both; an unsupported `xt` never hides a supported
  one (today's rule kept).
- **File selection.** v2 per-file pieces make file selection a
  per-file want mask; v1 selection stays as it is.

### 4.3 Untrusted input

- `file tree`: depth cap (64), component count and name validation with
  the storage path rules, file count cap (4096), total size within the
  64-bit range; `pieces root` exactly 32 bytes, present for files larger
  than the piece length, absent (zeros) for smaller files.
- `piece layers`: every layer length is exactly the file's piece count ×
  32 bytes; a layer for an unknown root is ignored; layer entries above
  1 MiB are rejected before allocation.
- Hash messages: index ≤ piece count, proof depth and node count within
  the tree bounds of that file; anything else is a protocol error.
- v1 metainfo paths stay exactly as validated today; v2 reuses it.

## 5. Code map

| App | Module | Change |
|---|---|---|
| `edl_bt_core` | `edl_bt_v2_hash` (new) | per-file Merkle tree over 16 KiB blocks, `pieces root`, layer root, proof generate/verify, truncation helper |
| | `edl_bt_metainfo` | v2 build, hybrid build, normalized fields, validation |
| | `edl_bt_magnet` | `btmh`, both forms |
| | `edl_bt_wire` | ids 21–23 encode/decode with caps |
| | `edl_bt_piece` | unchanged (bitfields stay v1-shaped; v2 keeps the same per-torrent bitmap over global piece indexes) |
| `edl_bt` | `edl_bt_peer` | fast reserved bit, initial availability choice, reject/suggest/allowed-fast handling |
| | `edl_bt_torrent` | reject emission, allowed-fast serving while choking, suggest handling; layout abstraction, per-file pieces, layer fetch/store, hybrid swarm choice, v2 metadata |
| | `edl_bt_storage` | file/offset addressing under both layouts |
| | `edl_bt_announcer` | v2/hybrid announce hashes |
| | `edl_bt_listener` | fast reserved bit for inbound (`reserved/1`) |
| `edl_bt_dht` / `edl_dht` | announce | truncated v2 hash, hybrid discovery follows the active swarm |
| `edl_engine` | dispatch, snapshots | `info_hash_v2`, `meta_version` in status; id rule |
| `edl_api` | OpenAPI | new status fields only |

## 6. Delivery order

Dependencies: M9.1 and M9.2 are independent and pure-behavior first;
M9.3 needs M9.2; M9.4 needs M9.3; M9.5 last.

- [x] **M9.1 Fast extension behaviour.** Reserved bit (listener and
      peer), initial availability choice, reject emission and handling,
      canonical allowed-fast set, suggest hints. Gate: negotiation
      on/off over loopback; a request refused while choked yields reject
      and a freed in-flight slot; have_all/have_none interop with a fast
      test peer; an allowed-fast request while choked is served; a fast
      message from a non-fast peer drops the connection.
- [x] **M9.2 v2 pure core.** `edl_bt_v2_hash`, metainfo v2/hybrid
      builds, magnet `btmh`, wire ids 21–23, truncation helper. Gate:
      golden vectors for the Merkle tree, proofs, piece layers and
      hash messages; v2-only and hybrid metainfo fixtures parse with
      both hashes; hostile fixtures (deep tree, bad root length, layer
      size mismatch) rejected.
- [x] **M9.3 v2 transfer.** Layout abstraction in storage and the
      coordinator, per-file pieces, layer fetch/verify/store, v2 swarm
      download and seeding. Gate: in-test v2 seeder and leecher complete
      a multi-file download using hash requests; a bad layer drops the
      peer and is refetched; a corrupt piece is rejected and
      re-requested; restart does not refetch layers.
- [x] **M9.4 Hybrid and announce.** Dual-hash status and id, v1
      preference with v2 fallback, per-file selection, tracker and DHT
      announce rules. Gate: hybrid interoperates over both swarms;
      fallback switches when v1 has no peers; announces carry the hashes
      the BEP requires.
- [x] **M9.5 Integration.** v2 magnet metadata via ut_metadata, engine
      status fields, README, OpenAPI. Gate: v2 magnet added over
      `httpc` completes and reports the v2 id; API suites and every
      app's standalone suite green; compile, eunit, xref green.

## 7. Test matrix

| Layer | Tests |
|---|---|
| Pure | fast message vectors (exist); v2 tree/proof/layer vectors; metainfo v2/hybrid/hostile; magnet `btmh`/both/unsupported-first; wire 21–23 caps |
| Fast behaviour | negotiation on/off; reject round trip; allowed-fast while choked; suggest ignored when invalid; have_all/none interop |
| Layout | v1 global space unchanged; v2 per-file geometry with padding; storage read/write both layouts |
| v2 transfer | loopback seeder/leecher; bad layer; corrupt piece; layer persistence; hash-request caps |
| Hybrid | both swarms; fallback; dual id/status; announces |
| Regression | non-fast peers see old behaviour; v1 suite standalone; magnet without btmh unchanged |

## 8. Exit criteria

Golden vectors for fast messages (present), v2 info-hash, file tree,
piece layers, Merkle proofs and hash messages; hybrid parses with both
hashes and v2-only parses; an in-test v2 seeder/leecher completes using
hash requests and a hybrid interoperates over both swarms; a v2 magnet
fetches metadata; compile, eunit and xref green per app.
