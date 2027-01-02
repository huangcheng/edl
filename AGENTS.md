# AGENTS.md

Guidance for AI coding agents working on **edl**, a multi-protocol
downloader in Erlang/OTP.

**Privacy first:** never expose personal, private or machine-specific
information — including absolute paths, device details, credentials,
infrastructure or private content — in code, docs, commits, chat, tool
output or artifacts. See [Privacy is a hard constraint](#privacy-is-a-hard-constraint).

## What this project is

edl is a headless downloader daemon with one HTTP API (REST + SSE) for
BitTorrent v1/v2 and hybrid torrents, ed2k, HTTP/HTTPS and FTP/FTPS.
It supports distributed fleet management and an MCP server.

- User-facing documentation: `README.md`
- Milestone plans, specs and acceptance criteria: `docs/ROADMAP.md`
- CI: `.github/workflows/ci.yml`

## Repository map

```
apps/
├── base/
│   ├── edl_core/      shared basics: hex helpers, event bus
│   ├── edl_engine/    download session, ETS registry, supervision
│   ├── edl_fleet_core/ fleet wire formats, manifests and egress rules
│   ├── edl_fleet/     controller, workers, direct and relayed transfers
│   ├── edl_mcp_core/  MCP codecs and tool definitions
│   ├── edl_mcp/       MCP server and tool dispatch
│   ├── edl_api/       Cowboy REST + SSE handlers
│   └── edl_daemon/    top-level release application
├── bittorrent/
│   ├── edl_bt_core/   pure codecs: bencode, metainfo, magnet, wire,
│   │                  piece math, HTTP/UDP tracker
│   ├── edl_bt/        behavior: torrent/peer processes, announcer,
│   │                  storage, inbound listener
│   └── edl_bt_dht/    IPv4 and IPv6 DHT (BEP-5/42 and BEP-32)
├── http/edl_http/     HTTP/HTTPS downloads (streamed, segmented, resume)
├── ftp/edl_ftp/       FTP downloads (EPSV/PASV, REST resume)
└── ed2k/
    ├── edl_ed2k_core/ links, hashes, wire formats and part metadata
    └── edl_ed2k/      transfers, sharing, servers, peer exchange and Kad
```

Dependency direction: protocol codecs are pure and dependency-free;
behavior apps depend on their codec app; `edl_engine` composes protocols;
`edl_api` and `edl_daemon` sit on top.

## Build and test

Requirements: Erlang/OTP 27+ and rebar3. Use a standalone toolchain, not an
editor extension's bundled rebar3, so local builds match CI.

```sh
rebar3 compile
rebar3 eunit
rebar3 xref
rebar3 eunit --app=edl_bt_core     # run one app's suite standalone
gitleaks git --config .gitleaks.toml --redact --no-banner --verbose
rebar3 release
```

CI runs `rebar3 compile`, `rebar3 xref` and `rebar3 eunit` on OTP 27 with
rebar3 3.24. Keep all three green.

`_build/` and `_checkouts/` are local build/dependency state and are
gitignored. CI resolves `cowboy` from Hex; local `_checkouts` entries must
be complete git checkouts at the pinned versions if used.

## Architecture invariants

- **Pure codecs, effectful behavior.** Encoding/decoding/parsing lives in
  `*_core` apps and performs no I/O, clock reads or randomness. Every wire
  format gets golden-vector tests.
- **Process model.** One `gen_server` per torrent, one per peer socket.
  Peers are unlinked and monitored; torrents are `temporary` supervisor
  children; the session owns the public `edl_downloads` ETS registry and
  publishes status snapshots so API list/status never make nested blocking
  calls.
- **No blocking work in coordinators.** Disk I/O, piece hashing and network
  waits belong in worker processes or dedicated socket owners. Resume
  hash-checking runs in a monitored worker (`state: "checking"`).
- **Failure containment.** A crashing peer or download must not affect other
  downloads or the daemon. Handle every monitor `DOWN`; never leave an
  `in_flight` flag set after a worker crash.
- **Bounded resources.** Cap peer counts, pending handshakes, upload request
  queues, subscriber mailboxes and open file descriptors. Do not introduce
  unbounded caches or queues.
- **Untrusted input.** Metainfo, tracker responses, peer messages, magnet
  parameters and HTTP bodies are untrusted. Validate types, ranges and
  lengths before using them; return `{error, Reason}` at boundaries.
- **Path safety.** Validate the metainfo `name` and every path component;
  storage re-checks them. The API `dir` option is validated and can be
  confined with `edl_engine.allowed_dirs` (empty means unrestricted).
- **Dependencies.** OTP stdlib plus `cowboy`/`ranch`/`cowlib` only. New
  dependencies need a written justification and a roadmap note.

## API rules

- The API runs without authentication unless `edl_api.auth_token` is set;
  bind it to loopback or a trusted reverse proxy.
- Mutating requests from browsers must be same-origin or come from an
  origin in `edl_api.cors_origins` (`Origin` / `Sec-Fetch-Site`); on a
  loopback listener a browser request must also carry a loopback `Host`
  (or one in `edl_api.allowed_hosts`) — the DNS-rebinding defence.
- Error replies go through `edl_api_json:reply_error/3`, the single place
  that maps engine reasons to status codes and renders them UTF-8-safe.
- Request bodies are capped by `edl_api.max_body` (default 20 MB); larger
  bodies return 413.
- Use the shared JSON error shape (`{"error": ...}`) and map `not_found` to
  404, `already_exists` to 409, validation errors to 400 and engine
  unavailability to 503.
- Keep endpoint behavior documented in `README.md`; update it when routes or
  status fields change.

## Testing expectations

- Add or extend tests for every behavior change; do not weaken existing
  assertions to make a suite pass.
- Pure codecs: golden vectors and malformed-input cases.
- Behavior: loopback integration with an in-test peer/listener; cover
  resume, pause, malformed input and cleanup paths.
- API: exercise handlers over real HTTP (`httpc`) including error codes.
- An app's suite must run standalone with `rebar3 eunit --app=<app>`; do not
  make one app's tests depend on helper modules in another app's `test/`
  directory.
- If a check fails, report the failure and the command output; never claim
  success without running the check.

## Code style

- Follow OTP idioms and the existing module layout. Keep public APIs
  backward compatible unless the README/roadmap is updated.
- Module docs explain protocol constraints and non-obvious pitfalls; add
  comments only where the *why* cannot be expressed by names or structure.
- Prefer editing existing modules over adding one-off helpers or
  abstractions.
- Keep diffs focused: no unrelated formatting, refactors or drive-by changes.

## Privacy is a hard constraint

Never expose personal, private or machine-specific information anywhere:
not in code, comments, documentation, commit messages, branch names, PR or
issue text, chat replies, tool output, artifacts, screenshots, logs, CI
output, or uploaded files. This applies to the user, their devices, their
accounts, their network and their other projects.

### Never include

- **Identity and contact data:** real or preferred names, email addresses,
  usernames/handles, photos, phone numbers, home addresses, employer or
  school, government IDs, payment details, health information.
- **Absolute paths and filesystem layout:** drive letters, home directories,
  temp directories, cloud-sync paths, project checkout locations, local
  usernames embedded in paths, or any `C:\...`, `/home/...`, `/Users/...`
  string. Use repo-relative paths or placeholders such as `/path/to/...`.
- **Machine and device details:** hostname, OS name/build/version, device
  model, serial numbers, CPU/GPU/RAM, MAC addresses, IP addresses, Wi-Fi
  SSID/BSSID, IMEI/Android ID, BIOS/hardware UUIDs, screen resolution,
  battery, timezone/locale/geolocation, installed software versions tied to
  the machine, local usernames.
- **Credentials and authentication material:** passwords, API keys, bearer
  and refresh tokens, cookies, OAuth codes, private keys, certificates,
  SSH agent contents, `.erlang.cookie`, 2FA secrets, session IDs, WebAuthn
  data, connection strings with embedded credentials.
- **Private infrastructure:** self-hosted domains and URLs, internal
  hostnames/IPs, ports tied to a specific machine, reverse-proxy, VPN or
  overlay-network names, network topology, firewall rules, cloud project
  IDs, package-registry URLs containing credentials.
- **Private content:** personal notes and specs, chat or agent transcripts,
  OCR/review reports, memory files, prompts, screenshots, logs, crash dumps,
  databases, browser profiles, emails, messages, documents, EXIF or document
  metadata.
- **Local agent/editor state:** `.claude/`, `.codebuddy/`, personal skill
  directories, local `skills-lock.json` churn, memory directories, session
  histories, editor-specific toolchains.
- **Build artifacts:** `_build/`, `_checkouts/`, crash dumps, logs, release
  archives that embed absolute paths or machine information.

### How to handle it

- Redact or summarize tool output before quoting it. Never paste raw output
  that contains personal data.
- Refer to devices generically ("the device", "the local machine") — never
  name a personal device or its specifications.
- Use placeholders (`<user>`, `<host>`, `<repo>`, `/path/to/...`) instead of
  real values in examples and documentation.
- Never commit machine-specific configuration; keep it local and gitignored.
- Never upload local files, screenshots or documents to third-party services
  without explicit approval.
- If personal data appears necessary for a task, ask first and use the
  minimum; credentials and secrets are never included.
- Before every commit, push, PR or issue, run `git status` and
  `git diff --cached` and scan for absolute paths, hostnames, emails,
  usernames, tokens and machine details. Stop and redact if anything is
  found.
- Secret scanning is mandatory. CI runs gitleaks on the full history; locally
  install the hook once with `git config core.hooksPath .githooks` and run
  `gitleaks git --config .gitleaks.toml --redact --no-banner --verbose`
  before committing. Never disable a rule or add a broad allowlist to hide a
  real finding; use `.gitleaksignore` only for verified false positives with
  an explanation.

The repository intentionally tracks a small set of public project skills
under `.agents/skills`; do not add personal skills there.

## Protocol compliance is a hard requirement

edl must fully honor and implement **both** protocol families. Neither is
optional, and neither may be treated as a simplified or partial
implementation:

### BitTorrent

Implement the applicable BitTorrent Enhancement Proposals exactly,
including the core protocol and the extensions required for a real client:

- BEP-3 core protocol, metainfo, tracker and peer wire semantics.
- BEP-5/42 DHT, BEP-9 metadata exchange, BEP-10 extension protocol,
  BEP-11 PEX, BEP-15 UDP tracker, BEP-23 compact peers.
- BEP-6 fast extension, BEP-7 IPv6 tracker, BEP-20 peer ID convention,
  BEP-27 private torrents, BEP-17/19 web seeds.
- BEP-29 uTP, BEP-32 IPv6 DHT, BEP-52 BitTorrent v2 / hybrid metafiles.
- Correct `info_hash` computation over the exact `info` byte span, piece
  boundaries, block sizes, bitfield ordering, handshake ordering and
  choke/unchoke/interest state machines.

### eDonkey Network

Implement the eDonkey2000 protocol and the eMule protocol family as a real
interoperable client, not a subset:

- eDonkey2000 server and client TCP protocols, including framing, message
  IDs, little-endian fields, handshakes, file requests, hashsets, queueing,
  source exchange and callback handling.
- eMule extensions: source exchange, compressed transfers, protocol
  obfuscation, credits and queue-ranking behaviour where required.
- Kad: Kademlia routing, bootstrap, publish/find-source operations,
  keyword/source handling and 128-bit node IDs.
- Hashing: MD4 part hashes over 9,728,000-byte parts, root-hash
  verification, and AICH SHA-1 hash-tree verification.
- ed2k link parsing, including AICH and source parameters.

### Conformance rules

- The specification wins over existing code. When code and a spec disagree,
  fix the code and add a regression test.
- Verify every protocol constant, field size, endianness, message ID and
  state transition against the authoritative BitTorrent BEP or the
  eDonkey/eMule reference implementation; never guess or invent formats.
- A protocol feature is not done because a codec exists. It is done only
  when the wire bytes, state machine and interoperability are tested:
  golden vectors plus loopback/integration tests, and reference-client
  interoperability where practical.
- Do not silently deviate. Any unavoidable deviation must be documented in
  the code and in the relevant roadmap section, with the spec reference and
  the reason.
- Protocol placeholders are temporary milestones, never completion. Track
  every required feature in `docs/ROADMAP.md` and keep the spec coverage
  matrix current.
- Preserve the `private` flag and other protocol security semantics;
  spec compliance never justifies accepting malformed or unsafe input.

## Current status and next work

- BitTorrent includes rarest-first selection, DHT, PEX, web seeds,
  v2/hybrid downloads, uTP and MSE. ed2k supports direct transfers,
  server and Kad discovery, and final AICH verification.
- Open work includes AICH partial-file recovery, aMule `.part.met` 0xE0
  compatibility checks, BEP-52 hybrid upgrade signaling, hosted CI,
  Windows service verification and public NAT traversal verification.
- Do not implement future milestones speculatively; follow the roadmap and
  keep each change within its milestone's acceptance criteria.

## Definition of done

A change is done when:

1. `rebar3 compile`, `rebar3 eunit` and `rebar3 xref` pass.
2. `gitleaks git --config .gitleaks.toml --redact --no-banner --verbose`
   reports no leaks.
3. New behavior has tests, including failure paths where practical.
4. For protocol changes, the applicable BitTorrent BEP or eDonkey/eMule
   specification section is identified, implemented exactly, and covered by
   golden-vector plus interoperability tests.
5. README/config/roadmap docs are updated when behavior or configuration
   changes.
6. No private data or local agent state is included in the commit.
7. The commit is pushed only when the user asks for it.
