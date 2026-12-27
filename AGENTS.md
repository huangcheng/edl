# AGENTS.md

Guidance for AI coding agents working on **edl**, a multi-protocol
downloader in Erlang/OTP.

## What this project is

edl is a headless downloader daemon with one HTTP API (REST + SSE) for
BitTorrent, ed2k, HTTP/HTTPS and FTP. The current implementation is a
walking skeleton with a working BitTorrent v1 core; ed2k, HTTP and FTP are
placeholders for later milestones.

- User-facing documentation: `README.md`
- Milestone plans, specs and acceptance criteria: `docs/ROADMAP.md`
- CI: `.github/workflows/ci.yml`

## Repository map

```
apps/
├── base/
│   ├── edl_core/      shared basics: hex helpers, event bus
│   ├── edl_engine/    download session, ETS registry, supervision
│   ├── edl_api/       Cowboy REST + SSE handlers
│   └── edl_daemon/    top-level release application
├── bittorrent/
│   ├── edl_bt_core/   pure codecs: bencode, metainfo, magnet, wire,
│   │                  piece math, HTTP/UDP tracker
│   ├── edl_bt/        behavior: torrent/peer processes, announcer,
│   │                  storage, inbound listener
│   └── edl_bt_dht/    DHT placeholder (M7)
├── http/edl_http/     HTTP/HTTPS placeholder (M6)
├── ftp/edl_ftp/       FTP placeholder (M6)
└── ed2k/edl_ed2k/     ed2k placeholder (M8)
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

- The API currently has **no authentication**; bind it to loopback or a
  trusted reverse proxy.
- Mutating requests reject cross-site browser origins (`Origin` /
  `Sec-Fetch-Site`) as CSRF hardening.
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

## Privacy and repository hygiene

Never commit personal or machine-local data:

- names, emails, local filesystem paths, hostnames, tokens, credentials;
- private design specs, agent transcripts, OCR/review reports, crash dumps;
- local agent/editor state such as `.claude/`, `.codebuddy/`, personal skill
  directories, or local `skills-lock.json` churn;
- build outputs (`_build/`, `_checkouts/`), logs and temporary files.

The repository intentionally tracks a small set of public project skills
under `.agents/skills`; do not add personal skills there. Before every
commit, run `git status` and `git diff --cached`, and stage only intended
project files.

## Current status and next work

- BitTorrent v1 core works end to end; inbound peer listening and async
  resume hash-checking have landed.
- Still open in M3: upload choking algorithm, rarest-first piece selection,
  endgame mode.
- ed2k, HTTP/HTTPS, FTP and DHT remain placeholders; see
  `docs/ROADMAP.md` for the approved stage specs.
- Do not implement future milestones speculatively; follow the roadmap and
  keep each change within its milestone's acceptance criteria.

## Definition of done

A change is done when:

1. `rebar3 compile`, `rebar3 eunit` and `rebar3 xref` pass.
2. New behavior has tests, including failure paths where practical.
3. README/config/roadmap docs are updated when behavior or configuration
   changes.
4. No private data or local agent state is included in the commit.
5. The commit is pushed only when the user asks for it.
