# edl dashboard — design and delivery plan

Milestone: **M13 — Dashboard client (FastAPI + React)** (✅ local acceptance tests).
A separate client application, not part of the edl daemon release. The
daemon stays headless: this app is one more HTTP client of the public
REST + SSE API (and the fleet API when M11 is enabled). MCP (M12) is for
agents and is not used here.

## Local acceptance evidence

The separate `edl-dashboard` repository contains the FastAPI service,
React client, Dockerfiles, Compose setup and tests. Its README covers
configuration, persistent deployment and commands. Build edl with
`rebar3 release` first for the native browser tests.

- Backend tests cover session rotation and logout, CSRF, action routing,
  folder queries, upstream errors, slow subscribers and reconnect.
- Frontend tests cover adding a source, pause rollback, priority changes,
  node drain and stream cleanup.
- Playwright exercises a standalone release, a control with a member and
  a Compose deployment. It submits a URL and a torrent, observes progress,
  pauses and resumes, changes limits, file priority and settings, and
  removes tasks. The fleet run also exercises drain and undrain. The
  layout check includes the five specified widths and 390 pixels.

The UI uses Radix primitives and local styled components. A single
process runs the event hub and owns session invalidation. Folder history
is in memory and scoped to the selected member. The picker navigates by
server-provided parent and root paths. Up from a root lists the available
locations. A pasted path must be inside a shared location. The worker
validates it before selection. Use the [Fleet installer](operations.md#additional-download-locations)
to share additional host folders.

## 1. Goals

- **Human control surface.** See and manage downloads, files, limits and
  config; watch progress live; manage fleet nodes when the fleet is
  enabled.
- **One client, two tiers.** A Python FastAPI backend-for-frontend (BFF)
  owns credential custody, session auth, SSE fan-out and fleet-aware
  aggregation; a React SPA owns the UI.
- **Safe by default.** Server-side token custody, HttpOnly sessions, CSRF
  protection, loopback/private bind, no secrets in the browser bundle.
- **Responsive and polished.** Shared column-track grid, equal-size cards,
  no horizontal overflow at any tested width; every page swept.
- **Testable.** Contract tests against a fake edl, component tests,
  Playwright E2E against a real daemon in compose.

## 2. Non-goals

- Reimplementing download logic; edl is the source of truth.
- Using MCP for UI data (REST + SSE is the right fit).
- A mobile-native app; the SPA is responsive instead.
- Multi-user accounts/RBAC; single-operator use with one credential.
- Being bundled into the Erlang release.

## 3. Architecture

```
Browser (React SPA)
   │  HTTPS; HttpOnly session cookie + CSRF token
   ▼
edl-dashboard BFF (FastAPI)
   │  REST + SSE; edl bearer token kept server-side
   ▼
edl daemon (standalone) or control plane (fleet, M11)
```

- The BFF holds the edl token, shapes UI-friendly responses, fans out one
  upstream SSE subscription to many browsers and maps edl errors to UI
  errors. When pairing is enabled it keeps up to 64 requests in memory
  for five minutes. Restarting the dashboard cancels pending approvals.
- In fleet mode the BFF points at the control plane; fleet endpoints 503
  on a standalone daemon and the UI hides fleet views gracefully.
- The SPA is built statically and served by the same FastAPI process in
  the default single-container deployment; a separate static host is
  possible.

## 4. Backend (FastAPI BFF)

**Stack.** Python 3.12+, FastAPI, Uvicorn, httpx (async REST/SSE client),
Pydantic v2, sse-starlette, pytest + pytest-asyncio + respx, ruff, mypy,
uv lockfile.

**Endpoints (UI-shaped, not a blind proxy):**

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/health` | BFF + upstream reachability |
| POST | `/api/session` | sign in with the dashboard username and password |
| DELETE | `/api/session` | log out |
| GET | `/api/downloads` | list (fleet-aware merge from upstream) |
| POST | `/api/downloads` | add (URL/base64 torrent, dir, peers, placement fields) |
| GET | `/api/downloads/{id}` | status |
| POST | `/api/downloads/{id}/{pause,resume,remove,remove_files}` | remove keeps files by default. Only remove_files asks the owner to delete data |
| GET/PATCH | `/api/downloads/{id}/files` | file priorities |
| PATCH | `/api/downloads/{id}/limits` | per-download limits |
| GET/PATCH | `/api/config` | global config |
| GET | `/api/fleet/nodes` | nodes with last reported `version`, `install_method`, `platform`, `auto_update` and `update_available`, plus nullable `latest_worker_version` and `worker_release` with the available ZIP digest and image |
| GET | `/api/fleet/nodes/{id}/update` | Dashboard session required. Supply `version`, `method` and `platform` to download a matching portable ZIP or Docker guide for an enrolled worker with an update available. Add `migrate=true` for a one-time native service updater. |
| POST | `/api/fleet/nodes/{id}/update` | Signed-in, CSRF-protected request with the advertised `version` only. 202 means restarting. Check the reconnected worker version for confirmation. |
| DELETE | `/api/fleet/nodes/{id}` | Permanently revoke access and remove the worker from Fleet. Local data stays intact. |
| GET/PATCH | `/api/fleet/nodes/{id}` | node detail, drain, labels |
| GET/POST | `/api/fleet/pair` | inspect installer availability and digests (`python_sha256`, `powershell_sha256`, `native_sha256`, `worker_sha256`) or approve a pending worker code with an operator session |
| GET | `/worker/install.py` | public Python installer for native and Docker workers on Linux and macOS |
| GET | `/worker/install.ps1` | public PowerShell installer for Docker Desktop in Linux container mode |
| GET | `/worker/install-native.ps1` | optional PowerShell installer for [native Windows workers](operations.md#native-windows-worker) |
| POST | `/worker/pair` | worker polling with proof, public key and optional `native` flag, 1 KiB request limit. Only a successful native claim includes the application package |
| GET | `/api/fs` | directory listing for the picker (`node` optional; roots/listing) |
| GET | `/api/events` | SSE stream (cookie auth) |
| GET | `/api/version` | BFF/edl versions |

**Auth.** Local login requires the dashboard operator's username and password.
The BFF creates a signed HttpOnly session (`SameSite=Strict`,
`Secure` under TLS) and keeps the token server-side. Every mutation
requires a CSRF token. Reverse-proxy authentication (trusted header) is an
alternative mode for private deployments. The SPA never sees the edl
token.

**SSE fan-out.** One shared upstream subscription to edl `/api/events`
per BFF, fanned out to browser clients through `/api/events` with bounded
per-client queues and drop-slow policy; upstream reconnect uses backoff;
clients reconnect with `EventSource` and recover via a status refetch.

**Errors.** Upstream status codes and the shared error shape are mapped
1:1 where meaningful (404 → not found, 409 → conflict, 400 → validation,
503 → engine/fleet unavailable); unexpected upstream failures become 502
with a sanitized message. No upstream bodies with secrets are forwarded.

## 5. Frontend (React SPA)

**Stack.** React (latest stable) + TypeScript (strict), Vite, TanStack
Query (server state) + TanStack Router, Tailwind CSS v4 + shadcn/ui
(Radix), Recharts, Zustand for UI state, zod + react-hook-form for forms,
Vitest + Testing Library, Playwright for E2E, ESLint + Prettier.

**Pages.**

- **Overview:** active downloads, aggregate rates, fleet node health.
- **Downloads:** table/cards with live progress; detail drawer with
  pieces, peers, files, limits, actions; add dialog (URL/torrent, dir,
  peers, target node when fleet is enabled) with a folder picker bound to
  the selected node — roots and default folder first, breadcrumb/up
  navigation, client-side filter, recent folders, virtualized list and an
  offline-node state. The same picker targets the local daemon in
  standalone mode; paths are opaque strings from the API.
- **Fleet** shows the controller, worker connectivity, last check-ins and
  [worker update notices](operations.md#worker-updates). It also shows
  free download slots. Each worker offers scoped downloads, key/value
  placement labels and pause/resume assignments (drain/undrain).
  [Docker pairing](operations.md#docker-worker-pairing) and the manual
  [release CLI](operations.md#fleet-enrollment) keep enrollment secrets
  outside the browser. The dashboard tracks
  the live event feed independently of worker health. Standalone mode
  hides Fleet.
- With `EDL_ROLE=control_only`, the controller is excluded from download
  destinations. The picker selects an available worker and keeps the
  selected folder tied to that worker. Settings explains where to configure
  worker defaults. The UI disables submission when no worker is available.
- **Settings:** download dir, remember-last-dir, global limits.
- **Events:** live event log from SSE with filtering.

**State and data.** TanStack Query for REST with cache invalidation on
SSE events; a single SSE hook feeds a query-client event bus; optimistic
updates for pause/resume with rollback on failure.

**Design standards.** One shared column-track grid per page (cards span
tracks, seams align), equal-size cards per row, tables scroll inside
their container, drawers full-width on narrow screens, and a responsive
sweep at 1900/1440/1280/1024/768 with `scrollWidth > clientWidth` checked
on every page. Visual language follows the operator's existing console
family (deep-ink frame, cool-gray workspace, single accent).

## 6. Security

- Token custody server-side only; sessions HttpOnly + SameSite=Strict;
  CSRF token on mutations; CSP and no inline scripts.
- Bind loopback/private by default; TLS via reverse proxy; no public
  exposure unless deliberately configured.
- Upstream errors sanitized; no tokens in URLs, logs or the SPA bundle.
- Input validated with Pydantic/zod on both tiers; path and dir fields
  are validated by edl again.
- Rate-limit login and mutation endpoints; session TTL and logout
  everywhere.

## 7. Configuration

| Key | Default | Description |
|---|---|---|
| `EDL_URL` | `http://127.0.0.1:37878` | upstream edl/control plane |
| `EDL_TOKEN` | — | edl bearer token (server-side) |
| `DASHBOARD_SECRET` | — | session-signing secret |
| `DASHBOARD_USERNAME` | — | operator name required for local sign-in |
| `DASHBOARD_PASSWORD` | — | dashboard password required for local sign-in |
| `DASHBOARD_BIND` | `127.0.0.1:8080` | BFF bind |
| `DASHBOARD_ALLOWED_ORIGINS` | same-origin | extra browser origins |
| `DASHBOARD_SESSION_TTL` | `86400` | seconds |
| `DASHBOARD_NATIVE_WORKER` | disabled | set to `1` for native-only pairing with a staged portable worker package |
| `DASHBOARD_WORKER_IMAGE` | disabled | trusted worker image available on the target Docker host |
| `DASHBOARD_WORKER_NETWORK` | Docker default | optional shared network for local tests |
| `DASHBOARD_TRUSTED_PROXY_AUTH` | `false` | accept reverse-proxy identity |
| `DASHBOARD_SSE_QUEUE` | `100` | per-client bounded queue |

## 8. Testing

- **Backend:** pytest unit tests for auth/CSRF/error mapping; respx
  contract tests against a fake edl (REST + SSE), including fleet 503
  degradation and slow-client drops.
- **Frontend:** Vitest component tests for the critical flows (add,
  pause/resume, files, fleet drain) and the SSE hook.
- **E2E:** Playwright against compose (real edl daemon + BFF + SPA):
  login, add URL download, watch progress, pause/resume/remove, fleet
  drain when enabled.
- **Responsive:** scripted viewport sweep at 1900/1440/1280/1024/768 on
  every page asserting no horizontal overflow.
- **Docs:** README matches the served endpoints and pages.

## 9. Delivery plan

- [x] **M13.1 Skeleton and BFF.** Separate repository, FastAPI app,
      config, session auth + CSRF, edl client, error mapping, health,
      Docker, contract tests with a fake edl.
- [x] **M13.2 React shell and design system.** Vite/React/TS app, routing,
      TanStack Query, API client, SSE hook, login, layout grid, theme,
      build served by FastAPI.
- [x] **M13.3 Downloads UI.** List/detail/add/actions/files/limits,
      live updates, loading/empty/error states, component tests.
- [x] **M13.4 Fleet UI.** Nodes list/detail, labels, drain, placement in
      the add dialog; graceful degradation when fleet is disabled.
- [x] **M13.5 Settings, events and polish.** Config page, event log,
      responsive sweep, accessibility pass, Playwright E2E, packaging and
      docs.

Dependencies: M4 (auth) and M6 (downloads), both done; fleet views track
M11 and degrade gracefully without it. MCP (M12) is not required — the
dashboard and MCP are parallel clients.

## 10. Acceptance

- [x] A user can log in, add a URL/torrent download, watch live progress,
      pause/resume/remove, manage file priorities and limits, and edit
      global config entirely through the UI.
- [x] The folder picker lists the selected node's directories within its
      configured roots, defaults to that node's download dir, handles
      offline nodes, and never constructs paths client-side.
- [x] Fleet views list nodes, show labels/capacity and drain/undrain when
      M11 is enabled; the UI hides them cleanly on a standalone daemon.
- [x] Sessions are HttpOnly with CSRF-protected mutations; the edl token
      never appears in browser storage, URLs, logs or the bundle.
- [x] SSE updates arrive without manual refresh; reconnect and recovery
      work after upstream restarts; slow clients do not block others.
- [x] Responsive sweep at 1900/1440/1280/1024/768 passes on every page
      with no horizontal overflow; cards share column tracks.
- [x] Backend contract tests, frontend component tests and Playwright E2E
      pass; Docker images build; README/docs updated.

Out of scope: download logic, MCP-based UI data, multi-user RBAC, native
mobile apps, and bundling into the edl release.

## 11. Decisions and open questions

- **Separate repository.** Keeps edl's build OTP-only and matches how the
  operator runs other consoles; the dashboard consumes only public
  APIs.
- **FastAPI BFF over a static SPA.** Justified by server-side token
  custody, session/CSRF handling, SSE fan-out with bounded queues, and
  fleet-aware aggregation; the BFF stays stateless and edl remains the
  source of truth.
- **React + TanStack + Tailwind v4.** Current stable stack at
  implementation time, locked by lockfile; no UI framework churn.
- **REST + SSE, not MCP.** MCP is a tool-calling protocol for LLMs; UI
  data flows need bulk status and subscriptions.
- Open: whether to add download history/analytics in the BFF (not in
  M13); whether to serve the SPA from a separate static host for
  scale-out (single container is the default).
