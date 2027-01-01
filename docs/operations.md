# Operating edl

## Requirements

- Erlang/OTP 27+ and rebar3.
- A release built with `rebar3 release`.
- Install the system trust store (`ca-certificates` on Debian) before
  running the release. On minimal images OTP's HTTP client may try to
  initialize the system CA store even for a plain HTTP probe.
  `EDL_HTTPS_CA_FILE` adds trusted roots for edl's TLS connections.

## Release verification

After `rebar3 release`, run `python3 packaging/test-release.py` from the
repository root with OpenSSL on the command path and standard process
tools available. The test starts the packaged release with temporary
state, checks FTPS session reuse under TLS 1.2 and TLS 1.3, restarts
the control and a member, verifies encrypted recovery of a missing active
task and exercises static chunk exchange and opt-out.
When aria2c is available it checks an encrypted private torrent transfer.
With the optional libtorrent 2 Python bindings it also tests v2, hybrid
and v2 magnet downloads over loopback, then checks the hybrid tracker
and DHT transition. Linux CI installs both clients and runs a separate
aMule transfer in a container with external networking disabled.
It checks HTTP health and exercises `ping`, `remote_console` and `stop`.
The test disables burst suppression on its isolated log handler and
checks the configured rotation threshold and level filtering. The daemon
defaults `ERL_CRASH_DUMP` to the configured log directory. An explicit
environment setting takes precedence. On systems with named pipes the
release test sends at most 512 bytes from a disposable VM to a pipe at
the configured location and discards them. CI also runs `systemd-analyze verify` against
the unit with its executable pointed at the build.

## Linux (systemd)

1. Build the release:

   ```sh
   rebar3 release
   ```

2. Install it (creates the `edl` system user, state/log directories and the
   systemd unit):

   ```sh
   sudo PREFIX=/opt/edl sh packaging/install.sh
   ```

3. Configure overrides in `/etc/edl/edl.env` (see Environment variables) and
   restart:

   ```sh
   sudo systemctl restart edl
   ```

The unit runs `/opt/edl/bin/edl foreground` as the `edl` user, with
`/var/lib/edl` (state/downloads) and `/var/log/edl` writable. Downloads can be
redirected with a drop-in (`systemctl edit edl`) and `ReadWritePaths=`.

## Windows service

Build the release, then from an elevated PowerShell prompt:

```powershell
.\packaging\windows\install-service.ps1
```

Remove it with:

```powershell
.\packaging\windows\uninstall-service.ps1
```

The scripts call the [relx service wrapper](https://github.com/erlware/relx/blob/main/priv/templates/extended_bin_windows#L290-L318)
in `_build/default/rel/edl`. It registers the versioned display name
with the bundled [erlsrv](https://github.com/erlang/otp/blob/OTP-27.3/erts/doc/references/erlsrv_cmd.md#L168-L238)
and uses `init:stop().` for graceful shutdown. The service account needs
write access to the configured download, log and state directories.
Set configuration in the release before registering it. An interactive
shell’s environment is separate from the service environment.

Check the service reports Running and automatic startup, then confirm
`GET /api/health` reports `ok` and the configured log receives entries.
Stop the service, verify the listener closes, restart it and check
health again. After uninstall, confirm the service is absent and the
data is intact. The Windows CI job runs `packaging/windows/test-service.ps1`
on a disposable runner. Manual validation remains outstanding.

## Environment variables

Environment variables override `sys.config` at startup.

| Variable | Meaning |
|---|---|
| `EDL_DOWNLOAD_DIR` | default download directory |
| `EDL_LISTEN_PORT` | BitTorrent listen port (`0` = ephemeral) |
| `EDL_BT_LISTEN_IPV6` | enable the IPv6 peer listener when available (default true) |
| `EDL_BT_WEB_SEEDS` | allow outbound HTTP(S) requests to torrent web seeds (default true) |
| `EDL_FTP_STARTTLS` | opportunistic TLS for plain FTP URLs (default false). FTPS always requires TLS |
| `EDL_ED2K_LISTEN_PORT` | TCP sharing and optional Kad UDP port. Zero disables both |
| `EDL_ED2K_SERVERS` | comma-separated server endpoints in `host:port` form |
| `EDL_ED2K_SHARED_DIR` | optional directory of files intended for public upload |
| `EDL_ED2K_SERVER_OBFUSCATION` | require eMule server negotiation on every configured server endpoint, disabled by default. Use the server’s obfuscated port |
| `EDL_ED2K_OBFUSCATION` | opt in to peer TCP obfuscation where the recipient hash is known |
| `EDL_ED2K_SECURE_IDENT_FILE` | optional dedicated aMule `cryptkey.dat` identity. Use a private, service-readable file only for legacy queue credits. See [identity constraints](M10.md#7-ed2k-extras-after-m8) |
| `EDL_ED2K_CREDITS` | keep a bounded peer ledger and weight the upload queue, enabled by default when listening |
| `EDL_ED2K_UPLOAD_SLOTS` | simultaneous upload slots |
| `EDL_ED2K_MAX_INFLIGHT_BLOCKS` | pending block requests per source |
| `EDL_ED2K_KAD_KEYWORDS` | publish completed filenames and sizes to Kad, disabled by default |
| `EDL_ED2K_KAD_FIREWALL_CHECKS` | enable Kad TCP checks and answer TCP and UDP callback requests, disabled by default |
| `EDL_ED2K_KAD_UDP_HELPER` | `auto` or one trusted IPv4 helper’s TCP `host:port` for an inbound UDP check every 30 minutes. Set a nonzero listener port, enable Kad and firewall checks and use a helper outside the routing table. Automatic selection uses a separate Kad lookup. Empty by default. See [reachability limits](M10.md#7-ed2k-extras-after-m8) |
| `EDL_ED2K_KAD_BUDDY` | `disabled` by default. Set `request` on a firewalled publisher or `serve` on a reachable relay. Enable Kad and a nonzero port. Serving requires successful TCP and UDP checks |
| `EDL_ED2K_KAD_ENABLED` | opt in to Kad2 source discovery and publication |
| `EDL_ED2K_KAD_BOOTSTRAP` | comma-separated Kad bootstrap endpoints in `host:port` form |
| `EDL_MAX_PEERS_PER_TORRENT` | peer cap per torrent |
| `EDL_UPLOAD_SLOTS` | upload slots for the choking algorithm |
| `EDL_ALLOWED_DIRS` | comma-separated allowed `dir` roots; empty = unrestricted |
| `EDL_MAX_DOWNLOAD_RATE` | global download limit in KiB/s (`0` = unlimited) |
| `EDL_MAX_UPLOAD_RATE` | global upload limit in KiB/s (`0` = unlimited) |
| `EDL_REMEMBER_LAST_DIR` | remember an explicit per-download folder as the next default (`true`/`false`) |
| `EDL_STATE_DIR` | resume-state directory for URL downloads |
| `EDL_HTTP_CONNECTIONS` | segmented HTTP/HTTPS connection count |
| `EDL_DHT_ENABLED` | run the BitTorrent DHT node (`true`/`false`; default `true`) |
| `EDL_DHT_IPV6` | enable IPv6 DHT on an active global address when IPv6 listening is enabled (default `true`) |
| `EDL_DHT_PORT` | DHT UDP port (default: the listen port; `0` = ephemeral) |
| `EDL_DHT_EXTERNAL_IP` | the node's public IPv4 address, used for its BEP-42 node ID |
| `EDL_DHT_BOOTSTRAP` | comma-separated `host:port` or `[IPv6]:port` bootstrap routers |
| `EDL_API_IP` | API bind address |
| `EDL_API_PORT` | API port |
| `EDL_API_TOKEN` | bearer token; unset disables auth |
| `EDL_API_CORS_ORIGINS` | comma-separated allowed origins, or `*` |
| `EDL_API_MAX_BODY` | maximum request body bytes |
| `EDL_LOG_DIR` | log directory (default `./log`) |
| `EDL_LOG_LEVEL` | log level (for example `info`, `debug`) |

## Worker installation

In **Fleet → Connect worker**, choose the operating system of the machine
that stores the downloads. Choose **Native** or **Docker**. Approval
always requires a code from the worker and a signed-in operator.

| Worker | Native | Docker |
|---|---|---|
| Linux | Python 3.9+, curl, Erlang/OTP 27+ with escript, systemd user manager | Python 3.9+, curl and Docker |
| macOS | Python 3.9+, curl, Erlang/OTP 27+ with escript, launchd | Python 3.9+, curl and Docker Desktop |
| Windows x64 | PowerShell 5.1 or 7, portable Erlang included | PowerShell 5.1 or 7 and Docker Desktop with Linux containers |

**Host downloads folder** is a path on the worker. On Windows, Linux and macOS,
native and Docker installers expand `~/Downloads` using the home directory of
the account running setup. Use `~/Downloads/edl` as a dedicated default folder.
An absolute path also works. Use a dedicated writable
directory, separate from the application and its private state. This setting
is used to construct the local command. It is not sent with the pairing
request. The default folder does not limit native worker access.
The Windows installer opens a folder chooser unless a path or the default
folder option is selected. Unix installers use the worker's own downloads
folder when no path is given.
Changing setup options does not move data from an existing worker.

## File name conflicts

Worker v0.8.8 accepts a per-download `collision` option. The dashboard
stores the default in this browser under **Settings → New download preferences**.
Use the same selector in **Add download** to change just one task.

- `keep_both` reserves the first available filename or torrent folder.
  For example, a second `sample.iso` becomes `sample (1).iso`. A multi-file
  torrent keeps its internal paths, including filenames and subfolders.
- `overwrite` allows replacing matching files in place and may destroy
  data before the transfer completes. Use it only for replaceable files.
- `ask` waits for a choice on the worker. Select **Choose action** in
  Downloads to keep both, confirm an overwrite or skip the new download.
- `skip` leaves existing data untouched and keeps a **Skipped** entry.

Pending tasks report `state=paused` and `collision=ask` or `collision=skip`.
Resolve through `keep_both` or `overwrite`, or remove the queue entry to
cancel. Resolve pending choices before updating a worker. Pausing and
resuming an existing task keeps its name. A paused torrent checkpoint
records the local name separately from the original torrent metadata.
Re-adding the same active source still returns a duplicate task error.

## Removing downloads and workers

Removing a download keeps files by default. For one download or a batch,
select **Delete files on the worker** to also remove the data. This requires
a worker with the `remove_files` capability (v0.3.0 or later). The worker
pauses the job, closes torrent readers and checks its file records.
Missing files are skipped. Shared files, links, replacements and files
that predate a fresh download are protected.
Folders and unrelated files stay in place. If a filesystem operation fails,
some files may already be gone. The task remains for inspection or retry.
For delegated transfers the option affects the owner's copy only.

Starting in v0.8.7, Fleet updates carry file identity fingerprints for
paused torrents in the encrypted worker checkpoint. The worker rebuilds
the file list from the torrent and compares each fingerprint. For a
v0.8.6 checkpoint without fingerprints, the worker only recovers matching
files after verifying at least one piece and checking that missing pieces
contain only zero-filled gaps. This can extend the first check after an
update. Re-adding a torrent does not grant ownership of existing files.
If the worker cannot verify ownership, uncheck file deletion to remove
only the queue entry.

Use the trash button on a Fleet worker and confirm **Delete worker** to
revoke access permanently. The controller retains a denial record and frees
the active slot. The dashboard drops the worker and its queue entries.
Worker removal leaves files and installed software on the device. Finish
transfers first and stop the worker locally. Reconnecting requires a fresh
enrollment.

## Worker updates

Workers report the `edl_fleet` application version at each connection.
Starting with v0.4.0, the worker also reports `install_method` (`native` or
`docker`) and `platform` (`windows`, `macos` or `linux`). Missing or unfamiliar
values are returned as null. Fleet retains the last report while offline.
The supplied Docker images set `EDL_WORKER_INSTALL_METHOD=docker`. The
installers set `EDL_WORKER_PLATFORM` to the host family. Set it explicitly
with a manual Docker deployment. Without it the host family is unknown.

### BitTorrent peer discovery

From v0.8.7, native workers enable DHT by default for public torrents.
This also applies when Fleet updates an older native installation. Open a
public torrent's **Peer network** view to check DHT. Discovery uses UDP
and may take time to find peers. Known private torrents keep DHT and peer
exchange off. A control-only server never starts the peer network.

From v0.8.16, check **Download details → Peer network** during a stall.
A tracker can report success even if none of its peers can connect.
A public torrent will try remaining tracker URLs on early searches.
Compare **DHT replies** with **DHT addresses**. If no queries were sent,
check bootstrap DNS and whether the worker has routing contacts. If no
nodes reply, check UDP connectivity. A successful lookup can still return
zero addresses. Peer exchange requires an established connection.

For ed2k, expand **ed2k discovery** on a waiting transfer or in worker
settings. Paste trusted server links or import a trusted `nodes.dat`
(up to 1 MiB, versions 1–3 including the version 3 bootstrap edition).
The browser adds distinct public Kad2 contacts with UDP ports above
1023 to available slots. Review the 20-entry list before saving. This
opens the listener and enables sharing of verified data for all ed2k
downloads on that worker. Use direct sources to leave sharing off.

From v0.8.15 the worker requests routing contacts as soon as bootstrap
names resolve. Each lookup keeps up to 24 candidates and tries alternatives
when one of the nearest eight fails. The limit is three concurrent queries
and 128 candidate endpoints per lookup. This helps when some contacts are
offline. A reachable peer with the requested data is still required.

To opt out on a native worker, set `{native_dht, false}` in the
`edl_engine` section of its local `worker.config` before startup.
Native launchers clear inherited daemon environment variables. Docker
and standalone daemons use `EDL_DHT_ENABLED=false` to opt out. Existing
containers keep their environment until recreated.

### Install from Fleet

Use either update button when the worker is online, advertises
`auto_update` and reports `update_ready=true`. Both buttons use the same
inventory check. During synchronization `update_blocked` is `syncing`.
Resolve a pending filename choice before updating. Session-only jobs
such as a private request with unsaved headers or a delegated transfer
also prevent a safe restart. The active count alone does not determine
readiness.

From v0.8.14 workers advertise `local_queue`. Each worker saves its own
running assignments and pauses them for the final installation step.
If installation fails, it resumes them in place. On startup the engine
restores the queue before connecting to Fleet. A manual pause survives
both a restart and an update. A new version still needs to reconnect
during its trial period or the launcher rolls it back.

For the first upgrade of an older worker, the controller saves an
encrypted handoff and resumes previously running jobs after reconnect.
Keep the controller state intact during this migration.

Workers with `paused_torrents` support can carry direct torrents and
magnets across their first update. For an upgrade to v0.8.13 or later,
Fleet can also reconstruct unfinished direct ed2k jobs from the file
hash, name, size, folder and limits. The old worker has no durable list
of manually added peers. It may need to discover sources again. A rollback
to a version without an ed2k queue retains these migration details for
the next upgrade attempt. Older builds cannot migrate an HTTP or FTP
source that they never saved.

A worker advertising `update_handoff` also restores its direct queue
on a normal startup. Each encrypted queue record is limited to 32 MiB.
Keep its key, partial data and protocol checkpoints together. The worker
restores the selected output name, transfer limits, explicit sources
and torrent file priorities. It verifies torrent pieces and ed2k parts,
rechecks HTTP validators and requests an FTP restart offset when available.
A job with a missing or damaged checkpoint does not prevent unrelated
jobs from starting. For private HTTPS and FTPS downloads, review the
[credential storage option](../README.md#private-https-downloads) before
enabling recovery. The older paused torrent import format supports up
to 256 jobs and 64 MiB in total.

Select **Update available → Update worker**
on a connected worker with `auto_update` enabled. The controller sends its
local release over the existing mutually authenticated Fleet connection.
The worker checks SHA-256, version and activity, stages the new application
in its state directory and restarts Erlang. Check that the same worker
returns with the new version. A failed startup or failure to reconnect
within 45 seconds triggers rollback. Leave the worker running during this
check. An interrupted trial reverts on the next start.

This option is available to portable and installer-managed Docker workers
from v0.5.0. The base runtime, container image and boot manager still require
local maintenance. Keep the state volume across container replacements.
The worker trusts its enrolled controller to publish executable code.
Protect that controller, its release files and the worker state directory.
Limit the management API to authorized operators.

### Recover a Windows worker after a stalled update

A running task can still be waiting for a stalled runtime. The Windows
background launcher monitors the local update markers. If an update
has not started its trial after 20 seconds or has not finished a trial
after 75 seconds, the launcher can restart its own child. It retries
at most twice while an update is pending. An ordinary exit outside an
update keeps its original exit code.

Existing application updates leave the launcher unchanged. If a scheduled
worker remains offline, open **Fleet → Reconnect help → Download repair
script**. Run the downloaded script under the installing account. The
repair verifies the original launcher and identity, restarts the worker
and waits for Fleet. Check the reported version before resuming work.
A trial that cannot reconnect can return to the previous version. No
new enrollment is required. For a connected worker, pause transfers and
seeding and use **Fleet → Manage** to access the same repair.

### Enable on older workers

Back up the existing configuration, identity and state. For a native user
service, download the one-time updater from the worker notice and run it
under the installing account. The updater checks the local worker identity,
replaces the application files and checks for a Fleet reconnect.

On Windows, pause transfers and seeding and close any foreground copy.
Leave the scheduled task registered. Once the task stops, the updater also
checks for a worker left running under the same account in the installation's
private runtime. It waits for that process to exit and can stop it after
verifying its identity. Shared runtimes require manual shutdown. The
updater allows two minutes for authenticated admission. On timeout it
reports the last connection stage and attempts to restore the old files.
Download a fresh updater from Fleet before retrying.

For a foreground installation, stop the worker, verify the archive and replace
the `ebin` folder. For Docker, use the guide in Fleet to recreate the worker
with the supplied launcher, original state volume, mounts and settings.
Keep the existing enrollment.

### Publish a release

Set `EDL_WORKER_PACKAGE` on the controller to a trusted, read-only portable
worker archive (at most 2 MiB). The supplied images include this setting.
The update API accepts only the requested version. The controller reads
the version from the package, checks the request and rejects mismatches.
A custom controller without a package cannot deliver updates.

For each worker release, bump `vsn` in
`apps/base/edl_fleet/src/edl_fleet.app.src` using major.minor.patch.
Rebuild the worker image and native archive from the same revision.
Deploy the dashboard with that archive and the corresponding image.
The dashboard README describes the persistent Compose deployment.
The dashboard reads the release version at startup. For a Docker-only
deployment, set `DASHBOARD_WORKER_VERSION` to the stable worker release
when publishing the image. This setting overrides archive detection.

## Additional download locations

For portable native workers from v0.6.0, pairing authorizes the controller
to browse and create folders and place downloads under the worker account.
An upgrade also enables this access. Pair only with a trusted controller.
Run the worker as a dedicated account or configure explicit
`edl_fleet.fs_roots` to restrict it. Docker workers stay within their
configured container paths and mounts.

In **New download → Browse**, select a drive under **This PC** on Windows
or open the filesystem root on Linux and macOS. Use **Up**, breadcrumbs
or a pasted absolute path. Select **New folder** to create a directory,
then **Use this folder**. The worker lists directories only and skips
symbolic links. Refresh after connecting a drive. Windows shows ready
drives visible to the worker account. An offline volume or a mapping in
a different sign-in session may be unavailable.

To make the open folder the destination for future downloads, click
**Set as default**. This also selects it for the current download. Fleet
stores one default per worker on the controller. All dashboard sessions
share that choice. Choose **Use this folder** for a one-time change or
**Reset to default** to discard the change. If the saved folder becomes
unavailable, reconnect the drive or select a different folder.

**Fleet → Delete worker** permanently revokes the enrolled identity.
It closes the connection and stops new requests. Existing files, software
and running downloads can remain on the worker. To reconnect, enroll
a new identity.

### Older workers and shortcuts

On older workers, in **New download → Browse**, open **This PC** to see drives with shared
folders. Select a drive to browse its locations. Use the breadcrumbs to
navigate or paste a path under a shared folder. At a shared root, Up
returns to the drive. Select **Use this folder** for the current download.

For native Windows workers from v0.5.2, use **Fleet → Manage → Share
folders** for one-time approval on the worker. Select a dedicated
writable folder on a fixed or removable drive. With v0.5.3, selecting a
fixed drive shows a checklist of up to 256 eligible top-level folders
and the account's Downloads folder if present on that drive. Check only
dedicated download locations. Their subfolders are included. The worker
never adds the drive itself or automatically shares new top-level folders.
Some locations may require additional write permissions.

Approval has a 45-second timeout on the desktop. The dashboard cannot
supply a path. One dialog can run at a time. Approved locations persist
across restarts and appear immediately. Existing downloads, the default
folder and enrollment remain unchanged. For workers without interactive
desktops use the installer method below.

### Add a location with the installer

1. Pause transfers. Open **Fleet → Connect worker**, choose the worker's
   platform and select **Native**. On Linux or macOS, select **Add a folder
   to a paired worker**. On Windows leave **Choose in Windows during setup**
   selected.
2. Copy the command and run it on that worker as the installing user.
   On Windows, choose a dedicated folder on a local drive in the system
   picker. On Linux or macOS, enter an absolute path when prompted.
   For a custom installation, include the original installation directory
   and runtime options in the installer invocation.
3. After the worker restarts, reopen the download folder browser. Choose a
   shared folder or paste a path under it and press Enter. Up from a
   shared root shows every available location.

The command keeps the worker's identity, downloads and default location.
Windows updates the existing scheduled worker's bootstrap using the
included OTP compiler. It also accepts `-Downloads` with a path instead of
`-ChooseFolder` for an existing task. The Unix command accepts
`--add-folder --downloads` with a path. For a supervised Unix worker,
include `--foreground` and restart it manually.

Before v0.6.0 each location grants access to download into that folder and
its subfolders. Keep credentials and unrelated files outside shared
directories. To withdraw a location, stop the worker, remove its entry
from the UTF-8 JSON array in `state/download-roots.json`, and start the
worker again. Up to 32 extra locations are supported. Disconnected
secondary drives are skipped at startup. Reconnect and restart to use them.
Docker workers can only use paths available inside the container. Configure
host mounts and matching allowed directories when creating the container.

## Native Linux and macOS workers

Run the command as the user who owns the downloads. The installer checks
for a user service manager and creates the key locally. The dashboard
returns a checksum-verified portable OTP package after approval. Linux
uses the local share directory and macOS uses Application Support. Both
store the application in an `edl-worker` subdirectory.

Linux installs `edl-worker.service`. Use `systemctl --user status edl-worker`
and `systemctl --user restart edl-worker`. The service starts when the user
manager starts. Check the host's user lingering policy for headless use.
macOS loads `org.edl.worker` as a LaunchAgent in the signed-in GUI session.
Use `launchctl print "gui/$(id -u)/org.edl.worker"` to check it.

For an external supervisor, add `--foreground` to the Python installer
invocation. Use `--install-dir` to change the application folder and
`--downloads` for a separate download root. Keep the original state and
fleet directories when restarting. A configured external root must remain
available. The worker fails startup if that root is missing.

## Native Windows worker

Open **Fleet → Connect worker → Windows → Native** and run the copied
command in Windows PowerShell 5.1 or PowerShell 7 on Windows x64. Use the
account that should own the downloads. Keep the terminal open and enter
its code and a new name in Fleet within five minutes. Once setup confirms
that the worker is running in the background, close the terminal.

**Already paired with a visible console?** Pause or finish active transfers,
refresh Fleet and run the current **Windows → Native** command under the same
Windows account. Use the original `-InstallDir` and `-ErlPath` if customized.
Setup replaces the matching task's direct console launch and restarts the
worker once. It skips enrollment, preserves the existing identity and
downloads, and leaves unrelated tasks alone. Rerunning it starts a stopped
background task and leaves a running one alone.

The command checks the installer digest. The installer downloads the
[portable Erlang runtime](https://github.com/erlang/otp/releases/tag/OTP-27.3.4.21)
from the official release, checks the pinned SHA-256, and generates a
private key locally. Only the approved worker receives the application
archive. The installer verifies the archive digest before extracting it.
The installer caches the verified runtime archive under the current
account's local application data and checks its digest on every retry.
If approval succeeds but the fleet listener is unreachable, confirm
the worker can reach the advertised mTLS address. The HTTPS dashboard
alone cannot carry this connection. Repeat setup with a new code after
restoring connectivity. Failed setup removes the unclaimed identity.
Docker, Python and a separate OpenSSL installation are unnecessary.
An existing OTP 27 installation can be selected with `-ErlPath` and
the full path to its `erl.exe`. Keep the matching `escript.exe` beside it.

The default install directory is the `edl-worker` folder under the current
account's local application data. Add `-InstallDir` to the installer call
to choose a new folder. Only a matching, paired installation can reuse one. The worker stores
downloads in `downloads`, logs in `log` and identity in `state` and `fleet`.
Keep the latter two private and together across restarts.

The `edl-worker` scheduled task starts immediately, then at sign-in with
limited privileges. Its background launcher runs Erlang without a console
and returns the worker exit code to Task Scheduler for restart handling.
The task stops at sign-out. Use Task Scheduler to stop or start it.
If task registration is unavailable, add `-Foreground` before
installing. If already enrolled, run the following from the installation
directory to resume with the included runtime.

```powershell
.\runtime\bin\erl.exe -noshell -noinput -pa ebin -config worker -s edl_windows_worker start
```

To retire the worker, drain it, let active jobs finish, stop and unregister
the task, and revoke the member in Fleet. Preserve any needed downloads.
The [Windows service](#windows-service) is a separate deployment option.

## Prepare the dashboard for native workers

On an OTP 27 build host run the following from the daemon repository.

```sh
rebar3 release
escript packaging/windows/build-worker.escript
python3 packaging/windows/check-worker.py _build/windows-worker.zip
python3 packaging/windows/test-native.py _build/windows-worker.zip
```

The archive contains portable Erlang bytecode for all three platforms.
Stage the verified zip as `native/worker.zip` and
the generated `_build/install-native.ps1` as `native/install-native.ps1`
in the separate dashboard build context. Keep generated files out of Git.
Rebuild the dashboard and enable online issuance as described below.
Set `DASHBOARD_NATIVE_WORKER=1` for native-only pairing, or set
`DASHBOARD_WORKER_IMAGE` to offer Docker as well. Both modes require a
worker-reachable HTTPS dashboard and a separate mTLS fleet listener.

## Docker worker pairing

After initializing a control as described under [Fleet enrollment](#fleet-enrollment),
operators can opt in to **Fleet → Connect worker**. This puts the fleet CA
online. Only enable it on a trusted control with OpenSSL 3 and access to the
CA key in its fleet TLS directory. Keep the existing manual issuance flow
when the CA must stay offline.

1. Set `EDL_FLEET_PAIRING_ADDRESS=<host>:<port>` on the control. Use the
   fleet listener reachable from the worker, with a host covered by the
   controller certificate. The HTTP API and the mTLS listener are separate.
2. Set `DASHBOARD_WORKER_IMAGE` to a trusted edl Docker image available to
   the worker, preferably pinned by digest. For a local Docker test only,
   `DASHBOARD_WORKER_NETWORK` can specify the shared network. A remote
   worker needs both HTTPS access to the dashboard and access to the
   fleet listener. No inbound worker port is required.
3. Open **Connect worker**, choose the platform and **Docker**. Review the
   installer and copy the command to the worker. If the configured image
   is available only as a local tag, first load the trusted archive with
   `docker load --input worker.tar` and check that its tag matches.
   - **Windows → Docker** uses Windows PowerShell 5.1 or PowerShell 7
     with Docker Desktop running Linux containers. The command verifies
     the script's SHA-256 digest before execution. It respects the local
     script execution policy. No Python or curl installation is needed.
   - **Linux** and **macOS** use Docker, Python 3.9+ and curl.
4. **Folder on the worker** defaults to the `edl` subfolder of the account's
   Downloads folder. The installer tests write access before pairing and
   mounts only this directory at `/downloads` in the running container.
   The worker identity stays in a separate Docker volume. Docker Desktop
   must allow access to the selected directory. Alternatively choose
   **Docker volume** to store both identity and downloads in the volume.
5. Enter the code displayed on the worker and a worker name in Fleet.
   Approve within five minutes. Reuse the same container, state volume
   and host mount to reconnect. Direct installer calls without
   `--downloads` or `-Downloads` retain the volume-only behavior.

The authenticated control API reports availability with `GET /api/fleet/pair`.
The dashboard submits an approved name and a base64 PKCS#1 DER RSA-2048
public key to `POST /api/fleet/pair` (1 KiB limit). The controller fixes
the certificate subject and extensions. Its response contains the CA
certificate, worker certificate, controller address, name and single-use
grant bound to that certificate and name. The worker claims the response
using its original polling proof and joins through the usual mTLS protocol.
The worker private key stays in its volume. Never cache enrollment responses.

## Fleet enrollment

Build a release and use its `bin/edl fleet` extension. OpenSSL must be on
the command path for issuance. Use a fresh, private directory for the
control and a separate directory for each member. Keep the CA key on the
issuing machine. Never commit or log the contents of the identity directory.

1. Run `bin/edl fleet init --host <host> --dir <tls-dir>` to create a CA,
   a server certificate with a matching DNS name or IPv4 address and a
   one-time enrollment file. Existing destinations are refused. Before
   starting the control, transfer the value of `initial.token` through
   a private channel to the first member's secret store. At first boot
   the registry imports its digest and deletes the file.
2. Set `EDL_FLEET_ENABLED=true`, `EDL_ROLE=control_only`, `EDL_FLEET_TLS_DIR`,
   `EDL_FLEET_CONTROL_LISTEN`, `EDL_STATE_DIR` and `EDL_API_TOKEN`. Set
   the API certificate and key or explicitly set `EDL_API_TRUSTED_PROXY`
   on an isolated private listener behind a trusted TLS terminator.
   Choose `EDL_ROLE=control` only if the server should also run a local
   download engine and support relay. Before switching an existing server
   to `control_only`, finish local jobs or arrange their transfer separately.
   Start the service. The enrollment window defaults to ten minutes.
   For further joins use authenticated `POST /api/fleet/tokens` with
   an empty JSON object. Outstanding tokens expire on control restart.
3. Run `bin/edl fleet issue --dir <tls-dir> --name <member>`. Deliver
   only the new `bundle-<member>` directory securely to that member.
4. On the member set `EDL_STATE_DIR` and provide `EDL_FLEET_JOIN_TOKEN`
   through the secret store. Run `bin/edl fleet join --dir <bundle>
   --control <host>:<port> --name <member>`. This authenticates once
   and writes the identity and control address. Remove the enrollment
   secret from the environment. Start with the same state directory,
   `EDL_FLEET_TLS_DIR=<bundle>`, `EDL_FLEET_ENABLED=true` and
   `EDL_ROLE=node`. Keep the node API on loopback.
5. Check `GET /api/fleet/nodes`. A control stores identities, certificate
   fingerprints, labels, drain state and revocations across restarts.
   Changing the certificate requires a new identity and enrollment.
   Revoke a lost member with `PATCH /api/fleet/nodes/:id` and
   `{"revoked":true}`. Revocation is permanent.

For Windows verification, issue the member bundle on the control, limit
its ACL to the service account, grant that account write access to its
state directory, and permit outbound traffic to the control listener.
Verify the node ID survives a service restart. Confirm that a drain
survives a reconnect, then revoke the test member and verify that it stays
offline. The Windows CI job also runs
`python packaging/test-release.py --enrollment-only` with temporary
identities. This exercises the release CLI and checks member identity and
drain state across a VM restart. The service lifecycle runs separately.

## Managed data connections

After enrollment, enable `EDL_FLEET_DATA_ENABLED=true` on each participating
member. Use certificates issued with both TLS client and server usage.
Earlier client-only bundles can still enroll. They cannot accept incoming
data. Issue a new bundle and enroll a new identity before retiring the old
one. Plan revocation after migration. Use a dedicated fleet CA.

Choose the member interface with `EDL_FLEET_DATA_BIND` and port with
`EDL_FLEET_DATA_PORT`. The control uses the source address it saw on
the authenticated connection. Only enable this mode for a fleet trusted
to receive the files. Disable HTTP, FTP and ed2k sharing globally with
`EDL_FLEET_SEED_TO_FLEET=false` or per HTTP/FTP task with `seed_to_fleet`. The
control resolves HTTP manifest hashes from member advertisements.
Conflicting digests disable discovery. Independently verify sensitive
content with a trusted checksum.

An FTP or FTPS transfer can use peers when the task supplies
`checksum` and the origin supplies SIZE. Verified chunks extend the
existing file at its current byte offset. A missing chunk falls back
to REST. The worker verifies the complete SHA-256 digest before
publishing or reporting success. A peer-sourced FTP task still needs
the origin for login and SIZE.

Direct data connections require TLS 1.3, the fleet CA, and the exact
enrolled leaf fingerprint. After two unreachable direct dials, both
members can open dedicated mTLS connections to the control listener.
The relay terminates TLS and can see the bytes. It does not store them.
Set `EDL_FLEET_RELAY=false` on the control or either member to disallow
relay. Certificate and authorization failures stop a transfer. Control
loss closes managed connections. Private torrents and magnets awaiting
metadata never enter this directory.

## Egress rules

Set `EDL_FLEET_EGRESS_RULES_FILE` on the control to a JSON file of up
to 64 KiB and 256 rules. Invalid rules prevent startup. Use binary keys
and values for an equivalent `edl_fleet.egress_rules` list in Erlang
configuration. The first match wins. Explicit delegation overrides the
list. An executor equal to the owner leaves the task local.

```json
[
  {"match":{"host_suffix":"example.org"},"node":"worker"},
  {"match":{"url_prefix":"https://example.net/files/"},"labels":{"role":"reader"}},
  {"match":{"tracker_host":"tracker.example"},"node":"worker"}
]
```

Use a host suffix for exact hosts and subdomains. A URL prefix is a
literal byte prefix. Include the slash after the authority. Tracker
matching inspects announce and web-seed hosts. The audit event records
the one-based index and matcher name. Avoid putting credentials in rules.

Set `EDL_FLEET_PROXY_PORTS` to a comma-separated allow-list on executors.
An invalid list disables proxy destinations. Permit only necessary ports. Membership and a destination-specific
grant are required. Apply outbound network policy on the executor as
well. A granted hostname may resolve to an internal address. A proxy
connection uses an isolated HTTP client profile and a temporary
authenticated loopback forwarder on the owner. Four profiles are
available. Idle tunnels close after 60 seconds. The control stores no
URLs. Re-add a proxy task after losing its grant on control restart.
For transfer mode, the executor uses its default directory during
fetch-back. The owner applies the requested directory. For ed2k links,
the owner stages the chunks and checks the size, MD4 root and optional
AICH tree locally before publishing the finished file. Removing the
task preserves completed data files on both machines. If the executor
is unavailable, removal clears the owner. Inspect the physical executor
record separately when it reconnects. An active owner reports
`delegate_lost` on executor disconnect, task failure or missing task.

## Static HTTP peers

Generate a separate standalone identity on each daemon using the same
state and TLS directories that the daemon will use.

```sh
bin/edl fleet identity --dir <tls-dir> --state <state-dir>
```

The command refuses to replace an existing TLS directory. Exchange the
public leaf fingerprints over a trusted channel. Keep the private key
local. Configure each side with the other side's address and fingerprint
in `EDL_FLEET_PEERS` as `<host>:<port>@sha256:<hex>`. Set
`EDL_FLEET_ENABLED=true`, `EDL_ROLE=standalone`, `EDL_FLEET_TLS_DIR`
and `EDL_STATE_DIR`. The default data bind is loopback. To connect across
hosts, set `EDL_FLEET_DATA_BIND` to a private interface and allow the data
port only between those peers. Restart after changing pins. Plan a fresh
identity and pin exchange before the one-year leaf lifetime ends.

The static listener uses TLS 1.3 and accepts only configured pins. An
empty list admits nobody. The first matching peer supplies the digest.
Use an independently trusted SHA-256 checksum when origin authenticity
matters. Restrict the download and state directories to the service user.
On boot the registry reads up to 256 manifests for direct children of
the download root. A custom destination outside that root can be shared
during the current run only. A disabled seeding policy suppresses reload.

## Fleet tasks and HTTP resume

After enrollment, use the node ID returned by `GET /api/fleet/nodes` for
placement, then keep the returned owner ID with the task ID. Drain stops
new placements. Running tasks continue locally when the control is lost.
Both roles checkpoint compact ownership and progress records to
`fleet-tasks.json` every half second when changed. A restarted control
shows offline tasks and reconciles them when the member returns.
If the member has lost the task, the control reports `node_task_lost`.
Re-add the original request to that member and destination to resume
from verified data. To discard only the stale queue entry, use
`POST /api/downloads/:id/forget?node=<owner>`. The controller checks
the current inventory again. A re-added task, conflicting destination
or incomplete reconciliation returns 409. Removing the entry leaves
files and resume data alone. The worker cannot verify file ownership
for a missing task, so remote deletion is unavailable.
By default the control stores no source data.

Workers with `local_queue` recover independently. Fleet accepts their
current destinations and recent explicit removals on reconnect. A missing
checkpoint alone never causes an automatic re-add on these workers.

For older workers only, set `EDL_FLEET_REPLAY_KEY_FILE` on the control
before assigning tasks to enable recovery of missing tasks. Supply exactly 32 random bytes in a private file
outside the state directory. Keep it separate from backups of the ledger.
An unreadable key or invalid size prevents startup. Rotating the key makes
earlier entries unusable. The controller encrypts up to 256 active direct
starts, including the resolved destination, and tries each missing task
once on the same authenticated member's first inventory after reconnect.
Use the control API to remove tasks before taking a member offline.
Pauses, changes to limits or file selection through control, delegation,
changed egress rules and drained members prevent replay. Treat a lost task
as requiring manual re-add if the attempt fails. A crash can lose changes
since the last checkpoint. See [reconciliation](FLEET.md#43-identity-reconnect-reconciliation)
for details.

Remote actions time out after two seconds and remote folder browsing
after five seconds. Check status before retrying a timed-out mutation.

For range downloads, keep the checkpoint alongside its data file when
restarting. A v2 checkpoint records complete 1 MiB chunks independently
of the worker count. An incomplete chunk is requested again. A mirror
must pass the size and strong ETag checks. Use an independently obtained
SHA-256 digest when content integrity matters. Investigate a checksum
mismatch before retrying.

## Agent access

MCP uses the API listener. For example, configure the client transport as
`streamable-http`, the endpoint as `https://<host>/mcp`, and the bearer
credential through the client’s secret store. Forward the Authorization,
Accept, Content-Type and MCP headers through the proxy. Disable proxy
buffering on this route. Only exact extra browser origins are accepted.
Keep the API host check enabled on loopback.

| Environment variable | Default and purpose |
| --- | --- |
| `EDL_MCP_ENABLED` | `false` mounts no MCP route |
| `EDL_MCP_PATH` | `/mcp` on the API listener |
| `EDL_MCP_TOKEN` | Falls back to the API bearer, required for all calls |
| `EDL_MCP_ALLOWED_ORIGINS` | Empty, comma-separated additional exact origins |
| `EDL_MCP_MAX_BODY` | 1000000 bytes including base64 overhead |
| `EDL_MCP_RATE_LIMIT` | 120 requests per rolling minute for the configured bearer |
| `EDL_MCP_MAX_SUBSCRIPTIONS` | 16 concurrent SSE streams |
| `EDL_MCP_MAX_SUBSCRIPTION_URIS` | 64 resources per stream |
| `EDL_MCP_LEGACY` | `true` permits legacy initialization and session streams |
| `EDL_MCP_FLEET_ADMIN` | Permit MCP drain changes on a control, defaults to `false` |

A 401 means the bearer header is missing or invalid, or no token is
configured. A 429 indicates the admission limit has been reached.
Legacy sessions expire after 30 minutes without requests. A new
`initialize` handshake is required after expiry or a daemon restart.

## Remote console

The release is started with a node name and cookie. Use the generated script:

```sh
/opt/edl/bin/edl ping
/opt/edl/bin/edl remote_console
/opt/edl/bin/edl stop
```

`remote_console` gives an Erlang shell on the running node. `ping` reports
whether the node is up; `stop` performs a graceful shutdown.

## Data layout

- Downloads: `/var/lib/edl/downloads` (or `EDL_DOWNLOAD_DIR`).
- State/resume data: alongside downloads and in the download directory.
- Logs: `/var/log/edl/edl.log` (rotating, 10 MB × 5 files).

## Upgrade

Build the new release, then re-run `packaging/install.sh`. The script swaps
`/opt/edl`, reloads systemd and restarts the service. Keep a copy of the old
release until the new one has been verified.

## Troubleshooting

- `systemctl status edl` and `journalctl -u edl -f` for service startup.
- `EDL_LOG_LEVEL=debug` for verbose protocol logging.
- If the configured BitTorrent port is unavailable, edl logs a warning and
  falls back to an ephemeral port; the actual port is advertised to trackers.

## Native ed2k migration

Use the Erlang shell on the destination member. Stop the relevant task
and keep both source and destination directories private and quiescent.
The migration functions perform disk I/O in the calling process and
refuse to replace existing destinations. Keep the original pair until the
download has been verified.

```erlang
{ok, Link} = edl_ed2k_met:import(<<"incoming/001.part.met">>, <<"downloads">>).
{ok, Id} = edl_engine:add_url(Link, #{dir => <<"downloads">>}).
```

The import reads the adjacent `001.part`, checks the metadata and copies
the bytes to the edl part file. Check the returned link against your
trusted source before adding it. The normal storage worker rehashes the
data. A multi-part download without a hashset waits for one from a peer.

For export, keep the original trusted link. Include its `p=` hashset for
files at least one full part long. Use a new output pair in a directory
that already exists.

```erlang
ok = edl_ed2k_met:export(Link, <<"downloads">>, <<"outgoing/002.part.met">>).
```

Only complete MD4-verified parts are copied. Remaining ranges become gaps.
Export writes classic or large-file metadata. Import also accepts split E1
metadata with adjacent one-based files such as `001.1.part` or
`001.0002.part`. Leave missing parts absent. Duplicate indices, links,
oversized parts and empty sets are rejected. Client settings and sub-part
progress are excluded.
