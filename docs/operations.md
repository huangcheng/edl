# Operating edl

## Requirements

- Erlang/OTP 27+ and rebar3.
- A release built with `rebar3 release`.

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

The scripts use `erlsrv` and start the service automatically. The release
must already exist at `_build/default/rel/edl`.

## Environment variables

Environment variables override `sys.config` at startup.

| Variable | Meaning |
|---|---|
| `EDL_DOWNLOAD_DIR` | default download directory |
| `EDL_LISTEN_PORT` | BitTorrent listen port (`0` = ephemeral) |
| `EDL_MAX_PEERS_PER_TORRENT` | peer cap per torrent |
| `EDL_UPLOAD_SLOTS` | upload slots for the choking algorithm |
| `EDL_ALLOWED_DIRS` | comma-separated allowed `dir` roots; empty = unrestricted |
| `EDL_MAX_DOWNLOAD_RATE` | global download limit in KiB/s (`0` = unlimited) |
| `EDL_MAX_UPLOAD_RATE` | global upload limit in KiB/s (`0` = unlimited) |
| `EDL_REMEMBER_LAST_DIR` | remember an explicit per-download folder as the next default (`true`/`false`) |
| `EDL_STATE_DIR` | resume-state directory for URL downloads |
| `EDL_HTTP_CONNECTIONS` | segmented HTTP/HTTPS connection count |
| `EDL_DHT_ENABLED` | run the BitTorrent DHT node (`true`/`false`; default `true`) |
| `EDL_DHT_PORT` | DHT UDP port (default: the listen port; `0` = ephemeral) |
| `EDL_DHT_EXTERNAL_IP` | the node's public IPv4 address, used for its BEP-42 node ID |
| `EDL_DHT_BOOTSTRAP` | comma-separated `host:port` bootstrap routers |
| `EDL_API_IP` | API bind address |
| `EDL_API_PORT` | API port |
| `EDL_API_TOKEN` | bearer token; unset disables auth |
| `EDL_API_CORS_ORIGINS` | comma-separated allowed origins, or `*` |
| `EDL_API_MAX_BODY` | maximum request body bytes |
| `EDL_LOG_DIR` | log directory (default `./log`) |
| `EDL_LOG_LEVEL` | log level (for example `info`, `debug`) |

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
