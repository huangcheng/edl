#!/usr/bin/env sh
# Install the edl release as a systemd service.
# Run as root from the repository root after `rebar3 release`.
set -eu

PREFIX="${PREFIX:-/opt/edl}"
STATE="${STATE:-/var/lib/edl}"
LOGS="${LOGS:-/var/log/edl}"

if [ "$(id -u)" -ne 0 ]; then
  echo "run as root" >&2
  exit 1
fi

if ! id edl >/dev/null 2>&1; then
  useradd --system --home-dir "$STATE" --shell /usr/sbin/nologin edl
fi

install -d -o edl -g edl "$PREFIX" "$STATE" "$STATE/downloads" "$LOGS"
rm -rf "$PREFIX.new"
cp -a _build/default/rel/edl "$PREFIX.new"
rm -rf "$PREFIX.old"
[ -d "$PREFIX" ] && mv "$PREFIX" "$PREFIX.old"
mv "$PREFIX.new" "$PREFIX"
rm -rf "$PREFIX.old"

install -m 0644 packaging/systemd/edl.service /etc/systemd/system/edl.service
systemctl daemon-reload
systemctl enable --now edl
systemctl status edl --no-pager
