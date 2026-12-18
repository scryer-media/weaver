# SPDX-License-Identifier: GPL-3.0-or-later
# One process and one fresh filesystem per role. Only a seed receives data.
set -eu
# A static qBittorrent on libtorrent 1.x or 2.0 ignores the only tracker,
# a WebSocket one. Exit before the gate waits on it.
if [ "$1" = qbt ] && grep -aqE 'libtorrent/(1\.|2\.0\.)' "$(command -v qbittorrent-nox)"; then
    echo "qbittorrent-nox must link libtorrent 2.1 with WebTorrent" >&2
    exit 1
fi
mkdir /tmp/data
mkfifo /tmp/begin
read -r start </tmp/begin
test "$start" = start
if [ "$1" = js ]; then
    exec node /test/rig/client.mjs
fi
mkdir -p /tmp/profile/qBittorrent/config
cat >/tmp/profile/qBittorrent/config/qBittorrent.conf <<'CONF'
[BitTorrent]
Session\DHTEnabled=false
Session\PeXEnabled=false
Session\LSDEnabled=false
Session\WebTorrentSTUNServer=192.88.99.3:3478
Session\Port=45901
Session\DefaultSavePath=/tmp/data
Session\TempPathEnabled=false
Session\AddTorrentStopped=false
[Preferences]
Connection\UPnP=false
WebUI\Address=127.0.0.1
CONF
# Keep qBittorrent's generated WebUI password out of the compose log.
exec qbittorrent-nox --profile=/tmp/profile --confirm-legal-notice \
    --save-path=/tmp/data --add-stopped=false /tmp/fixture.torrent >/dev/null
