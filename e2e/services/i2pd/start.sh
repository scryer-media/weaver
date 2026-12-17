#!/bin/sh
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
#
# One router of the I2P swarm gate's closed I2P network
# (docker-compose.swarm-i2p.yml). The network has a network id of its own, no
# reseed server, no address book subscription and no time server: its routers
# know only each other. A router writes its router.info on a first start with
# SAM off, shares it under I2PD_MESH, waits until every router has, and starts
# again with the others' in its netDb. Run again (a restart), it keeps its
# identity.
set -eu

MESH="${I2PD_MESH:-/mesh}"
NAME="${I2PD_NAME:?the router\'s name}"
ROUTERS="${I2PD_ROUTERS:?how many routers the network has}"
DATA="${I2PD_DATA:-/tmp/i2pd}"
PORT="${I2PD_PORT:-21000}"
SAM_PORT="${I2PD_SAM_PORT:-7656}"
HOST="${I2PD_HOST:-$(hostname -i | cut -d' ' -f1)}"
BIN="${I2PD_BIN:-/usr/local/bin/i2pd}"
# I2PD_TRANSIT=false makes a router no other router's tunnel or lookup goes
# through, so stopping it disturbs its own clients alone.
TRANSIT="${I2PD_TRANSIT:-true}"
if [ "$TRANSIT" = true ]; then NOTRANSIT=false; else NOTRANSIT=true; fi

mkdir -p "$DATA"

# reservedrange off: every router has a private address. Exploratory tunnels
# take one hop, as the clients' do, so five routers are enough for a path.
conf() {
  cat <<EOF
log = stdout
loglevel = ${I2PD_LOGLEVEL:-warn}
netid = 77
reservedrange = false
nat = false
ipv4 = true
ipv6 = false
host = $HOST
port = $PORT
floodfill = $TRANSIT
notransit = $NOTRANSIT
bandwidth = X
share = 100
[reseed]
urls =
threshold = 0
[http]
enabled = false
[httpproxy]
enabled = false
[socksproxy]
enabled = false
[upnp]
enabled = false
[nettime]
enabled = false
[addressbook]
subscriptions =
[exploratory]
inbound.length = 1
outbound.length = 1
[sam]
enabled = $1
address = ${I2PD_SAM_ADDRESS:-0.0.0.0}
port = $SAM_PORT
EOF
}

if [ ! -s "$MESH/$NAME.info" ]; then
  conf false >"$DATA/i2pd.conf"
  "$BIN" --datadir="$DATA" --conf="$DATA/i2pd.conf" &
  first=$!
  until [ -s "$DATA/router.info" ]; do
    kill -0 "$first"
    sleep 1
  done
  kill -TERM "$first"
  wait "$first" || true
  cp "$DATA/router.info" "$MESH/.$NAME.part"
  mv "$MESH/.$NAME.part" "$MESH/$NAME.info"
fi

until [ "$(ls "$MESH" | grep -c '\.info$')" -ge "$ROUTERS" ]; do sleep 1; done

mkdir -p "$DATA/netDb/rA"
for info in "$MESH"/*.info; do
  other="$(basename "$info" .info)"
  [ "$other" = "$NAME" ] || cp "$info" "$DATA/netDb/rA/routerInfo-$other.dat"
done

conf true >"$DATA/i2pd.conf"
exec "$BIN" --datadir="$DATA" --conf="$DATA/i2pd.conf"
