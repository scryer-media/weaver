#!/bin/sh
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
#
# Starts one of the swarm gate's Transmission daemons
# (docker-compose.swarm.yml). The container sits on the internal swarm
# network alone, so its route table holds the subnet route and no default.
# Transmission sends no UDP datagram, DHT included, while it finds no source
# address, and it finds one by connecting a UDP socket to a public address,
# which needs a route. This adds an on-link default route on the one
# interface; the network forwards nothing out, so a packet for an outside
# address goes no further than the bridge. Then the daemon runs as nobody.
#
# SWARM_CAPTURE_FILE, when set, is the file the capture in this container's
# namespace creates when it starts; the daemon starts once it exists, so the
# capture sees its first packets.

set -eu

fail() {
	echo "swarm transmission start: $*" >&2
	exit 1
}

devs=$(ip route show | awk '{ for (i = 1; i < NF; i++) if ($i == "dev") print $(i + 1) }' | sort -u)
# shellcheck disable=SC2086 # one word per interface
set -- $devs
[ "$#" -eq 1 ] || fail "want one interface in the route table, found $#: $devs"
ip route add default dev "$1" || fail "cannot add an on-link default route on $1"
ip route show | grep -q '^default ' || fail "no default route on $1 after adding it"

if [ -n "${SWARM_CAPTURE_FILE:-}" ]; then
	while [ ! -e "$SWARM_CAPTURE_FILE" ]; do
		sleep 1
	done
fi

exec s6-setuidgid nobody /usr/bin/transmission-daemon --foreground --config-dir /config
