# SPDX-License-Identifier: GPL-3.0-or-later
# The WebTorrent lane's tracker and browser-side peers: Node with WebTorrent,
# its WebRTC support and bittorrent-tracker installed under /test, at the
# versions package-lock.json names. The harness passes the base image it
# pins; nothing here is a default to fall back on.
ARG NODE_IMAGE
FROM ${NODE_IMAGE}
WORKDIR /test
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --no-audit --no-fund && npm cache clean --force
# What the rig imports, as it imports it, and the WebRTC build a peer loads.
RUN node --input-type=module -e "await import('webtorrent'); await import('/test/node_modules/bittorrent-tracker/server.js'); await import('node-datachannel')"
