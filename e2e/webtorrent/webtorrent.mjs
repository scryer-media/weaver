// SPDX-License-Identifier: GPL-3.0-or-later
// Run by the container's Python adapter. It supplies metainfo, serves the
// loopback tracker and checks the downloaded file after the completion event.
import { readFileSync } from "node:fs";
import WebTorrent from "webtorrent";

if (!WebTorrent.WEBRTC_SUPPORT && !globalThis.WRTC) process.exit(2);
const client = new WebTorrent({
  dht: false,
  lsd: false,
  natPmp: false,
  natUpnp: false,
  utPex: false,
  utp: false,
  webSeeds: false,
  tracker: {
    rtcConfig: { iceServers: [{ urls: "stun:127.0.0.1:3478" }] },
    getAnnounceOpts: () => ({ numwant: 1 }),
  },
});
client.on("error", () => process.exit(3));
const torrent = client.add(readFileSync(process.argv[1]), {
  path: "/tmp/data",
});
torrent.on("error", () => process.exit(4));
torrent.on("warning", () => process.exit(5));
