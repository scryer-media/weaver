// SPDX-License-Identifier: GPL-3.0-or-later
import { readFileSync } from "node:fs";
import WebTorrent from "webtorrent";

if (!WebTorrent.WEBRTC_SUPPORT && !globalThis.WRTC) throw Error("WebRTC required");
const client = new WebTorrent({
  dht: false, lsd: false, utPex: false, utp: false,
  natPmp: false, natUpnp: false, webSeeds: false,
  tracker: {
    rtcConfig: { iceServers: [{ urls: "stun:192.88.99.3:3478" }] },
    getAnnounceOpts: () => ({ numwant: 1 }),
  },
});
client.on("error", () => process.exit(2));
const torrent = client.add(readFileSync("/tmp/fixture.torrent"), { path: "/tmp/data" });
torrent.on("error", () => process.exit(3));
torrent.on("wire", (wire) => {
  if (wire.type !== "webrtc") process.exit(4);
});
