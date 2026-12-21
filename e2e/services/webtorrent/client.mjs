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
// Each failure exits with its own code and names its cause in the compose log.
const fail = (code) => (cause) => {
  console.error(cause);
  process.exit(code);
};
client.on("error", fail(2));
const torrent = client.add(readFileSync("/tmp/fixture.torrent"), { path: "/tmp/data" });
torrent.on("error", fail(3));
torrent.on("wire", (wire) => {
  if (wire.type !== "webrtc") fail(4)(`peer ${wire.remoteAddress} over ${wire.type}, not WebRTC`);
});
