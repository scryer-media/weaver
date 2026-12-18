// SPDX-License-Identifier: GPL-3.0-or-later
// The unmodified tracker runs the swarm. Observe the actual wire events,
// including stops, which the library also synthesizes on disconnect.
import { createSocket } from "node:dgram";
import { renameSync, writeFileSync } from "node:fs";
import Tracker from "bittorrent-tracker/server";

const host = "192.88.99.3";
const roles = new Map(["weaver", "tracker", "js-seed", "qbt-fetch", "qbt-seed", "js-fetch"]
  .map((role, i) => ["192.88.99." + (i + 2), role]));
const tracker = new Tracker({ http: false, udp: false, stats: false, ws: true });
const swarms = {};
function publish() {
  writeFileSync("/tmp/current.new", JSON.stringify(swarms));
  renameSync("/tmp/current.new", "/tmp/current");
}
tracker.ws.on("connection", (socket, req) => {
  const role = roles.get(req.socket.remoteAddress);
  if (!role) throw Error("foreign peer");
  const joined = new Set();
  socket.on("message", (data) => {
    const p = JSON.parse(data);
    if (p.action !== "announce" || p.info_hash?.length !== 20) return;
    const hash = Buffer.from(p.info_hash, "latin1").toString("hex");
    const swarm = swarms[hash] ??= {};
    const r = swarm[role] ??= { starts: 0, completions: 0, stops: 0, offers: 0, answers: 0 };
    joined.add(r);
    if (role === "weaver") {
      if (!p.peer_id?.startsWith("-WV")) r.wrongIdentity = true;
      if ((!r.starts && p.event !== "started") || r.stops ||
          (p.event === "completed" && p.left !== 0) ||
          (p.event === "stopped" && !r.completions)) r.badSequence = true;
    }
    if (p.event === "started") { r.starts++; r.initial = p.left; }
    if (p.event === "completed") { r.completions++; r.left = p.left; r.downloaded = p.downloaded; }
    if (p.event === "stopped") { r.stops++; r.uploaded = p.uploaded; }
    if (p.answer) r.answers++;
    r.offers += p.offers?.length ?? 0;
    publish();
  });
  socket.on("close", () => {
    for (const r of joined) r.closed = true;
    publish();
  });
});

// Only binding discovery. The clients run ICE, DTLS and SCTP directly.
const stun = createSocket("udp4");
stun.on("message", (packet, remote) => {
  if (!roles.has(remote.address) || packet.length < 20 ||
      packet.readUInt16BE() !== 1 || packet.readUInt32BE(4) !== 0x2112a442) return;
  const reply = Buffer.alloc(32);
  packet.copy(reply, 4, 4, 20);
  reply.writeUInt16BE(0x101, 0);
  reply.writeUInt16BE(12, 2);
  reply.writeUInt16BE(0x20, 20);
  reply.writeUInt16BE(8, 22);
  reply[25] = 1;
  reply.writeUInt16BE(remote.port ^ 0x2112, 26);
  remote.address.split(".").forEach((byte, i) => { reply[28+i] = byte ^ packet[4+i]; });
  stun.send(reply, remote.port, remote.address);
});
stun.bind(3478, host, () => tracker.listen(9367, host, publish));
