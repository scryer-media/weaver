// SPDX-License-Identifier: GPL-3.0-or-later
// The unmodified tracker runs the swarm. Observe the actual wire events,
// including stops, which the library also synthesizes on disconnect.
import { createSocket } from "node:dgram";
import { renameSync, writeFileSync } from "node:fs";
// By file: the package's export map need not list its server.
import Tracker from "/test/node_modules/bittorrent-tracker/server.js";

const host = "192.88.99.3";
const roles = new Map(["weaver", "tracker", "js-seed", "qbt-fetch", "qbt-seed", "js-fetch",
  "js-late-seed", "qbt-early-fetch", "qbt-late-seed", "js-early-fetch"]
  .map((role, i) => ["192.88.99." + (i + 2), role]));
const tracker = new Tracker({ http: false, udp: false, stats: false, ws: true });
const swarms = {};
// One count over every message, so the order of two peers' messages is known.
let seq = 0;
const hex = (s) => Buffer.from(s, "latin1").toString("hex");
function publish() {
  writeFileSync("/tmp/current.new", JSON.stringify(swarms));
  renameSync("/tmp/current.new", "/tmp/current");
}
tracker.ws.on("connection", (socket, req) => {
  const role = roles.get(req.socket.remoteAddress);
  if (!role) throw Error("foreign peer");
  const joined = new Set();
  const record = (hash) => ((swarms[hash] ??= {})[role] ??=
    { starts: 0, completions: 0, stops: 0, offers: 0, answers: 0, scrapes: 0, answerAt: [] });
  socket.on("message", (data) => {
    const p = JSON.parse(data);
    if (p.action === "scrape") {
      // A scrape that names no torrent is filed under "*".
      const hashes = [].concat(p.info_hash ?? []).filter((h) => h?.length === 20).map(hex);
      for (const hash of hashes.length ? hashes : ["*"]) record(hash).scrapes++;
      publish();
      return;
    }
    if (p.action !== "announce" || p.info_hash?.length !== 20) return;
    const r = record(hex(p.info_hash));
    joined.add(r);
    if (role === "weaver") {
      // One peer id, under Weaver's own prefix, from add to remove.
      const id = typeof p.peer_id === "string" ? p.peer_id : "";
      r.peerId ??= hex(id);
      if (!id.startsWith("-WV") || hex(id) !== r.peerId) r.wrongIdentity = true;
      // A stop is followed by nothing but the start of a resume.
      if (((!r.starts || r.down) && p.event !== "started") ||
          (p.event === "completed" && p.left !== 0) ||
          (p.event === "stopped" && !r.completions)) r.badSequence = true;
    }
    const counters = { left: p.left, downloaded: p.downloaded, uploaded: p.uploaded };
    seq++;
    if (p.event === "started") { r.starts++; r.started = counters; r.startedAt = seq; r.down = false; }
    if (p.event === "completed") { r.completions++; r.completed = counters; r.completedAt = seq; }
    if (p.event === "stopped") { r.stops++; r.stopped = counters; r.down = true; }
    // The first answers are enough to tell who answered whom, and bound the list.
    if (p.answer && r.answers++ < 64) r.answerAt.push(seq);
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
