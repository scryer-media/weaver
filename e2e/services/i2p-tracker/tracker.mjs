// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The I2P swarm gate's tracker (docker-compose.swarm-i2p.yml): an HTTP
// tracker at an I2P address of its own, on a router's SAM bridge. The router
// says which destination opened each stream, so the event log names who really
// announced, beside the destination the announce gives in `ip=`. Its control
// port (plain HTTP) serves /health, /destination and /events.
import crypto from "node:crypto";
import http from "node:http";
import net from "node:net";
import { pathToFileURL } from "node:url";

const ACCEPTS = 4;
const HEAD_LIMIT = 64 * 1024;

// The raw bytes of a percent-encoded query value: info_hash and peer_id are
// binary, which URLSearchParams would decode as UTF-8.
export function rawQueryBytes(search, name) {
  const part = search.split("&").find(item => item.split("=")[0] === name);
  if (part === undefined) return null;
  const value = part.slice(name.length + 1).replaceAll("+", " ");
  return Buffer.from(value.replace(/%([0-9a-fA-F]{2})/g, (_, hex) => String.fromCharCode(parseInt(hex, 16))), "latin1");
}

const fromI2PBase64 = text => Buffer.from(text.replaceAll("-", "+").replaceAll("~", "/"), "base64");

const BASE32 = "abcdefghijklmnopqrstuvwxyz234567";
export function base32(bytes) {
  let out = "";
  let bits = 0;
  let held = 0;
  for (const byte of bytes) {
    held = (held << 8) | byte;
    bits += 8;
    while (bits >= 5) { bits -= 5; out += BASE32[(held >> bits) & 31]; }
    held &= (1 << bits) - 1;
  }
  return bits ? out + BASE32[(held << (5 - bits)) & 31] : out;
}

// A destination's hash, which its .b32.i2p name and a compact peer entry are.
export const destinationHash = base64 => crypto.createHash("sha256").update(fromI2PBase64(base64)).digest();
const nameOf = hash => `${base32(hash)}.b32.i2p`;

export function bencode(value) {
  if (Buffer.isBuffer(value)) return Buffer.concat([Buffer.from(`${value.length}:`), value]);
  if (typeof value === "string") return bencode(Buffer.from(value));
  if (typeof value === "number") return Buffer.from(`i${Math.trunc(value)}e`);
  return Buffer.concat([Buffer.from("d"), ...Object.keys(value).sort().flatMap(key => [bencode(key), bencode(value[key])]), Buffer.from("e")]);
}

// The swarms and the event log, apart from how announces arrive.
export function tracker(interval) {
  const swarms = new Map();
  const events = [];
  return {
    events,
    // `from` is the hash of the destination the stream came from.
    announce(search, from) {
      const infohash = rawQueryBytes(search, "info_hash");
      const peerId = rawQueryBytes(search, "peer_id");
      if (infohash?.length !== 20) return bencode({ "failure reason": "invalid info_hash" });
      if (peerId?.length !== 20) return bencode({ "failure reason": "invalid peer_id" });
      const query = new URLSearchParams(search);
      const named = (rawQueryBytes(search, "ip") ?? Buffer.alloc(0)).toString().replace(/\.i2p$/, "");
      const event = (query.get("event") ?? "").toLowerCase();
      const left = Number(query.get("left") ?? 0);
      const key = infohash.toString("hex");
      const who = nameOf(from);
      events.push({
        sequence: events.length + 1, at: Date.now(), infohash: key, peerId: peerId.toString("hex"),
        ip: who, named: named ? nameOf(destinationHash(named)) : "", port: Number(query.get("port") ?? 0),
        event, left, uploaded: Number(query.get("uploaded") ?? 0), downloaded: Number(query.get("downloaded") ?? 0),
      });
      const peers = swarms.get(key) ?? new Map();
      swarms.set(key, peers);
      if (event === "stopped") peers.delete(who);
      else peers.set(who, { hash: from, left });
      const others = event === "stopped" ? [] : [...peers].filter(([name]) => name !== who).map(([, peer]) => peer.hash);
      const complete = [...peers.values()].filter(peer => peer.left === 0).length;
      return bencode({ interval, complete, incomplete: peers.size - complete, peers: Buffer.concat(others) });
    },
  };
}

// A connection to the SAM bridge that reads its replies line by line, then
// hands over what follows them.
class Sam {
  constructor(host, port) {
    this.held = Buffer.alloc(0);
    this.ended = false;
    this.wake = () => {};
    this.socket = net.connect(port, host);
    this.socket.on("data", chunk => { this.held = Buffer.concat([this.held, chunk]); this.wake(); });
    for (const end of ["end", "close", "error"]) this.socket.on(end, () => { this.ended = true; this.wake(); });
  }
  async until(find) {
    for (;;) {
      const at = find(this.held);
      if (at >= 0) { const out = this.held.subarray(0, at); this.held = this.held.subarray(at); return out; }
      if (this.ended) throw new Error("the SAM bridge closed the connection");
      await new Promise(resolve => { this.wake = resolve; });
    }
  }
  async line() { return (await this.until(held => held.indexOf(10) + 1 || -1)).toString().trim(); }
  async ask(command) {
    this.socket.write(`${command}\n`);
    const reply = await this.line();
    if (!reply.includes("RESULT=OK")) throw new Error(`${command.split(" ID=")[0]}: ${reply}`);
    return reply;
  }
  hello() { return this.ask("HELLO VERSION MIN=3.1 MAX=3.1"); }
}

async function serve(samHost, samPort, controlPort, interval) {
  const state = tracker(interval);
  let destination = "";
  const control = http.createServer((request, response) => {
    const url = new URL(request.url ?? "/", "http://tracker.invalid");
    const json = value => { response.setHeader("content-type", "application/json"); response.end(JSON.stringify(value)); };
    if (url.pathname === "/health") { if (!destination) response.statusCode = 503; json({ ready: Boolean(destination) }); return; }
    if (url.pathname === "/destination") { if (!destination) response.statusCode = 503; json({ destination }); return; }
    if (url.pathname === "/events") {
      const after = Number(url.searchParams.get("after") ?? 0);
      json({ sequence: state.events.length, events: state.events.slice(Math.max(0, after)) });
      return;
    }
    response.writeHead(404).end();
  });
  await new Promise((resolve, reject) => { control.once("error", reject); control.listen(controlPort, "0.0.0.0", resolve); });

  const id = `tracker-${crypto.randomBytes(8).toString("hex")}`;
  // The router answers once the session has tunnels. Its bridge is not up
  // until the whole network has shared its routers, so this is asked again.
  let session;
  while (!session) {
    const sam = new Sam(samHost, samPort);
    try {
      await sam.hello();
      const shape = ["inbound", "outbound"].map(way => `${way}.quantity=2 ${way}.length=1`).join(" ");
      await sam.ask(`SESSION CREATE STYLE=STREAM ID=${id} DESTINATION=TRANSIENT SIGNATURE_TYPE=7 i2cp.leaseSetEncType=6,4 ${shape}`);
      session = sam;
    } catch (error) {
      console.log(`no session yet: ${error.message}`);
      sam.socket.destroy();
      await new Promise(resolve => { setTimeout(resolve, 1000); });
    }
  }
  // The session lasts as long as this connection: without it nothing is
  // served, so its end ends the tracker.
  session.socket.on("close", () => { console.error("the router dropped the session"); process.exit(1); });
  const me = await session.ask("NAMING LOOKUP NAME=ME");
  const hash = destinationHash(me.split("VALUE=")[1]);

  const accept = async () => {
    const sam = new Sam(samHost, samPort);
    let taken = false;
    try {
      await sam.hello();
      await sam.ask(`STREAM ACCEPT ID=${id}`);
      const from = destinationHash((await sam.line()).split(" ")[0]);
      taken = true;
      void accept();
      const head = (await sam.until(held => {
        if (held.length > HEAD_LIMIT) throw new Error("a request head past the limit");
        const at = held.indexOf("\r\n\r\n");
        return at < 0 ? -1 : at + 4;
      })).toString("latin1");
      const target = head.split(" ")[1] ?? "";
      const [path, search = ""] = target.split("?");
      const found = path === "/announce";
      const body = found ? state.announce(search, from) : Buffer.from("not found");
      sam.socket.end(Buffer.concat([
        Buffer.from(`HTTP/1.1 ${found ? "200 OK" : "404 Not Found"}\r\nContent-Type: text/plain\r\nContent-Length: ${body.length}\r\nConnection: close\r\n\r\n`),
        body,
      ]));
    } catch (error) {
      console.log(`a stream ended: ${error.message}`);
      sam.socket.destroy();
      if (!taken) setTimeout(accept, 1000);
    }
  };
  for (let i = 0; i < ACCEPTS; i++) void accept();
  destination = nameOf(hash);
  console.log(`I2P tracker ready at http://${destination}/announce`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  await serve(
    process.env.SAM_HOST ?? "127.0.0.1", Number(process.env.SAM_PORT ?? 7656),
    Number(process.env.TRACKER_CONTROL_PORT ?? 8080), Number(process.env.TRACKER_INTERVAL_SECONDS ?? 60),
  );
}
