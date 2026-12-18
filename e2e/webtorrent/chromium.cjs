// SPDX-License-Identifier: GPL-3.0-or-later
// Container side of peer.py. The browser implements a single-file test peer.
// Only the loopback candidate crosses the stdio adapter.
const { chromium, firefox } = require("playwright");
const dgram = require("node:dgram");
let cfg,
  verified = false;

const udp = dgram.createSocket("udp4");
let browser;
const send = (data) => {
  const n = Buffer.alloc(4);
  n.writeUInt32BE(data.length);
  process.stdout.write(Buffer.concat([n, data]));
};
(async () => {
  const addr = "127.0.0.1";
  await new Promise((ok) => udp.bind(0, addr, ok));
  const relay = udp.address().port;

  const channel = process.argv[1];
  const launchFirefox = () =>
    firefox.launch({
      headless: true,
      firefoxUserPrefs: {
        "media.peerconnection.ice.loopback": true,
        "media.peerconnection.ice.obfuscate_host_addresses": false,
        "media.peerconnection.ice.no_host": false,
        "media.peerconnection.ice.default_address_only": false,
        "media.peerconnection.ice.force_interface": "lo",
        "network.manage-offline-status": false,
        "network.proxy.type": 0,
      },
    });
  const launchChromium = () =>
    chromium.launch({
      headless: true,
      channel,
      args: [
        "--allow-loopback-in-peer-connection",
        "--disable-features=WebRtcHideLocalIpsWithMdns",
        "--use-fake-device-for-media-stream",
        "--use-fake-ui-for-media-stream",
        "--disable-background-networking",
      ],
    });
  browser = await (channel === "firefox" ? launchFirefox() : launchChromium());
  console.error(channel, browser.version());
  const page = await browser.newPage({ offline: false });
  const documentServer = require("node:http").createServer((req, res) => {
    res.writeHead(200, { "Content-Type": "text/html" });
    res.end(
      '<!doctype html><link rel="icon" href="data:,"><title>offline transfer</title>',
    );
  });
  await new Promise((ok) => documentServer.listen(0, addr, ok));
  try {
    await page.goto(
      "http://" + addr + ":" + documentServer.address().port + "/",
    );
  } finally {
    documentServer.close();
  }
  page.on("pageerror", (e) => {
    console.error(e.message);
    process.exit(2);
  });
  page.on("console", (msg) => console.error(msg.text()));

  await page.exposeFunction("closedChannel", () => {
    if (!verified) {
      console.error("channel closed");
      send(Buffer.from("CLOSED"));
    }
  });
  await page.exposeFunction("verified", () => {
    verified = true;
    send(Buffer.from("VERIFIED"));
  });
  await page.evaluate(() => {
    window.pc = new RTCPeerConnection({ iceServers: [] });
    pc.onicegatheringstatechange = () => console.log(pc.iceGatheringState);
    pc.oniceconnectionstatechange = () => console.log(pc.iceConnectionState);
    pc.onicecandidateerror = (e) =>
      console.log("ice message", e.errorCode, e.errorText);
    window.echo = (dc) => {
      window.dc = dc;
      dc.binaryType = "arraybuffer";
      if (cfg.echo) {
        dc.onmessage = (event) => dc.send(event.data);
        dc.onclose = () => window.closedChannel();
        return;
      }
      const hex = (h) =>
        Uint8Array.from(h.match(/../g), (x) => parseInt(x, 16));
      const word = (n) => new Uint8Array([n >>> 24, n >>> 16, n >>> 8, n]);
      const cat = (...a) => {
        const v = new Uint8Array(a.reduce((n, b) => n + b.length, 0));
        let i = 0;
        for (const b of a) {
          v.set(b, i);
          i += b.length;
        }
        return v;
      };
      const read = (buf, i) =>
        new DataView(buf.buffer, buf.byteOffset, buf.length).getUint32(i);
      const enc = (s) => new TextEncoder().encode(s);
      const send = (...arr) => {
        const bytes = cat(...arr);
        for (let i = 0; i < bytes.length; i += 16384)
          dc.send(bytes.slice(i, i + 16384));
      };
      const frame = (id, ...args) => {
        const payload = cat([id], ...args);
        send(word(payload.length), payload);
      };
      const block = 16384,
        count = Math.ceil(cfg.size / block);
      let buf = new Uint8Array(),
        greet = false,
        open = false,
        choked = true,
        received = 0;
      const got = new Set(),
        pending = new Set(),
        available = new Set();
      function add(i) {
        if (i >= count) throw Error("bad have");
        if (!pending.has(i) && !got.has(i)) available.add(i);
      }
      function begin() {
        if (open) return;
        open = true;
        console.log("begin", cfg.seed);
        send(
          [19],
          enc("BitTorrent protocol"),
          new Uint8Array(8),
          hex(cfg.hash),
          enc("-WW0100-abcdefghijkl"),
        );
        const bits = new Uint8Array(Math.ceil(count / 8));
        if (!cfg.seed)
          for (let i = 0; i < count; i++) bits[i >> 3] |= 128 >> (i % 8);
        frame(5, bits);
        frame(cfg.seed ? 2 : 1);
      }
      function request() {
        for (const i of available) {
          if (choked || pending.size >= 6) break;
          frame(
            6,
            word(i),
            word(0),
            word(Math.min(block, cfg.size - i * block)),
          );
          pending.add(i);
          available.delete(i);
        }
      }
      dc.onclose = () => {
        if (received !== cfg.size) window.closedChannel();
      };
      dc.onerror = (e) =>
        console.log("dc error", e.error?.errorDetail, e.error?.sctpCauseCode);
      dc.onopen = begin;
      if (dc.readyState === "open") begin();
      dc.onmessage = (event) => {
        buf = cat(buf, new Uint8Array(event.data));
        if (!greet) {
          if (buf.length < 68) return;
          if (!hex(cfg.hash).every((x, i) => x === buf[28 + i]))
            throw Error("wrong hash");
          if (!hex(cfg.peer).every((x, i) => x === buf[48 + i]))
            throw Error("peer id changed between signalling and greeting");
          if (new TextDecoder().decode(buf.slice(48, 51)) !== "-WV")
            throw Error("expected Weaver's native peer id");
          greet = true;
          buf = buf.slice(68);
        }
        while (buf.length >= 4) {
          const n = read(buf, 0);
          if (n > 1024 * 1024) throw Error("bad frame");
          if (buf.length < n + 4) return;
          const p = buf.slice(4, 4 + n);
          buf = buf.slice(4 + n);
          if (!n) continue;
          if (cfg.seed) {
            if (p[0] === 0 || p[0] === 1) choked = p[0] === 0;
            if (p[0] === 4) add(read(p, 1));
            if (p[0] === 5)
              for (let i = 0; i < count; i++)
                if (p[1 + (i >> 3)] & (128 >> (i % 8))) add(i);
            request();
          }
          if (p[0] === 6 && !cfg.seed) {
            const idx = read(p, 1),
              offset = read(p, 5),
              len = read(p, 9);
            const at = idx * block + offset;
            if (len > block || at + len > cfg.size) throw Error("bad request");
            const out = new Uint8Array(len);
            for (let i = 0; i < len; i++) out[i] = (at + i) % 251;
            frame(7, word(idx), word(offset), out);
          }
          if (p[0] === 7 && cfg.seed) {
            const idx = read(p, 1),
              start = idx * block;
            if (
              !pending.delete(idx) ||
              got.has(idx) ||
              read(p, 5) !== 0 ||
              p.length !== 9 + Math.min(block, cfg.size - start)
            )
              throw Error("bad piece");
            for (let i = 9; i < p.length; i++)
              if (p[i] !== (start + i - 9) % 251) throw Error("corrupt");
            received += p.length - 9;
            got.add(idx);
            frame(4, word(idx));
            request();
            if (received === cfg.size) window.verified();
          }
        }
      };
    };
    pc.ondatachannel = (e) => echo(e.channel);
  });
  let target = 0,
    negotiated = false,
    buf = Buffer.alloc(0);
  udp.on("message", (msg, from) => {
    if (from.address === addr && from.port === target) send(msg);
  });
  const apply = async (data) => {
    const sdp = data
      .toString()
      .replace(/(a=candidate:[^\r\n]+ 127\.0\.0\.1 )\d+ /g, "$1" + relay + " ")
      .replaceAll("127.0.0.1", addr);
    await page.evaluate(
      (sdp) =>
        pc.setRemoteDescription({
          type: pc.localDescription ? "answer" : "offer",
          sdp,
        }),
      sdp,
    );
  };
  const local = async () => {
    const raw = await page.evaluate(async () => {
      if (!pc.remoteDescription) echo(pc.createDataChannel("data"));
      const done = new Promise((resolve, reject) => {
        pc.addEventListener("iceconnectionstatechange", () => {
          if (pc.iceConnectionState === "failed") reject(Error("ICE failed"));
        });
        pc.onicecandidate = (e) => {
          if (!e.candidate) resolve();
        };
      });
      await pc.setLocalDescription(
        pc.remoteDescription ? await pc.createAnswer() : await pc.createOffer(),
      );
      if (pc.iceGatheringState !== "complete") await done;
      return pc.localDescription.sdp;
    });
    const lines = raw.split("\r\n");
    const candidates = lines
      .filter((l) => l.startsWith("a=candidate:"))
      .map((l) => l.split(" "));
    const picked = candidates.find(
      (f) => f[1] === "1" && f[2].toLowerCase() === "udp" && f[4] === addr,
    );
    if (!picked)
      throw Error(
        "No IPv4 loopback candidate: " +
          candidates.map(
            (f) => f[2] + " " + (f[4].endsWith(".local") ? "mdns" : f[4]),
          ),
      );
    console.error("selected UDP");
    target = +picked[5];
    let selected = false;
    const sdp = lines
      .filter((l) => {
        if (!l.startsWith("a=candidate:")) return true;
        if (selected || l !== picked.join(" ")) return false;
        selected = true;
        return true;
      })
      .join("\r\n");
    send(Buffer.from(sdp.replaceAll(picked[4], "127.0.0.1")));
  };

  for await (const input of process.stdin) {
    buf = buf.length ? Buffer.concat([buf, input]) : input;
    while (buf.length >= 4) {
      const size = buf.readUInt32BE();
      if (size > (cfg ? 65536 : 262144)) throw Error("frame");
      if (buf.length < 4 + size) break;
      const data = buf.subarray(4, 4 + size);
      buf = buf.subarray(4 + size);
      if (!cfg) {
        cfg = JSON.parse(data);
        await page.evaluate((c) => (window.cfg = c), cfg);
        if (!cfg.offer) await local();
        continue;
      }
      if (data.equals(Buffer.from("VERIFIED"))) {
        verified = true;
        send(data);
        continue;
      }
      if (!negotiated) {
        await apply(data);
        if (cfg.offer) await local();
        negotiated = true;
      } else udp.send(data, target, addr);
    }
  }
  if (!verified) throw Error("no verification");
})()
  .catch((e) => {
    console.error(e);
    process.exitCode = 1;
  })
  .finally(async () => {
    udp.close();
    await browser?.close();
  });
