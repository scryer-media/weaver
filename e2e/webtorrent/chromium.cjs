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

  const [, peerScript, channel] = process.argv;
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
  await page.evaluate(peerScript);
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
