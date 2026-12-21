// SPDX-License-Identifier: GPL-3.0-or-later
import { strict as assert } from "node:assert";

const host = "127.0.0.1";
const port = Number(process.argv[3]);
if (process.argv[2] === "js") {
  const { default: Tracker } = await import("/fixture/node_modules/bittorrent-tracker/server.js");
  const tracker = new Tracker({ udp: false, http: false, stats: false, ws: true });
  tracker.listen(port, host, () => {
    assert.equal(tracker.http.address().address, host);
    assert.equal(tracker.http.address().port, port);
    assert(!tracker.udp4 && !tracker.udp6);
    console.log("listening", host + ":" + port);
  });
} else {
  assert.equal(process.argv[2], "wt");
  const { FastTracker } = await import("/fixture/src/fast-tracker.ts");
  const { sendMessage } = await import("/fixture/src/uws-tracker.ts");
  const { runSocketApp } = await import("/fixture/src/socket-app.ts");
  const tracker = new FastTracker({}, sendMessage);
  await runSocketApp(tracker, { servers: [{ server: { host, port } }] });
}
