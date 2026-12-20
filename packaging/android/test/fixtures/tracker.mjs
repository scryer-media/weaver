// SPDX-License-Identifier: GPL-3.0-or-later
// Runs the repo's loopback test tracker (e2e/playwright-weaver/tests/support/
// torrent-tracker-server.mjs) bound to 127.0.0.1 only, so it is never
// reachable from the network. The seeder announces to it; Weaver refuses to
// announce to a loopback tracker that comes with a torrent, so it is not how
// the device finds the seeder (see seeder.py --dial).
// Usage: node tracker.mjs <http-port> <udp-port>
import http from "node:http";
import dgram from "node:dgram";

const listen = http.Server.prototype.listen;
http.Server.prototype.listen = function (port, _host, ...rest) {
  return listen.call(this, port, "127.0.0.1", ...rest);
};
const bind = dgram.Socket.prototype.bind;
dgram.Socket.prototype.bind = function (port, _host, ...rest) {
  return bind.call(this, port, "127.0.0.1", ...rest);
};

const repoRoot = new URL("../../../../", import.meta.url);
const { startTracker } = await import(
  new URL("e2e/playwright-weaver/tests/support/torrent-tracker-server.mjs", repoRoot)
);
const tracker = await startTracker({
  httpPort: Number(process.argv[2] ?? 18080),
  udpPort: Number(process.argv[3] ?? 18081),
  interval: 300,
});
console.log(JSON.stringify({ ready: true, http: tracker.httpPort, udp: tracker.udpPort }));
for (const signal of ["SIGINT", "SIGTERM"]) process.once(signal, async () => { await tracker.close(); process.exit(0); });
