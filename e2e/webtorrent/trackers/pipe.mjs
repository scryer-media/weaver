// SPDX-License-Identifier: GPL-3.0-or-later
// One stdio pipe per stream, inside the tracker's network namespace only.
import { connect } from "node:net";
import { transcript } from "./capture.mjs";

const socket = connect(Number(process.argv[2]), "127.0.0.1");
// Same six-frame budget as the Rust relay, plus room for the upgrade.
const wire = Buffer.alloc(7 * 16384);
let used = 0;
process.stdin.on("data", (data) => {
  if (used + data.length > wire.length) throw Error("capture over budget");
  used += data.copy(wire, used);
});
socket.once("finish", () => {
  if (socket.bytesWritten !== used) throw Error("incomplete tracker write");
  console.error(
    "TRACKER_FRAMES",
    JSON.stringify(transcript(wire.subarray(0, used))),
  );
});
process.stdin.pipe(socket);
socket.pipe(process.stdout);
socket.once("close", () => process.stdin.destroy());
