// SPDX-License-Identifier: GPL-3.0-or-later
// One stdio pipe per stream, inside the tracker's network namespace only.
import { connect } from "node:net";

const socket = connect(Number(process.argv[2]), "127.0.0.1");
process.stdin.pipe(socket);
socket.pipe(process.stdout);
socket.once("close", () => process.stdin.destroy());
