// SPDX-License-Identifier: GPL-3.0-or-later
import assert from "node:assert/strict";
import test from "node:test";
import { transcript } from "./capture.mjs";

const upgrade = Buffer.from(
  "GET /announce HTTP/1.1\r\nUpgrade: websocket\r\n\r\n",
);
const message = Buffer.from(
  JSON.stringify({
    action: "announce",
    info_hash: "A".repeat(20),
    downloaded: 8,
    numwant: 10,
    offers: [{ sdp: "private".repeat(100) }],
  }),
);
const mask = Buffer.from([1, 2, 3, 4]);
const frame = Buffer.concat([
  Buffer.from([0x81, 0xfe, message.length >> 8, message.length & 255]),
  mask,
  message.map((v, i) => v ^ mask[i % 4]),
]);

test("keeps the lifecycle fields and excludes SDP", () => {
  const events = transcript(Buffer.concat([upgrade, frame, frame]));
  assert.deepEqual(events, [
    ["A", "periodic", 8, 10, message.length],
    ["A", "periodic", 8, 10, message.length],
  ]);
});

test("rejects incomplete and oversized announcements", () => {
  for (const invalid of [
    frame.subarray(0, -1),
    Buffer.from([0x81, 0xfe, 65, 0]),
  ])
    assert.throws(() => transcript(Buffer.concat([upgrade, invalid])));
});
