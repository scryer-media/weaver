// SPDX-License-Identifier: GPL-3.0-or-later
// Decode only the masked, unfragmented text frames in this test. Keep
// headers, peer IDs, ICE credentials and offer bodies out of the report.
export function transcript(wire) {
  const start = wire.indexOf("\r\n\r\n");
  if (start < 0) throw Error("missing upgrade");
  const events = [];
  let at = start + 4;
  while (at < wire.length) {
    if (wire[at++] !== 0x81 || !(wire[at] & 128))
      throw Error("expected masked text frame");
    let size = wire[at++] & 127;
    if (size === 126) {
      size = wire.readUInt16BE(at);
      at += 2;
    } else if (size === 127) throw Error("oversized frame");
    if (size > 16384 || at + 4 + size > wire.length)
      throw Error("invalid frame length");
    const body = wire.subarray(at + 4, at + 4 + size);
    for (let i = 0; i < size; i++) body[i] ^= wire[at + (i % 4)];
    at += size + 4;
    let msg;
    try {
      msg = JSON.parse(body.toString());
    } catch {
      throw Error("invalid announce JSON");
    }
    const event = msg.event ?? "periodic";
    if (
      msg.action !== "announce" ||
      !/^(A{20}|B{20})$/.test(msg.info_hash) ||
      !["started", "periodic", "completed", "stopped"].includes(event) ||
      !Number.isSafeInteger(msg.downloaded) ||
      !Number.isSafeInteger(msg.numwant)
    )
      throw Error("unexpected announce");
    events.push([msg.info_hash[0], event, msg.downloaded, msg.numwant, size]);
  }
  return events;
}
