// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import crypto from "node:crypto";
import test from "node:test";
import { base32, destinationHash, rawQueryBytes, tracker } from "./tracker.mjs";

const percent = bytes => [...bytes].map(byte => `%${byte.toString(16).padStart(2, "0")}`).join("");

test("base32 is RFC 4648's, lowercase and unpadded", () => {
  assert.equal(base32(Buffer.from("foobar")), "mzxw6ytboi");
  assert.equal(base32(Buffer.from("fooba")), "mzxw6ytb");
  assert.equal(base32(Buffer.alloc(32)).length, 52);
});

test("binary query values come out byte for byte", () => {
  const bytes = crypto.randomBytes(20);
  assert.deepEqual(rawQueryBytes(`a=1&info_hash=${percent(bytes)}`, "info_hash"), bytes);
  assert.equal(rawQueryBytes("a=1", "info_hash"), null);
});

test("an announce is answered with the other peers' hashes and logged by who sent it", () => {
  const state = tracker(60);
  const infohash = crypto.randomBytes(20);
  const base = `info_hash=${percent(infohash)}&peer_id=${percent(crypto.randomBytes(20))}&port=1`;
  const [seeder, leecher] = [crypto.randomBytes(32), crypto.randomBytes(32)];
  const claimed = Buffer.alloc(391, 7).toString("base64").replaceAll("+", "-").replaceAll("/", "~");

  const first = state.announce(`${base}&left=0&event=started&ip=${claimed}.i2p`, seeder);
  assert.ok(first.includes(Buffer.from("5:peers0:")));
  const second = state.announce(`${base}&left=9&event=started`, leecher);
  assert.ok(second.includes(Buffer.concat([Buffer.from("5:peers32:"), seeder])));
  const stopped = state.announce(`${base}&left=0&event=stopped`, seeder);
  assert.ok(stopped.includes(Buffer.from("5:peers0:")));
  const after = state.announce(`${base}&left=9`, leecher);
  assert.ok(after.includes(Buffer.from("5:peers0:")));

  assert.deepEqual(state.events.map(item => [item.sequence, item.event, item.left]),
    [[1, "started", 0], [2, "started", 9], [3, "stopped", 0], [4, "", 9]]);
  assert.equal(state.events[0].ip, `${base32(seeder)}.b32.i2p`);
  assert.equal(state.events[0].named, `${base32(destinationHash(claimed))}.b32.i2p`);
});
