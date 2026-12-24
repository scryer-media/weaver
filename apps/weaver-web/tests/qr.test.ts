// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { correctionCodewords, qrModules, qrPath } from "../src/lib/qr.ts";

test("the correction codewords are those of the standard's worked example", () => {
  assert.deepEqual(
    correctionCodewords(
      [32, 91, 11, 120, 209, 114, 220, 77, 67, 64, 236, 17, 236, 17, 236, 17],
      10,
    ),
    [196, 35, 39, 119, 235, 215, 231, 226, 93, 23],
  );
});

const MASKS: ((r: number, c: number) => boolean)[] = [
  (r, c) => (r + c) % 2 === 0,
  (r) => r % 2 === 0,
  (_, c) => c % 3 === 0,
  (r, c) => (r + c) % 3 === 0,
  (r, c) => (Math.floor(r / 2) + Math.floor(c / 3)) % 2 === 0,
  (r, c) => ((r * c) % 2) + ((r * c) % 3) === 0,
  (r, c) => (((r * c) % 2) + ((r * c) % 3)) % 2 === 0,
  (r, c) => (((r + c) % 2) + ((r * c) % 3)) % 2 === 0,
];
/**
 * Data codewords in a block, blocks, how many of the last ones hold one more,
 * and where the middle alignment patterns sit, by the code's size.
 */
const LAYOUT: Record<
  number,
  [data: number, blocks: number, longer?: number, middle?: number]
> = {
  21: [16, 1],
  25: [28, 1],
  29: [44, 1],
  33: [32, 2],
  37: [43, 2],
  41: [27, 4],
  45: [31, 4, 0, 22],
  49: [38, 4, 2, 24],
  53: [36, 5, 2, 26],
};

/** Reads a code back as a scanner does: format, mask, zigzag, blocks, bytes. */
function read(modules: boolean[][]): string {
  const size = modules.length;
  let format = 0;
  const around: [number, number][] = [
    ...[0, 1, 2, 3, 4, 5, 7, 8].map((c): [number, number] => [8, c]),
    ...[7, 5, 4, 3, 2, 1, 0].map((r): [number, number] => [r, 8]),
  ];
  for (const [r, c] of around) format = (format << 1) | Number(modules[r]![c]);
  format ^= 0x5412;
  assert.equal(format >> 13, 0, "level M");
  const mask = MASKS[(format >> 10) & 7]!;

  const [data, blocks, longer = 0, middle] = LAYOUT[size]!;
  const centres =
    middle === undefined
      ? size > 21
        ? [[size - 7, size - 7]]
        : []
      : [
          [6, middle],
          [middle, 6],
          [middle, middle],
          [middle, size - 7],
          [size - 7, middle],
          [size - 7, size - 7],
        ];
  const fixed = (r: number, c: number) =>
    r === 6 ||
    c === 6 ||
    (r < 9 && c < 9) ||
    (r < 9 && c >= size - 8) ||
    (r >= size - 8 && c < 9) ||
    (middle !== undefined &&
      ((r < 6 && c >= size - 11) || (c < 6 && r >= size - 11))) ||
    centres.some(
      ([row, column]) => Math.abs(r - row!) <= 2 && Math.abs(c - column!) <= 2,
    );
  const bits: number[] = [];
  let up = true;
  for (let right = size - 1; right > 0; right -= 2) {
    if (right === 6) right -= 1;
    for (let i = 0; i < size; i += 1) {
      const r = up ? size - 1 - i : i;
      for (const c of [right, right - 1])
        if (!fixed(r, c)) bits.push(Number(modules[r]![c] !== mask(r, c)));
    }
    up = !up;
  }
  const codeword = (index: number) =>
    Number.parseInt(bits.slice(index * 8, index * 8 + 8).join(""), 2);
  const stream = Array.from({ length: blocks }, (_, block) => [
    ...Array.from({ length: data }, (_, i) => codeword(i * blocks + block)),
    ...(block < blocks - longer
      ? []
      : [codeword(data * blocks + block - (blocks - longer))]),
  ])
    .flat()
    .map((byte) => byte.toString(2).padStart(8, "0"))
    .join("");
  assert.equal(stream.slice(0, 4), "0100", "byte mode");
  const length = Number.parseInt(stream.slice(4, 12), 2);
  return new TextDecoder().decode(
    Uint8Array.from({ length }, (_, i) =>
      Number.parseInt(stream.slice(12 + i * 8, 20 + i * 8), 2),
    ),
  );
}

test("every size of code reads back as what it says", () => {
  for (const [text, size] of [
    ["http://a", 21],
    ["x".repeat(14), 21],
    ["x".repeat(26), 25],
    ["http://10.0.0.2:9090/pair#pair=K7P2XQ", 29],
    ["http://192.168.100.100:65535/pair#pair=K7P2XQ", 33],
    ["y".repeat(84), 37],
    ["y".repeat(106), 41],
    [
      "otpauth://totp/Weaver:admin?secret=JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP&issuer=Weaver&algorithm=SHA1&digits=6&period=30",
      45,
    ],
    ["y".repeat(152), 49],
    ["y".repeat(180), 53],
  ] as const) {
    const modules = qrModules(text)!;
    assert.equal(modules.length, size, text);
    assert.equal(read(modules), text);
  }
  assert.equal(qrModules("y".repeat(181)), null);
});

test("the path covers the dark modules and no others", () => {
  assert.equal(
    qrPath([
      [true, true, false],
      [false, false, true],
    ]),
    "M0 0h2v1h-2zM2 1h1v1h-1z",
  );
});

test("the version is written as the standard's worked example has it", () => {
  // Version 7 is 000111110010010100, its first bit in the far corner.
  const modules = qrModules("y".repeat(122))!;
  assert.equal(modules.length, 45);
  let bits = "";
  for (let i = 17; i >= 0; i -= 1)
    bits += Number(modules[Math.floor(i / 3)]![34 + (i % 3)]);
  assert.equal(bits, "000111110010010100");
  for (let i = 0; i < 18; i += 1)
    assert.equal(
      modules[34 + (i % 3)]![Math.floor(i / 3)],
      modules[Math.floor(i / 3)]![34 + (i % 3)],
    );
});
