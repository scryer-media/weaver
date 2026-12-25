// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * A QR code of a short text: byte mode, error correction level M, versions 1
 * to 9, which hold 180 bytes. That is every address the TV app shows, and what
 * an authenticator app takes for a user name of ordinary length.
 */

interface Version {
  /** Data codewords in each block. */
  data: number;
  /** Error correction codewords in each block. */
  correction: number;
  blocks: number;
  /** How many of the blocks, the last ones, hold one data codeword more. */
  longer?: number;
  /** Where the middle alignment patterns sit; 7 and up have more than one. */
  middle?: number;
}

/** Versions 1 to 9 at level M. */
const VERSIONS: readonly Version[] = [
  { data: 16, correction: 10, blocks: 1 },
  { data: 28, correction: 16, blocks: 1 },
  { data: 44, correction: 26, blocks: 1 },
  { data: 32, correction: 18, blocks: 2 },
  { data: 43, correction: 24, blocks: 2 },
  { data: 27, correction: 16, blocks: 4 },
  { data: 31, correction: 18, blocks: 4, middle: 22 },
  { data: 38, correction: 22, blocks: 4, longer: 2, middle: 24 },
  { data: 36, correction: 22, blocks: 5, longer: 2, middle: 26 },
];

function capacity({ data, blocks, longer = 0 }: Version): number {
  return data * blocks + longer;
}

/** Product in the code's field, GF(256) over x^8 + x^4 + x^3 + x^2 + 1. */
function multiply(a: number, b: number): number {
  let product = 0;
  for (let bit = 7; bit >= 0; bit -= 1) {
    product = (product << 1) ^ ((product >> 7) * 0x11d);
    product ^= ((b >> bit) & 1) * a;
  }
  return product;
}

/** The Reed-Solomon codewords that follow `data`. */
export function correctionCodewords(
  data: readonly number[],
  count: number,
): number[] {
  // The generator, without its leading 1: the product of (x - 2^i).
  const generator: number[] = Array.from({ length: count }, (_, i) =>
    i === count - 1 ? 1 : 0,
  );
  let root = 1;
  for (let i = 0; i < count; i += 1) {
    for (let j = 0; j < count; j += 1) {
      generator[j] = multiply(generator[j]!, root) ^ (generator[j + 1] ?? 0);
    }
    root = multiply(root, 2);
  }
  const remainder: number[] = Array.from({ length: count }, () => 0);
  for (const byte of data) {
    const factor = byte ^ remainder.shift()!;
    remainder.push(0);
    for (let j = 0; j < count; j += 1)
      remainder[j] = remainder[j]! ^ multiply(generator[j]!, factor);
  }
  return remainder;
}

/** The text's data codewords, padded to `capacity`. */
function dataCodewords(bytes: Uint8Array, capacity: number): number[] {
  // Mode 0100, an 8-bit length, the bytes, then four zero bits: with the
  // first nibble that is always a whole number of codewords.
  const nibbles = [4, bytes.length >> 4, bytes.length & 15];
  for (const byte of bytes) nibbles.push(byte >> 4, byte & 15);
  nibbles.push(0);
  const codewords: number[] = [];
  for (let i = 0; i < nibbles.length; i += 2)
    codewords.push((nibbles[i]! << 4) | nibbles[i + 1]!);
  for (let pad = 0xec; codewords.length < capacity; pad ^= 0xec ^ 0x11)
    codewords.push(pad);
  return codewords;
}

/** The blocks' data and then their correction, each taken a codeword at a time. */
function interleaved(codewords: readonly number[], version: Version): number[] {
  const { longer = 0 } = version;
  const plain = version.blocks - longer;
  let at = 0;
  const blocks = Array.from({ length: version.blocks }, (_, block) =>
    codewords.slice(at, (at += version.data + (block < plain ? 0 : 1))),
  );
  const corrections = blocks.map((block) =>
    correctionCodewords(block, version.correction),
  );
  const out: number[] = [];
  for (let i = 0; i < version.data; i += 1)
    for (const block of blocks) out.push(block[i]!);
  for (const block of blocks.slice(plain)) out.push(block[version.data]!);
  for (let i = 0; i < version.correction; i += 1)
    for (const block of corrections) out.push(block[i]!);
  return out;
}

const MASKS: readonly ((row: number, column: number) => boolean)[] = [
  (r, c) => (r + c) % 2 === 0,
  (r) => r % 2 === 0,
  (_, c) => c % 3 === 0,
  (r, c) => (r + c) % 3 === 0,
  (r, c) => (Math.floor(r / 2) + Math.floor(c / 3)) % 2 === 0,
  (r, c) => ((r * c) % 2) + ((r * c) % 3) === 0,
  (r, c) => (((r * c) % 2) + ((r * c) % 3)) % 2 === 0,
  (r, c) => (((r + c) % 2) + ((r * c) % 3)) % 2 === 0,
];

/** Level M and the mask, with their BCH check, as the 15 format bits. */
function formatBits(mask: number): number {
  let remainder = mask;
  for (let i = 0; i < 10; i += 1)
    remainder = (remainder << 1) ^ ((remainder >> 9) * 0x537);
  return ((mask << 10) | remainder) ^ 0x5412;
}

/** The version with its BCH check, as the 18 bits versions 7 and up carry. */
function versionBits(version: number): number {
  let remainder = version;
  for (let i = 0; i < 12; i += 1)
    remainder = (remainder << 1) ^ ((remainder >> 11) * 0x1f25);
  return (version << 12) | remainder;
}

class Grid {
  readonly size: number;
  readonly dark: boolean[][];
  /** The modules that are not data: patterns and format bits. */
  readonly fixed: boolean[][];

  constructor(size: number) {
    this.size = size;
    const blank = () =>
      Array.from({ length: size }, () =>
        Array.from({ length: size }, () => false),
      );
    this.dark = blank();
    this.fixed = blank();
  }

  fix(row: number, column: number, dark: boolean) {
    this.dark[row]![column] = dark;
    this.fixed[row]![column] = true;
  }

  patterns(middle?: number) {
    const { size } = this;
    for (let i = 0; i < size; i += 1) {
      this.fix(6, i, i % 2 === 0);
      this.fix(i, 6, i % 2 === 0);
    }
    for (const [top, left] of [
      [3, 3],
      [3, size - 4],
      [size - 4, 3],
    ] as const)
      for (let dy = -4; dy <= 4; dy += 1)
        for (let dx = -4; dx <= 4; dx += 1) {
          const [row, column] = [top + dy, left + dx];
          if (row < 0 || column < 0 || row >= size || column >= size) continue;
          const ring = Math.max(Math.abs(dy), Math.abs(dx));
          this.fix(row, column, ring !== 2 && ring !== 4);
        }
    // Version 1 has no alignment pattern; 2 to 6 have one, near the corner; 7
    // and up have one wherever two of the three lines cross with no finder.
    const near = size - 7;
    const centres: [number, number][] =
      middle === undefined
        ? size > 21
          ? [[near, near]]
          : []
        : [
            [6, middle],
            [middle, 6],
            [middle, middle],
            [middle, near],
            [near, middle],
            [near, near],
          ];
    for (const [row, column] of centres)
      for (let dy = -2; dy <= 2; dy += 1)
        for (let dx = -2; dx <= 2; dx += 1)
          this.fix(
            row + dy,
            column + dx,
            Math.max(Math.abs(dy), Math.abs(dx)) !== 1,
          );
    if (middle === undefined) return;
    const bits = versionBits((size - 17) / 4);
    for (let i = 0; i < 18; i += 1) {
      const [far, line] = [size - 11 + (i % 3), Math.floor(i / 3)];
      const dark = ((bits >> i) & 1) === 1;
      this.fix(far, line, dark);
      this.fix(line, far, dark);
    }
  }

  format(mask: number) {
    const bits = formatBits(mask);
    const bit = (i: number) => ((bits >> i) & 1) === 1;
    const { size } = this;
    for (let i = 0; i <= 5; i += 1) this.fix(i, 8, bit(i));
    this.fix(7, 8, bit(6));
    this.fix(8, 8, bit(7));
    this.fix(8, 7, bit(8));
    for (let i = 9; i < 15; i += 1) this.fix(8, 14 - i, bit(i));
    for (let i = 0; i < 8; i += 1) this.fix(8, size - 1 - i, bit(i));
    for (let i = 8; i < 15; i += 1) this.fix(size - 15 + i, 8, bit(i));
    this.fix(size - 8, 8, true);
  }

  /** Lays the codewords in, two columns at a time, up and down from the right. */
  fill(codewords: readonly number[]) {
    let at = 0;
    let upward = true;
    for (let right = this.size - 1; right >= 1; right -= 2) {
      if (right === 6) right = 5;
      for (let step = 0; step < this.size; step += 1) {
        const row = upward ? this.size - 1 - step : step;
        for (const column of [right, right - 1]) {
          if (this.fixed[row]![column]) continue;
          this.dark[row]![column] =
            (((codewords[at >> 3] ?? 0) >> (7 - (at & 7))) & 1) === 1;
          at += 1;
        }
      }
      upward = !upward;
    }
  }

  /** Turns over the data modules the mask names; twice puts them back. */
  mask(mask: number) {
    const named = MASKS[mask]!;
    for (let row = 0; row < this.size; row += 1)
      for (let column = 0; column < this.size; column += 1)
        if (!this.fixed[row]![column] && named(row, column))
          this.dark[row]![column] = !this.dark[row]![column];
  }

  /** How hard the grid is to read, by the standard's four rules. */
  penalty(): number {
    const { size, dark } = this;
    let penalty = 0;
    let darkCount = 0;
    const lines = [
      ...dark,
      ...dark.map((_, column) => dark.map((row) => row[column]!)),
    ];
    for (const line of lines) {
      for (let start = 0; start < size;) {
        let end = start + 1;
        while (end < size && line[end] === line[start]) end += 1;
        if (end - start >= 5) penalty += end - start - 2;
        start = end;
      }
      const text = line.map((module) => (module ? "1" : "0")).join("");
      for (const finder of ["10111010000", "00001011101"])
        for (
          let at = text.indexOf(finder);
          at >= 0;
          at = text.indexOf(finder, at + 1)
        )
          penalty += 40;
    }
    for (let row = 0; row < size; row += 1)
      for (let column = 0; column < size; column += 1) {
        const module = dark[row]![column]!;
        if (module) darkCount += 1;
        if (
          row + 1 < size &&
          column + 1 < size &&
          dark[row]![column + 1] === module &&
          dark[row + 1]![column] === module &&
          dark[row + 1]![column + 1] === module
        )
          penalty += 3;
      }
    const share = (darkCount * 100) / (size * size);
    return penalty + Math.floor(Math.abs(share - 50) / 5) * 10;
  }
}

/**
 * The code's modules by row, dark ones true, without the light border it
 * needs around it. Null for a text too long for it.
 */
export function qrModules(text: string): boolean[][] | null {
  const bytes = new TextEncoder().encode(text);
  // The mode and the length take a codeword and a half; the end takes the rest.
  const index = VERSIONS.findIndex(
    (version) => bytes.length + 2 <= capacity(version),
  );
  const version = VERSIONS[index];
  if (version === undefined) return null;
  const codewords = interleaved(
    dataCodewords(bytes, capacity(version)),
    version,
  );
  const grid = new Grid(21 + index * 4);
  grid.patterns(version.middle);
  grid.format(0);
  grid.fill(codewords);
  let best = 0;
  let least = Infinity;
  for (let mask = 0; mask < MASKS.length; mask += 1) {
    grid.format(mask);
    grid.mask(mask);
    const penalty = grid.penalty();
    grid.mask(mask);
    if (penalty < least) {
      best = mask;
      least = penalty;
    }
  }
  grid.format(best);
  grid.mask(best);
  return grid.dark;
}

/** The dark modules as one SVG path, a unit square each, joined along rows. */
export function qrPath(modules: readonly (readonly boolean[])[]): string {
  let path = "";
  modules.forEach((line, row) => {
    for (let start = 0; start < line.length; start += 1) {
      if (!line[start]) continue;
      let end = start + 1;
      while (line[end]) end += 1;
      path += `M${start} ${row}h${end - start}v1h${start - end}z`;
      start = end;
    }
  });
  return path;
}
