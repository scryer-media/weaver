// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * Places in a template's text. The server counts them in bytes of the UTF-8 it
 * read, and a text field in UTF-16 code units, so neither can be used as the
 * other once a template holds anything but ASCII.
 */

/** How many bytes a code point takes in UTF-8. */
const utf8Length = (point: number) =>
  point < 0x80 ? 1 : point < 0x800 ? 2 : point < 0x10000 ? 3 : 4;

/**
 * Where in `text` the byte `offset` falls: the character it starts, or the one
 * it is inside. Past the end is the end.
 */
export function indexAtByte(text: string, offset: number): number {
  let bytes = 0;
  let index = 0;
  for (const character of text) {
    bytes += utf8Length(character.codePointAt(0)!);
    if (bytes > offset) return index;
    index += character.length;
  }
  return index;
}

/** `text` with `inserted` in place of what is selected, and where the caret goes after it. */
export function insertAt(
  text: string,
  inserted: string,
  start: number,
  end: number,
): { text: string; caret: number } {
  return {
    text: text.slice(0, start) + inserted + text.slice(end),
    caret: start + inserted.length,
  };
}
