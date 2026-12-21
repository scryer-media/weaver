// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  placeFlyout,
  placeMenu,
} from "../src/next/components/context-menu-place.ts";

const viewport = { width: 1000, height: 600 };
const size = { width: 200, height: 300 };

test("a menu opens down and to the right of the point", () => {
  assert.deepEqual(placeMenu({ x: 100, y: 50 }, size, viewport), {
    x: 100,
    y: 50,
  });
});

test("a menu that just fits inside the margin does not flip", () => {
  assert.deepEqual(placeMenu({ x: 792, y: 292 }, size, viewport), {
    x: 792,
    y: 292,
  });
});

test("a menu flips on each side it would cross, on its own", () => {
  assert.deepEqual(placeMenu({ x: 793, y: 50 }, size, viewport), {
    x: 593,
    y: 50,
  });
  assert.deepEqual(placeMenu({ x: 100, y: 400 }, size, viewport), {
    x: 100,
    y: 100,
  });
  assert.deepEqual(placeMenu({ x: 990, y: 590 }, size, viewport), {
    x: 790,
    y: 290,
  });
});

test("a menu is kept inside the margin at every edge", () => {
  assert.deepEqual(placeMenu({ x: 0, y: 0 }, size, viewport), { x: 8, y: 8 });
  assert.deepEqual(placeMenu({ x: 1000, y: 600 }, size, viewport), {
    x: 792,
    y: 292,
  });
  // No room above the point either.
  assert.deepEqual(
    placeMenu({ x: 100, y: 200 }, { width: 200, height: 500 }, viewport),
    { x: 100, y: 8 },
  );
  assert.deepEqual(placeMenu({ x: 0, y: 0 }, size, viewport, 20), {
    x: 20,
    y: 20,
  });
});

test("a menu larger than the screen starts at the margin", () => {
  assert.deepEqual(
    placeMenu({ x: 500, y: 300 }, { width: 2000, height: 900 }, viewport),
    { x: 8, y: 8 },
  );
});

test("a flyout opens to the right of its row, level with it", () => {
  assert.deepEqual(
    placeFlyout({ left: 100, right: 300, top: 120 }, size, viewport),
    { x: 300, y: 120 },
  );
});

test("a flyout with no room on the right opens to the left", () => {
  assert.deepEqual(
    placeFlyout({ left: 700, right: 900, top: 120 }, size, viewport),
    { x: 500, y: 120 },
  );
});

test("a flyout near the bottom slides up and stays beside its row", () => {
  assert.deepEqual(
    placeFlyout({ left: 100, right: 300, top: 500 }, size, viewport),
    { x: 300, y: 292 },
  );
});

test("a flyout with no room on either side stays on the screen", () => {
  assert.deepEqual(
    placeFlyout(
      { left: 8, right: 208, top: 40 },
      { width: 200, height: 100 },
      { width: 360, height: 600 },
    ),
    { x: 8, y: 40 },
  );
});
