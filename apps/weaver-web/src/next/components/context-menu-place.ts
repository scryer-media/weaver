// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** A place in viewport (client) coordinates. */
export interface MenuPoint {
  x: number;
  y: number;
}

export interface MenuSize {
  width: number;
  height: number;
}

/** The sides of the row a flyout opens beside, in viewport coordinates. */
export interface MenuAnchor {
  left: number;
  right: number;
  top: number;
}

/** Inside the margin; a menu longer than the screen starts at its margin. */
function clamp(start: number, length: number, limit: number, margin: number) {
  return Math.max(margin, Math.min(start, limit - margin - length));
}

/**
 * The top left corner of a menu asked for at `point`: down and to the right of
 * it, to the left or above where that would cross an edge, and always inside
 * the margin.
 */
export function placeMenu(
  point: MenuPoint,
  size: MenuSize,
  viewport: MenuSize,
  margin = 8,
): MenuPoint {
  const x =
    point.x + size.width > viewport.width - margin
      ? point.x - size.width
      : point.x;
  const y =
    point.y + size.height > viewport.height - margin
      ? point.y - size.height
      : point.y;
  return {
    x: clamp(x, size.width, viewport.width, margin),
    y: clamp(y, size.height, viewport.height, margin),
  };
}

/**
 * The top left corner of a flyout: its top at its row's, to the right of the
 * row, or to the left where there is no room. It slides up rather than flips
 * when it would cross the bottom, so it stays beside its row.
 */
export function placeFlyout(
  anchor: MenuAnchor,
  size: MenuSize,
  viewport: MenuSize,
  margin = 8,
): MenuPoint {
  const fits = anchor.right + size.width <= viewport.width - margin;
  return {
    x: clamp(
      fits ? anchor.right : anchor.left - size.width,
      size.width,
      viewport.width,
      margin,
    ),
    y: clamp(anchor.top, size.height, viewport.height, margin),
  };
}
