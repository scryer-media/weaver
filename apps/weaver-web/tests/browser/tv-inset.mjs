// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * What of the TV app's open screen breaks its one inset: grounds reach the
 * edges of the window, and what stands outermost on them is 2.5% from those
 * edges and from the rail.
 *
 * `short` is for a screen whose content is too narrow to reach the right.
 */
export function insetFaults(page, { short = false } = {}) {
  return page.evaluate((short) => {
    const X = innerWidth * 0.025;
    const Y = innerHeight * 0.025;
    const wrong = [];
    const near = (a, b) => Math.abs(a - b) <= 0.75;
    const box = (element) => element.getBoundingClientRect();
    const say = (element) => element.outerHTML.slice(0, 140);
    const over = [...document.querySelectorAll('[role="dialog"]')].at(-1);
    const root = over ?? document.querySelector(".wv-tv-page");
    const rail = over ? null : document.querySelector("aside");
    const left = rail === null ? 0 : box(rail).right;
    const ground = box(root);
    if (
      !near(ground.left, left) ||
      !near(ground.right, innerWidth) ||
      !near(ground.top, 0) ||
      !near(ground.bottom, innerHeight)
    )
      wrong.push(`the ground stops at ${JSON.stringify(ground)}`);

    // What runs the width of its screen pads by the inset, or by nothing.
    for (const part of [root, ...root.querySelectorAll("*")]) {
      if (!part.checkVisibility() || part.closest("svg") !== null) continue;
      const at = box(part);
      if (!near(at.left, left) || !near(at.right, innerWidth)) continue;
      const style = getComputedStyle(part);
      for (const side of ["paddingLeft", "paddingRight"]) {
        const pad =
          Math.round(parseFloat(style[side]) * part.currentCSSZoom * 100) / 100;
        // The diagram's boxes, not its frame, stand on the line; see below.
        const frame = part.querySelector(":scope > div svg, :scope > svg");
        if (pad !== 0 && !near(pad, X) && !(frame !== null && pad === 16))
          wrong.push(`${side} ${pad}: ${say(part)}`);
      }
    }

    let first = Infinity;
    let last = -Infinity;
    let top = Infinity;
    // What has scrolled out of a strip is not on the screen.
    const strip = (element) => {
      for (let at = element.parentElement; at !== null; at = at.parentElement)
        if (/auto|scroll/.test(getComputedStyle(at).overflowX)) return box(at);
      return ground;
    };
    const take = (element, at) => {
      const seenIn = strip(element);
      if (at.width === 0 || at.height === 0) return;
      if (at.bottom <= 0 || at.top >= innerHeight) return;
      first = Math.min(first, Math.max(at.left, seenIn.left));
      last = Math.max(last, Math.min(at.right, seenIn.right));
      top = Math.min(top, at.top);
    };
    const seen = (element) =>
      element.checkVisibility({ visibilityProperty: true }) &&
      element.closest('.sr-only, [data-testid="touch-probe"]') === null;
    // A table's row that can be pressed is a ground: its rule runs to the edge.
    for (const part of root.querySelectorAll("button, a[href], input"))
      if (seen(part)) take(part, box(part));
    const words = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
    while (words.nextNode()) {
      const node = words.currentNode;
      if (node.data.trim() === "" || !seen(node.parentElement)) continue;
      const range = document.createRange();
      range.selectNodeContents(node);
      take(
        node.parentElement,
        box(node.parentElement.closest(".truncate") ?? range),
      );
    }
    if (!near(first - left, X)) wrong.push(`${first - left} at the left`);
    if (short ? innerWidth - last < X - 0.75 : !near(innerWidth - last, X))
      wrong.push(`${innerWidth - last} at the right`);
    if (top < Y - 0.75) wrong.push(`${top} at the top`);
    return wrong;
  }, short);
}
