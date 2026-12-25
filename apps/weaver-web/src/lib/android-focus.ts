// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useLayoutEffect, type RefObject } from "react";
import { androidApp } from "./android-bridge.ts";

/**
 * Focus for a remote. On a TV the WebView moves focus with the arrow keys from
 * wherever focus is, so focus must always be somewhere sensible: inside a
 * dialog while it is open, back on what opened it once it closes, and on a
 * neighbour when the focused row is redrawn away. In any other browser none of
 * this runs.
 */

const FOCUSABLE =
  'button:not(:disabled), a[href], input:not(:disabled):not([type="hidden"]), select:not(:disabled), textarea:not(:disabled), summary, [tabindex]:not([tabindex="-1"])';

/** What can take focus: a control of the page, or a box of a drawn diagram. */
type Control = HTMLElement | SVGElement;

const isControl = (target: unknown): target is Control =>
  target instanceof HTMLElement || target instanceof SVGElement;

const SCROLL_MARK = "data-remote-scroll";
const AREA = `[${SCROLL_MARK}]`;

const REGION = "data-remote-region";

/** The two parts of the shell a remote goes between with left and right. */
export type RemoteRegion = "rail" | "page";

/** Marks a part of the shell for the remote; nothing outside the TV app. */
export function remoteRegion(region: RemoteRegion): {
  [REGION]?: RemoteRegion;
} {
  return androidApp() === "tv" ? { [REGION]: region } : {};
}

const COLUMN = "data-remote-column";

/**
 * Marks a list beside a page. Up and down stay in it and never come into it
 * from outside; left from the page comes to its entry for what is open.
 */
export const remoteColumn = { [COLUMN]: "" };

const TABS = "data-remote-tabs";

/** Marks a strip of tabs: up and down come into it at the tab that is open. */
export const remoteTabs = { [TABS]: "" };

const BAR = "data-remote-bar";

/**
 * Marks the buttons at the foot of a screen: up and down come into them at the
 * first, or at the one marked `remoteFirst`.
 */
export const remoteBar = { [BAR]: "" };

const HEADING = "data-heading";

/** Marks a heading among what scrolls: the arrows never leave it cut in two. */
export const remoteHeading = { [HEADING]: "" };

const FIRST = "data-remote-first";

/** Marks where the remote comes to first in a page beside its list, or in a dialog. */
export const remoteFirst = { [FIRST]: "" };

const OVERLAY =
  '[role="dialog"], [role="alertdialog"], [role="menu"], [role="listbox"]';

/** The dialog or menu a control is in, with every one drawn inside it. */
function overlayOf(control: Control): HTMLElement | null {
  let outer = control.closest<HTMLElement>(OVERLAY);
  for (let at = outer; at !== null;) {
    at = at.parentElement?.closest<HTMLElement>(OVERLAY) ?? null;
    outer = at ?? outer;
  }
  return outer;
}

function shown(element: Element): boolean {
  const box = element.getBoundingClientRect();
  return (
    box.width > 0 &&
    box.height > 0 &&
    // What a closed disclosure holds keeps its box.
    element.checkVisibility({ visibilityProperty: true }) &&
    !element.closest("[inert]")
  );
}

/**
 * The control in `scope` nearest the point `near` that `accept` takes. A
 * scrolling area is none, though it lies over every point in it and may be a
 * stop of its own.
 */
export function nearestFocusable(
  scope: ParentNode,
  near: { x: number; y: number },
  accept: (control: Control) => boolean = () => true,
): Control | null {
  let best: Control | null = null;
  let bestDistance = Infinity;
  for (const element of scope.querySelectorAll<Control>(FOCUSABLE)) {
    if (
      !shown(element) ||
      element.hasAttribute(SCROLL_MARK) ||
      !accept(element)
    )
      continue;
    const box = element.getBoundingClientRect();
    const dx = Math.max(box.left - near.x, 0, near.x - box.right);
    const dy = Math.max(box.top - near.y, 0, near.y - box.bottom);
    const distance = dx * dx + dy * dy;
    if (distance < bestDistance) {
      best = element;
      bestDistance = distance;
    }
  }
  return best;
}

export type Direction = "up" | "down" | "left" | "right";

interface Candidate {
  element: Control;
  box: DOMRect;
  gap: number;
  across: number;
  /** How much of the narrower of the two is over or under the other, from 0 to 1. */
  overlap: number;
  /** How far the nearer of its two sides is from the same side of the other. */
  aside: number;
}

/** Whether `box` is drawn wholly within `around`. */
function within(around: DOMRect, box: DOMRect): boolean {
  return (
    box.top >= around.top &&
    box.bottom <= around.bottom &&
    box.left >= around.left &&
    box.right <= around.right
  );
}

function clippedAway(element: Control, from: Control, box: DOMRect) {
  // Inside an area that focus is not in, only what the area shows is there.
  for (
    let area = element.parentElement?.closest<HTMLElement>(AREA) ?? null;
    area !== null && !area.contains(from);
    area = area.parentElement?.closest<HTMLElement>(AREA) ?? null
  ) {
    const seen = area.getBoundingClientRect();
    if (
      box.bottom <= seen.top ||
      box.top >= seen.bottom ||
      box.right <= seen.left ||
      box.left >= seen.right
    )
      return true;
  }
  return false;
}

/** Whether an area shows a control to go to, and so is no stop of its own from outside it. */
function showsControl(area: Control): boolean {
  const seen = area.getBoundingClientRect();
  return [...area.querySelectorAll<Control>(FOCUSABLE)].some(
    (element) =>
      shown(element) && within(seen, element.getBoundingClientRect()),
  );
}

/** Whether a control only does something, and is no field, choice, menu or row. */
const isAction = (element: Control) =>
  element.matches("button:not([role], [aria-haspopup])");

/**
 * The control to go to from `from`, which is at `origin`, among those in
 * `scope`, or null.
 */
function nextIn(
  scope: ParentNode,
  from: Control,
  origin: DOMRect,
  direction: Direction,
): Control | null {
  const vertical = direction === "up" || direction === "down";
  const column = from.closest(`[${COLUMN}]`);
  const found: Candidate[] = [];
  for (const element of scope.querySelectorAll<Control>(FOCUSABLE)) {
    if (element === from || element.contains(from) || !shown(element)) continue;
    if (element.hasAttribute(SCROLL_MARK) && showsControl(element)) continue;
    if (
      direction !== "right" &&
      element.closest(`[${COLUMN}]`) !== column &&
      (vertical || column === null)
    )
      continue;
    const box = element.getBoundingClientRect();
    // What is inside a focused area counts from the side it is entered by.
    // A diagram draws one box over another without nesting them.
    const inside =
      from.contains(element) ||
      (from instanceof SVGElement && within(origin, box));
    // Left leads out of a row or an area, not to the far end inside it.
    if (inside && direction === "left") continue;
    // A row's own controls are to its right; up and down go from row to row.
    if (
      inside &&
      vertical &&
      from instanceof HTMLElement &&
      !from.hasAttribute(SCROLL_MARK)
    )
      continue;
    const gap =
      direction === "down"
        ? box.top - (inside ? origin.top : origin.bottom)
        : direction === "up"
          ? (inside ? origin.bottom : origin.top) - box.bottom
          : direction === "right"
            ? box.left - (inside ? origin.left : origin.right)
            : (inside ? origin.right : origin.left) - box.right;
    if (gap < -1) continue;
    const across = vertical
      ? Math.max(box.left - origin.right, 0, origin.left - box.right)
      : Math.max(box.top - origin.bottom, 0, origin.top - box.bottom);
    // Left and right keep to the line.
    if (!vertical && across > 0) continue;
    if (clippedAway(element, from, box)) continue;
    const shared =
      Math.min(box.right, origin.right) - Math.max(box.left, origin.left);
    const overlap =
      Math.max(0, shared) / Math.max(1, Math.min(box.width, origin.width));
    const aside = Math.min(
      Math.abs(box.left - origin.left),
      Math.abs(box.right - origin.right),
    );
    found.push({ element, box, gap, across, overlap, aside });
  }
  if (found.length === 0) return null;
  const nearest = found.reduce((a, b) => (b.gap < a.gap ? b : a));
  if (!vertical) return nearest.element;
  // Up and down go line by line, so that no line is passed over, and take the
  // control on the next line that is most nearly above or below.
  const line = found.filter(
    ({ box }) => box.top < nearest.box.bottom && box.bottom > nearest.box.top,
  );
  const better = (a: Candidate, b: Candidate) => {
    if (a.across !== b.across) return a.across < b.across;
    // Of two actions, such as those that close a dialog, the one below the most
    // of `from`, or flush with a side of it. A line of fields starts at its first.
    if (isAction(a.element) && isAction(b.element)) {
      // Edges that line up on screen can be a fraction of a pixel apart.
      if (Math.abs(a.overlap - b.overlap) > 0.02) return a.overlap > b.overlap;
      if (Math.abs(a.aside - b.aside) > 2) return a.aside < b.aside;
    }
    return a.gap < b.gap;
  };
  return line.reduce((a, b) => (better(b, a) ? b : a)).element;
}

/**
 * The control in `scope` nearest `from` that `accept` takes, whatever line it
 * is on, and never one of a list beside the page.
 */
function nearestControl(
  scope: HTMLElement,
  from: Control,
  accept: (box: DOMRect) => boolean,
): Control | null {
  const origin = from.getBoundingClientRect();
  let best: Control | null = null;
  let bestDistance = Infinity;
  for (const element of scope.querySelectorAll<Control>(FOCUSABLE)) {
    if (
      element.hasAttribute(SCROLL_MARK) ||
      element.contains(from) ||
      element.closest(`[${COLUMN}]`) !== null ||
      !shown(element)
    )
      continue;
    const box = element.getBoundingClientRect();
    if (!accept(box) || clippedAway(element, from, box)) continue;
    const dx = Math.max(box.left - origin.right, 0, origin.left - box.right);
    const dy = Math.max(box.top - origin.bottom, 0, origin.top - box.bottom);
    const distance = dx * dx + dy * dy;
    if (distance < bestDistance) {
      best = element;
      bestDistance = distance;
    }
  }
  return best;
}

/** A list's entry for the page that is open, else its first control. */
function listEntry(list: HTMLElement): Control | null {
  const entries = [...list.querySelectorAll<Control>(FOCUSABLE)].filter(
    (element) => shown(element) && !element.hasAttribute(SCROLL_MARK),
  );
  return (
    entries.find((element) => element.matches('[aria-current="page"]')) ??
    entries[0] ??
    null
  );
}

/**
 * Where left and right go once no control is left on the line: right from the
 * rail into the page; left in the page to whatever is further left on another
 * line, from its left-most column to the list beside it, and on to the rail.
 */
function acrossRegions(
  region: HTMLElement,
  from: Control,
  direction: Direction,
): Control | null {
  const other = (name: RemoteRegion) =>
    document.querySelector<HTMLElement>(`[${REGION}="${name}"]`);
  const at = region.getAttribute(REGION);
  if (at === "rail" && direction === "right") {
    const page = other("page");
    const column = page?.querySelector<HTMLElement>(`[${COLUMN}]`);
    return (
      (column && listEntry(column)) ??
      (page && nearestControl(page, from, () => true))
    );
  }
  const list = region.querySelector<HTMLElement>(`[${COLUMN}]`);
  const inList = list?.contains(from) === true;
  if (at === "page" && direction === "right" && inList)
    return nearestControl(region, from, () => true);
  if (at === "page" && direction === "left") {
    const edge = from.getBoundingClientRect().left;
    const rail = other("rail");
    return (
      nearestControl(region, from, (box) => box.right <= edge + 1) ??
      (list && !inList ? listEntry(list) : null) ??
      (rail && listEntry(rail))
    );
  }
  return null;
}

/**
 * Where right leads from a list beside a page: the first control of what is
 * marked `remoteFirst` there, past any tabs, or null where it has none.
 */
function pageEntry(region: HTMLElement): Control | null {
  const page = region.querySelector<HTMLElement>(`[${FIRST}]`);
  const rows = page?.querySelector<HTMLElement>(`[${FIRST}]`) ?? page;
  if (rows === null) return null;
  const controls = controlsOf(rows).filter(
    (control) => shown(control) && !control.hasAttribute(SCROLL_MARK),
  );
  return (
    controls.find((control) => control.closest(`[${TABS}]`) === null) ??
    controls[0] ??
    null
  );
}

/**
 * Where a strip is come into from outside it, when `control` is in one: tabs
 * at the open one, a screen's buttons at the first.
 */
function entryOf(control: Control, from: Control): Control {
  const strip = control.closest(`[${TABS}], [${BAR}]`);
  if (strip === null || strip.contains(from)) return control;
  if (strip.hasAttribute(BAR)) {
    const buttons = controlsOf(strip).filter(shown);
    return (
      buttons.find((button) => button.closest(`[${FIRST}]`) !== null) ??
      buttons.reduce((a, b) =>
        b.getBoundingClientRect().left < a.getBoundingClientRect().left ? b : a,
      )
    );
  }
  return (
    strip.querySelector<HTMLElement>(
      'button[aria-pressed="true"]:not(:disabled)',
    ) ?? control
  );
}

/** Puts focus on a control, whole and clear of the headings around it. */
export function goTo(control: Control) {
  // Held before it has focus, so that no keyboard starts to open.
  const field = typedField(control);
  if (field !== null) hold(field);
  control.focus();
  // Focus alone scrolls to a field's caret, and may leave the field cut off.
  control.scrollIntoView({ block: "nearest" });
  for (
    let area = control.parentElement;
    area !== null;
    area = area.parentElement
  )
    if (scrolls(area)) wholeTop(area, control);
}

/**
 * Moves an area so that nothing is cut in two at its top: neither a heading,
 * nor the row under one that is held there. `control` stays in sight. Without
 * one the area is being read, and its text does not go back.
 */
function wholeTop(area: HTMLElement, control: Control | null) {
  const below = area.scrollHeight - area.clientHeight - area.scrollTop;
  // Room made at the end goes once it is out of sight.
  if (area.hasAttribute(ROOM) && below >= roomOf(area)) {
    area.removeAttribute(ROOM);
    area.style.removeProperty(ROOM_SIZE);
  }
  wholeHeading(area, control);
  wholeRow(area, control);
}

const ROOM = "data-remote-room";
const ROOM_SIZE = "--wv-remote-room";
/** The most an area is given at its end, a row's height. */
const MOST_ROOM = 120;

const roomOf = (area: HTMLElement) =>
  parseFloat(area.style.getPropertyValue(ROOM_SIZE)) || 0;

/**
 * Moves an area by the first of `steps`, in pixels of the screen, that keeps
 * `control` in sight. At its end the area is given the room a step forward
 * still needs.
 */
function moveBy(
  area: HTMLElement,
  control: Control | null,
  steps: readonly number[],
) {
  const seen = area.getBoundingClientRect();
  const box = control?.getBoundingClientRect();
  // What is drawn larger scrolls in steps of its own size.
  const scale = area.offsetHeight / seen.height;
  const below = area.scrollHeight - area.clientHeight - area.scrollTop;
  // The room kept under a control that has focus, as the browser keeps it.
  const kept =
    (parseFloat(getComputedStyle(area).scrollPaddingBottom) || 0) / scale;
  const inSight = steps.filter(
    (by) =>
      (by > 0 || control !== null) &&
      (box === undefined ||
        (box.top - by >= seen.top &&
          box.bottom - by <= seen.bottom - (by < 0 ? kept : 0))),
  );
  const step = inSight.find((by) => by * scale <= below) ?? inSight[0];
  if (step === undefined) return;
  const missing = Math.ceil(step * scale - below);
  if (missing > 0) {
    const room = roomOf(area) + missing;
    if (room > MOST_ROOM) return;
    area.style.setProperty(ROOM_SIZE, `${room}px`);
    area.setAttribute(ROOM, "");
  }
  area.scrollBy(0, step * scale);
}

/**
 * A heading that the top edge cuts: a held one that the next pushes out goes
 * the rest of the way, or comes back at the end of the area; any other comes
 * whole into view, or goes where that would hide the control.
 */
function wholeHeading(area: HTMLElement, control: Control | null) {
  const edge = area.getBoundingClientRect().top;
  for (const heading of area.querySelectorAll<HTMLElement>(`[${HEADING}]`)) {
    const { top, bottom } = heading.getBoundingClientRect();
    // A held one stands a pixel over the edge.
    if (top >= edge - 1.5 || bottom <= edge - 0.5) continue;
    const back = top - edge;
    const out = bottom - edge + 1;
    moveBy(
      area,
      control,
      control === null || getComputedStyle(heading).position === "sticky"
        ? [out, back]
        : [back, out],
    );
    return;
  }
}

/** A row that the heading held at the top covers in part: it comes out whole, or goes. */
function wholeRow(area: HTMLElement, control: Control | null) {
  const seen = area.getBoundingClientRect();
  const held = [...area.querySelectorAll<HTMLElement>(`[${HEADING}]`)].find(
    (heading) =>
      getComputedStyle(heading).position === "sticky" &&
      Math.abs(heading.getBoundingClientRect().top - seen.top) <= 1.5,
  );
  if (held === undefined) return;
  const line = held.getBoundingClientRect().bottom;
  let row: Element | null = null;
  for (
    let at = document.elementFromPoint(
      (seen.left + seen.right) / 2,
      line + 0.5,
    );
    at !== null && at !== area && area.contains(at);
    at = at.parentElement
  ) {
    const { top, bottom } = at.getBoundingClientRect();
    if (bottom - top > MOST_ROOM) break;
    // One laid out through its children has no box of its own.
    if (top < line - 1 && bottom > line + 1) row = at;
  }
  if (row === null) return;
  const { top, bottom } = row.getBoundingClientRect();
  moveBy(
    area,
    control,
    control === null ? [bottom - line] : [top - line, bottom - line],
  );
}

/**
 * Moves focus from `from` to the next control in `direction`, on screen or
 * scrolled out of sight: first within the scrolling area it is in, then in
 * the areas around that, and no further than the rail or the page it is in
 * unless left or right leads out of it. True when the arrow has been used.
 */
function moveFocus(from: Control, direction: Direction): boolean {
  // Inside a dialog or a menu only its own controls are in reach.
  const limit = overlayOf(from);
  const region =
    limit === null ? from.closest<HTMLElement>(`[${REGION}]`) : null;
  if (
    region !== null &&
    direction === "right" &&
    from.closest(`[${COLUMN}]`) !== null
  ) {
    const entry = pageEntry(region);
    if (entry !== null) {
      goTo(entry);
      return true;
    }
  }
  let scope: HTMLElement | null =
    from instanceof HTMLElement && from.hasAttribute(SCROLL_MARK)
      ? from
      : (from.parentElement?.closest<HTMLElement>(AREA) ?? null);
  let origin = from.getBoundingClientRect();
  for (;;) {
    if (limit !== null && (scope === null || !limit.contains(scope)))
      scope = limit;
    const next = nextIn(scope ?? region ?? document, from, origin, direction);
    // An area being read is read on until the control ahead comes into view.
    const reading = scope !== null && scope === from;
    const readsOn =
      scope !== null &&
      reading &&
      next !== null &&
      !inView(scope, next) &&
      unseen(scope, direction) >= LINE;
    if (next !== null && !readsOn) {
      goTo(
        direction === "up" || direction === "down" ? entryOf(next, from) : next,
      );
      return true;
    }
    // Text after the last control of an area is read before leaving it; less
    // than a line of it is none, and does not cost a press.
    if (scope !== null && scope !== limit) {
      const more = unseen(scope, direction);
      if (more > 0) scope.scrollBy(scrollStep(scope, direction));
      if (more > 0 && more < LINE) wholeTop(scope, from);
      if (more >= LINE) {
        if (direction === "down") wholeTop(scope, null);
        if (readsOn && inView(scope, next)) goTo(next);
        // Focus stays in sight: the area has it once its text has moved the
        // control away.
        else if (!reading && !inView(scope, from))
          scope.focus({ preventScroll: true });
        return true;
      }
    }
    if (scope === null && region !== null) {
      const beyond = acrossRegions(region, from, direction);
      if (beyond !== null) goTo(entryOf(beyond, from));
      // At an edge the WebView would go across by itself, so the arrow is kept.
      return true;
    }
    // The WebView would go on by itself to whatever it finds that way.
    if (scope === null || scope === limit) return limit !== null;
    // One scrolled out of sight is left from the area it is in: what the area
    // scrolls under is not below it.
    const area = scope.getBoundingClientRect();
    if (origin.bottom <= area.top || origin.top >= area.bottom) origin = area;
    scope = scope.parentElement?.closest<HTMLElement>(AREA) ?? limit;
  }
}

/** Whether an area shows all of a control, or as much as it has room for. */
function inView(area: HTMLElement, control: Control): boolean {
  const seen = area.getBoundingClientRect();
  const box = control.getBoundingClientRect();
  const fits = (from: number, to: number, start: number, end: number) =>
    (from >= start - 1 && to <= end + 1) || (from <= start && to >= end);
  return (
    fits(box.top, box.bottom, seen.top, seen.bottom) &&
    fits(box.left, box.right, seen.left, seen.right)
  );
}

/** The height of the smallest line of text on the TV's screens. */
const LINE = 16;

/** How much more an area has to show that way; a pixel is rounding. */
function unseen(area: HTMLElement, direction: Direction): number {
  if (!area.hasAttribute(SCROLL_MARK)) return 0;
  switch (direction) {
    case "up":
      return area.scrollTop;
    case "down":
      return area.scrollHeight - area.clientHeight - area.scrollTop - 1;
    case "left":
      return area.scrollLeft;
    case "right":
      return area.scrollWidth - area.clientWidth - area.scrollLeft - 1;
  }
}

function scrollStep(area: HTMLElement, direction: Direction) {
  const back = direction === "up" || direction === "left";
  const across = direction === "left" || direction === "right";
  const seen = across ? area.clientWidth : area.clientHeight;
  const step = Math.max(40, seen * 0.6) * (back ? -1 : 1);
  return across ? { left: step } : { top: step };
}

const DIRECTIONS: Record<string, Direction> = {
  ArrowUp: "up",
  ArrowDown: "down",
  ArrowLeft: "left",
  ArrowRight: "right",
};

function scrolls(element: HTMLElement): boolean {
  const style = getComputedStyle(element);
  const y = style.overflowY === "auto" || style.overflowY === "scroll";
  const x = style.overflowX === "auto" || style.overflowX === "scroll";
  return (
    (y && element.scrollHeight > element.clientHeight) ||
    (x && element.scrollWidth > element.clientWidth)
  );
}

/** Whether what has focus needs an arrow for itself. */
function keepsArrow(control: Control, direction: Direction): boolean {
  if (direction === "up" || direction === "down") return false;
  if (control instanceof HTMLInputElement && control.type === "range")
    return true;
  // A field being typed in moves its cursor. One only passed over does not,
  // and a number field's value is typed whole.
  const field = typedField(control);
  return field !== null && !field.readOnly && field.type !== "number";
}

/**
 * Started once inside the TV app. The arrows go from one control to the
 * nearest in that direction. The WebView's own arrow navigation differs
 * between devices and stops at a control that is scrolled out of sight, so it
 * is left only the page itself.
 *
 * A scrolling area that shows no control is one stop of its own, so that text
 * in it can be read. Before each arrow is acted on, every area that scrolls
 * just then can take focus; the next arrow goes on to the controls inside it. An area that has
 * stopped scrolling gives the stop up again.
 *
 * A slider keeps left and right, as does a text field being typed in, and a
 * control that has acted on an arrow itself keeps it.
 */
export function steerRemoteArrows(target: Document = document) {
  target.addEventListener(
    "keydown",
    (event) => {
      if (DIRECTIONS[event.key] === undefined) return;
      for (const element of target.querySelectorAll<HTMLElement>(
        '[class*="overflow-"]',
      )) {
        const marked = element.hasAttribute(SCROLL_MARK);
        if (!marked && element.hasAttribute("tabindex")) continue;
        const reach = scrolls(element);
        if (reach && !marked) {
          element.setAttribute(SCROLL_MARK, "");
          element.tabIndex = 0;
        } else if (!reach && marked && target.activeElement !== element) {
          element.removeAttribute(SCROLL_MARK);
          element.removeAttribute("tabindex");
        }
      }
    },
    true,
  );
  target.addEventListener("keydown", (event) => {
    const direction = DIRECTIONS[event.key];
    const focused = event.target;
    if (
      direction === undefined ||
      event.defaultPrevented ||
      !isControl(focused) ||
      !focused.matches(FOCUSABLE) ||
      keepsArrow(focused, direction)
    )
      return;
    if (moveFocus(focused, direction)) event.preventDefault();
  });
}

/** What the on-screen keyboard fills in. A time or a date has Android's own picker, which OK opens. */
const TYPED =
  'textarea, input:not([type="checkbox"]):not([type="radio"]):not([type="range"]):not([type="button"]):not([type="submit"]):not([type="reset"]):not([type="file"]):not([type="color"]):not([type="time"]):not([type="date"])';
const HELD = "data-remote-keyboard";

type Field = HTMLInputElement | HTMLTextAreaElement;

function typedField(element: EventTarget | null): Field | null {
  return (element instanceof HTMLInputElement ||
    element instanceof HTMLTextAreaElement) &&
    element.matches(TYPED)
    ? element
    : null;
}

// A read-only field calls up no keyboard, whatever its type, and leaves the
// arrows and OK to the page. One that is read-only itself is left alone.
function hold(field: Field) {
  if (field.readOnly || field.disabled) return;
  field.setAttribute(HELD, "");
  field.readOnly = true;
}

function release(field: Field) {
  if (!field.hasAttribute(HELD)) return;
  field.removeAttribute(HELD);
  field.readOnly = false;
}

/** Whether a key puts a character in a field. */
const writes = (event: KeyboardEvent) =>
  [...event.key].length === 1 &&
  !event.ctrlKey &&
  !event.altKey &&
  !event.metaKey;

/**
 * Started once inside the TV app: a field reached with the arrows does not
 * call up the on-screen keyboard, which would take the arrows from the page
 * and keep focus in the field. The keyboard comes when the person presses OK
 * on the field, as on the rest of the TV, and goes again when focus leaves.
 */
export function holdKeyboardUntilEnter(target: Document = document) {
  // The field whose keyboard was asked for, until focus leaves it.
  let opened: Field | null = null;
  let reopening = false;
  target.addEventListener(
    "focusin",
    (event) => {
      const field = typedField(event.target);
      if (field !== null && field !== opened) hold(field);
    },
    true,
  );
  target.addEventListener(
    "focusout",
    (event) => {
      const field = typedField(event.target);
      if (field === null) return;
      release(field);
      if (field === opened && !reopening) opened = null;
    },
    true,
  );
  target.addEventListener(
    "keydown",
    (event) => {
      const field = typedField(event.target);
      if (field === null || !field.hasAttribute(HELD)) return;
      // Text sent without a keyboard on the screen goes in, its first letter too.
      if (writes(event)) {
        release(field);
        opened = field;
        return;
      }
      if (event.key !== "Enter") return;
      // OK calls up the keyboard; it does not also submit the field's form.
      event.preventDefault();
      event.stopPropagation();
      release(field);
      opened = field;
      // The keyboard shows for a field focused by a key press, so the field
      // is focused again now that it may have one.
      reopening = true;
      field.blur();
      field.focus();
      reopening = false;
    },
    true,
  );
}

/** The numbered row a control is in, such as a download's, by its test id. */
function rowId(element: Control): string | null {
  for (
    let parent: Element | null = element;
    parent !== null;
    parent = parent.parentElement
  ) {
    const id = parent.getAttribute("data-testid");
    if (id !== null && /[-.:]\d+$/.test(id)) return id;
  }
  return null;
}

/**
 * Started once inside the TV app. Focus that the page drops comes back:
 *
 * - to the nearest control at once when the focused one is disabled, and back
 *   to it once it can be used again, unless a key was pressed since;
 * - to the same place in the same row, when the row was drawn anew elsewhere,
 *   so that the next press never acts on another row;
 * - to where a dialog was opened from, when it closes and its opener is gone;
 * - to the rail's entry for the page that is open, when it is another page;
 * - otherwise to the nearest control in what is left of its surroundings (a
 *   list refreshed, a row scrolled out of a virtual list), instead of the top
 *   of the page.
 */
export function keepFocusOnRemoval(target: Document = document) {
  interface Place {
    element: Control;
    row: string | null;
    ancestors: Element[];
    near: { x: number; y: number };
  }
  let last: Place | null = null;
  // Where focus was when the dialog or menu holding it now was opened.
  let beneath: Place | null = null;
  // A disabled control that focus has left for `to`, or one that went with its
  // page while the list beside it was all there was to go to.
  let away: { place: Place; to: Control } | null = null;
  // Whether focus was put somewhere else since the last key went down.
  let shifted = false;
  const note = (element: Control) => {
    const box = element.getBoundingClientRect();
    const ancestors: Element[] = [];
    for (
      let parent = element.parentElement;
      parent !== null;
      parent = parent.parentElement
    )
      ancestors.push(parent);
    if (element.closest(OVERLAY) === null) beneath = null;
    else if (last !== null && last.element.closest(OVERLAY) === null)
      beneath = last;
    last = {
      element,
      row: rowId(element),
      ancestors,
      near: { x: box.left + box.width / 2, y: box.top + box.height / 2 },
    };
  };
  const dropped = () =>
    target.activeElement === null ||
    target.activeElement === target.body ||
    // It loses focus with the next frame.
    target.activeElement.matches(":disabled");
  const usable = (element: Control) =>
    element.isConnected && element.matches(FOCUSABLE) && shown(element);

  const focus = (control: Control) => {
    shifted = true;
    control.focus({ preventScroll: true });
  };

  /** Puts dropped focus back. `wait` leaves a control that is only out of sight. */
  const recover = (wait: boolean) => {
    if (last === null) return;
    // A dialog that is gone hands focus back to the page it was opened from.
    if (beneath !== null && !last.element.isConnected) {
      const inside = last.ancestors.find((parent) => parent.matches(OVERLAY));
      if (inside?.isConnected !== true) {
        last = beneath;
        beneath = null;
      }
    }
    const place = last;
    const { element, row, ancestors, near } = place;
    if (usable(element)) {
      focus(element);
      return;
    }
    const disabled = element.isConnected && element.matches(":disabled");
    if (wait && element.isConnected && !disabled) return;
    const listed = (control: Control) =>
      control.closest(`[${COLUMN}]`) !== null;
    const inList = ancestors.some((parent) => parent.matches(`[${COLUMN}]`));
    const settle = (control: Control) => {
      away =
        disabled || (!inList && listed(control))
          ? { place, to: control }
          : null;
      focus(control);
    };
    // An open dialog or menu keeps focus to itself.
    const overlays = target.querySelectorAll<HTMLElement>(OVERLAY);
    const overlay = overlays[overlays.length - 1];
    const moved =
      row === null
        ? null
        : target.querySelector<HTMLElement>(
            `[data-testid="${CSS.escape(row)}"]`,
          );
    if (moved && (overlay === undefined || overlay.contains(moved))) {
      const box = moved.getBoundingClientRect();
      const same = nearestFocusable(moved, {
        x: near.x,
        y: box.top + box.height / 2,
      });
      if (same) {
        settle(same);
        same.scrollIntoView({ block: "nearest" });
        return;
      }
    }
    const around = ancestors.findIndex(
      (parent) => parent.isConnected && parent.matches(OVERLAY),
    );
    for (const ancestor of around < 0
      ? [...ancestors, overlay, target.body]
      : ancestors.slice(0, around + 1)) {
      if (ancestor === undefined || !ancestor.isConnected) continue;
      const rail =
        overlay === undefined && ancestor.closest(`[${REGION}]`) === null
          ? target.querySelector<HTMLElement>(`[${REGION}="rail"]`)
          : null;
      const list = inList
        ? null
        : ancestor.querySelector<HTMLElement>(`[${COLUMN}]`);
      const next =
        (rail && listEntry(rail)) ??
        nearestFocusable(
          ancestor,
          near,
          (control) => inList || !listed(control),
        ) ??
        (list && listEntry(list));
      if (next) {
        settle(next);
        return;
      }
    }
  };

  target.addEventListener(
    "focusin",
    (event) => {
      if (!isControl(event.target)) return;
      if (event.target !== away?.to) away = null;
      note(event.target);
    },
    true,
  );
  target.addEventListener(
    "focusout",
    (event) => {
      const lost = event.target;
      if (!isControl(lost) || event.relatedTarget !== null) return;
      note(lost);
      queueMicrotask(() => {
        if (!lost.isConnected && dropped()) recover(true);
      });
    },
    true,
  );
  // A control disabled while it had focus, alone or with the group it is in,
  // loses it without a word, so its later removal is only seen here.
  new MutationObserver((changes) => {
    if (away !== null && (dropped() || target.activeElement === away.to)) {
      const { place } = away;
      // Back to it, or to what took its place.
      if (usable(place.element) || !place.element.isConnected) {
        away = null;
        last = place;
        recover(true);
        return;
      }
    }
    if (last === null || !dropped()) return;
    if (
      !last.element.isConnected ||
      last.element.matches(":disabled") ||
      changes.some(
        ({ type, target }) =>
          type === "attributes" && target.contains(last?.element ?? null),
      )
    )
      recover(true);
  }).observe(target, {
    subtree: true,
    childList: true,
    attributes: true,
    attributeFilter: ["disabled"],
  });
  // Nothing has focus and a key is pressed: it goes to putting focus back, so
  // that OK never acts on a control the person has not seen focused.
  target.addEventListener(
    "keydown",
    (event) => {
      away = null;
      if (!event.repeat) shifted = false;
      else if (shifted && event.key === "Enter") {
        // OK held down is for the control it was pressed on.
        event.preventDefault();
        event.stopPropagation();
        return;
      }
      if (
        last === null ||
        !dropped() ||
        (DIRECTIONS[event.key] === undefined && event.key !== "Enter")
      )
        return;
      const inOverlay = last.element.closest(OVERLAY) !== null;
      recover(false);
      // With nothing to press in a dialog, the page behind it is not for the key.
      if (dropped() && !inOverlay) return;
      event.preventDefault();
      event.stopPropagation();
    },
    true,
  );
}

const KEPT = "weaverFocus";

/** Where a control is: the nearest test id around it, and which control in there it is. */
interface KeptPlace {
  id: string;
  at: number;
}

function keptPlace(state: unknown): KeptPlace | null {
  const kept: unknown =
    typeof state === "object" && state !== null
      ? (state as Record<string, unknown>)[KEPT]
      : undefined;
  if (typeof kept !== "object" || kept === null) return null;
  const { id, at } = kept as Record<string, unknown>;
  return typeof id === "string" && typeof at === "number" ? { id, at } : null;
}

const controlsOf = (holder: Element): Control[] => [
  ...(isControl(holder) && holder.matches(FOCUSABLE) ? [holder] : []),
  ...holder.querySelectorAll<Control>(FOCUSABLE),
];

/**
 * Started once inside the TV app. The app lets a page go that has been out of
 * sight for a while and loads it again when the person is back. The page notes
 * in its place in the history what has focus as it goes out of sight, and
 * gives it focus again once it is drawn. A key pressed first is a choice of
 * the person's own, and the note is dropped.
 */
export function returnToKeptFocus(target: Document = document) {
  const { history } = window;
  const drop = () => {
    const { [KEPT]: _, ...rest } = history.state as Record<string, unknown>;
    history.replaceState(rest, "");
  };
  target.addEventListener("visibilitychange", () => {
    if (target.visibilityState !== "hidden") {
      if (keptPlace(history.state) !== null) drop();
      return;
    }
    const focused = target.activeElement;
    const holder = focused?.closest("[data-testid]");
    const id = holder?.getAttribute("data-testid");
    if (!isControl(focused) || !holder || !id) return;
    // A dialog is not open on a page that is loaded again.
    if (focused.closest(OVERLAY) !== null) return;
    const at = controlsOf(holder).indexOf(focused);
    if (at >= 0)
      history.replaceState(
        {
          ...history.state,
          [KEPT]: { id, at } satisfies KeptPlace,
        },
        "",
      );
  });

  const kept = keptPlace(history.state);
  if (kept === null) return;
  drop();
  const find = () => {
    const holder = target.querySelector(
      `[data-testid="${CSS.escape(kept.id)}"]`,
    );
    const control = holder === null ? undefined : controlsOf(holder)[kept.at];
    if (control === undefined || !shown(control)) return;
    stop();
    goTo(control);
    control.scrollIntoView({ block: "nearest" });
  };
  const drawn = new MutationObserver(find);
  const stop = () => {
    drawn.disconnect();
    target.removeEventListener("keydown", stop, true);
    window.removeEventListener("popstate", stop);
  };
  target.addEventListener("keydown", stop, true);
  window.addEventListener("popstate", stop);
  drawn.observe(target, { subtree: true, childList: true });
}

/** Whether the shell has been up since the app loaded the page. */
let started = false;

/**
 * Inside the TV app, the first shell drawn after the app opens puts focus on
 * the rail's entry for the current page, unless something in it already has
 * focus. Later screens leave focus where the person has it.
 */
export function useRemoteStart(rail: RefObject<HTMLElement | null>) {
  useLayoutEffect(() => {
    if (started || androidApp() !== "tv") return;
    started = true;
    const focused = document.activeElement;
    if (focused !== null && focused !== document.body) return;
    if (rail.current !== null)
      listEntry(rail.current)?.focus({ preventScroll: true });
  }, [rail]);
}

/**
 * Inside the TV app, focus moves into `container` as it opens, and back to
 * whatever had it before once it closes.
 */
export function useRemoteFocusScope(
  open: boolean,
  container: RefObject<HTMLElement | null>,
) {
  useLayoutEffect(() => {
    if (!open || androidApp() !== "tv") return;
    const opener = isControl(document.activeElement)
      ? document.activeElement
      : null;
    const node = container.current;
    let watching: MutationObserver | null = null;
    let started: Element | null = null;
    const start = () => {
      if (!node) return;
      // A menu starts on its current choice, a list of screens on the current
      // one, a destructive question on its way out, anything else on its first
      // control.
      const candidates = Array.from(
        node.querySelectorAll<Control>(FOCUSABLE),
      ).filter(
        (element) => shown(element) && !element.hasAttribute(SCROLL_MARK),
      );
      const current = candidates.find((element) =>
        element.matches(
          '[role^="menuitem"][aria-checked="true"], [aria-current="page"]',
        ),
      );
      const first =
        current ??
        candidates.find((element) => element.closest(`[${FIRST}]`)) ??
        candidates[0];
      first?.focus({ preventScroll: true });
      started = document.activeElement;
      // The current choice of a long list can be below what the list shows.
      current?.scrollIntoView({ block: "nearest" });
    };
    // What opens before its contents are read starts again as they arrive,
    // until the remote is pressed or the contents put focus somewhere themselves.
    const settle = () => {
      watching?.disconnect();
      watching = null;
      document.removeEventListener("keydown", settle, true);
    };
    if (node && !node.contains(document.activeElement)) {
      start();
      watching = new MutationObserver(() => {
        const focused = document.activeElement;
        if (focused !== started && node.contains(focused)) settle();
        else start();
      });
      watching.observe(node, { childList: true, subtree: true });
      document.addEventListener("keydown", settle, true);
    }
    // The arrows stay inside while it is open: focus that reaches the page
    // behind goes back to where it was. Another dialog or menu opened from
    // inside keeps its own focus.
    let last: Control | null =
      node?.contains(document.activeElement) &&
      isControl(document.activeElement)
        ? document.activeElement
        : null;
    const onFocusIn = (event: FocusEvent) => {
      const target = event.target;
      if (!isControl(target) || !node?.isConnected) return;
      if (node.contains(target)) {
        last = target;
        return;
      }
      if (target.closest(OVERLAY)) return;
      if (last?.isConnected) last.focus({ preventScroll: true });
    };
    document.addEventListener("focusin", onFocusIn);
    return () => {
      settle();
      document.removeEventListener("focusin", onFocusIn);
      const back = () => {
        if (opener?.isConnected && shown(opener))
          opener.focus({ preventScroll: true });
      };
      back();
      // React puts focus back where it was before the change that closed this:
      // nowhere, when the button pressed was disabled while its action ran.
      queueMicrotask(() => {
        if (document.activeElement === document.body) back();
      });
    };
  }, [open, container]);
}
