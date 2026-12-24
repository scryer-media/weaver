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

const OVERLAY =
  '[role="dialog"], [role="alertdialog"], [role="menu"], [role="listbox"]';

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
 * The control in `scope` nearest the point `near`. A scrolling area is none,
 * though it lies over every point in it and may be a stop of its own.
 */
export function nearestFocusable(
  scope: ParentNode,
  near: { x: number; y: number },
): Control | null {
  let best: Control | null = null;
  let bestDistance = Infinity;
  for (const element of scope.querySelectorAll<Control>(FOCUSABLE)) {
    if (!shown(element) || element.hasAttribute(SCROLL_MARK)) continue;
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

/** The control to go to from `from` among those in `scope`, or null. */
function nextIn(
  scope: ParentNode,
  from: Control,
  direction: Direction,
): Control | null {
  const origin = from.getBoundingClientRect();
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
    found.push({ element, box, gap, across });
  }
  if (found.length === 0) return null;
  const nearest = found.reduce((a, b) => (b.gap < a.gap ? b : a));
  if (!vertical) return nearest.element;
  // Up and down go line by line, so that no line is passed over, and take the
  // control on the next line that is most nearly above or below.
  const line = found.filter(
    ({ box }) => box.top < nearest.box.bottom && box.bottom > nearest.box.top,
  );
  return line.reduce((a, b) =>
    b.across < a.across || (b.across === a.across && b.gap < a.gap) ? b : a,
  ).element;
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

/** The open tab of the strip `control` is in when `from` is outside that strip, else `control`. */
function openTab(control: Control, from: Control): Control {
  const strip = control.closest(`[${TABS}]`);
  if (strip === null || strip.contains(from)) return control;
  return (
    strip.querySelector<HTMLElement>(
      'button[aria-pressed="true"]:not(:disabled)',
    ) ?? control
  );
}

function goTo(control: Control) {
  // Held before it has focus, so that no keyboard starts to open.
  const field = typedField(control);
  if (field !== null) hold(field);
  control.focus();
}

/**
 * Moves focus from `from` to the next control in `direction`, on screen or
 * scrolled out of sight: first within the scrolling area it is in, then in
 * the areas around that, and no further than the rail or the page it is in
 * unless left or right leads out of it. True when the arrow has been used.
 */
function moveFocus(from: Control, direction: Direction): boolean {
  // Inside a dialog or a menu only its own controls are in reach.
  const limit = from.closest<HTMLElement>(OVERLAY);
  const region =
    limit === null ? from.closest<HTMLElement>(`[${REGION}]`) : null;
  let scope: HTMLElement | null =
    from instanceof HTMLElement && from.hasAttribute(SCROLL_MARK)
      ? from
      : (from.parentElement?.closest<HTMLElement>(AREA) ?? null);
  for (;;) {
    if (limit !== null && (scope === null || !limit.contains(scope)))
      scope = limit;
    const next = nextIn(scope ?? region ?? document, from, direction);
    if (next !== null) {
      goTo(
        direction === "up" || direction === "down" ? openTab(next, from) : next,
      );
      return true;
    }
    // Text after the last control of an area is read before leaving it.
    if (scope !== null && scope !== limit && readsOn(scope, direction)) {
      scope.scrollBy(scrollStep(scope, direction));
      return true;
    }
    if (scope === null && region !== null) {
      const beyond = acrossRegions(region, from, direction);
      if (beyond !== null) goTo(openTab(beyond, from));
      // At an edge the WebView would go across by itself, so the arrow is kept.
      return true;
    }
    if (scope === null || scope === limit) return false;
    scope = scope.parentElement?.closest<HTMLElement>(AREA) ?? limit;
  }
}

/** Whether an area has more to show that way. */
function readsOn(area: HTMLElement, direction: Direction): boolean {
  if (!area.hasAttribute(SCROLL_MARK)) return false;
  switch (direction) {
    case "up":
      return area.scrollTop > 0;
    case "down":
      return area.scrollTop + area.clientHeight < area.scrollHeight - 1;
    case "left":
      return area.scrollLeft > 0;
    case "right":
      return area.scrollLeft + area.clientWidth < area.scrollWidth - 1;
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
      if (event.key !== "Enter" || field === null || !field.hasAttribute(HELD))
        return;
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
 * - to the control itself once it can be used again, when an action disabled
 *   it while it ran;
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
    target.activeElement === null || target.activeElement === target.body;
  const usable = (element: Control) =>
    element.isConnected && element.matches(FOCUSABLE) && shown(element);

  /** Puts dropped focus back. `wait` leaves a control that is only busy. */
  const recover = (wait: boolean) => {
    if (last === null || !dropped()) return;
    // A dialog that is gone hands focus back to the page it was opened from.
    if (beneath !== null && !last.element.isConnected) {
      const inside = last.ancestors.find((parent) => parent.matches(OVERLAY));
      if (inside?.isConnected !== true) {
        last = beneath;
        beneath = null;
      }
    }
    const { element, row, ancestors, near } = last;
    if (usable(element)) {
      element.focus({ preventScroll: true });
      return;
    }
    if (wait && element.isConnected) return;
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
        same.focus();
        return;
      }
    }
    for (const ancestor of [...ancestors, overlay, target.body]) {
      if (ancestor === undefined || !ancestor.isConnected) continue;
      const rail =
        overlay === undefined && ancestor.closest(`[${REGION}]`) === null
          ? target.querySelector<HTMLElement>(`[${REGION}="rail"]`)
          : null;
      const next =
        (rail && listEntry(rail)) ?? nearestFocusable(ancestor, near);
      if (next) {
        next.focus({ preventScroll: true });
        return;
      }
    }
  };

  target.addEventListener(
    "focusin",
    (event) => {
      if (isControl(event.target)) note(event.target);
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
        if (!lost.isConnected) recover(true);
      });
    },
    true,
  );
  // A control disabled while it had focus, alone or with the group it is in,
  // loses it without a word, so its later removal is only seen here.
  new MutationObserver((changes) => {
    if (last === null || !dropped()) return;
    if (
      !last.element.isConnected ||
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
      if (
        last === null ||
        !dropped() ||
        (DIRECTIONS[event.key] === undefined && event.key !== "Enter")
      )
        return;
      recover(false);
      if (dropped()) return;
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
    if (node && !node.contains(document.activeElement)) {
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
        candidates.find((element) => element.closest("[data-remote-first]")) ??
        candidates[0];
      first?.focus({ preventScroll: true });
      // The current choice of a long list can be below what the list shows.
      current?.scrollIntoView({ block: "nearest" });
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
