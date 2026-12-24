// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useLayoutEffect, useRef } from "react";
import { androidApp } from "./android-bridge.ts";

/**
 * Back closes what is open on top before it leaves the page.
 *
 * The Android app answers its Back key with the page's history: back while
 * there is any, then out of the app. So inside the app each open dialog, menu
 * or drawer adds one history entry at the address already shown, and Back
 * landing below that entry closes it the way its own Escape does. Closing it
 * any other way takes its entry back off. A normal browser gets none of this.
 */

const KEY = "weaverLayer";

/** What a layer did with Back: closed, or stayed open to ask something first. */
export type BackAnswer = "closed" | "stays";

interface Layer {
  id: number;
  dismiss: () => BackAnswer | void;
}

let nextId = 1;
/** Open layers, oldest first. */
const open: Layer[] = [];
/** Layers waiting for a history step this page asked for to land before they push. */
const waiting: Layer[] = [];
let pendingBacks = 0;
/** What leaves the page once no layer's entry is on top of it. */
let leaving: (() => void) | null = null;
let listening = false;

function layerHere(): number {
  const state = window.history.state as Record<string, unknown> | null;
  const id = state?.[KEY];
  return typeof id === "number" ? id : 0;
}

function pushEntry(layer: Layer) {
  if (pendingBacks > 0) {
    waiting.push(layer);
    return;
  }
  const state = (window.history.state as Record<string, unknown> | null) ?? {};
  window.history.pushState({ ...state, [KEY]: layer.id }, "");
}

function stepBack() {
  pendingBacks += 1;
  window.history.back();
}

function onPopState() {
  const here = layerHere();
  // Oldest first: the layers Back would have closed, had one not stayed open.
  let kept: Layer[] = [];
  if (pendingBacks > 0) {
    pendingBacks -= 1;
  } else {
    // Back: everything opened above the entry it landed on closes, newest first.
    for (let index = open.length - 1; index >= 0; index -= 1) {
      const layer = open[index]!;
      if (layer.id > here && !waiting.includes(layer)) {
        open.splice(index, 1);
        if (layer.dismiss() === "stays") {
          open.splice(index, 0, layer);
          kept = open
            .slice(0, index + 1)
            .filter((one) => one.id > here && !waiting.includes(one));
          break;
        }
      }
    }
  }
  // An entry left by a layer that closed while another page was pushed over it
  // holds nothing now: step past it rather than spend a press on it.
  if (here !== 0 && !open.some((layer) => layer.id === here)) {
    stepBack();
    for (const layer of kept) pushEntry(layer);
    return;
  }
  for (const layer of kept) pushEntry(layer);
  if (pendingBacks > 0) return;
  for (const layer of waiting.splice(0)) pushEntry(layer);
  const leave = leaving;
  leaving = null;
  leave?.();
}

function openLayer(dismiss: Layer["dismiss"]): Layer {
  if (!listening) {
    window.addEventListener("popstate", onPopState);
    listening = true;
  }
  const layer = { id: nextId, dismiss };
  nextId += 1;
  open.push(layer);
  pushEntry(layer);
  return layer;
}

function closeLayer(layer: Layer) {
  const index = open.indexOf(layer);
  if (index < 0) return;
  open.splice(index, 1);
  const queued = waiting.indexOf(layer);
  if (queued >= 0) {
    waiting.splice(queued, 1);
    return;
  }
  if (layerHere() === layer.id) stepBack();
}

/**
 * Leaves the page by `leave`, with every layer open on it: their entries come
 * off the history first, so that `leave` starts from the page's own.
 */
export function leaveLayers(leave: () => void) {
  const entries = open.length - waiting.length;
  open.splice(0);
  waiting.splice(0);
  if (entries === 0 && pendingBacks === 0) {
    leave();
    return;
  }
  leaving = leave;
  if (entries === 0) return;
  pendingBacks += 1;
  window.history.go(-entries);
}

/**
 * While `isOpen`, Back calls `dismiss` (the surface's own Escape path) inside
 * the Android app; one that answers `"stays"` is still open and takes the next
 * Back too. Does nothing in any other browser.
 */
export function useBackDismiss(
  isOpen: boolean,
  dismiss: () => BackAnswer | void,
) {
  const dismissRef = useRef(dismiss);
  useLayoutEffect(() => {
    dismissRef.current = dismiss;
  });
  useEffect(() => {
    if (!isOpen || androidApp() === null) return;
    const layer = openLayer(() => dismissRef.current());
    return () => closeLayer(layer);
  }, [isOpen]);
}
