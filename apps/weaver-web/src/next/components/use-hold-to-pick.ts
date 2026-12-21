// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, type MouseEvent, type PointerEvent } from "react";

/** How long a press is held before it picks the card. */
const HOLD_MS = 450;
/** How far a finger may drift during a hold before it counts as a scroll. */
const HOLD_SLOP_PX = 10;

/**
 * A phone card's touch handling: pressing and holding picks it, a tap opens
 * it, and while any card is picked a tap picks or unpicks instead. The
 * returned handlers go on the card.
 */
export function useHoldToPick({
  id,
  selecting,
  onPick,
  onOpen,
}: {
  id: number;
  selecting: boolean;
  onPick: (id: number) => void;
  onOpen: (id: number) => void;
}) {
  const press = useRef<{
    timer: number;
    x: number;
    y: number;
    held: boolean;
  } | null>(null);
  const endPress = () => {
    if (press.current !== null) window.clearTimeout(press.current.timer);
  };
  // A card that leaves the page mid-press picks nothing.
  useEffect(
    () => () => {
      if (press.current !== null) window.clearTimeout(press.current.timer);
    },
    [],
  );
  const onPointerDown = (event: PointerEvent) => {
    if (event.button !== 0) return;
    endPress();
    const entry = {
      x: event.clientX,
      y: event.clientY,
      held: false,
      timer: window.setTimeout(() => {
        entry.held = true;
        onPick(id);
      }, HOLD_MS),
    };
    press.current = entry;
  };
  const onPointerMove = (event: PointerEvent) => {
    const entry = press.current;
    if (
      entry !== null &&
      Math.hypot(event.clientX - entry.x, event.clientY - entry.y) >
        HOLD_SLOP_PX
    ) {
      endPress();
    }
  };
  /** A tap; the click that ends a hold is the hold's, not a tap. */
  const onClick = () => {
    endPress();
    if (press.current?.held) {
      press.current = null;
      return;
    }
    press.current = null;
    if (selecting) onPick(id);
    else onOpen(id);
  };
  return {
    onPointerDown,
    onPointerMove,
    onPointerUp: endPress,
    onPointerCancel: endPress,
    onPointerLeave: endPress,
    // A long press on a touch screen would otherwise open the page's menu.
    onContextMenu: (event: MouseEvent) => event.preventDefault(),
    onClick,
  };
}
