// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { classifyLink } from "./links.ts";

/** Which clicks on an I2P site go to Weaver. */

export interface Click {
  /** Made by the user, not by a script of the page. */
  trusted: boolean;
  button: number;
  ctrl: boolean;
  meta: boolean;
  shift: boolean;
  alt: boolean;
  /** The full address of the link it is on, or null when it is on none. */
  href: string | null;
}

export type ClickIgnored =
  | "notInEffect"
  | "untrusted"
  | "otherButton"
  | "modifier"
  | "noLink"
  | "notNamedByAddress";

export type ClickDecision =
  { kind: "act"; url: string } | { kind: "ignore"; reason: ClickIgnored };

export function decideClick(click: Click, inEffect: boolean): ClickDecision {
  const ignore = (reason: ClickIgnored): ClickDecision => ({
    kind: "ignore",
    reason,
  });
  if (!inEffect) return ignore("notInEffect");
  if (!click.trusted) return ignore("untrusted");
  if (click.button !== 0) return ignore("otherButton");
  if (click.ctrl || click.meta || click.shift || click.alt) {
    return ignore("modifier");
  }
  if (click.href === null) return ignore("noLink");
  switch (classifyLink(click.href)) {
    case "magnet":
    case "torrent":
    case "nzb":
      return { kind: "act", url: click.href };
    case "unknown":
    case null:
      return ignore("notNamedByAddress");
  }
}

/** On when it was never switched. */
export function catchingWanted(held: boolean | null): boolean {
  return held !== false;
}

export function catchingInEffect(
  linked: boolean,
  held: boolean | null,
): boolean {
  return linked && catchingWanted(held);
}

/** What the script in an I2P site asks of the background: nothing else. */
export interface SiteCalls {
  /** Whether clicks are caught now. */
  catching: { ask: null; answer: boolean };
  caught: { ask: { url: string; text: string }; answer: null };
}

/** What the background tells that script when it changes. */
export interface CatchingChanged {
  inEffect: boolean;
}
