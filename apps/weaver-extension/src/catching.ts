// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { classifyLink, fileNamed, type FileKind } from "./links.ts";
import type { MarkAnswer } from "./marking.ts";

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

/** A download the browser began, as far as it tells of it. */
export interface Download {
  /** Where it came from in the end, after any redirect. */
  url: string;
  mime: string | null;
  /** The name it would be saved under, with or without folders. */
  filename: string | null;
}

export type DownloadIgnored = "notInEffect" | "notI2p" | "notADownloadKind";

export type DownloadDecision =
  | { kind: "act"; url: string; name: string }
  | { kind: "ignore"; reason: DownloadIgnored };

const MIMES: Record<string, FileKind> = {
  "application/x-bittorrent": "torrent",
  "application/x-nzb": "nzb",
};

function i2pHost(address: string | null): boolean {
  if (address === null || !URL.canParse(address)) return false;
  const { protocol, hostname } = new URL(address);
  return (
    (protocol === "http:" || protocol === "https:") &&
    hostname.toLowerCase().endsWith(".i2p")
  );
}

/**
 * Whether a download that began on an I2P site goes to Weaver instead. What
 * the site said it is decides, where the link's address named nothing.
 */
export function decideDownload(
  download: Download,
  inEffect: boolean,
): DownloadDecision {
  const ignore = (reason: DownloadIgnored): DownloadDecision => ({
    kind: "ignore",
    reason,
  });
  if (!inEffect) return ignore("notInEffect");
  if (!i2pHost(download.url)) return ignore("notI2p");
  const name = (download.filename ?? "").split(/[\\/]/).pop() ?? "";
  const [mime = ""] = (download.mime ?? "").split(";");
  const kind = MIMES[mime.trim().toLowerCase()] ?? fileNamed(name);
  if (kind === null) return ignore("notADownloadKind");
  return { kind: "act", url: download.url, name };
}

/** On when it was never switched. */
export function catchingWanted(held: boolean | null): boolean {
  return held !== false;
}

export type CatchingState =
  { kind: "on" } | { kind: "off"; why: "notLinked" | "switchedOff" };

/** From what is stored. Without a link, the switch decides nothing yet. */
export function catchingState(
  linked: boolean,
  held: boolean | null,
): CatchingState {
  if (!linked) return { kind: "off", why: "notLinked" };
  if (!catchingWanted(held)) return { kind: "off", why: "switchedOff" };
  return { kind: "on" };
}

export function catchingInEffect(
  linked: boolean,
  held: boolean | null,
): boolean {
  return catchingState(linked, held).kind === "on";
}

/** What the scripts in sites ask of the background: nothing else. */
export interface SiteCalls {
  /** Whether clicks are caught now. */
  catching: { ask: null; answer: boolean };
  caught: { ask: { url: string; text: string }; answer: null };
  /** Whether the page asking is one of the linked Weaver's. */
  mark: { ask: null; answer: MarkAnswer };
}

/** What the background tells that script when it changes. */
export interface CatchingChanged {
  inEffect: boolean;
}
