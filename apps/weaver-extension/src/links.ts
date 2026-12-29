// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { isWeb } from "./address.ts";

/** What a link is, told from its address and, once fetched, its content. */

export type LinkKind = "magnet" | "torrent" | "nzb" | "unknown";
export type FileKind = "torrent" | "nzb";

const MIB = 1024 * 1024;

/** The most bytes fetched of a file, by its kind. */
export const FILE_CAPS: Record<FileKind | "unknown", number> = {
  torrent: 100 * MIB,
  nzb: 128 * MIB,
  unknown: 128 * MIB,
};

/** Null when the address is no magnet and no web address. */
export function classifyLink(address: string): LinkKind | null {
  if (!URL.canParse(address)) return null;
  const url = new URL(address);
  if (url.protocol === "magnet:") return "magnet";
  if (!isWeb(url)) return null;
  // The path names the file, or a value of the query does: `get?name=a.torrent`.
  const named = [url.pathname, ...url.searchParams.values()];
  for (const name of named) {
    const kind = fileNamed(name);
    if (kind !== null) return kind;
  }
  return "unknown";
}

/** The kind a file's name says it is. */
export function fileNamed(name: string): FileKind | null {
  const lower = name.toLowerCase();
  if (lower.endsWith(".torrent")) return "torrent";
  return /\.nzb(?:\.(?:gz|xz|zst|bz2))?$/.test(lower) ? "nzb" : null;
}

/** What was typed after the address bar's keyword. */
export type TypedLink =
  | { kind: "empty" }
  | { kind: "notALink" }
  | { kind: "link"; url: string; link: LinkKind };

export function parseTyped(text: string): TypedLink {
  const url = text.trim();
  if (url === "") return { kind: "empty" };
  const link = /\s/.test(url) ? null : classifyLink(url);
  return link === null ? { kind: "notALink" } : { kind: "link", url, link };
}

const SNIFFED_BYTES = 4096;
const COMPRESSED = [
  [0x1f, 0x8b],
  [0x28, 0xb5, 0x2f, 0xfd],
  [0xfd, 0x37, 0x7a, 0x58, 0x5a],
  [0x42, 0x5a, 0x68],
];

/** What a fetched file is. Its content decides; null is neither kind. */
export function classifyContent(
  bytes: Uint8Array,
  contentType: string | null,
  link: LinkKind,
): FileKind | null {
  const head = new TextDecoder("latin1").decode(
    bytes.subarray(0, SNIFFED_BYTES),
  );
  if (/^d\d{1,5}:/.test(head)) return "torrent";
  if (/<nzb[\s>]/i.test(head)) return "nzb";
  // A compressed file shows nothing of itself: only its name or type can say.
  const compressed = COMPRESSED.some((magic) =>
    magic.every((byte, at) => bytes[at] === byte),
  );
  const saysNzb = /^application\/x-nzb\b/i.test(contentType ?? "");
  return compressed && (link === "nzb" || saysNzb) ? "nzb" : null;
}

const MAX_NAME = 200;

/** Marks that turn the text around them, so that a name reads as another. */
const TURNING = /[\u200e\u200f\u202a-\u202e\u2066-\u2069]/g;

function cleanName(name: string): string {
  const clean = name
    .replace(/^.*[/\\]/s, "")
    .replace(/\p{Cc}/gu, "")
    .replace(TURNING, "")
    .trim()
    .slice(0, MAX_NAME)
    // Cut in the middle of a character.
    .replace(/[\ud800-\udbff]$/, "");
  return /^\.*$/.test(clean) ? "" : clean;
}

function decoded(text: string): string {
  try {
    return decodeURIComponent(text);
  } catch {
    return text;
  }
}

/** The most characters read of a `Content-Disposition`. */
export const MAX_DISPOSITION = 4096;

/** The next `name`, `name=value` or `name="value"`, after its `;`. */
const PARAMETER =
  /(?:^|[^;]*?;)\s*([\w!#$%&'+.^`|~*-]*)\s*(?:=\s*(?:"((?:[^"\\]|\\.)*)"|([^;"]*)))?/gsy;

/** A `filename*` value: its character set, a language, and the name. */
function extendedName(value: string): string | null {
  const [, charset, name] = /^([\w-]+)'[^']*'(.*)$/s.exec(value) ?? [];
  if (charset === undefined || name === undefined) return null;
  switch (charset.toLowerCase()) {
    case "utf-8":
      try {
        return decodeURIComponent(name);
      } catch {
        return null;
      }
    case "iso-8859-1":
      return name.replace(/%([0-9a-f]{2})/gi, (_, hex: string) =>
        String.fromCharCode(Number.parseInt(hex, 16)),
      );
    default:
      return null;
  }
}

/** A header holds bytes. Many sites write a name in it as plain UTF-8. */
function plainName(value: string): string {
  if (!/[\x80-\xff]/.test(value) || /[^\0-\xff]/.test(value)) return value;
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(
      Uint8Array.from(value, (char) => char.charCodeAt(0)),
    );
  } catch {
    return value;
  }
}

/** The name a site gives a file it hands out, or null. */
export function dispositionName(header: string | null): string | null {
  // Past the bound a name could be cut short, and is not trusted.
  if (header === null || header.length > MAX_DISPOSITION) return null;
  let extended: string | null = null;
  let plain: string | null = null;
  for (const [, name = "", quoted, bare = ""] of header.matchAll(PARAMETER)) {
    const value = quoted?.replace(/\\(.)/gs, "$1") ?? bare.trim();
    // The first of each counts.
    switch (name.toLowerCase()) {
      case "filename*":
        extended ??= extendedName(value);
        break;
      case "filename":
        plain ??= plainName(value);
        break;
    }
  }
  const read = (name: string | null) =>
    name === null ? null : cleanName(name) || null;
  return read(extended) ?? read(plain);
}

/** What to call a link. Never its query, which can hold a key. */
export function linkName(address: string): string {
  if (!URL.canParse(address)) return "";
  const url = new URL(address);
  if (url.protocol === "magnet:") {
    return cleanName(url.searchParams.get("dn") ?? "") || "magnet";
  }
  return cleanName(decoded(url.pathname)) || url.hostname;
}

export interface PageLink {
  url: string;
  name: string;
  kind: Exclude<LinkKind, "unknown">;
}

/** The most links of one page that are listed, and sent by "Send all". */
export const MAX_PAGE_LINKS = 50;

function isRawLink(value: unknown): value is { url: string; text: string } {
  return (
    typeof value === "object" &&
    value !== null &&
    "url" in value &&
    typeof value.url === "string" &&
    "text" in value &&
    typeof value.text === "string"
  );
}

/** The links worth sending of what was found on a page, each once. */
export function pageLinks(found: unknown): PageLink[] {
  if (!Array.isArray(found)) return [];
  const links = new Map<string, PageLink>();
  for (const value of found) {
    if (links.size === MAX_PAGE_LINKS) break;
    if (!isRawLink(value)) continue;
    const kind = classifyLink(value.url);
    if (kind === null || kind === "unknown") continue;
    const url = kind === "magnet" ? value.url : value.url.replace(/#.*$/, "");
    if (links.has(url)) continue;
    const text = value.text.replace(/\s+/g, " ").trim().slice(0, MAX_NAME);
    links.set(url, { url, name: text || linkName(url), kind });
  }
  return [...links.values()];
}

// A multiple of three, so that only the last piece is padded.
const BASE64_STEP = 0x6000;

export function toBase64(bytes: Uint8Array): string {
  const pieces: string[] = [];
  for (let at = 0; at < bytes.length; at += BASE64_STEP) {
    pieces.push(
      btoa(String.fromCharCode(...bytes.subarray(at, at + BASE64_STEP))),
    );
  }
  return pieces.join("");
}

export function fromBase64(text: string): Uint8Array {
  return Uint8Array.from(atob(text), (char) => char.charCodeAt(0));
}
