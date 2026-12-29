// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  classifyContent,
  classifyLink,
  FILE_CAPS,
  linkName,
  toBase64,
  type FileKind,
  type LinkKind,
} from "./links.ts";
import type {
  AddedTorrent,
  SubmittedNzb,
  TorrentSource,
} from "./operations.ts";
import {
  toWireCode,
  type Answer,
  type Failure,
  type WireCode,
} from "./weaver.ts";

/** Sending links to Weaver. */

export interface SendItem {
  url: string;
  name: string;
}

export interface SendOptions {
  /** Null is no category. */
  category: string | null;
  paused: boolean;
}

export const DEFAULT_OPTIONS: SendOptions = { category: null, paused: false };

export interface Batch {
  items: SendItem[];
  /** The tab the links were on. */
  tabId: number | null;
}

export type SendRefusal =
  | { reason: "notALink" }
  | { reason: "permissionDenied" }
  | { reason: "siteRefused"; status: number }
  | { reason: "fetchFailed" }
  | { reason: "redirectedAway" }
  | { reason: "timedOut" }
  | { reason: "tooLarge" }
  | { reason: "notADownload" }
  | { reason: "notLinked" }
  | { reason: "noAnswer" }
  | { reason: "server"; code: WireCode };

export type SendOutcome =
  | { kind: "added" }
  | { kind: "alreadyAdded" }
  | { kind: "refused"; why: SendRefusal };

export interface SendResult {
  name: string;
  outcome: SendOutcome;
}

/** The most results kept, newest first. */
export const MAX_RESULTS = 10;

type Refused = { kind: "refused"; why: SendRefusal };

export type FetchedFile =
  | {
      kind: "file";
      bytes: Uint8Array;
      contentType: string | null;
      name: string | null;
    }
  | Refused;

export interface SendParts {
  fetchFile: (url: string, cap: number) => Promise<FetchedFile>;
  /** The same fetch made by the page the link is on. */
  fetchInTab: (tabId: number, url: string, cap: number) => Promise<FetchedFile>;
  submitTorrent: (input: {
    source: TorrentSource;
    category?: string;
    paused: boolean;
  }) => Promise<Answer<AddedTorrent>>;
  submitNzb: (input: {
    nzbBase64: string;
    filename: string;
    category?: string;
  }) => Promise<Answer<SubmittedNzb>>;
}

export const refused = (why: SendRefusal): Refused => ({
  kind: "refused",
  why,
});

function unsent(failure: Failure): SendOutcome {
  switch (failure.kind) {
    case "notLinked":
    case "linkEnded":
      return refused({ reason: "notLinked" });
    case "refused":
      return refused({ reason: "server", code: failure.code });
    case "noAnswer":
      return refused({ reason: "noAnswer" });
  }
}

type Usable = {
  kind: "usable";
  file: FileKind;
  bytes: Uint8Array;
  name: string | null;
};

function usable(fetched: FetchedFile, link: LinkKind): Usable | Refused {
  if (fetched.kind === "refused") return fetched;
  const file = classifyContent(fetched.bytes, fetched.contentType, link);
  if (file === null) return refused({ reason: "notADownload" });
  return fetched.bytes.length > FILE_CAPS[file]
    ? refused({ reason: "tooLarge" })
    : { kind: "usable", file, bytes: fetched.bytes, name: fetched.name };
}

/** Whether the page the link is on may be given what this fetch was not. */
function worthAskingThePage(why: SendRefusal): boolean {
  switch (why.reason) {
    case "siteRefused":
    case "notADownload":
      return true;
    case "notALink":
    case "permissionDenied":
    case "fetchFailed":
    case "redirectedAway":
    case "timedOut":
    case "tooLarge":
    case "notLinked":
    case "noAnswer":
    case "server":
      return false;
  }
}

async function obtain(
  url: string,
  link: Exclude<LinkKind, "magnet">,
  tabId: number | null,
  parts: SendParts,
): Promise<Usable | Refused> {
  const cap = FILE_CAPS[link];
  const first = usable(await parts.fetchFile(url, cap), link);
  if (
    first.kind === "usable" ||
    tabId === null ||
    !worthAskingThePage(first.why)
  ) {
    return first;
  }
  const second = usable(await parts.fetchInTab(tabId, url, cap), link);
  // A page that could not ask at all says less than the site's first answer.
  return second.kind === "refused" && second.why.reason === "fetchFailed"
    ? first
    : second;
}

export async function sendItem(
  item: SendItem,
  tabId: number | null,
  options: SendOptions,
  parts: SendParts,
): Promise<SendResult> {
  const name = item.name || linkName(item.url);
  const link = classifyLink(item.url);
  if (link === null) return { name, outcome: refused({ reason: "notALink" }) };
  const category =
    options.category === null ? {} : { category: options.category };

  const addTorrent = async (source: TorrentSource): Promise<SendResult> => {
    const answer = await parts.submitTorrent({
      source,
      ...category,
      paused: options.paused,
    });
    if (answer.kind !== "ok") return { name, outcome: unsent(answer) };
    const { status, torrent } = answer.data;
    const added = torrent.name || name;
    switch (status) {
      case "ACCEPTED":
      case "IDEMPOTENT_REPLAY":
        return { name: added, outcome: { kind: "added" } };
      case "DUPLICATE":
        return { name: added, outcome: { kind: "alreadyAdded" } };
    }
  };

  if (link === "magnet") return addTorrent({ magnet: item.url });
  const file = await obtain(item.url, link, tabId, parts);
  if (file.kind === "refused") return { name, outcome: file };
  if (file.file === "torrent") {
    return addTorrent({ metainfoBase64: toBase64(file.bytes) });
  }
  const answer = await parts.submitNzb({
    nzbBase64: toBase64(file.bytes),
    filename: file.name ?? linkName(item.url),
    ...category,
  });
  if (answer.kind !== "ok") return { name, outcome: unsent(answer) };
  const { accepted, status, errorCode, item: added } = answer.data;
  return {
    name: added?.name || name,
    outcome: accepted
      ? { kind: "added" }
      : refused({ reason: "server", code: toWireCode(errorCode ?? status) }),
  };
}

/** Sends one after another, however many are asked for at once. */
export class SendQueue {
  #last: Promise<unknown> = Promise.resolve();

  /** The results keep the items' order. */
  run<Item, Result>(
    items: readonly Item[],
    each: (item: Item) => Promise<Result>,
  ): Promise<Result[]> {
    const turn = this.#last.then(async () => {
      const results: Result[] = [];
      for (const item of items) results.push(await each(item));
      return results;
    });
    this.#last = turn.catch(() => undefined);
    return turn;
  }
}

/** Reads no more than `cap` bytes; null when there are more. */
export async function readBounded(
  response: Response,
  cap: number,
): Promise<Uint8Array | null> {
  if (Number(response.headers.get("Content-Length") ?? 0) > cap) {
    await response.body?.cancel();
    return null;
  }
  const pieces: Uint8Array[] = [];
  let size = 0;
  const reader = response.body?.getReader();
  while (reader !== undefined) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.length;
    if (size > cap) {
      await reader.cancel();
      return null;
    }
    pieces.push(value);
  }
  const bytes = new Uint8Array(size);
  let at = 0;
  for (const piece of pieces) {
    bytes.set(piece, at);
    at += piece.length;
  }
  return bytes;
}
