// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * Functions run inside a page, each on its own: nothing from outside its body
 * is there.
 */

/** Every address the page links to, or sends a form to. */
export function collectLinks(limit: number): { url: string; text: string }[] {
  const found: { url: string; text: string }[] = [];
  for (const element of document.querySelectorAll(
    "a[href], area[href], form[action]",
  )) {
    if (found.length === limit) break;
    const name = element.matches("form") ? "action" : "href";
    const address = element.getAttribute(name) ?? "";
    if (!URL.canParse(address, document.baseURI)) continue;
    const text = element.matches("a") ? (element.textContent ?? "") : "";
    found.push({
      url: new URL(address, document.baseURI).href,
      text: text.slice(0, 1000),
    });
  }
  return found;
}

export type PageFetch =
  | {
      kind: "file";
      size: number;
      contentType: string | null;
      disposition: string | null;
    }
  | { kind: "siteRefused"; status: number }
  | { kind: "tooLarge" }
  | { kind: "timedOut" }
  | { kind: "failed" };

/** Fetch as the page would. The bytes wait in the page under `key`. */
export async function fetchInPage(
  url: string,
  cap: number,
  timeoutMs: number,
  key: string,
): Promise<PageFetch> {
  try {
    const response = await fetch(url, {
      credentials: "include",
      signal: AbortSignal.timeout(timeoutMs),
    });
    if (!response.ok) {
      await response.body?.cancel();
      return { kind: "siteRefused", status: response.status };
    }
    const pieces: BlobPart[] = [];
    let size = 0;
    const reader = response.body?.getReader();
    while (reader !== undefined) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.length;
      if (size > cap) {
        await reader.cancel();
        return { kind: "tooLarge" };
      }
      pieces.push(value);
    }
    (globalThis as Record<string, unknown>)[key] = new Blob(pieces);
    return {
      kind: "file",
      size,
      contentType: response.headers.get("Content-Type"),
      disposition: response.headers.get("Content-Disposition"),
    };
  } catch (error) {
    return error instanceof DOMException && error.name === "TimeoutError"
      ? { kind: "timedOut" }
      : { kind: "failed" };
  }
}

/** A piece of what `fetchInPage` left, as base64. The last one clears it. */
export async function takePiece(
  key: string,
  at: number,
  length: number,
): Promise<string | null> {
  const held = globalThis as Record<string, unknown>;
  const blob = held[key];
  if (!(blob instanceof Blob)) return null;
  if (at + length >= blob.size) delete held[key];
  const reader = new FileReader();
  const read = new Promise<string | null>((resolve) => {
    reader.onload = () => {
      const address = typeof reader.result === "string" ? reader.result : "";
      resolve(address.slice(address.indexOf(",") + 1));
    };
    reader.onerror = () => resolve(null);
  });
  reader.readAsDataURL(blob.slice(at, at + length));
  return read;
}
