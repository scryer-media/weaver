// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { sitePattern } from "./address.ts";
import { api } from "./api.ts";
import { dispositionName, fromBase64 } from "./links.ts";
import { fetchInPage, takePiece } from "./page.ts";
import { readBounded, refused, type FetchedFile, type Page } from "./send.ts";

/** Fetching what a link is to, with the browser's own cookies for its site. */

const FETCH_TIMEOUT_MS = 60_000;

/** Whether the request for `url` was sent on to another site, as it goes. */
function watchRedirects(url: string): {
  away: () => boolean;
  stop: () => void;
} {
  const site = sitePattern(url);
  let at = url.replace(/#.*$/, "");
  const listener = (details: { url: string; redirectUrl: string }) => {
    if (details.url === at) at = details.redirectUrl;
  };
  api.webRequest.onBeforeRedirect.addListener(listener, {
    urls: ["http://*/*", "https://*/*"],
    // Not from a tab: this extension's own requests.
    tabId: -1,
  });
  return {
    away: () => sitePattern(at) !== site,
    stop: () => api.webRequest.onBeforeRedirect.removeListener(listener),
  };
}

/** The browser follows redirects to web addresses only. */
export async function fetchFile(
  url: string,
  cap: number,
): Promise<FetchedFile> {
  const redirects = watchRedirects(url);
  try {
    const response = await fetch(url, {
      credentials: "include",
      signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
    });
    if (!response.ok) {
      await response.body?.cancel();
      return refused({ reason: "siteRefused", status: response.status });
    }
    const bytes = await readBounded(response, cap);
    return bytes === null
      ? refused({ reason: "tooLarge" })
      : {
          kind: "file",
          bytes,
          contentType: response.headers.get("Content-Type"),
          name: dispositionName(response.headers.get("Content-Disposition")),
        };
  } catch (error) {
    if (error instanceof DOMException && error.name === "TimeoutError") {
      return refused({ reason: "timedOut" });
    }
    return refused({
      reason: redirects.away() ? "redirectedAway" : "fetchFailed",
    });
  } finally {
    redirects.stop();
  }
}

// A script's answer holds 64 MiB at most, and base64 is a third longer.
const PIECE_BYTES = 8 * 1024 * 1024;

export async function fetchFromPage(
  { tabId, frameId }: Page,
  url: string,
  cap: number,
): Promise<FetchedFile> {
  const target = { tabId, frameIds: [frameId] };
  const key = `weaver-${crypto.randomUUID()}`;
  try {
    const [ran] = await api.scripting.executeScript({
      target,
      func: fetchInPage,
      args: [url, cap, FETCH_TIMEOUT_MS, key],
    });
    const answer = ran?.result;
    if (!answer) return refused({ reason: "fetchFailed" });
    switch (answer.kind) {
      case "siteRefused":
        return refused({ reason: "siteRefused", status: answer.status });
      case "tooLarge":
        return refused({ reason: "tooLarge" });
      case "timedOut":
        return refused({ reason: "timedOut" });
      case "failed":
        return refused({ reason: "fetchFailed" });
      case "file":
        break;
    }
    if (answer.size > cap) return refused({ reason: "tooLarge" });
    const bytes = new Uint8Array(answer.size);
    for (let at = 0; at < bytes.length; at += PIECE_BYTES) {
      const [took] = await api.scripting.executeScript({
        target,
        func: takePiece,
        args: [key, at, PIECE_BYTES],
      });
      if (typeof took?.result !== "string") {
        return refused({ reason: "fetchFailed" });
      }
      bytes.set(fromBase64(took.result), at);
    }
    return {
      kind: "file",
      bytes,
      contentType: answer.contentType,
      name: dispositionName(answer.disposition),
    };
  } catch {
    // The page is gone, or is one the browser lets nothing into.
    return refused({ reason: "fetchFailed" });
  }
}
