// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  parseOpenMessage,
  queueOpenItems,
  type OpenItem,
} from "./android-bridge.ts";

/**
 * The page's side of the macOS and Windows desktop apps' bridge.
 *
 * Inside the desktop app's window the app defines `window.weaverDesktop`
 * before the page loads. Through it the app hands over the `.nzb` and
 * `.torrent` files and `magnet:` links the system opened Weaver with, in the
 * same `open` message the Android app sends, and they go to the Add dialog the
 * same way. The page says when it is ready to take them, and asks the app to
 * make Weaver the default app. In any other browser the object is missing and
 * none of this runs.
 */

export type DesktopPlatform = "macos" | "windows";

interface HostEvent {
  data: unknown;
}

/** The object the desktop app defines on the page. */
export interface DesktopHostObject {
  platform: DesktopPlatform;
  postMessage(message: string): void;
  addEventListener(type: "message", listener: (event: HostEvent) => void): void;
}

/** The app's object, or null for anything that is not one. */
export function desktopHostOf(object: unknown): DesktopHostObject | null {
  if (typeof object !== "object" || object === null) return null;
  const candidate = object as Partial<DesktopHostObject>;
  return (candidate.platform === "macos" || candidate.platform === "windows") &&
    typeof candidate.postMessage === "function" &&
    typeof candidate.addEventListener === "function"
    ? (candidate as DesktopHostObject)
    : null;
}

export interface DesktopBridge {
  platform: DesktopPlatform;
  /** Tells the app the page takes files and links now; once per page load. */
  announceReady(): void;
  /** Asks the app to make Weaver the default for `.nzb`, and for `.torrent` and `magnet:` too when `torrents` is set. */
  makeDefault(torrents: boolean): void;
}

/** Listens to `host` for open messages, handing their items to `queue`. */
export function connectDesktopBridge(
  host: DesktopHostObject,
  queue: (items: OpenItem[]) => void,
): DesktopBridge {
  host.addEventListener("message", (event) => {
    const items = parseOpenMessage(event.data);
    if (items !== null) queue(items);
  });
  const post = (message: object) => {
    try {
      host.postMessage(JSON.stringify(message));
    } catch {
      // The app has gone; nothing on the page depends on the answer.
    }
  };
  let announced = false;
  return {
    platform: host.platform,
    announceReady() {
      if (announced) return;
      announced = true;
      post({ type: "ready" });
    },
    makeDefault(torrents) {
      post({ type: "makeDefault", torrents });
    },
  };
}

let bridge: DesktopBridge | null = null;

/** The desktop platform while the page runs in the desktop app, otherwise null. */
export function desktopApp(): DesktopPlatform | null {
  return bridge?.platform ?? null;
}

/** Connects to the desktop app when the page runs in it; does nothing elsewhere. */
export function startDesktopBridge(
  target: { weaverDesktop?: unknown } = window as { weaverDesktop?: unknown },
) {
  if (bridge !== null) return;
  const host = desktopHostOf(target.weaverDesktop);
  if (host === null) return;
  bridge = connectDesktopBridge(host, queueOpenItems);
}

/** Tells the desktop app the page can take what it was asked to open. */
export function announceDesktopReady() {
  bridge?.announceReady();
}

/** Asks the desktop app to make Weaver the default app. */
export function makeDesktopDefault(torrents: boolean) {
  bridge?.makeDefault(torrents);
}
