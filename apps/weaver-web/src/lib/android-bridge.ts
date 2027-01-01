// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { subscribeAppearance } from "./appearance.ts";

/**
 * The page's side of the Android app's bridge.
 *
 * Inside the app the WebView's user agent ends in ` WeaverAndroid/1 (phone)`
 * or ` WeaverAndroid/1 (tv)`, and the app's message listener puts a
 * `weaverAndroid` object on the page. With both present the page says hello,
 * reports the colours it is drawn in, and takes the links and files the app
 * hands it into the Add dialog. With either missing it is a normal browser and
 * none of this runs.
 *
 * Messages are JSON strings both ways. What arrives is checked against the one
 * shape the app sends and dropped otherwise.
 */

export type AndroidForm = "phone" | "tv";

const USER_AGENT_SUFFIX = / WeaverAndroid\/1 \((phone|tv)\)$/;

/** The app's device class from its user agent, or null for any other browser. */
export function androidFormOf(userAgent: string): AndroidForm | null {
  const match = USER_AGENT_SUFFIX.exec(userAgent);
  return match ? (match[1] as AndroidForm) : null;
}

interface HostEvent {
  data: unknown;
}

/** The object the app's web message listener injects. */
export interface AndroidHostObject {
  postMessage(message: string): void;
  addEventListener?(
    type: "message",
    listener: (event: HostEvent) => void,
  ): void;
  onmessage?: ((event: HostEvent) => void) | null;
}

export type OpenItem =
  | { kind: "link"; uri: string }
  | { kind: "file"; name: string; bytes: Uint8Array };

/** The app caps what it hands over at 64 MB; the page holds it to the same. */
export const OPEN_MAX_BYTES = 64 * 1024 * 1024;
const OPEN_MAX_ITEMS = 64;
const LINK_MAX_LENGTH = 16 * 1024;
const NAME_MAX_LENGTH = 255;
const BASE64 = /^[A-Za-z0-9+/]*={0,2}$/;
const LINK_SCHEMES = /^(magnet:\?|https?:\/\/)/i;

function decodedLength(base64: string): number {
  const padding = base64.endsWith("==") ? 2 : base64.endsWith("=") ? 1 : 0;
  return (base64.length / 4) * 3 - padding;
}

/** A file name with no folders and nothing that cannot be printed. */
export function sanitizeFileName(name: string): string | null {
  const base = name.split(/[\\/]/).pop() ?? "";
  const cleaned = Array.from(base)
    .filter((character) => {
      const code = character.codePointAt(0) ?? 0;
      return code >= 0x20 && code !== 0x7f;
    })
    .join("")
    .trim()
    .slice(0, NAME_MAX_LENGTH);
  return cleaned === "" || cleaned === "." || cleaned === ".." ? null : cleaned;
}

/**
 * The items of an `open` message, or null for anything else. A message with
 * one bad item is refused whole, so nothing half-arrives.
 */
export function parseOpenMessage(raw: unknown): OpenItem[] | null {
  if (typeof raw !== "string" || raw.length > OPEN_MAX_BYTES * 2) return null;
  let message: unknown;
  try {
    message = JSON.parse(raw);
  } catch {
    return null;
  }
  if (typeof message !== "object" || message === null) return null;
  const { type, items } = message as { type?: unknown; items?: unknown };
  if (type !== "open" || !Array.isArray(items)) return null;
  if (items.length === 0 || items.length > OPEN_MAX_ITEMS) return null;
  const parsed: OpenItem[] = [];
  let total = 0;
  for (const item of items as unknown[]) {
    if (typeof item !== "object" || item === null) return null;
    const entry = item as Record<string, unknown>;
    if (entry.kind === "link") {
      const uri = typeof entry.uri === "string" ? entry.uri.trim() : "";
      if (
        uri.length === 0 ||
        uri.length > LINK_MAX_LENGTH ||
        !LINK_SCHEMES.test(uri) ||
        /\s/.test(uri)
      )
        return null;
      parsed.push({ kind: "link", uri });
    } else if (entry.kind === "file") {
      const name =
        typeof entry.name === "string" ? sanitizeFileName(entry.name) : null;
      const base64 = entry.base64;
      if (
        name === null ||
        typeof base64 !== "string" ||
        base64.length % 4 !== 0 ||
        !BASE64.test(base64)
      )
        return null;
      total += decodedLength(base64);
      if (total > OPEN_MAX_BYTES) return null;
      let bytes: Uint8Array;
      try {
        const binary = atob(base64);
        bytes = new Uint8Array(binary.length);
        for (let index = 0; index < binary.length; index += 1)
          bytes[index] = binary.charCodeAt(index);
      } catch {
        return null;
      }
      parsed.push({ kind: "file", name, bytes });
    } else {
      return null;
    }
  }
  return parsed;
}

/** The tokens the app draws its own screens with, by the name the app reads. */
export const APPEARANCE_TOKENS = {
  app: "--color-wv-app",
  rail: "--color-wv-rail",
  chrome: "--color-wv-chrome",
  list: "--color-wv-list",
  section: "--color-wv-section",
  hairline: "--color-wv-hairline",
  lineStrong: "--color-wv-line-strong",
  fg: "--color-wv-fg",
  muted: "--color-wv-muted",
  accent: "--color-wv-accent",
  onAccent: "--color-wv-on-accent",
  ok: "--color-wv-ok",
  warn: "--color-wv-warn",
  error: "--color-wv-error",
} as const;

export type AppearanceColors = Record<keyof typeof APPEARANCE_TOKENS, string>;

const HEX = /^#[0-9a-f]{6}$/;

/** How bright an `#rrggbb` colour looks, 0 to 255. */
function brightness(hex: string): number {
  const channel = (at: number) => Number.parseInt(hex.slice(at, at + 2), 16);
  return 0.299 * channel(1) + 0.587 * channel(3) + 0.114 * channel(5);
}

/**
 * The appearance message, from a resolver that turns a CSS colour expression
 * into `#rrggbb` as the page draws it. Null while any colour fails to resolve.
 */
export function appearanceMessage(
  resolve: (expression: string) => string | null,
): { type: "appearance"; dark: boolean; colors: AppearanceColors } | null {
  const colors = {} as AppearanceColors;
  for (const [name, token] of Object.entries(APPEARANCE_TOKENS)) {
    const value = resolve(`var(${token})`);
    if (value === null || !HEX.test(value)) return null;
    colors[name as keyof AppearanceColors] = value;
  }
  // Dark is lighter text on a darker page. Asking CSS for the scheme outright
  // (`light-dark()`) needs a newer WebView than the rest of the page does.
  return {
    type: "appearance",
    dark: brightness(colors.fg) > brightness(colors.app),
    colors,
  };
}

/**
 * The appearance message as the document draws it now: each colour is resolved
 * in its own cascade (palette, mode, accent) and painted to read back its
 * pixel, so whatever form the computed value takes, the app gets `#rrggbb`.
 */
export function drawnAppearance() {
  const probe = document.createElement("span");
  probe.hidden = true;
  document.documentElement.appendChild(probe);
  const canvas = document.createElement("canvas");
  canvas.width = 1;
  canvas.height = 1;
  const context = canvas.getContext("2d", { willReadFrequently: true });
  const hex = (value: number) => value.toString(16).padStart(2, "0");
  try {
    return appearanceMessage((expression) => {
      probe.style.color = expression;
      const computed = getComputedStyle(probe).color;
      if (!context || computed === "") return null;
      context.clearRect(0, 0, 1, 1);
      context.fillStyle = computed;
      context.fillRect(0, 0, 1, 1);
      const [red, green, blue] = context.getImageData(0, 0, 1, 1).data;
      return `#${hex(red!)}${hex(green!)}${hex(blue!)}`;
    });
  } finally {
    probe.remove();
  }
}

/** Calls `changed` when the document may be drawn in other colours. */
export function subscribeDrawnAppearance(changed: () => void): () => void {
  const system = window.matchMedia("(prefers-color-scheme: dark)");
  const unsubscribe = subscribeAppearance(changed);
  system.addEventListener("change", changed);
  return () => {
    unsubscribe();
    system.removeEventListener("change", changed);
  };
}

/*
 * Open items wait here until Downloads can show them in its Add dialog. The
 * desktop apps' bridge hands its items here too.
 */

/** How much may wait for the Add dialog: four full hand-overs. */
export const PENDING_MAX_ITEMS = 4 * OPEN_MAX_ITEMS;
export const PENDING_MAX_BYTES = 4 * OPEN_MAX_BYTES;

let pending: OpenItem[] = [];
let pendingBytes = 0;
let refusedHandOvers = 0;
const pendingListeners = new Set<() => void>();

function notifyPending() {
  for (const listener of pendingListeners) listener();
}

function heldBytes(item: OpenItem): number {
  return item.kind === "file" ? item.bytes.byteLength : item.uri.length;
}

/**
 * Adds handed-over items to what waits for the Add dialog. Items that would
 * pass what may wait are refused together, and counted.
 */
export function queueOpenItems(items: readonly OpenItem[]) {
  if (items.length === 0) return;
  const bytes = items.reduce((total, item) => total + heldBytes(item), 0);
  if (
    pending.length + items.length > PENDING_MAX_ITEMS ||
    pendingBytes + bytes > PENDING_MAX_BYTES
  ) {
    refusedHandOvers += 1;
  } else {
    pending = [...pending, ...items];
    pendingBytes += bytes;
  }
  notifyPending();
}

export function subscribeAndroidOpen(listener: () => void): () => void {
  pendingListeners.add(listener);
  return () => {
    pendingListeners.delete(listener);
  };
}

/** How many items are waiting. */
export function androidOpenPending(): number {
  return pending.length;
}

/** How many hand-overs were refused because too much was waiting. */
export function androidOpenRefused(): number {
  return refusedHandOvers;
}

/**
 * Takes what one Add dialog can hold: every waiting file and the first waiting
 * link, since the dialog's link field takes one. A further link stays waiting
 * for the next time the dialog opens.
 */
export function takeAndroidOpen(): { files: File[]; link: string | null } {
  const files = pending.flatMap((item) =>
    item.kind === "file"
      ? [new File([item.bytes as Uint8Array<ArrayBuffer>], item.name)]
      : [],
  );
  const linkIndex = pending.findIndex((item) => item.kind === "link");
  const link = linkIndex < 0 ? null : (pending[linkIndex] as { uri: string });
  pending = pending.filter(
    (item, index) => item.kind === "link" && index !== linkIndex,
  );
  pendingBytes = pending.reduce((total, item) => total + heldBytes(item), 0);
  notifyPending();
  return { files, link: link?.uri ?? null };
}

/* The connection to the app. */

let host: AndroidHostObject | null = null;
let form: AndroidForm | null = null;

/** The app's device class while the page runs inside it, otherwise null. */
export function androidApp(): AndroidForm | null {
  return form;
}

function post(message: object) {
  try {
    host?.postMessage(JSON.stringify(message));
  } catch {
    // The app has gone; nothing on the page depends on the answer.
  }
}

/** How much of a file goes to the app in one message. */
export const SAVE_CHUNK_BYTES = 192 * 1024;

const waiting = new Map<number, (answer: AppAnswer) => void>();
const waitingForAddress = new Map<number, (address: string | null) => void>();
let lastRequest = 0;

interface AppAnswer {
  ok: boolean;
  message: string;
}

/**
 * The app's answer to a request that carried an id, a part of a file to save
 * or a file to open, or null for anything else.
 */
export function parseAppAnswer(
  raw: unknown,
): (AppAnswer & { id: number }) | null {
  if (typeof raw !== "string" || raw.length > 4096) return null;
  try {
    const record = JSON.parse(raw) as Record<string, unknown> | null;
    if (
      (record?.type !== "saved" && record?.type !== "opened") ||
      typeof record.id !== "number"
    )
      return null;
    return {
      id: record.id,
      ok: record.ok === true,
      message: typeof record.message === "string" ? record.message : "",
    };
  } catch {
    return null;
  }
}

/**
 * The app's answer to a request for the device's address on the local network:
 * the address, or null while it is on none. Null for any other message.
 */
export function parseLanAddress(
  raw: unknown,
): { id: number; address: string | null } | null {
  if (typeof raw !== "string" || raw.length > 4096) return null;
  try {
    const record = JSON.parse(raw) as Record<string, unknown> | null;
    if (record?.type !== "lanAddress" || typeof record.id !== "number")
      return null;
    const { address } = record;
    return {
      id: record.id,
      address:
        typeof address === "string" && isIpv4Address(address) ? address : null,
    };
  } catch {
    return null;
  }
}

function isIpv4Address(text: string): boolean {
  const parts = text.split(".");
  return (
    parts.length === 4 &&
    parts.every((part) => /^(0|[1-9]\d{0,2})$/.test(part) && Number(part) < 256)
  );
}

function base64Of(bytes: Uint8Array): string {
  let binary = "";
  for (let at = 0; at < bytes.length; at += 0x8000)
    binary += String.fromCharCode(...bytes.subarray(at, at + 0x8000));
  return btoa(binary);
}

/**
 * Has the app write a file the page made into the device's downloads, which a
 * WebView cannot do from a page's own data. Each part waits for the app's
 * answer to the one before. Rejects with the app's words when it fails.
 */
export async function saveWithAndroid(blob: Blob, name: string) {
  lastRequest += 1;
  const id = lastRequest;
  try {
    for (let at = 0; at === 0 || at < blob.size; at += SAVE_CHUNK_BYTES) {
      const part = blob.slice(at, at + SAVE_CHUNK_BYTES);
      const base64 = base64Of(new Uint8Array(await part.arrayBuffer()));
      const answered = new Promise<AppAnswer>((resolve) => {
        waiting.set(id, resolve);
      });
      post({
        type: "save",
        id,
        // The first part opens the file; the name is what marks it.
        ...(at === 0 ? { name, mime: blob.type } : {}),
        base64,
        last: at + SAVE_CHUNK_BYTES >= blob.size,
      });
      const answer = await answered;
      if (!answer.ok) throw new Error(answer.message);
    }
  } finally {
    waiting.delete(id);
  }
}

/**
 * Has the app show a downloaded file in another app, such as a video player.
 * `path` is the file's full path as the server lists it. Rejects with the
 * app's words when the file is gone or nothing on the device opens it.
 */
export async function openWithAndroid(path: string) {
  lastRequest += 1;
  const id = lastRequest;
  try {
    const answered = new Promise<AppAnswer>((resolve) => {
      waiting.set(id, resolve);
    });
    post({ type: "openFile", id, path });
    const answer = await answered;
    if (!answer.ok) throw new Error(answer.message);
  } finally {
    waiting.delete(id);
  }
}

/**
 * Asks the app for the device's IPv4 address on the local network. Null while
 * the device is on none, and in any other browser.
 */
export function lanAddress(): Promise<string | null> {
  if (host === null) return Promise.resolve(null);
  lastRequest += 1;
  const id = lastRequest;
  return new Promise((resolve) => {
    waitingForAddress.set(id, resolve);
    post({ type: "lanAddress", id });
  });
}

/** Asks the app to show its own Device screen. */
export function openAndroidDevice() {
  post({ type: "openDevice" });
}

/**
 * Connects to the app when the page runs inside it. Safe to call in any
 * browser: without the user agent suffix and the app's object it does nothing.
 */
export function startAndroidBridge(
  target: Window & { weaverAndroid?: AndroidHostObject } = window,
) {
  const detected = androidFormOf(target.navigator.userAgent);
  const object = target.weaverAndroid;
  if (
    detected === null ||
    host !== null ||
    typeof object?.postMessage !== "function"
  )
    return;
  host = object;
  form = detected;
  document.documentElement.dataset.weaverAndroid = detected;

  const receive = (event: HostEvent) => {
    const answer = parseAppAnswer(event.data);
    if (answer !== null) {
      waiting.get(answer.id)?.(answer);
      return;
    }
    const lan = parseLanAddress(event.data);
    if (lan !== null) {
      waitingForAddress.get(lan.id)?.(lan.address);
      waitingForAddress.delete(lan.id);
      return;
    }
    const items = parseOpenMessage(event.data);
    if (items !== null) queueOpenItems(items);
  };
  if (typeof object.addEventListener === "function")
    object.addEventListener("message", receive);
  else object.onmessage = receive;

  post({ type: "hello" });

  // The app keeps the palette apart for the system's light and dark, so what
  // it was told under the other scheme is not sent yet under this one.
  const system = target.matchMedia("(prefers-color-scheme: dark)");
  let last = "";
  const sendAppearance = () => {
    const message = drawnAppearance();
    if (message === null) return;
    const text = `${system.matches} ${JSON.stringify(message)}`;
    if (text === last) return;
    last = text;
    post(message);
  };
  sendAppearance();
  subscribeAppearance(sendAppearance);
  system.addEventListener("change", sendAppearance);
}
