// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * Pairing another device with the Android app: the code as it is typed and
 * shown, the address the TV shows, and what a try at a code comes to.
 */

/** Characters in a pairing code, as the server draws it. */
export const PAIR_CODE_CHARACTERS = 6;

const PAIR_CODE_GROUP = PAIR_CODE_CHARACTERS / 2;

/** The code as displayed, `K7P-2XQ`. */
export const PAIR_CODE_DISPLAY_LENGTH = PAIR_CODE_CHARACTERS + 1;

/** How long a code is good for, which the bar under it counts down. */
export const PAIR_CODE_LIFETIME_MS = 5 * 60 * 1000;

/** What was typed or handed over, without its dash and in capitals. */
function characters(input: string): string {
  return input
    .toUpperCase()
    .replace(/[^A-Z0-9]/g, "")
    .slice(0, PAIR_CODE_CHARACTERS);
}

/** Formats a code field as it is typed in: capitals, three and three. */
export function formatPairCode(input: string): string {
  const typed = characters(input);
  return typed.length > PAIR_CODE_GROUP
    ? `${typed.slice(0, PAIR_CODE_GROUP)}-${typed.slice(PAIR_CODE_GROUP)}`
    : typed;
}

export function isWholePairCode(input: string): boolean {
  return characters(input).length === PAIR_CODE_CHARACTERS;
}

/** Where another device on the network opens this server. */
export function serverAddress(lanAddress: string, port: string): string {
  return port === "" ? `http://${lanAddress}` : `http://${lanAddress}:${port}`;
}

/** What the QR code says: the pair page, with the code in its fragment. */
export function pairLink(address: string, code: string): string {
  return `${address}/pair#pair=${code}`;
}

/** Seconds left until `until`, never less than none. */
export function secondsLeft(until: number, now: number): number {
  return Math.max(0, Math.ceil((until - now) / 1000));
}

/** `3:52`. */
export function formatCountdown(seconds: number): string {
  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}`;
}

/** Why a code did not pair this device. */
export type PairProblem =
  | { kind: "wrong" }
  | { kind: "paused"; until: number }
  | { kind: "closed" }
  | { kind: "off" }
  | { kind: "full" }
  | { kind: "failed" }
  | { kind: "unreachable" };

export type PairOutcome = { ok: true } | { ok: false; problem: PairProblem };

const PAUSE_WHEN_UNSAID_SECONDS = 60;

/** The problem a refusal names by its code. */
export function pairProblemOf(payload: unknown, now: number): PairProblem {
  const { code, retryAfterSeconds } = (payload ?? {}) as {
    code?: unknown;
    retryAfterSeconds?: unknown;
  };
  switch (code) {
    case "PAIR_CODE_WRONG":
      return { kind: "wrong" };
    case "PAIRING_PAUSED": {
      const seconds =
        typeof retryAfterSeconds === "number" && retryAfterSeconds > 0
          ? retryAfterSeconds
          : PAUSE_WHEN_UNSAID_SECONDS;
      return { kind: "paused", until: now + seconds * 1000 };
    }
    case "PAIRING_CLOSED":
      return { kind: "closed" };
    case "OTHER_DEVICES_OFF":
    case "OTHER_DEVICES_UNAVAILABLE":
      return { kind: "off" };
    case "PAIRED_DEVICES_FULL":
      return { kind: "full" };
    default:
      return { kind: "failed" };
  }
}

/** Sends a code to the server, which answers a right one with this device's cookie. */
export async function sendPairCode(
  code: string,
  baseUri: string,
): Promise<PairOutcome> {
  let response: Response;
  try {
    response = await fetch(new URL("api/pair", baseUri).href, {
      method: "POST",
      credentials: "include",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ code: characters(code) }),
    });
  } catch {
    return { ok: false, problem: { kind: "unreachable" } };
  }
  if (response.ok) return { ok: true };
  const payload: unknown = await response.json().catch(() => null);
  return { ok: false, problem: pairProblemOf(payload, Date.now()) };
}

/** What the TV shows in the pairing column. */
export type PairingView =
  | { kind: "waiting" }
  | { kind: "noNetwork" }
  | { kind: "failed" }
  | { kind: "paused"; address: string; until: number }
  | { kind: "open"; address: string; code: string; expiresAt: number };

export interface PairingAnswer {
  code: string | null;
  expiresAt: number | null;
  pausedUntil: number | null;
}

/**
 * The pairing column from what is known: `address` is undefined until the app
 * has said, and null when the device is on no network.
 */
export function pairingView(
  address: string | null | undefined,
  answer: PairingAnswer | null,
  failed: boolean,
): PairingView {
  if (address === undefined) return { kind: "waiting" };
  if (address === null) return { kind: "noNetwork" };
  if (failed) return { kind: "failed" };
  if (answer === null) return { kind: "waiting" };
  if (answer.pausedUntil !== null)
    return { kind: "paused", address, until: answer.pausedUntil };
  if (answer.code !== null && answer.expiresAt !== null)
    return {
      kind: "open",
      address,
      code: answer.code,
      expiresAt: answer.expiresAt,
    };
  return { kind: "failed" };
}

/** What kind of device is paired, as the server tells them apart. */
export type PairedDevicePlatform =
  | "ANDROID_PHONE"
  | "ANDROID_TABLET"
  | "IPHONE"
  | "IPAD"
  | "MAC"
  | "WINDOWS"
  | "LINUX"
  | "OTHER";

export const PLATFORM_LABELS: Record<PairedDevicePlatform, string> = {
  ANDROID_PHONE: "next.devices.platform.androidPhone",
  ANDROID_TABLET: "next.devices.platform.androidTablet",
  IPHONE: "next.devices.platform.iphone",
  IPAD: "next.devices.platform.ipad",
  MAC: "next.devices.platform.mac",
  WINDOWS: "next.devices.platform.windows",
  LINUX: "next.devices.platform.linux",
  OTHER: "next.devices.platform.other",
};

/** When a device was last here: today with the time, yesterday, or the day. */
export function seenLabel(
  t: (key: string) => string,
  epochMs: number,
  now: number,
): string {
  const midnight = (at: number) => {
    const day = new Date(at);
    return new Date(day.getFullYear(), day.getMonth(), day.getDate()).getTime();
  };
  const daysBack = Math.round((midnight(now) - midnight(epochMs)) / 86_400_000);
  const seen = new Date(epochMs);
  if (daysBack <= 0) {
    const time = seen.toLocaleTimeString([], {
      hour: "numeric",
      minute: "2-digit",
    });
    return `${t("next.day.today")} ${time}`;
  }
  if (daysBack === 1) return t("next.day.yesterday");
  return seen.toLocaleDateString([], {
    day: "numeric",
    month: "short",
    ...(seen.getFullYear() === new Date(now).getFullYear()
      ? {}
      : { year: "numeric" }),
  });
}
