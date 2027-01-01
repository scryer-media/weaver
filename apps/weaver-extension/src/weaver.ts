// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Link, LocalItems, Store } from "./store.ts";

/** Calls to the linked Weaver, and the tokens they are made with. */

/** The refusals this extension acts on, or words. Any other is `unknown`. */
export type WireCode =
  /** The link's token is spent or was never one. */
  | "invalidGrant"
  | "invalidClient"
  | "accessDenied"
  | "forbidden"
  | "otherDevicesOff"
  | "torrentsOff"
  | "duplicateBlocked"
  | "invalidInput"
  | "tooLarge"
  | "unknown";

/** The one reading of a code as Weaver writes it. */
export function toWireCode(value: unknown): WireCode {
  switch (value) {
    case "invalid_grant":
      return "invalidGrant";
    case "invalid_client":
      return "invalidClient";
    case "access_denied":
      return "accessDenied";
    case "FORBIDDEN":
      return "forbidden";
    case "OTHER_DEVICES_OFF":
      return "otherDevicesOff";
    case "TORRENTS_DISABLED":
      return "torrentsOff";
    case "DUPLICATE_BLOCKED":
      return "duplicateBlocked";
    case "INVALID_INPUT":
      return "invalidInput";
    case "UPLOAD_TOO_LARGE":
    case "REQUEST_TOO_LARGE":
      return "tooLarge";
    default:
      return "unknown";
  }
}

/** Whether a token refused with `code` can never be used again. */
function endsLink(code: WireCode): boolean {
  switch (code) {
    case "invalidGrant":
    case "invalidClient":
      return true;
    case "accessDenied":
    case "forbidden":
    case "otherDevicesOff":
    case "torrentsOff":
    case "duplicateBlocked":
    case "invalidInput":
    case "tooLarge":
    case "unknown":
      return false;
  }
}

export type NoAnswer = "timedOut" | "unreachable" | "unreadable";

export type Failure =
  | { kind: "notLinked" }
  /** Weaver no longer takes this link; it is forgotten here. */
  | { kind: "linkEnded" }
  | { kind: "refused"; code: WireCode }
  | { kind: "noAnswer"; cause: NoAnswer };

export type Answer<T> = { kind: "ok"; data: T } | Failure;

export type Fetch = (url: string, init: RequestInit) => Promise<Response>;

/** Why a fetch, or the reading of its answer, threw. */
export function fetchFault(error: unknown): NoAnswer {
  if (error instanceof SyntaxError) return "unreadable";
  return error instanceof DOMException && error.name === "TimeoutError"
    ? "timedOut"
    : "unreachable";
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export interface Reply {
  status: number;
  body: unknown;
}

/** One request to Weaver. No cookie goes with it, and no redirect is taken. */
export async function ask(
  fetch: Fetch,
  url: string,
  init: RequestInit,
  timeoutMs: number,
): Promise<
  { kind: "ok"; data: Reply } | { kind: "noAnswer"; cause: NoAnswer }
> {
  try {
    const response = await fetch(url, {
      ...init,
      credentials: "omit",
      cache: "no-store",
      redirect: "error",
      signal: AbortSignal.timeout(timeoutMs),
    });
    const text = await response.text();
    const body: unknown = text === "" ? null : JSON.parse(text);
    return { kind: "ok", data: { status: response.status, body } };
  } catch (error) {
    return { kind: "noAnswer", cause: fetchFault(error) };
  }
}

export interface Tokens {
  accessToken: string;
  refreshToken: string;
  expiresInMs: number;
  scope: string;
}

export function readTokens(body: unknown): Tokens | null {
  if (!isRecord(body)) return null;
  const { access_token, refresh_token, expires_in, scope } = body;
  return typeof access_token === "string" &&
    typeof refresh_token === "string" &&
    typeof expires_in === "number" &&
    typeof scope === "string"
    ? {
        accessToken: access_token,
        refreshToken: refresh_token,
        expiresInMs: expires_in * 1000,
        scope,
      }
    : null;
}

export const TOKEN_TIMEOUT_MS = 15_000;
const CALL_TIMEOUT_MS = 15_000;
/** Renewed this long before it ends, so that it does not end on the way. */
const EXPIRY_MARGIN_MS = 30_000;

type TokenAnswer = { kind: "ok"; data: Link } | Failure;

export interface ClientParts {
  fetch: Fetch;
  now: () => number;
  local: Store<LocalItems>;
}

export class WeaverClient {
  readonly #parts: ClientParts;
  #renewing: Promise<TokenAnswer> | null = null;

  constructor(parts: ClientParts) {
    this.#parts = parts;
  }

  async call<T>(
    query: string,
    variables: Record<string, unknown> = {},
    timeoutMs = CALL_TIMEOUT_MS,
  ): Promise<Answer<T>> {
    const held = await this.#parts.local.get("link");
    if (held === null) return { kind: "notLinked" };
    const due = held.expiresAt - EXPIRY_MARGIN_MS <= this.#parts.now();
    const first: TokenAnswer = due
      ? await this.#renew(held.accessToken)
      : { kind: "ok", data: held };
    if (first.kind !== "ok") return first;
    const reply = await this.#post(first.data, query, variables, timeoutMs);
    if (reply.kind !== "ok") return reply;
    if (reply.data.status !== 401) return readAnswer<T>(reply.data);
    // Refused before it ran, so asking again repeats nothing.
    const second = await this.#renew(first.data.accessToken);
    if (second.kind !== "ok") return second;
    const again = await this.#post(second.data, query, variables, timeoutMs);
    return again.kind === "ok" ? readAnswer<T>(again.data) : again;
  }

  /** Ends the link at Weaver. True when Weaver said that it did. */
  async revoke(): Promise<boolean> {
    // A renewal on its way would leave a token that nobody holds.
    await this.#renewing;
    const link = await this.#parts.local.get("link");
    if (link === null) return true;
    const reply = await ask(
      this.#parts.fetch,
      link.revocationEndpoint,
      form({ client_id: link.clientId, token: link.refreshToken }),
      TOKEN_TIMEOUT_MS,
    );
    return reply.kind === "ok" && reply.data.status === 200;
  }

  #post(
    link: Link,
    query: string,
    variables: Record<string, unknown>,
    timeoutMs: number,
  ) {
    return ask(
      this.#parts.fetch,
      `${link.base}/graphql`,
      {
        method: "POST",
        headers: {
          Authorization: `Bearer ${link.accessToken}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({ query, variables }),
      },
      timeoutMs,
    );
  }

  // One at a time: a refresh token used twice ends the link.
  #renew(refused: string): Promise<TokenAnswer> {
    this.#renewing ??= this.#rotate(refused).finally(() => {
      this.#renewing = null;
    });
    return this.#renewing;
  }

  async #rotate(refused: string): Promise<TokenAnswer> {
    const { fetch, local, now } = this.#parts;
    const link = await local.get("link");
    if (link === null) return { kind: "notLinked" };
    // Renewed already, while this call was on its way.
    if (link.accessToken !== refused) return { kind: "ok", data: link };
    const reply = await ask(
      fetch,
      link.tokenEndpoint,
      form({
        grant_type: "refresh_token",
        client_id: link.clientId,
        refresh_token: link.refreshToken,
      }),
      TOKEN_TIMEOUT_MS,
    );
    if (reply.kind !== "ok") return reply;
    const { status, body } = reply.data;
    const still = await local.get("link");
    // Unlinked, or linked anew, in the meantime.
    if (still?.refreshToken !== link.refreshToken) return { kind: "notLinked" };
    const tokens = status === 200 ? readTokens(body) : null;
    if (tokens !== null) {
      const renewed: Link = {
        ...link,
        accessToken: tokens.accessToken,
        refreshToken: tokens.refreshToken,
        expiresAt: now() + tokens.expiresInMs,
      };
      // One write takes the old pair's place; none is used before it is kept.
      await local.set({ link: renewed });
      return { kind: "ok", data: renewed };
    }
    const code = toWireCode(isRecord(body) ? (body.error ?? body.code) : null);
    if (endsLink(code)) {
      await local.set({ linkEnded: true });
      await local.remove("link");
      return { kind: "linkEnded" };
    }
    return status === 200
      ? { kind: "noAnswer", cause: "unreadable" }
      : { kind: "refused", code };
  }
}

export function form(fields: Record<string, string>): RequestInit {
  return {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams(fields).toString(),
  };
}

function readAnswer<T>({ status, body }: Reply): Answer<T> {
  if (!isRecord(body)) return { kind: "noAnswer", cause: "unreadable" };
  if (Array.isArray(body.errors) && body.errors.length > 0) {
    const first: unknown = body.errors[0];
    const extensions = isRecord(first) ? first.extensions : null;
    const code = isRecord(extensions) ? extensions.code : null;
    return { kind: "refused", code: toWireCode(code) };
  }
  if (status !== 200) return { kind: "refused", code: toWireCode(body.code) };
  // The documents and their result types are written side by side.
  return isRecord(body.data)
    ? { kind: "ok", data: body.data as T }
    : { kind: "noAnswer", cause: "unreadable" };
}
