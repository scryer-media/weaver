// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { WeaverAddress } from "./address.ts";
import { randomText, s256Challenge } from "./pkce.ts";
import type { Link } from "./store.ts";
import {
  ask,
  form,
  isRecord,
  readTokens,
  TOKEN_TIMEOUT_MS,
  toWireCode,
  type Fetch,
  type NoAnswer,
  type WireCode,
} from "./weaver.ts";

/** Linking to a Weaver: the authorization code flow with PKCE. */

/** Reading and changing I2P browsing needs it; sending needs less. */
const SCOPE = "admin";

export type LinkRefusal =
  | { reason: "notWeaver" }
  | { reason: "addressMismatch" }
  | { reason: "cancelled" }
  | { reason: "noAnswer"; cause: NoAnswer }
  /** The page ended on an answer to some other request. */
  | { reason: "notOurAnswer" }
  | { reason: "refused"; code: WireCode };

export type Linked =
  { kind: "ok"; link: Link } | { kind: "no"; why: LinkRefusal };

export interface LinkParts {
  fetch: Fetch;
  now: () => number;
  clientName: string;
  redirectUri: string;
  /** Shows the page, and gives the address it ends on. Null when closed. */
  authorize: (url: string) => Promise<string | null>;
}

interface Endpoints {
  authorization: string;
  token: string;
  revocation: string;
  registration: string;
}

const no = (why: LinkRefusal): Linked => ({ kind: "no", why });

/**
 * The endpoints of the Weaver at `address`. They must be its own: the code
 * and the tokens go nowhere but the address the operator typed.
 */
export function readMetadata(
  body: unknown,
  address: WeaverAddress,
): Endpoints | "notWeaver" | "addressMismatch" {
  if (!isRecord(body) || typeof body.issuer !== "string") return "notWeaver";
  if (body.issuer !== address.base) return "addressMismatch";
  const own = (value: unknown) =>
    typeof value === "string" && value.startsWith(`${address.base}/`)
      ? value
      : null;
  const authorization = own(body.authorization_endpoint);
  const token = own(body.token_endpoint);
  const revocation = own(body.revocation_endpoint);
  const registration = own(body.registration_endpoint);
  return authorization === null ||
    token === null ||
    revocation === null ||
    registration === null
    ? "notWeaver"
    : { authorization, token, revocation, registration };
}

/** The code in the address the page ended on, when it answers this request. */
export function readRedirect(
  ended: string,
  redirectUri: string,
  state: string,
): { code: string } | LinkRefusal {
  const params = ended.startsWith(redirectUri)
    ? new URL(ended).searchParams
    : null;
  if (params === null || params.get("state") !== state) {
    return { reason: "notOurAnswer" };
  }
  const error = params.get("error");
  const code = params.get("code");
  if (error === null && code !== null) return { code };
  const refusal = toWireCode(error);
  return refusal === "accessDenied"
    ? { reason: "cancelled" }
    : { reason: "refused", code: refusal };
}

export async function linkWeaver(
  address: WeaverAddress,
  parts: LinkParts,
): Promise<Linked> {
  const { fetch, redirectUri } = parts;
  // The base path comes after the well-known one (RFC 8414).
  const found = await ask(
    fetch,
    `${address.origin}/.well-known/oauth-authorization-server${address.basePath}`,
    { method: "GET" },
    TOKEN_TIMEOUT_MS,
  );
  if (found.kind !== "ok") {
    return found.cause === "unreadable"
      ? no({ reason: "notWeaver" })
      : no({ reason: "noAnswer", cause: found.cause });
  }
  const endpoints = readMetadata(found.data.body, address);
  if (endpoints === "notWeaver" || endpoints === "addressMismatch") {
    return no({ reason: endpoints });
  }

  const registered = await ask(
    fetch,
    endpoints.registration,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        client_name: parts.clientName,
        redirect_uris: [redirectUri],
        software_id: "weaver-extension",
        token_endpoint_auth_method: "none",
        grant_types: ["authorization_code", "refresh_token"],
        response_types: ["code"],
      }),
    },
    TOKEN_TIMEOUT_MS,
  );
  if (registered.kind !== "ok") {
    return no({ reason: "noAnswer", cause: registered.cause });
  }
  const client = isRecord(registered.data.body) ? registered.data.body : {};
  const clientId = client.client_id;
  if (registered.data.status !== 201 || typeof clientId !== "string") {
    return no({
      reason: "refused",
      code: toWireCode(client.error ?? client.code),
    });
  }

  const verifier = randomText();
  const state = randomText();
  const page = new URL(endpoints.authorization);
  page.search = new URLSearchParams({
    response_type: "code",
    client_id: clientId,
    redirect_uri: redirectUri,
    scope: SCOPE,
    state,
    code_challenge: await s256Challenge(verifier),
    code_challenge_method: "S256",
  }).toString();
  const ended = await parts.authorize(page.href);
  if (ended === null) return no({ reason: "cancelled" });
  const answered = readRedirect(ended, redirectUri, state);
  if ("reason" in answered) return no(answered);

  const issued = await ask(
    fetch,
    endpoints.token,
    form({
      grant_type: "authorization_code",
      client_id: clientId,
      code: answered.code,
      redirect_uri: redirectUri,
      code_verifier: verifier,
    }),
    TOKEN_TIMEOUT_MS,
  );
  if (issued.kind !== "ok") {
    return no({ reason: "noAnswer", cause: issued.cause });
  }
  const tokens = readTokens(issued.data.body);
  if (issued.data.status !== 200 || tokens === null) {
    const body = isRecord(issued.data.body) ? issued.data.body : {};
    return no({ reason: "refused", code: toWireCode(body.error ?? body.code) });
  }
  return {
    kind: "ok",
    link: {
      base: address.base,
      tokenEndpoint: endpoints.token,
      revocationEndpoint: endpoints.revocation,
      clientId,
      accessToken: tokens.accessToken,
      refreshToken: tokens.refreshToken,
      expiresAt: parts.now() + tokens.expiresInMs,
    },
  };
}
