// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";

/**
 * An app asking to be linked, as the browser sees it: what the address asks
 * for, and the codes Weaver refuses with.
 */

/** What the page's address asks for; a part the address lacks is null. */
export interface AuthorizationRequest {
  responseType: string | null;
  clientId: string | null;
  redirectUri: string | null;
  scope: string | null;
  state: string | null;
  codeChallenge: string | null;
  codeChallengeMethod: string | null;
}

export function readAuthorizationRequest(search: string): AuthorizationRequest {
  const params = new URLSearchParams(search);
  return {
    responseType: params.get("response_type"),
    clientId: params.get("client_id"),
    redirectUri: params.get("redirect_uri"),
    scope: params.get("scope"),
    state: params.get("state"),
    codeChallenge: params.get("code_challenge"),
    codeChallengeMethod: params.get("code_challenge_method"),
  };
}

/** The host the browser would go to, port included. */
export function redirectHost(redirectUri: string | null): string {
  return redirectUri !== null && URL.canParse(redirectUri)
    ? new URL(redirectUri).host
    : "";
}

const ACCESS_LABELS = {
  read: "next.security.scope.read",
  control: "next.security.scope.control",
  admin: "next.security.scope.admin",
} as const;

const ACCESS_NAMES = {
  read: "next.devices.scope.read",
  control: "next.devices.scope.control",
  admin: "next.devices.scope.admin",
} as const;

function isAccessLevel(scope: string): scope is keyof typeof ACCESS_LABELS {
  return Object.hasOwn(ACCESS_LABELS, scope);
}

/** The access asked for; one Weaver does not have is shown as it was asked. */
export function accessLabel(t: Translate, scope: string | null): string {
  if (scope === null) return "—";
  const level = scope.toLowerCase();
  return isAccessLevel(level) ? t(ACCESS_LABELS[level]) : scope;
}

/** The same access in one word, where a row has no room for more. */
export function accessName(t: Translate, scope: string): string {
  const level = scope.toLowerCase();
  return isAccessLevel(level) ? t(ACCESS_NAMES[level]) : scope;
}

const PROBLEMS = {
  OAUTH_CLIENT_UNKNOWN: "next.oauth.unknownApp",
  OAUTH_REDIRECT_MISMATCH: "next.oauth.addressMismatch",
  invalid_client: "next.oauth.unknownApp",
  invalid_redirect_uri: "next.oauth.addressMismatch",
} as const;

function isProblem(code: unknown): code is keyof typeof PROBLEMS {
  return typeof code === "string" && Object.hasOwn(PROBLEMS, code);
}

/** Why an app cannot be answered, from the code of the refusal. */
export function oauthProblemText(t: Translate, code: unknown): string {
  return t(isProblem(code) ? PROBLEMS[code] : "next.oauth.failed");
}

export type Decision =
  | { kind: "answered"; redirectUri: string }
  | { kind: "password" }
  | { kind: "refused"; code: unknown };

/** Give Weaver the operator's answer; it says where the browser goes next. */
export async function sendDecision(
  request: AuthorizationRequest,
  approved: boolean,
  headers: Record<string, string>,
): Promise<Decision> {
  try {
    const response = await fetch(
      new URL("oauth/authorize/decision", document.baseURI),
      {
        method: "POST",
        headers: { "Content-Type": "application/json", ...headers },
        credentials: "include",
        body: JSON.stringify({ ...request, approved }),
      },
    );
    if (response.status === 428) return { kind: "password" };
    const answer = (await response.json()) as {
      redirectUri?: string;
      error?: string;
    };
    return response.ok && typeof answer.redirectUri === "string"
      ? { kind: "answered", redirectUri: answer.redirectUri }
      : { kind: "refused", code: answer.error };
  } catch {
    return { kind: "refused", code: null };
  }
}
