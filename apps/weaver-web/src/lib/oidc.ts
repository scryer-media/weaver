// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { AndroidForm } from "@/lib/android-bridge";
import type { Translate } from "@/lib/context/translate-context";

/**
 * Single sign-on as the browser sees it: the addresses it uses, and the reason
 * codes Weaver answers with.
 */

/** Every reason Weaver gives for a sign-in, a test or a save that failed. */
export const OIDC_REASONS = [
  "SIGN_IN_NOT_AVAILABLE",
  "SIGN_IN_REQUEST_REFUSED",
  "SIGN_IN_EXPIRED",
  "SIGN_IN_PROVIDER_CHANGED",
  "SIGN_IN_ACCOUNT_NOT_ALLOWED",
  "SIGN_IN_GROUP_REQUIRED",
  "SIGN_IN_GROUPS_MISSING",
  "SIGN_IN_GROUPS_MALFORMED",
  "SIGN_IN_GROUPS_TOO_MANY",
  "SIGN_IN_REAUTH_REQUIRED",
  "SIGN_IN_SESSION_ENDED",
  "SIGN_IN_RATE_LIMITED",
  "SIGN_IN_FAILED",
  "OIDC_NAME_INVALID",
  "OIDC_SETTING_TOO_LONG",
  "OIDC_GATE_REQUIRED",
  "OIDC_SESSION_REQUIRED",
  "OIDC_ISSUER_INVALID",
  "OAUTH_CLIENT_ID_INVALID",
  "OAUTH_CLIENT_SECRET_INVALID",
  "OAUTH_REDIRECT_URI_INVALID",
  "OAUTH_SCOPE_INVALID",
  "OIDC_GROUPS_CLAIM_NAME_INVALID",
  "OAUTH_CA_CERTIFICATE_INVALID",
  "OAUTH_PROVIDER_UNREACHABLE",
  "OAUTH_PROVIDER_TIMEOUT",
  "OAUTH_PROVIDER_TLS",
  "OAUTH_PROVIDER_ADDRESS_REFUSED",
  "OAUTH_PROVIDER_UNAVAILABLE",
  "OAUTH_PROVIDER_HTTP_STATUS",
  "OAUTH_RESPONSE_TOO_LARGE",
  "OAUTH_RESPONSE_MALFORMED",
  "OIDC_DISCOVERY_INVALID",
  "OIDC_DISCOVERY_ISSUER_MISMATCH",
  "OIDC_DISCOVERY_UNSUPPORTED",
  "OIDC_JWKS_INVALID",
  "OIDC_KEY_UNKNOWN",
  "OAUTH_CALLBACK_MALFORMED",
  "OAUTH_STATE_MISMATCH",
  "OAUTH_ISS_PARAMETER_MISSING",
  "OAUTH_ISS_PARAMETER_MISMATCH",
  "OAUTH_AUTHORIZATION_REFUSED",
  "OAUTH_TOKEN_REQUEST_REFUSED",
  "OAUTH_TOKEN_RESPONSE_INVALID",
  "OIDC_TOKEN_MALFORMED",
  "OIDC_TOKEN_HEADER_UNSUPPORTED",
  "OIDC_TOKEN_TYPE_REJECTED",
  "OIDC_TOKEN_ALGORITHM_REJECTED",
  "OIDC_TOKEN_SIGNATURE_INVALID",
  "OIDC_TOKEN_ISSUER_MISMATCH",
  "OIDC_TOKEN_AUDIENCE_MISMATCH",
  "OIDC_TOKEN_AZP_MISMATCH",
  "OIDC_TOKEN_EXPIRED",
  "OIDC_TOKEN_NOT_YET_VALID",
  "OIDC_TOKEN_TOO_OLD",
  "OIDC_TOKEN_CLAIM_MISSING",
  "OIDC_TOKEN_CLAIM_INVALID",
  "OIDC_NONCE_MISMATCH",
  "OIDC_AT_HASH_MISMATCH",
  "OIDC_USERINFO_SUBJECT_MISMATCH",
  "OIDC_USERINFO_FORMAT_UNSUPPORTED",
  "OAUTH_RANDOM_UNAVAILABLE",
] as const;
export type OidcReason = (typeof OIDC_REASONS)[number];

function isOidcReason(code: string): code is OidcReason {
  return (OIDC_REASONS as readonly string[]).includes(code);
}

/** The text for a reason code; one this page does not know gets a general text. */
export function oidcReasonText(t: Translate, code: string): string {
  return isOidcReason(code)
    ? t(`next.oidc.reason.${code}`)
    : t("next.oidc.reason.unknown");
}

/** What to show for a refused change: the text for its code, else the server's own message. */
export function oidcRefusalText(
  t: Translate,
  error: {
    message: string;
    graphQLErrors: readonly {
      message: string;
      extensions?: Record<string, unknown>;
    }[];
  },
): string {
  const refusal = error.graphQLErrors[0];
  const code = refusal?.extensions?.code;
  return typeof code === "string" && isOidcReason(code)
    ? oidcReasonText(t, code)
    : (refusal?.message ?? error.message);
}

/**
 * Take the reason a sign-in came back with out of `search`, returning what is
 * left of the query string.
 */
export function takeOidcReason(search: string): {
  code: string | null;
  search: string;
} {
  const params = new URLSearchParams(search);
  const code = params.get("oidc");
  if (code === null) return { code: null, search };
  params.delete("oidc");
  const rest = params.toString();
  return { code, search: rest ? `?${rest}` : "" };
}

/** The reason in the address bar, which is taken out of it. */
export function takeOidcReasonFromPage(): string | null {
  const { code, search } = takeOidcReason(window.location.search);
  if (code !== null) {
    window.history.replaceState(
      window.history.state,
      "",
      `${window.location.pathname}${search}${window.location.hash}`,
    );
  }
  return code;
}

/** What single sign-on adds to the security settings. */
export interface SingleSignOnParts<Block, Dialogs> {
  block: Block | null;
  problem: string | null;
  dialogs: Dialogs | null;
}

/** The parts that show: none of them in the Android app. */
export function singleSignOnParts<Block, Dialogs>(
  app: AndroidForm | null,
  parts: SingleSignOnParts<Block, Dialogs>,
): SingleSignOnParts<Block, Dialogs> {
  return app === null ? parts : { block: null, problem: null, dialogs: null };
}

/** Where a sign-in with the provider starts, coming back to `returnTo` in the app. */
export function oidcStartUrl(baseUri: string, page: string): string {
  const base = new URL(".", baseUri);
  const at = new URL(page, baseUri);
  const start = new URL("auth/oidc/start", base);
  if (at.origin === base.origin && at.pathname.startsWith(base.pathname)) {
    const path = `/${at.pathname.slice(base.pathname.length)}${at.search}`;
    if (path !== "/") start.searchParams.set("returnTo", path);
  }
  return start.href;
}

/** The addresses to register with the provider, for the origin this page is on. */
export function oidcAddresses(baseUri: string): {
  callback: string;
  logout: string;
} {
  return {
    callback: new URL("auth/oidc/callback", baseUri).href,
    logout: new URL("auth/oidc/backchannel-logout", baseUri).href,
  };
}
