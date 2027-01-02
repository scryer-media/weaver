// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";

/** As much of a failed GraphQL request as the sentence shown for it needs. */
export type FailedRequest = {
  message: string;
  graphQLErrors: readonly {
    message: string;
    extensions?: Record<string, unknown>;
  }[];
};

/** The refusals this build does something about. Any other is worded by its code alone. */
export const REFUSAL_CODES = [
  "CLIENT_CONFIG_INVALID",
  "CONFLICT",
  "DNS_PROFILE_IN_USE",
  "I2P_ROUTE_AND_DNS_UNCONFIRMED",
  "INVALID_INPUT",
  "NOT_FOUND",
  "ONE_TIME_CODE_INVALID",
  "ONE_TIME_CODE_REQUIRED",
  "OTHER_DEVICES_OFF",
  "OTHER_DEVICES_UNAVAILABLE",
  "PAIRED_DEVICES_FULL",
  "PAIRING_CLOSED",
  "PAIRING_PAUSED",
  "PAIR_CODE_WRONG",
  "PASSKEY_ALREADY_ADDED",
  "PASSKEY_CEREMONY_EXPIRED",
  "PASSKEY_REFUSED",
  "PASSWORD_LOGIN_DISABLED",
  "POSTING_DISABLED",
  "POSTING_PASSWORD_NEEDS_KEY",
  "PROXY_IN_POOL",
  "PROXY_IN_USE",
  // The server asks for a password check first; its HTTP answers carry the same code.
  "REAUTH_REQUIRED",
  "TLS_NAME_MISMATCH",
  "TORRENTS_DISABLED",
  "VPN_SIGN_IN_REFUSED",
  "WEBHOOK_HEADER_INVALID",
  "WEBHOOK_SECRET_UNKNOWN",
  "WEBHOOK_SECRET_UNUSABLE",
  "WEBHOOK_TEMPLATE_INVALID",
] as const;
export type RefusalCode = (typeof REFUSAL_CODES)[number];

/** The code an answer gives, or null for one this build does nothing about. */
export const refusalCode = (code: unknown): RefusalCode | null =>
  REFUSAL_CODES.find((known) => known === code) ?? null;

/** The code a failed request was refused with, as `refusalCode` reads it. */
export const refusalCodeOf = (
  error: Pick<FailedRequest, "graphQLErrors"> | undefined,
): RefusalCode | null => refusalCode(error?.graphQLErrors[0]?.extensions?.code);

/** Where the sentence for a refusal's code lives in the dictionary. */
export const refusalKey = (code: string) => `next.refusal.${code}`;

/**
 * What to show for a change the daemon refused. The daemon names each refusal
 * with a code, and the sentence is ours, looked up by that code and never by
 * the daemon's wording. The daemon's own message stands in for a code this
 * build has no sentence for, and for a failure that carries none.
 */
export function refusalMessage(
  t: Translate,
  error: FailedRequest,
  names?: RefusalNames,
): string {
  const refusal = error.graphQLErrors[0];
  if (!refusal) {
    return error.message;
  }
  const code = refusal.extensions?.code;
  if (typeof code === "string") {
    const params = refusal.extensions?.params;
    return codedSentence(
      t,
      sentenceKey(code, params),
      namedParams(t, params, names),
      refusal.message,
    );
  }
  return refusal.message;
}

const named = (list: unknown) => Array.isArray(list) && list.length > 0;

/** A profile in use names the routes, the proxies, or both that still follow it, each in its own sentence; so does a proxy still on a route, in a pool, or both. */
function sentenceKey(code: string, params: unknown): string {
  if (typeof params === "object" && params !== null) {
    const { routes, proxies } = params as {
      routes?: unknown;
      proxies?: unknown;
    };
    const refused = refusalCode(code);
    if (refused === "PROXY_IN_POOL" && named(routes))
      return "next.proxies.inUseByBoth";
    if (refused === "DNS_PROFILE_IN_USE" && named(proxies))
      return named(routes)
        ? "next.dns.profiles.inUseByBoth"
        : "next.dns.profiles.inUseByProxies";
  }
  return refusalKey(code);
}

/** How a refusal's route keys, proxy ids and pool ids read: the names the pages show for them. */
export type RefusalNames = {
  route?: (key: string) => string;
  proxy?: (id: number) => string | undefined;
  pool?: (id: number) => string | undefined;
};

/** Which names a refusal needs before it can be read: routes and proxies together, and pools. */
export function refusalNamesNeeded(error: FailedRequest): {
  routes: boolean;
  pools: boolean;
} {
  const params = error.graphQLErrors[0]?.extensions?.params;
  if (typeof params !== "object" || params === null)
    return { routes: false, pools: false };
  const { routes, proxies, pools, proxyId } = params as {
    routes?: unknown;
    proxies?: unknown;
    pools?: unknown;
    proxyId?: unknown;
  };
  return {
    routes: named(routes) || named(proxies) || typeof proxyId === "number",
    pools: named(pools),
  };
}

/**
 * The params with each route key turned into the name the routes page shows
 * for it, and each proxy and pool id into its name: `proxies` and `pools` as
 * lists, `proxyId` as `proxy`. One not known by name reads as its number.
 */
function namedParams(
  t: Translate,
  params: unknown,
  names?: RefusalNames,
): unknown {
  if (typeof params !== "object" || params === null) return params;
  const { routes, proxies, pools, proxyId } = params as {
    routes?: unknown;
    proxies?: unknown;
    pools?: unknown;
    proxyId?: unknown;
  };
  const proxy = (id: number) =>
    names?.proxy?.(id) ?? t("next.networking.proxyNumber", { id });
  const named: Record<string, unknown> = { ...params };
  if (names?.route && Array.isArray(routes)) {
    named.routes = routes.map((key) =>
      typeof key === "string" ? names.route!(key) : key,
    );
  }
  if (Array.isArray(proxies) && proxies.every((id) => typeof id === "number"))
    named.proxies = proxies.map(proxy);
  if (Array.isArray(pools) && pools.every((id) => typeof id === "number"))
    named.pools = pools.map((id) => names?.pool?.(id) ?? `#${id}`);
  if (typeof proxyId === "number") named.proxy = proxy(proxyId);
  return named;
}

/**
 * The sentence at `key`, naming what `params` holds, or the daemon's own
 * `message` when this build has no sentence there.
 */
export function codedSentence(
  t: Translate,
  key: string,
  params: unknown,
  message: string,
): string {
  const sentence = t(key, leaseWorded(t, namedValues(params)));
  return sentence === key ? message : sentence;
}

/** Why the connection pool did not lend a server's connections to a speed test. */
const LEASE_REASONS = ["OUT_OF_SERVICE", "TOO_FEW_CONNECTIONS"] as const;

/** The values with a refused lease's reason in our own words, by its code. */
function leaseWorded(t: Translate, values: NamedValues): NamedValues {
  const code = LEASE_REASONS.find((known) => known === values?.reasonCode);
  return code === undefined
    ? values
    : { ...values, reason: t(`next.networking.speed.lease.${code}`, values) };
}

type NamedValues = Record<string, string | number> | undefined;

/** The numbers and words a refusal names, for a sentence that repeats them. */
function namedValues(params: unknown): NamedValues {
  if (typeof params !== "object" || params === null) {
    return undefined;
  }
  const values: Record<string, string | number> = {};
  for (const [name, value] of Object.entries(params)) {
    if (typeof value === "string" || typeof value === "number") {
      values[name] = value;
    } else if (
      Array.isArray(value) &&
      value.every((item) => typeof item === "string")
    ) {
      // A list of names, such as the profiles that still use a server list.
      values[name] = value.join(", ");
    }
  }
  return values;
}
