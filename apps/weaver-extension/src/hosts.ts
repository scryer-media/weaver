// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** Which hosts go through Weaver's I2P proxy, and the PAC file that says so. */

/** The host Weaver's proxy answers with 204, and nothing else does. */
export const CHECK_HOST = "weaver-i2p-check.invalid";

/** The sites the proxy is used for, as the browser's permissions write them. */
export const I2P_SITES = "*://*.i2p/*";
export const I2P_ORIGINS = [I2P_SITES, `http://${CHECK_HOST}/*`];

const I2P_HOST = /\.i2p\.?$/i;

export interface ProxyAddress {
  /** As in an address: an IPv6 host has its brackets. */
  host: string;
  port: number;
}

export interface ProxyConfig extends ProxyAddress {
  checkHost: string;
}

/** Whether `host` is reached through the proxy. No other host ever is. */
export function proxiedHost(host: string, checkHost: string): boolean {
  return I2P_HOST.test(host) || host === checkHost;
}

const NAME =
  /^(?=.{1,253}$)[a-z0-9_](?:[a-z0-9_-]{0,62})(?:\.[a-z0-9_][a-z0-9_-]{0,62})*$/i;

/** A host name or an IP address as an address writes it, or null. */
export function parseHost(typed: string): string | null {
  const text = typed.trim().replace(/\.$/, "");
  const literal =
    text.includes(":") && !text.startsWith("[") ? `[${text}]` : text;
  if (!/^(?:\[[0-9a-f:.]+\]|[^\s/\\?#@%:[\]]+)$/i.test(literal)) return null;
  const address = `http://${literal}/`;
  if (!URL.canParse(address)) return null;
  const { hostname } = new URL(address);
  return hostname.startsWith("[") || NAME.test(hostname) ? hostname : null;
}

export function validPort(port: number): boolean {
  return Number.isInteger(port) && port >= 1 && port <= 65535;
}

/** Whether `config` can be written into a script. */
export function usableProxy({ host, port, checkHost }: ProxyConfig): boolean {
  return (
    parseHost(host) !== null && parseHost(checkHost) !== null && validPort(port)
  );
}

export function proxyPac({ host, port, checkHost }: ProxyConfig): string {
  return [
    "function FindProxyForURL(url, host) {",
    `  if (${I2P_HOST}.test(host) || host === ${JSON.stringify(checkHost)}) {`,
    `    return ${JSON.stringify(`PROXY ${host}:${port}`)};`,
    "  }",
    '  return "DIRECT";',
    "}",
    "",
  ].join("\n");
}

export interface Login {
  username: string;
  password: string;
}

export interface Challenge {
  isProxy: boolean;
  host: string;
  port: number;
}

export type ChallengeAnswer =
  { kind: "notOurs" } | { kind: "login"; login: Login } | { kind: "refused" };

const bare = (host: string) => host.replace(/^\[|\]$/g, "").toLowerCase();

/**
 * What to say to a server asking for a login. `refused` is whether the proxy
 * has turned this login down: for the same request, or for one before it.
 */
export function answerChallenge(
  challenge: Challenge,
  proxy: ProxyAddress | null,
  login: Login | null,
  refused: boolean,
): ChallengeAnswer {
  if (
    !challenge.isProxy ||
    proxy === null ||
    bare(challenge.host) !== bare(proxy.host) ||
    challenge.port !== proxy.port
  ) {
    return { kind: "notOurs" };
  }
  return login === null || refused
    ? { kind: "refused" }
    : { kind: "login", login };
}

export function basicAuthorization({ username, password }: Login): string {
  const bytes = new TextEncoder().encode(`${username}:${password}`);
  return `Basic ${btoa(String.fromCharCode(...bytes))}`;
}
