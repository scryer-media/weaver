// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  wireguardConfigProblems,
  type WireguardConfigImport,
  type WireguardConfigProblem,
} from "./wireguard-config.ts";

/**
 * Linked VPN provider accounts, as the proxies settings show them. The daemon
 * reads each provider's server list and makes the proxies; the browser only
 * picks servers and never holds an account's session or keys beyond the
 * configuration it hands over when linking.
 */

export type VpnProviderId =
  | "AIRVPN"
  | "FASTESTVPN"
  | "IVPN"
  | "MULLVAD"
  | "NORDVPN"
  | "PIA"
  | "PROTONVPN"
  | "SURFSHARK"
  | "WINDSCRIBE";

export type VpnSignInKind = "NONE" | "EMAIL_PASSWORD" | "USERNAME_PASSWORD";

/** Where a proxy's key comes from: the configuration pasted when linking, or one the daemon registers at the server. */
export type VpnTunnelSource = "CONFIGURATION" | "REGISTERED";

export type VpnServerFilterKind =
  | "COUNTRY"
  | "REGION"
  | "CITY"
  | "NAME"
  | "ISP"
  | "CATEGORY"
  | "PORT_FORWARD"
  | "FREE"
  | "SECURE_CORE"
  | "TOR"
  | "STREAM"
  | "OWNED"
  | "DEDICATED";

/** The filters that narrow by a server's text attribute, offered as choices. */
export type VpnTextFilter = "COUNTRY" | "REGION" | "CITY" | "ISP" | "CATEGORY";
export const TEXT_FILTERS: readonly VpnTextFilter[] = [
  "COUNTRY",
  "REGION",
  "CITY",
  "ISP",
  "CATEGORY",
];

/** The filters that keep only the servers with a flag set. */
export type VpnFlagFilter =
  | "PORT_FORWARD"
  | "FREE"
  | "SECURE_CORE"
  | "TOR"
  | "STREAM"
  | "OWNED"
  | "DEDICATED";
export const FLAG_FILTERS: readonly VpnFlagFilter[] = [
  "PORT_FORWARD",
  "FREE",
  "SECURE_CORE",
  "TOR",
  "STREAM",
  "OWNED",
  "DEDICATED",
];

export type VpnProvider = {
  id: VpnProviderId;
  name: string;
  signIn: VpnSignInKind;
  tunnelSource: VpnTunnelSource;
  filters: VpnServerFilterKind[];
};

/** What the link form asks for: nothing until a provider is chosen. */
export function linkNeeds(
  provider: Pick<VpnProvider, "signIn" | "tunnelSource"> | undefined,
): { configuration: boolean; signIn: "email" | "username" | null } {
  return {
    configuration: provider?.tunnelSource === "CONFIGURATION",
    signIn:
      provider?.signIn === "EMAIL_PASSWORD"
        ? "email"
        : provider?.signIn === "USERNAME_PASSWORD"
          ? "username"
          : null,
  };
}

export type VpnAccountState = "LINKED" | "NEEDS_SIGN_IN";

export type VpnAccount = {
  id: number;
  provider: VpnProviderId;
  label: string;
  state: VpnAccountState;
  lastRefreshedAtEpochMs: number | null;
};

export type VpnServer = {
  endpoint: string;
  name: string;
  country: string;
  city: string;
  portForward: boolean;
  free: boolean;
  secureCore: boolean;
  tor: boolean;
  stream: boolean;
  owned: boolean;
  dedicated: boolean;
};

export type VpnProxyLink = {
  proxyId: number;
  accountId: number;
  serverName: string | null;
  listed: boolean;
};

export type VpnSignInStatus =
  "DONE" | "TOTP_REQUIRED" | "VERIFICATION_REQUIRED";

/** What a check that a person is signing in asks for. */
export type VpnVerificationKind = "CAPTCHA" | "EMAIL" | "OTHER";

/** A check the provider offers: its own word, sent back as it came and never compared, and what it asks for. */
export type VpnVerificationOption = {
  method: string;
  kind: VpnVerificationKind;
};

export type VpnSignInResult = {
  status: VpnSignInStatus;
  account: { id: number } | null;
  verificationUrl: string | null;
  verificationToken: string | null;
  verificationOptions: VpnVerificationOption[];
};

/** The daemon turns at most this many servers into proxies at once. */
export const MAX_VPN_SERVERS_PER_CREATE = 32;
/** Servers the picker shows a page at a time. */
export const VPN_SERVER_PAGE = 50;

/** The tunnel the daemon keeps for an account, out of the provider's configuration. */
export type VpnTunnelInput = {
  privateKey: string;
  presharedKey: string | null;
  tunnelAddresses: string[];
  dnsServers: string[];
  mtu: number | null;
  keepaliveSeconds: number | null;
  natpmp: boolean;
};

const lines = (value: string) =>
  value
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean);

const wholeNumber = (value: string): number | null =>
  /^\d+$/.test(value) ? Number(value) : null;

/**
 * The account's tunnel, from a configuration that has nothing wrong with it.
 * What the file leaves out is sent empty, so the provider's defaults fill it;
 * the file's endpoint and peer key are the one server it was made for, and
 * every server of the list brings its own.
 */
export function tunnelInputFromConfig(
  config: WireguardConfigImport,
): VpnTunnelInput {
  const keepalive = /^off$/i.test(config.tunnelKeepaliveSeconds)
    ? 0
    : wholeNumber(config.tunnelKeepaliveSeconds);
  return {
    privateKey: config.privateKey,
    presharedKey: config.presharedKey || null,
    tunnelAddresses: lines(config.tunnelAddresses),
    dnsServers: lines(config.tunnelDnsServers),
    mtu: wholeNumber(config.tunnelMtu),
    keepaliveSeconds: keepalive,
    natpmp: config.natpmp === true,
  };
}

/**
 * What stops a provider's configuration from serving an account: a private
 * key, and well-formed keys and numbers. The server it names is not needed,
 * and a provider fills the addresses a file leaves out.
 */
export function accountConfigProblems(
  config: WireguardConfigImport,
): WireguardConfigProblem[] {
  return wireguardConfigProblems(config).filter(
    (problem) =>
      problem.kind !== "endpoint" &&
      !(problem.kind === "missing" && problem.key !== "PrivateKey"),
  );
}

/** What the picker narrows the list to: a choice per text filter, the name typed, the flags ticked. */
export type VpnPickerFilter = {
  text: Partial<Record<VpnTextFilter, string>>;
  name: string;
  flags: readonly VpnFlagFilter[];
};

export const EMPTY_PICKER_FILTER: VpnPickerFilter = {
  text: {},
  name: "",
  flags: [],
};

const FLAG_FIELDS: Record<VpnFlagFilter, string> = {
  PORT_FORWARD: "portForward",
  FREE: "free",
  SECURE_CORE: "secureCore",
  TOR: "tor",
  STREAM: "stream",
  OWNED: "owned",
  DEDICATED: "dedicated",
};

/**
 * The filter the daemon is sent: only the kinds the provider supports, and
 * only those set. A flag narrows to the servers that have it; an unticked one
 * does not narrow at all.
 */
export function serverFilterInput(
  filter: VpnPickerFilter,
  supported: readonly VpnServerFilterKind[],
): Record<string, string | boolean> {
  const input: Record<string, string | boolean> = {};
  for (const kind of TEXT_FILTERS) {
    const value = filter.text[kind]?.trim();
    if (value && supported.includes(kind)) {
      input[kind.toLowerCase()] = value;
    }
  }
  const name = filter.name.trim();
  if (name && supported.includes("NAME")) {
    input.name = name;
  }
  for (const flag of filter.flags) {
    if (supported.includes(flag)) {
      input[FLAG_FIELDS[flag]] = true;
    }
  }
  return input;
}

/** The text filters whose values depend on the country chosen. */
export function clearsWithCountry(kind: VpnTextFilter): boolean {
  return kind === "REGION" || kind === "CITY";
}

/** Choose or drop one server, never past the most one request takes. */
export function toggleServer(
  selected: readonly string[],
  endpoint: string,
  max = MAX_VPN_SERVERS_PER_CREATE,
): string[] {
  if (selected.includes(endpoint)) {
    return selected.filter((entry) => entry !== endpoint);
  }
  return selected.length >= max ? [...selected] : [...selected, endpoint];
}

/** The flags a server has, in the picker's order. */
export function serverFlags(server: VpnServer): VpnFlagFilter[] {
  return FLAG_FILTERS.filter(
    (flag) => server[FLAG_FIELDS[flag] as keyof VpnServer] === true,
  );
}

/** Where a proxy came from: its account's name and its server's, or that the server is gone. */
export type ProxyOrigin = {
  account: string;
  server: string | null;
  listed: boolean;
};

export function proxyOrigins(
  accounts: readonly { id: number; label: string }[],
  links: readonly VpnProxyLink[],
): Map<number, ProxyOrigin> {
  const labels = new Map(
    accounts.map((account) => [account.id, account.label]),
  );
  const origins = new Map<number, ProxyOrigin>();
  for (const link of links) {
    const account = labels.get(link.accountId);
    if (account !== undefined) {
      origins.set(link.proxyId, {
        account,
        server: link.serverName,
        listed: link.listed,
      });
    }
  }
  return origins;
}

/** The first and last row of a page, counted from one, for "1–50 of 812". */
export function pageRange(
  offset: number,
  shown: number,
  total: number,
): { from: number; to: number; total: number } {
  return {
    from: shown === 0 ? 0 : offset + 1,
    to: offset + shown,
    total,
  };
}
