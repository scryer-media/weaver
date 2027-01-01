// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { SYSTEM_DNS_PROFILE_ID } from "./dns.ts";
import { i2pProxyInput } from "./i2p.ts";
import {
  I2P_DEFAULT_TUNNELS,
  I2P_SAM_PORT,
  type I2pMode,
  type I2pTunnels,
  type ProxyKind,
  type ProxyProfile,
} from "./proxies.ts";
import { stripConfigAssignment } from "./wireguard-config.ts";

const SECRET_KEYS = [
  "username",
  "password",
  "privateKey",
  "passphrase",
  "presharedKey",
] as const;
export type SecretKey = (typeof SECRET_KEYS)[number];

export interface ProxyForm {
  name: string;
  kind: ProxyKind;
  enabled: boolean;
  host: string;
  port: number;
  /** WireGuard: the tunnel's own DNS servers, one per line. */
  dnsServers: string;
  /** The proxy name profile that finds this proxy's address when it is a name; 0 is System. */
  dnsProfileId: number;
  addresses: string;
  peerPublicKey: string;
  mtu: string;
  keepaliveSeconds: string;
  natpmp: boolean;
  forwardedPort: string;
  timeoutSeconds: number;
  /** I2P: the tunnels the router builds. */
  i2p: I2pTunnels;
  /** I2P: which router the proxy uses. */
  i2pMode: I2pMode;
  /** A string replaces the stored secret, `null` clears it, absent keeps it. */
  secrets: Partial<Record<SecretKey, string | null>>;
}

export const DEFAULT_PORTS: Record<ProxyKind, number> = {
  HTTP_CONNECT: 3128,
  HTTP3_CONNECT: 443,
  SOCKS5: 1080,
  SSH: 22,
  WIRE_GUARD: 51820,
  I2P: I2P_SAM_PORT,
};

export const MTU_DEFAULT = 1280;
export const KEEPALIVE_DEFAULT = 25;

export const CONFIG_KEYS = {
  privateKey: ["privatekey"],
  presharedKey: ["presharedkey"],
  peerPublicKey: ["publickey", "peerpublickey"],
  endpoint: ["endpoint"],
  mtu: ["mtu"],
  keepalive: ["persistentkeepalive", "keepalive"],
  list: ["address", "addresses", "dns"],
} as const;

export const NEW_PROXY: ProxyForm = {
  name: "",
  kind: "WIRE_GUARD",
  enabled: true,
  host: "",
  port: DEFAULT_PORTS.WIRE_GUARD,
  dnsServers: "",
  dnsProfileId: SYSTEM_DNS_PROFILE_ID,
  addresses: "",
  peerPublicKey: "",
  mtu: "",
  keepaliveSeconds: "",
  natpmp: false,
  forwardedPort: "",
  timeoutSeconds: 30,
  i2p: I2P_DEFAULT_TUNNELS,
  i2pMode: "EXTERNAL",
  secrets: {},
};

/** The form of a new built-in I2P proxy, as the editor's own defaults leave it. */
export function newBuiltInI2pForm(name: string): ProxyForm {
  return {
    ...NEW_PROXY,
    name,
    kind: "I2P",
    port: DEFAULT_PORTS.I2P,
    i2pMode: "BUILT_IN",
  };
}

/** One entry per line or comma; a pasted `Address = …` line counts as its value. */
export function splitList(value: string): string[] {
  return value
    .split(/\r?\n/)
    .flatMap((line) =>
      stripConfigAssignment(line, CONFIG_KEYS.list).split(/[\s,]+/),
    )
    .filter(Boolean);
}

export function splitEndpoint(raw: string): { host: string; port?: number } {
  const value = stripConfigAssignment(raw, CONFIG_KEYS.endpoint);
  const match = /^(?:\[([^\]]+)\]|([^:\s]+))(?::(\d+))?$/.exec(value);
  return match
    ? {
        host: match[1] ?? match[2] ?? value,
        port: match[3] ? Number(match[3]) : undefined,
      }
    : { host: value };
}

export function formFor(profile: ProxyProfile): ProxyForm {
  return {
    name: profile.name,
    kind: profile.kind,
    enabled: profile.enabled,
    host: profile.host,
    port: profile.port,
    dnsServers: profile.dnsServers.join("\n"),
    dnsProfileId: profile.dnsProfileId ?? SYSTEM_DNS_PROFILE_ID,
    addresses: profile.tunnelAddresses.join("\n"),
    peerPublicKey: profile.peerPublicKey ?? "",
    mtu: profile.mtu ? String(profile.mtu) : "",
    keepaliveSeconds:
      profile.keepaliveSeconds == null ? "" : String(profile.keepaliveSeconds),
    natpmp: profile.natpmp,
    forwardedPort:
      profile.forwardedPort == null ? "" : String(profile.forwardedPort),
    timeoutSeconds: profile.timeoutSeconds,
    i2p: profile.i2p ?? I2P_DEFAULT_TUNNELS,
    i2pMode: profile.i2pMode ?? "EXTERNAL",
    secrets: {},
  };
}

/** A line copied out of a configuration is worth as much as the bare value. */
export function normalized(form: ProxyForm): ProxyForm {
  if (form.kind !== "WIRE_GUARD") {
    return form;
  }
  const endpoint = splitEndpoint(form.host);
  const secrets = { ...form.secrets };
  for (const key of ["privateKey", "presharedKey"] as const) {
    const value = secrets[key];
    if (typeof value === "string") {
      const bare = stripConfigAssignment(value, CONFIG_KEYS[key]);
      if (bare) {
        secrets[key] = bare;
      } else {
        delete secrets[key];
      }
    }
  }
  return {
    ...form,
    host: endpoint.host,
    port: endpoint.port ?? form.port,
    peerPublicKey: stripConfigAssignment(
      form.peerPublicKey,
      CONFIG_KEYS.peerPublicKey,
    ),
    secrets,
  };
}

/** What a save sends for a form. */
export function proxyInput(form: ProxyForm) {
  // An I2P proxy takes no credentials: anything typed under another type stays unsent.
  const secrets = form.kind === "I2P" ? {} : { ...form.secrets };
  if (form.kind === "SSH") {
    // Typed while the profile was still another type; SSH takes none.
    delete secrets.password;
  }
  return {
    name: form.name.trim(),
    kind: form.kind,
    enabled: form.enabled,
    ...(form.kind === "I2P"
      ? i2pProxyInput(form.i2pMode, form.host, form.port, form.i2p)
      : { host: form.host.trim(), port: form.port }),
    dnsServers: form.kind === "WIRE_GUARD" ? splitList(form.dnsServers) : [],
    dnsProfileId: form.dnsProfileId,
    tunnelAddresses: splitList(form.addresses),
    peerPublicKey: form.peerPublicKey || null,
    mtu: Number(form.mtu || MTU_DEFAULT),
    keepaliveSeconds: Number(form.keepaliveSeconds || KEEPALIVE_DEFAULT),
    natpmp: form.kind === "WIRE_GUARD" && form.natpmp,
    forwardedPort:
      form.kind === "WIRE_GUARD" && !form.natpmp && form.forwardedPort
        ? Number(form.forwardedPort)
        : null,
    timeoutSeconds: form.timeoutSeconds,
    ...secrets,
  };
}
