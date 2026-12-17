// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  I2P_BOUNDS,
  type I2pMode,
  type I2pTunnels,
  type ProxyProfile,
} from "./proxies.ts";

/** Only the external mode has a SAM endpoint. */
export function i2pProxyInput(
  mode: I2pMode,
  host: string,
  port: number,
  tunnels: I2pTunnels,
) {
  const {
    inboundQuantity,
    outboundQuantity,
    inboundLength,
    outboundLength,
    inboundLengthVariance,
    outboundLengthVariance,
  } = tunnels;
  return {
    host: mode === "BUILT_IN" ? "" : host.trim(),
    port: mode === "BUILT_IN" ? 0 : port,
    i2pMode: mode,
    i2p: {
      inboundQuantity,
      outboundQuantity,
      inboundLength,
      outboundLength,
      inboundLengthVariance,
      outboundLengthVariance,
    },
  };
}

// The local tunnel builder reserves a hop for the inbound endpoint.
export function tunnelRanges(mode: I2pMode, tunnels: I2pTunnels) {
  const { quantity, length, variance } = I2P_BOUNDS;
  const builtIn = mode === "BUILT_IN";
  const hops = builtIn ? { min: 1, max: length.max } : length;
  const spread = (remaining: number) => {
    const max = Math.min(variance.max, Math.max(0, remaining));
    return builtIn ? { min: max ? -max : 0, max } : variance;
  };
  return {
    inboundQuantity: quantity,
    outboundQuantity: quantity,
    inboundLength: hops,
    outboundLength: hops,
    inboundLengthVariance: spread(7 - tunnels.inboundLength),
    outboundLengthVariance: spread(8 - tunnels.outboundLength),
  };
}

/** A router DNS choice must match every active built-in proxy. */
export function compatibleDns(
  profiles: readonly Pick<
    ProxyProfile,
    "i2pMode" | "enabled" | "dnsProfileId"
  >[],
  id: number | null,
) {
  return (
    id === null ||
    (id > 0 &&
      profiles.every(
        (profile) =>
          !profile.enabled ||
          profile.i2pMode !== "BUILT_IN" ||
          profile.dnsProfileId === id,
      ))
  );
}

export interface I2pRelay {
  family: "IPV4" | "IPV6";
  sharePercent: number;
  maxTunnels: number;
  stopAfterMs: number;
}

export interface I2pSettings {
  inheritInbound: boolean;
  inheritOutbound: boolean;
  inboundKib: number | null;
  outboundKib: number | null;
  memoryMib: number;
  tcpMaxLinks: number;
  udpMaxLinks: number;
  maxAddresses: number;
  socketCeiling: number;
  ipv4: boolean;
  ipv6: boolean;
  listenPort: number | null;
  publicEndpoint: string | null;
  reachability: "AUTO" | "PUBLISHED" | "FIREWALLED";
  relay: I2pRelay | null;
  dnsProfileId: number | null;
}

export interface I2pStatus {
  state: string;
  reason: string | null;
  counters: {
    knownRouters: number;
    tcpLinks: number;
    udpLinks: number;
    inboundTunnels: number;
    outboundTunnels: number;
    relayedTunnels: number;
  } | null;
}

export interface I2pBootstrap {
  sources: string[];
  signers: { name: string }[];
}

export interface I2pPreview {
  version: number;
  sha256: string;
  sources: string[];
  signers: { name: string; fingerprintSha256: string }[];
  names: string[];
}

export interface I2pName {
  name: string;
  addressBase64: string;
}

const scalarFields = [
  "inheritInbound",
  "inheritOutbound",
  "inboundKib",
  "outboundKib",
  "memoryMib",
  "tcpMaxLinks",
  "udpMaxLinks",
  "maxAddresses",
  "ipv4",
  "ipv6",
  "listenPort",
  "reachability",
  "dnsProfileId",
] as const;

// Sending an endpoint, even an unchanged one, binds it to the current
// route. Keep that decision separate from ordinary edits to the limits.
export function settingsPatch(
  saved: I2pSettings,
  draft: I2pSettings,
  rebind: boolean,
) {
  const changes: Partial<Omit<I2pSettings, "socketCeiling">> =
    Object.fromEntries(
      scalarFields
        .filter((key) => saved[key] !== draft[key])
        .map((key) => [key, draft[key]]),
    );
  const endpoint = draft.publicEndpoint?.trim() || null;
  if (endpoint !== saved.publicEndpoint || (endpoint && rebind)) {
    changes.publicEndpoint = endpoint;
  }
  if (draft.relay !== saved.relay) {
    if (draft.relay) {
      // Drop GraphQL metadata before sending an input object.
      const { family, sharePercent, maxTunnels, stopAfterMs } = draft.relay;
      changes.relay = { family, sharePercent, maxTunnels, stopAfterMs };
    } else {
      changes.relay = null;
    }
  }
  return changes;
}

export async function readI2pList(file: Blob): Promise<string> {
  if (!file.size || file.size > 1024 * 1024) throw new RangeError();
  const bytes = await file.arrayBuffer();
  // A digest must cover exactly the uploaded bytes, including any BOM.
  return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(
    bytes,
  );
}

export interface ReviewedList {
  json: string;
  preview: I2pPreview;
}

export function listConfirmation(
  review: ReviewedList | null,
  trustedDigest: string | null,
  dnsProfileId: number | null,
) {
  if (
    !review ||
    dnsProfileId === null ||
    dnsProfileId <= 0 ||
    !trustedDigest ||
    trustedDigest !== review.preview.sha256
  )
    return null;
  return { json: review.json, sha256: trustedDigest, trusted: true };
}
