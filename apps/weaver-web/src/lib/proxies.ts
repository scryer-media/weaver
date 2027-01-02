// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  closedPath,
  directLeg,
  mayReachI2p,
  routeInput,
  type ConsumerKind,
  type NetworkRoute,
  type ProxyPool,
  type Rung,
} from "./networking.ts";
import type { ProxyFaultCode } from "./proxy-fault.ts";
export type ProxyKind =
  "HTTP_CONNECT" | "HTTP3_CONNECT" | "SOCKS5" | "SSH" | "WIRE_GUARD" | "I2P";
/** Every kind of proxy, as a list offers them. */
export const PROXY_KINDS: readonly ProxyKind[] = [
  "HTTP_CONNECT",
  "HTTP3_CONNECT",
  "SOCKS5",
  "SSH",
  "WIRE_GUARD",
  "I2P",
];
export const proxyLabels: Record<ProxyKind, string> = {
  HTTP_CONNECT: "HTTP CONNECT",
  HTTP3_CONNECT: "HTTP/3 CONNECT",
  SOCKS5: "SOCKS5",
  SSH: "SSH",
  WIRE_GUARD: "WireGuard",
  I2P: "I2P",
};
/** Which router an I2P proxy uses: one the operator runs, or Weaver's own. */
export type I2pMode = "EXTERNAL" | "BUILT_IN";
const I2P_MODE_KEYS: Record<I2pMode, string> = {
  EXTERNAL: "next.proxies.i2pModeExternal",
  BUILT_IN: "next.proxies.i2pModeBuiltIn",
};
/** What a proxy is, as a route or a list shows it: its kind, and an I2P proxy's router with it. */
export function proxyLabel(
  t: (key: string) => string,
  proxy: { kind: ProxyKind; i2pMode?: I2pMode | null },
): string {
  const kind = proxyLabels[proxy.kind];
  return proxy.i2pMode ? `${kind} · ${t(I2P_MODE_KEYS[proxy.i2pMode])}` : kind;
}

/** The tunnels an I2P router builds for the proxy, as the daemon bounds them. */
export type I2pTunnels = {
  inboundQuantity: number;
  outboundQuantity: number;
  inboundLength: number;
  outboundLength: number;
  inboundLengthVariance: number;
  outboundLengthVariance: number;
};
export const I2P_SAM_PORT = 7656;
export const I2P_DEFAULT_TUNNELS: I2pTunnels = {
  inboundQuantity: 3,
  outboundQuantity: 3,
  inboundLength: 3,
  outboundLength: 3,
  inboundLengthVariance: 0,
  outboundLengthVariance: 0,
};
export const I2P_BOUNDS = {
  quantity: { min: 1, max: 16 },
  length: { min: 0, max: 7 },
  variance: { min: -7, max: 7 },
} as const;
/**
 * The proxies `kind`'s route may use: one that may not reach I2P is offered
 * no I2P proxy, alone, in a pool or at the end of a chain.
 */
export function routeOffers<T extends { kind: ProxyKind }>(
  items: readonly T[],
  kind: ConsumerKind,
): T[] {
  return mayReachI2p(kind)
    ? [...items]
    : items.filter((item) => item.kind !== "I2P");
}
export type RoutingPolicy = {
  proxyIds: number[];
  allowDirect: boolean;
  legs?: NetworkRoute["legs"];
  failover?: NetworkRoute["failover"];
};
export function policyAsRoute(policy: RoutingPolicy): NetworkRoute {
  return {
    failover: policy.failover ?? "REDISTRIBUTE",
    legs: policy.legs ?? [
      {
        ...directLeg(),
        path:
          policy.proxyIds.length === 0 && policy.allowDirect
            ? directLeg().path
            : {
                kind: "LADDER",
                directFallback: policy.allowDirect,
                rungs: policy.proxyIds.map((id) => ({
                  kind: "PROXY",
                  proxyId: id,
                  poolId: null,
                  chainIds: [],
                })),
              },
      },
    ],
  };
}
/** The kill switch: no proxy to go through, and no going direct, so nothing leaves. */
export const blockedRouting: RoutingPolicy = {
  proxyIds: [],
  allowDirect: false,
};
/**
 * A consumer's route as its input names it. A route's ladder needs a rung, so
 * only the older `routing` field can say that nothing may leave.
 */
export function routeFields(policy: RoutingPolicy) {
  const route = policyAsRoute(policy);
  return route.legs.length === 1 && closedPath(route.legs[0]!.path)
    ? { routing: blockedRouting }
    : { route: routeInput(route) };
}
/** Where a route stands as a whole. */
export type RoutingStateWord = "IDLE" | "PROXY" | "DIRECT" | "BLOCKED";
export type RoutingStatus = {
  state: RoutingStateWord;
  selectedProxyId: number | null;
  failures: {
    proxyId: number;
    message: string;
    code: ProxyFaultCode;
    params?: unknown;
  }[];
};
export const directRouting: RoutingPolicy = { proxyIds: [], allowDirect: true };
/** The daemon accepts at most this many proxy routes in one policy. */
export const MAX_PROXY_ROUTES = 8;
export function appendProxy(policy: RoutingPolicy, id: number): RoutingPolicy {
  if (
    policy.proxyIds.includes(id) ||
    policy.proxyIds.length >= MAX_PROXY_ROUTES
  )
    return policy;
  return {
    proxyIds: [...policy.proxyIds, id],
    allowDirect: policy.proxyIds.length === 0 ? false : policy.allowDirect,
  };
}
export function moveProxy(
  policy: RoutingPolicy,
  index: number,
  delta: number,
): RoutingPolicy {
  const target = index + delta;
  if (
    index < 0 ||
    target < 0 ||
    index >= policy.proxyIds.length ||
    target >= policy.proxyIds.length
  )
    return policy;
  const ids = [...policy.proxyIds];
  [ids[index], ids[target]] = [ids[target]!, ids[index]!];
  return { ...policy, proxyIds: ids };
}
export type ProxyProfile = {
  id: number;
  name: string;
  kind: ProxyKind;
  enabled: boolean;
  host: string;
  port: number;
  dnsServers: string[];
  dnsProfileId: number;
  tunnelAddresses: string[];
  peerPublicKey: string | null;
  tunnelPublicKey: string | null;
  mtu: number;
  keepaliveSeconds: number | null;
  timeoutSeconds: number;
  hostKeyFingerprint: string | null;
  natpmp: boolean;
  forwardedPort: number | null;
  /** An I2P proxy's tunnels; null for every other kind. */
  i2p: I2pTunnels | null;
  /** An I2P proxy's router; null for every other kind. */
  i2pMode: I2pMode | null;
  hasUsername: boolean;
  hasPassword: boolean;
  hasPrivateKey: boolean;
  hasPassphrase: boolean;
  hasPresharedKey: boolean;
};
type ChainProfile = Pick<ProxyProfile, "id" | "kind">;
/** What a chain's ladder rules out besides the chain's own hops. */
export type ChainLimits = {
  /** The proxies the ladder's other rungs already use, pool members included. */
  taken?: ReadonlySet<number>;
  /** What the chain must end in, as the rest of its ladder leaves it. */
  end?: RungEnd | null;
};
/** Where a rung leads: into I2P, or out to the clearnet. */
export type RungEnd = "I2P" | "CLEAR";
type EndPool = Pick<ProxyPool, "id" | "kind">;
function kindEnd(kind: ProxyKind | undefined): RungEnd | null {
  return kind === undefined ? null : kind === "I2P" ? "I2P" : "CLEAR";
}
/** Where `rung` leads, or null while it has no target. A chain leads where its top hop does. */
export function rungEnd(
  rung: Rung,
  profiles: ChainProfile[],
  pools: EndPool[],
): RungEnd | null {
  if (rung.kind === "POOL")
    return kindEnd(pools.find((pool) => pool.id === rung.poolId)?.kind);
  const id = rung.kind === "PROXY" ? rung.proxyId : rung.chainIds.at(-1);
  return kindEnd(profiles.find((profile) => profile.id === id)?.kind);
}
/**
 * What rung `own` may lead to, as the rest of its ladder leaves it. A route
 * that reaches I2P reaches nothing else: a direct fallback or a clearnet rung
 * rules I2P out, and an I2P rung rules out everything else.
 */
export function ladderEnd(
  rungs: Rung[],
  own: number,
  directFallback: boolean,
  profiles: ChainProfile[],
  pools: EndPool[],
): RungEnd | null {
  if (directFallback) return "CLEAR";
  for (const [position, rung] of rungs.entries()) {
    const end = position === own ? null : rungEnd(rung, profiles, pools);
    if (end) return end;
  }
  return null;
}
/** Whether `route` reaches I2P and also leaves elsewhere, which the daemon refuses. */
export function mixesI2p(
  route: NetworkRoute,
  profiles: ChainProfile[],
  pools: EndPool[],
): boolean {
  const ends = new Set<RungEnd>();
  for (const leg of route.legs) {
    if (leg.path.kind === "DIRECT" || leg.path.directFallback)
      ends.add("CLEAR");
    for (const rung of leg.path.rungs) {
      const end = rungEnd(rung, profiles, pools);
      if (end) ends.add(end);
    }
  }
  return ends.size > 1;
}
/**
 * Whether `profile` can sit on the hops in `beneath`, as the daemon rules it.
 * A ladder uses a proxy once. WireGuard and HTTP/3 need UDP, which only the
 * egress or a WireGuard hop beneath them carries, and only WireGuard can ride
 * a WireGuard hop. An I2P proxy ends the chain: nothing sits on it. A chain
 * that must lead out to the clearnet holds no I2P hop, and one that must lead
 * into I2P takes only I2P at its third hop.
 */
function chainHopAllows<T extends ChainProfile>(
  profiles: T[],
  beneath: number[],
  profile: T,
  limits: ChainLimits,
): boolean {
  if (beneath.includes(profile.id) || limits.taken?.has(profile.id))
    return false;
  if (limits.end === "CLEAR" && profile.kind === "I2P") return false;
  if (limits.end === "I2P" && profile.kind !== "I2P" && beneath.length >= 2)
    return false;
  if (beneath.length === 0) return true;
  const carrier = profiles.find(
    (candidate) => candidate.id === beneath.at(-1),
  )?.kind;
  if (carrier === "I2P") return false;
  if (profile.kind !== "WIRE_GUARD" && profile.kind !== "HTTP3_CONNECT")
    return true;
  return profile.kind === "WIRE_GUARD" && carrier === "WIRE_GUARD";
}
/**
 * The proxies a chain's hop can use: those the hops beneath it allow and no
 * other hop holds. The hop's own choice always stays listed.
 */
export function chainHopProfiles<T extends ChainProfile>(
  profiles: T[],
  chainIds: number[],
  hop: number,
  limits: ChainLimits = {},
): T[] {
  const beneath = chainIds.slice(0, hop);
  return profiles.filter(
    (profile) =>
      profile.id === chainIds[hop] ||
      (!chainIds.includes(profile.id) &&
        chainHopAllows(profiles, beneath, profile, limits)),
  );
}
/**
 * The chain with `id` at `hop`, or with that hop taken out when `id` is null.
 * The hops above it stay only while each can still sit on what is now beneath
 * it, so the chain is cut at the first that cannot.
 */
export function withChainHop<T extends ChainProfile>(
  profiles: T[],
  chainIds: number[],
  hop: number,
  id: number | null,
  limits: ChainLimits = {},
): number[] {
  const ids = chainIds.slice(0, hop);
  if (id !== null) ids.push(id);
  for (const above of chainIds.slice(hop + 1)) {
    const profile = profiles.find((candidate) => candidate.id === above);
    if (!profile || !chainHopAllows(profiles, ids, profile, limits)) break;
    ids.push(above);
  }
  return ids;
}
