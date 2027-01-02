// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * What the connection flow shows, apart from how it is drawn: the routes and
 * their legs in order, what each rung, hop and pool member is doing, the pages
 * each box links to, and the asks of a leg's public address. Every drawing of
 * the flow reads these, so they say the same thing however it is laid out.
 */

import { useEffect, useRef, useState } from "react";
import { useMutation } from "urql";
import { LEG_PUBLIC_ADDRESS } from "@/graphql/networking";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { SYSTEM_DNS_PROFILE_ID, type FlowDnsProfile } from "@/lib/dns";
import {
  closedPath,
  type ConsumerKind,
  type Egress,
  type FailingHop,
  type LegFlow,
  type LegPublicAddress,
  type NetworkFlow,
  type NetworkRoute,
  type PoolFlow,
  type PoolMemberFlow,
  type ProxyPool,
  type Rung,
  isTorrentConsumer,
} from "@/lib/networking";
import { reasonText } from "@/lib/network-reason";
import { proxyFaultSentence } from "@/lib/proxy-fault";
import { proxyLabel, type ProxyProfile } from "@/lib/proxies";
import { refusalMessage } from "@/lib/refusal";
import {
  formatRate,
  stateColor,
  stateLabel,
  type FlowState,
} from "./presentation";
import { fewestCrossings, meanRows, type RungReport } from "./proxy-lane";
import { networkIds } from "@/next/testids";
import type { IconName } from "../../components/icons";
import { countLabel } from "../../i18n/labels";

export type FlowConsumer = {
  key: string;
  kind: ConsumerKind;
  name: string;
  cap?: number;
  route?: NetworkRoute | null;
};

/** The far end a speed test measures against: what it is, where it is, and what it is doing. */
export type FlowEndpoint = {
  title: string;
  detail: string;
  state: FlowState;
  label: string;
};

/** What a box in the flow stands for, and so what picking it edits. */
export type FlowTarget =
  | { kind: "egress"; id: number }
  | { kind: "route"; consumer: string }
  | { kind: "pool"; id: number }
  | { kind: "proxy"; id: number }
  | { kind: "dnsProfile"; id: number }
  | { kind: "dnsList"; id: number };

/** The pages a box of the flow links to. */
export const EGRESS_PAGE = "/settings/networking/egress";
export const PROXIES_PAGE = "/settings/networking/proxies";
export const DNS_PAGE = "/settings/networking/dns";
export const routePage = (consumer: string) =>
  `/settings/networking/routes?consumer=${encodeURIComponent(consumer)}`;

/** One leg's key, unique across the flow. */
export const legKey = (leg: LegFlow) => `${leg.consumer}:${leg.position}`;

/** Whether a leg may be asked which address the internet sees it at: a server's or a torrent route's. */
export const asksPublic = (leg: LegFlow) =>
  leg.consumerKind === "SERVER" || isTorrentConsumer(leg.consumerKind);
/** What a leg's public address answer holds for: it is let go once any of it changes. */
export const publicBasis = (leg: LegFlow) =>
  `${leg.sourceAddress ?? ""}|${leg.selectedRung ?? ""}|${leg.selectedProxyId ?? ""}`;
/** One ask of a leg's public address, while it is out and once it is answered. */
export type PublicCheck = { basis: string; id: number } & (
  | { kind: "asking" }
  | { kind: "answer"; answer: LegPublicAddress }
  | { kind: "failed"; error: string }
);
/** The ask of a leg's public address that still holds for it: asked of the leg as it is now, while it is up. */
export const heldPublicCheck = (
  leg: LegFlow,
  checks: Record<string, PublicCheck>,
) => {
  const check = checks[legKey(leg)];
  return check && leg.state === "UP" && check.basis === publicBasis(leg)
    ? check
    : null;
};
/** Whether a leg's card has the button that asks its public address. */
export const canCheck = (leg: LegFlow, publicLookup: boolean) =>
  publicLookup && asksPublic(leg) && leg.state === "UP";

/**
 * Whether a consumer's legs hold connections open to download over, as a
 * server's do. A feed, the sign-in provider, a share, a search or Default
 * outbound opens one only for a moment, so its legs show no count, speed or
 * plan of connections.
 */
export function sustained(kind: ConsumerKind): boolean {
  switch (kind) {
    case "SERVER":
    case "SERVER_POSTING":
    case "TORRENT_DEFAULT":
    case "TORRENT_CATEGORY":
    case "TORRENT_TRACKER":
    case "I2P_BROWSING":
      return true;
    case "OUTBOUND":
    case "SIGN_IN":
    case "CROSS_SEED_SEARCH":
    case "SHARE_DISCOVERY":
    case "SHARE":
    case "RSS":
      return false;
  }
}

/**
 * The legs in their routes' order, each route's legs together and in their own order, and the
 * egresses in the order of the legs that leave on them: an egress stands at the mean row of its
 * legs, unless another order of them crosses fewer lines in the whole flow. An egress no shown leg leaves on keeps its place after the ones one does.
 */
export function routeOrder(
  consumers: FlowConsumer[],
  legs: LegFlow[],
  egresses: Egress[],
): { legs: LegFlow[]; egresses: Egress[] } {
  const rank = new Map(
    consumers.map((consumer, index) => [consumer.key, index]),
  );
  const rows = [...legs].sort(
    (a, b) =>
      (rank.get(a.consumer) ?? 0) - (rank.get(b.consumer) ?? 0) ||
      a.position - b.position,
  );
  const middles = meanRows(
    rows.map((leg, index) => [leg.egressId, index] as const),
  );
  const middle = (egress: Egress) => middles.get(egress.id) ?? rows.length;
  const stood = [...egresses].sort((a, b) => middle(a) - middle(b));
  // The ones a leg leaves on then take the order that crosses the fewest lines.
  const used = stood.filter((egress) => middles.has(egress.id));
  const byId = new Map(used.map((egress) => [egress.id, egress]));
  const fewest = fewestCrossings(
    rows,
    used.map((egress) => egress.id),
  ).map((id) => byId.get(id)!);
  return {
    legs: rows,
    egresses: [...fewest, ...stood.filter((egress) => !middles.has(egress.id))],
  };
}

export type RungStatus =
  "ACTIVE" | "PROBING" | "DOWN" | "COOLDOWN" | "FAILING" | "STANDBY";

/** What a rung is doing for its leg. `direct` is the rung with no tunnel. */
export function rungStatus(
  leg: LegFlow,
  rungIndex: number,
  direct: boolean,
): RungStatus {
  if (
    leg.open > 0 &&
    (direct ? leg.selectedRung == null : leg.selectedRung === rungIndex)
  ) {
    return "ACTIVE";
  }
  if (leg.state === "PROBING") {
    return "PROBING";
  }
  const state = leg.rungStates?.[rungIndex];
  if (state === "DOWN") {
    return "DOWN";
  }
  if (state === "COOLDOWN") {
    return "COOLDOWN";
  }
  return leg.state === "DOWN" || state === "FAILING" ? "FAILING" : "STANDBY";
}

/**
 * What a leg says of the rung itself: that it carries the leg, or how it
 * failed it. A leg down for a reason of its own says nothing of its proxies.
 */
export function rungReport(
  leg: LegFlow,
  rungIndex: number,
  failing: boolean,
): RungReport {
  if (rungStatus(leg, rungIndex, false) === "ACTIVE") {
    return "ACTIVE";
  }
  const state = leg.rungStates?.[rungIndex];
  if (state === "DOWN" || state === "COOLDOWN") {
    return state;
  }
  return failing || state === "FAILING" ? "FAILING" : "IDLE";
}

/** The failure known at a rung of a leg, in our sentence for its code. */
export function rungFailure(
  t: Translate,
  leg: LegFlow,
  rungIndex: number,
): FailingHop | null {
  const hop = leg.failingHops?.find(
    (candidate) => candidate.rung === rungIndex,
  );
  return hop
    ? {
        ...hop,
        reason: proxyFaultSentence(t, { ...hop, message: hop.reason }),
      }
    : null;
}

/** What a rung's mark says for its leg: a lone proxy known to be failing says so, whatever it still holds open. */
export function rungMark(
  leg: LegFlow,
  rungIndex: number,
  kind: Rung["kind"],
  failing: boolean,
): RungStatus {
  const status = rungStatus(leg, rungIndex, false);
  return kind === "PROXY" &&
    failing &&
    status !== "DOWN" &&
    status !== "COOLDOWN"
    ? "FAILING"
    : status;
}

export type MemberState =
  | "DISABLED"
  | "BLOCKED"
  | "ACTIVE"
  | "PINNED"
  | "PROBING"
  | "SUSPECT"
  | "CHALLENGER"
  | "FAILING"
  | "STANDBY";

/**
 * What a pool member is doing, in the one word the diagram shows for it. A
 * member holding connections is active; one held in reserve is on standby,
 * as an idle rung is, whether or not the pool has measured it yet.
 */
export function memberState(
  member: PoolMemberFlow | undefined,
  pinned: boolean,
  enabled: boolean,
): MemberState {
  if (!enabled || member?.state === "DISABLED") {
    return "DISABLED";
  }
  if (member?.blocked) {
    return "BLOCKED";
  }
  if ((member?.open ?? 0) > 0) {
    return "ACTIVE";
  }
  if (pinned) {
    return "PINNED";
  }
  if ((member?.opening ?? 0) > 0) {
    return "PROBING";
  }
  if (
    member?.state === "SUSPECT" ||
    member?.state === "CHALLENGER" ||
    member?.state === "PROBING"
  ) {
    return member.state;
  }
  if (member?.failures) {
    return "FAILING";
  }
  return "STANDBY";
}

const TROUBLED: ReadonlySet<MemberState> = new Set([
  "BLOCKED",
  "SUSPECT",
  "FAILING",
]);

/**
 * One pool member across every egress its pool leaves by: the connections it
 * holds and what they carry are added up, its timings are the best taken, and
 * it is blocked only when each egress finds it so. Where the egresses differ,
 * it is active if it holds a connection by any of them, failing if none of
 * them can use it well, and otherwise on standby.
 */
export function sharedMember(
  flows: PoolFlow[],
  id: number,
  enabled: boolean,
): { member: PoolMemberFlow | undefined; state: MemberState } {
  const seen = flows.map((flow) => ({
    member: flow.members.find((candidate) => candidate.id === id),
    pinned: flow.pinnedMember === id,
  }));
  const states = new Set(
    seen.map(({ member, pinned }) => memberState(member, pinned, enabled)),
  );
  const [only = memberState(undefined, false, enabled)] = states;
  const state =
    states.size <= 1
      ? only
      : states.has("ACTIVE")
        ? "ACTIVE"
        : [...states].every((candidate) => TROUBLED.has(candidate))
          ? "FAILING"
          : "STANDBY";
  const members = seen.flatMap(({ member }) => (member ? [member] : []));
  const [first] = members;
  if (!first || members.length === 1) return { member: first, state };
  const sum = (of: (member: PoolMemberFlow) => number) =>
    members.reduce((total, member) => total + of(member), 0);
  const taken = (of: (member: PoolMemberFlow) => number | null) =>
    members.flatMap((member) => of(member) ?? []);
  const connects = taken((member) => member.connectMs);
  const speeds = taken((member) => member.bytesPerSecond);
  return {
    member: {
      ...first,
      open: sum((member) => member.open),
      opening: sum((member) => member.opening),
      warmed: members.some((member) => member.warmed),
      blocked: members.every((member) => member.blocked) ? first.blocked : null,
      connectMs: connects.length ? Math.min(...connects) : null,
      bytesPerSecond: speeds.length ? Math.max(...speeds) : null,
      liveBytesPerSecond: sum((member) => member.liveBytesPerSecond),
      samples: sum((member) => member.samples),
      failures: sum((member) => member.failures),
    },
    state,
  };
}

/**
 * A chain hop's state. Only the first failing hop can be known: the hops
 * before it carried the attempt that far, and the hops after it were never
 * reached.
 */
export function hopState<Status extends string>(
  position: number,
  failingAt: number,
  status: Status,
  enabled: boolean,
): Status | "DISABLED" | "FAILING" | "UP" | "UNREACHED" {
  if (!enabled) {
    return "DISABLED";
  }
  if (position === failingAt) {
    return "FAILING";
  }
  if (failingAt < 0 || status === "ACTIVE") {
    return status;
  }
  return position < failingAt ? "UP" : "UNREACHED";
}

/** What a consumer carries: HTTP (Default outbound, the feeds, the sign-in provider, the search for cross-seeds, browsing I2P sites), Usenet (the servers), Usenet posting (a server's posting), SMB (the shares, the search for them) or torrents. */
export type ConsumerType = "HTTP" | "USENET" | "POSTING" | "SMB" | "TORRENT";

export function consumerType(kind: ConsumerKind): ConsumerType {
  switch (kind) {
    case "SERVER":
      return "USENET";
    case "SERVER_POSTING":
      return "POSTING";
    case "RSS":
    case "OUTBOUND":
    case "SIGN_IN":
    case "CROSS_SEED_SEARCH":
    case "I2P_BROWSING":
      return "HTTP";
    case "SHARE":
    case "SHARE_DISCOVERY":
      return "SMB";
    case "TORRENT_DEFAULT":
    case "TORRENT_CATEGORY":
    case "TORRENT_TRACKER":
      return "TORRENT";
  }
}

/** The word for each kind of consumer. */
export const TYPE_KEYS: Record<ConsumerType, string> = {
  HTTP: "next.networking.routes.typeHttp",
  USENET: "next.networking.routes.typeUsenet",
  POSTING: "next.networking.routes.typePosting",
  SMB: "next.networking.routes.typeSmb",
  TORRENT: "next.networking.routes.typeTorrent",
};

/** The state a consumer's legs add up to: carrying, broken, or waiting. */
export function consumerState(
  flow: Pick<NetworkFlow, "legs">,
  consumer: { key: string },
): "ACTIVE" | "DOWN" | "IDLE" {
  const legs = flow.legs.filter((leg) => leg.consumer === consumer.key);
  if (legs.some((leg) => leg.open > 0)) {
    return "ACTIVE";
  }
  if (
    legs.length > 0 &&
    legs.every((leg) => leg.state === "DOWN" || leg.state === "BLOCKED")
  ) {
    return "DOWN";
  }
  return "IDLE";
}

/**
 * The asks of each leg's public address: one ask at a time per leg, its
 * answer held only while the leg is up and goes the way it went when asked.
 */
export function usePublicChecks(legs: LegFlow[]) {
  const t = useTranslate();
  const [checks, setChecks] = useState<Record<string, PublicCheck>>({});
  const [, askPublic] = useMutation<{ legPublicAddress: LegPublicAddress }>(
    LEG_PUBLIC_ADDRESS,
  );
  const asks = useRef(0);
  // An answer holds only for the leg as it was asked: one whose source, rung or proxy changed, or
  // that is no longer up, lets it go.
  useEffect(() => {
    setChecks((held) => {
      const kept = Object.entries(held).filter(([key, check]) => {
        const leg = legs.find((candidate) => legKey(candidate) === key);
        return leg?.state === "UP" && publicBasis(leg) === check.basis;
      });
      return kept.length === Object.keys(held).length
        ? held
        : Object.fromEntries(kept);
    });
  }, [legs]);
  const heldCheck = (leg: LegFlow) => heldPublicCheck(leg, checks);
  const checkPublic = async (leg: LegFlow) => {
    const key = legKey(leg);
    const basis = publicBasis(leg);
    const id = ++asks.current;
    setChecks((held) => ({
      ...held,
      [key]: { basis, id, kind: "asking" },
    }));
    const result = await askPublic({
      consumer: leg.consumer,
      position: leg.position,
    });
    const answer = result.data?.legPublicAddress;
    setChecks((held) => {
      if (held[key]?.id !== id) {
        return held;
      }
      if (result.error) {
        const error = refusalMessage(t, result.error);
        return { ...held, [key]: { basis, id, kind: "failed", error } };
      }
      if (answer) {
        return { ...held, [key]: { basis, id, kind: "answer", answer } };
      }
      return Object.fromEntries(
        Object.entries(held).filter(([kept]) => kept !== key),
      );
    });
  };
  return { checks, heldCheck, checkPublic };
}

/** One way through a leg: a rung of its ladder, or going direct. */
export type Way = { index: number; rung: Rung | null; status: FlowState };

/** A leg's ways in the order it tries them: its rungs, then going direct where it may. */
export function legWays(leg: LegFlow): Way[] {
  const rungs = leg.path.kind === "DIRECT" ? [] : leg.path.rungs;
  return [
    ...rungs.map((rung, index) => ({
      index,
      rung,
      status: rungStatus(leg, index, false),
    })),
    ...(leg.path.kind === "DIRECT" || leg.path.directFallback
      ? [
          {
            index: rungs.length,
            rung: null,
            status: rungStatus(leg, rungs.length, true),
          },
        ]
      : []),
  ];
}

/** The states a box is drawn as failed in. */
export const FAILED_STATES = new Set(["DOWN", "FAILING", "COOLDOWN"]);

/** The way a leg goes now: the one carrying it, else the first that has not failed, else its first. */
export function wayInUse(ways: Way[]): number {
  const active = ways.findIndex((way) => way.status === "ACTIVE");
  if (active >= 0) return active;
  const standing = ways.findIndex((way) => !FAILED_STATES.has(way.status));
  return standing >= 0 ? standing : 0;
}

/**
 * What the line out of a leg's egress says: its connections while the leg
 * holds them open, else where its share went when it is down.
 */
export function linkWords(
  t: Translate,
  leg: LegFlow,
  holds: boolean,
  open: boolean,
): string | undefined {
  if (!open && leg.state === "DOWN") {
    return holds
      ? t("next.networking.flow.parkedHold")
      : t("next.networking.flow.shareMoved");
  }
  return sustained(leg.consumerKind)
    ? t("next.networking.flow.connections", {
        open: leg.open,
        target: leg.target,
      })
    : undefined;
}

/** A route's last line: how many fallbacks its legs have, and the DNS it asks. */
export function routeFooter(
  t: Translate,
  waysOf: Way[][],
  route: NetworkRoute | null | undefined,
  dnsProfiles: FlowDnsProfile[] | undefined,
): string {
  const fallbacks = Math.max(0, ...waysOf.map((ways) => ways.length - 1));
  const dnsProfile = dnsProfiles?.find(
    (candidate) =>
      candidate.id === (route?.dnsProfileId ?? SYSTEM_DNS_PROFILE_ID),
  );
  return [
    fallbacks
      ? countLabel(t, "next.networking.flow.fallbacks", fallbacks)
      : t("next.networking.flow.noFallback"),
    ...(dnsProfile
      ? [`${t("next.networking.flow.dnsAsk")} ${dnsProfile.name}`]
      : []),
  ].join(" · ");
}

/** What a leg's endpoint says besides its name: the address it left from, its pin, and why it is down. */
export function legEnds(t: Translate, leg: LegFlow): string {
  const reason = reasonText(t, leg.reasons);
  return [
    ...(leg.sourceAddress
      ? [
          t("next.networking.flow.sourceAddress", {
            address: leg.sourceAddress,
          }),
        ]
      : []),
    ...(leg.pinnedAddress
      ? [`${t("next.networking.flow.detailPin")} ${leg.pinnedAddress}`]
      : []),
    ...(reason ? [reason] : []),
  ].join(" · ");
}

/** The address the internet sees a leg at: one checked just now first, else the one trackers and peers report. */
export function publicLine(
  t: Translate,
  leg: LegFlow,
  check: PublicCheck | null,
  name: (id: number) => string,
): string | null {
  if (check?.kind === "answer") {
    return check.answer.proxyId === null
      ? t("next.networking.flow.publicChecked", {
          address: check.answer.address,
        })
      : t("next.networking.flow.publicCheckedVia", {
          address: check.answer.address,
          proxy: name(check.answer.proxyId),
        });
  }
  return leg.publicAddress
    ? t("next.networking.flow.publicReported", {
        address: leg.publicAddress,
      })
    : null;
}

/** One box of a way: what it stands for, what it says, what it is doing, and what picking it edits. */
export type FlowStep = {
  key: string;
  icon: IconName;
  title: string;
  detail: string;
  state: FlowState;
  stateTestId?: string;
  target?: FlowTarget;
};

/** The box a leg leaves from: its egress, and its address. */
export function egressStep(
  t: Translate,
  egress: Egress,
  direct: boolean,
): FlowStep {
  return {
    key: `egress:${egress.id}`,
    icon: "egress",
    title: egress.name,
    detail: [
      ...(direct ? [t("next.networking.route.direct")] : []),
      ...(egress.addresses?.length
        ? egress.addresses
        : [
            egress.sourceAddress ||
              egress.interfaceName ||
              t("next.networking.binding.system"),
          ]),
    ].join(" · "),
    state: egress.health,
    stateTestId: networkIds.flowEgress(egress.id, egress.health),
    target: { kind: "egress", id: egress.id },
  };
}

/** The proxy boxes of one rung: its pool, or each proxy of its chain. */
export function rungSteps(
  t: Translate,
  leg: LegFlow,
  way: Way,
  shared: {
    profiles: ProxyProfile[];
    pools: ProxyPool[];
    flow: Pick<NetworkFlow, "pools">;
  },
  name: (id: number) => string,
  poolName: (id: number | null) => string,
): FlowStep[] {
  const rung = way.rung;
  if (!rung) return [];
  const profile = (id: number | null) =>
    shared.profiles.find((candidate) => candidate.id === id);
  const failing = rungFailure(t, leg, way.index);
  const rungTestId = (state: FlowState) =>
    networkIds.flowRung(leg.position, way.index, state);
  if (rung.kind === "POOL") {
    const pool = shared.pools.find((candidate) => candidate.id === rung.poolId);
    const state = pool?.enabled === false ? "DISABLED" : way.status;
    const live = shared.flow.pools.find(
      (candidate) =>
        candidate.poolId === rung.poolId && candidate.egressId === leg.egressId,
    );
    const held = (live?.members ?? []).reduce(
      (sum, member) => sum + member.open,
      0,
    );
    return [
      {
        key: `pool:${way.index}`,
        icon: "proxies",
        title: poolName(rung.poolId),
        detail: [
          ...(held > 0
            ? [countLabel(t, "next.networking.flow.holding", held)]
            : []),
          ...(failing ? [failing.reason] : []),
        ].join(" · "),
        state,
        stateTestId: rungTestId(state),
        target:
          rung.poolId != null ? { kind: "pool", id: rung.poolId } : undefined,
      },
    ];
  }
  const ids =
    rung.kind === "CHAIN"
      ? rung.chainIds
      : rung.proxyId == null
        ? []
        : [rung.proxyId];
  const failingAt = failing ? ids.indexOf(failing.proxyId) : -1;
  return ids.map((id, position) => {
    const enabled = profile(id)?.enabled !== false;
    const state =
      rung.kind === "CHAIN"
        ? hopState(position, failingAt, way.status, enabled)
        : enabled
          ? way.status
          : "DISABLED";
    const proxy = profile(id);
    return {
      key: `proxy:${way.index}:${id}`,
      icon: "proxies",
      title: name(id),
      detail: [
        ...(proxy ? [proxyLabel(t, proxy)] : []),
        ...(failing && (position === failingAt || failingAt < 0)
          ? [failing.reason]
          : []),
      ].join(" · "),
      state,
      stateTestId: rungTestId(state),
      target: { kind: "proxy", id },
    };
  });
}

/**
 * The steps of one rung where its boxes are drawn elsewhere: each proxy's or
 * the pool's name, and what it is doing for this leg. What holds of the proxy
 * itself is its own box's to say.
 */
export function rungReferences(
  t: Translate,
  leg: LegFlow,
  way: Way,
  name: (id: number) => string,
  poolName: (id: number | null) => string,
): FlowStep[] {
  const rung = way.rung;
  if (!rung) return [];
  const failing = rungFailure(t, leg, way.index);
  const mark = rungMark(leg, way.index, rung.kind, failing !== null);
  const step = (
    id: number,
    state: RungStatus | "DISABLED" | "UP" | "UNREACHED",
  ): FlowStep => ({
    key: `proxy:${way.index}:${id}`,
    icon: "proxies",
    title: name(id),
    detail: "",
    state,
    target: { kind: "proxy", id },
  });
  switch (rung.kind) {
    case "POOL":
      return [
        {
          key: `pool:${way.index}`,
          icon: "proxies",
          title: poolName(rung.poolId),
          detail: "",
          state: mark,
          target:
            rung.poolId != null ? { kind: "pool", id: rung.poolId } : undefined,
        },
      ];
    case "CHAIN": {
      const failingAt = failing ? rung.chainIds.indexOf(failing.proxyId) : -1;
      return rung.chainIds.map((id, position) =>
        step(id, hopState(position, failingAt, mark, true)),
      );
    }
    case "PROXY":
      return rung.proxyId == null ? [] : [step(rung.proxyId, mark)];
  }
}

/** The icon of the box a route ends at: peers for torrents, a server, a share, or a feed. */
export function endpointIcon(kind: ConsumerKind): IconName {
  switch (consumerType(kind)) {
    case "TORRENT":
      return "downloads";
    case "USENET":
    case "POSTING":
      return "providers";
    case "SMB":
      return "shares";
    case "HTTP":
      return kind === "SIGN_IN" ? "security" : "rss";
  }
}

/** The names a way's boxes go by: a proxy's own, or its number; a pool's, or the word for one. */
export function stepNames(
  t: Translate,
  shared: { profiles: ProxyProfile[]; pools: ProxyPool[] },
) {
  const name = (id: number) =>
    shared.profiles.find((candidate) => candidate.id === id)?.name ??
    t("next.networking.proxyNumber", { id });
  const poolName = (id: number | null) =>
    t("next.networking.flow.poolRung", {
      name:
        shared.pools.find((pool) => pool.id === id)?.name ??
        t("next.networking.flow.pool"),
    });
  return { name, poolName };
}

/** What a route carries, and whether a kill switch holds it. */
export function routeKind(
  t: Translate,
  consumer: { kind: ConsumerKind },
  legs: LegFlow[],
): string {
  return [
    t(TYPE_KEYS[consumerType(consumer.kind)]),
    ...(legs.some((leg) => closedPath(leg.path))
      ? [t("next.networking.killSwitch")]
      : []),
  ].join(" · ");
}

/**
 * What a route's card says at its top right, and in which colour: its rate
 * while it carries connections it holds open, amber when on a fallback, else
 * its state.
 */
export function routeHead(
  t: Translate,
  flow: Pick<NetworkFlow, "legs">,
  consumer: { key: string; kind: ConsumerKind },
  legs: LegFlow[],
  waysOf: Way[][],
): { text: string; color: string } {
  const state = consumerState(flow, consumer);
  if (state === "ACTIVE" && sustained(consumer.kind)) {
    const rate = legs.reduce((sum, leg) => sum + (leg.bytesPerSecond ?? 0), 0);
    const onFallback = waysOf.some(
      (ways) => wayInUse(ways) > 0 && ways[wayInUse(ways)]?.status === "ACTIVE",
    );
    return {
      text: formatRate(rate),
      color: onFallback ? stateColor("COOLDOWN") : stateColor("UP"),
    };
  }
  const shown =
    state === "DOWN" && legs.some((leg) => leg.state === "BLOCKED")
      ? "BLOCKED"
      : state;
  return {
    text: stateLabel(t, shown),
    color: state === "IDLE" ? "var(--color-wv-secondary)" : stateColor(shown),
  };
}

/** How thick a carrying line is for the connections open on it. */
export function linkThickness(open: number): number {
  return Math.min(16, Math.round(3 + (open * 2) / 9));
}
