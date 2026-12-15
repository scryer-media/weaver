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
import { useTranslate } from "@/lib/context/translate-context";
import {
  OUTBOUND_CONSUMER,
  type ConsumerKind,
  type Egress,
  type LegFlow,
  type LegPublicAddress,
  type NetworkFlow,
  type NetworkRoute,
  type PoolMemberFlow,
} from "@/lib/networking";
import { refusalMessage } from "@/lib/refusal";

export type FlowConsumer = {
  key: string;
  name: string;
  cap?: number;
  route?: NetworkRoute | null;
};

/** The far end a speed test measures against: what it is, where it is, and what it is doing. */
export type FlowEndpoint = {
  title: string;
  detail: string;
  state: string;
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
  leg.consumer.startsWith("server:") || leg.consumer.startsWith("torrent:");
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
 * server's do. A feed or Default outbound opens one only for a moment, so its
 * legs show no count, speed or plan of connections.
 */
export const sustained = (consumer: string) =>
  consumer !== OUTBOUND_CONSUMER && !consumer.startsWith("rss:");

/**
 * The legs in their routes' order, each route's legs together and in their own order, and the
 * egresses in the order of the legs that leave on them: an egress stands at the mean row of its
 * legs. An egress no shown leg leaves on keeps its place after the ones one does.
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
  const reached = new Map<number, { sum: number; count: number }>();
  for (const [index, leg] of rows.entries()) {
    const at = reached.get(leg.egressId) ?? { sum: 0, count: 0 };
    reached.set(leg.egressId, { sum: at.sum + index, count: at.count + 1 });
  }
  const middle = (egress: Egress) => {
    const at = reached.get(egress.id);
    return at ? at.sum / at.count : rows.length;
  };
  return {
    legs: rows,
    egresses: [...egresses].sort((a, b) => middle(a) - middle(b)),
  };
}

/** What a rung is doing for its leg. `direct` is the rung with no tunnel. */
export function rungStatus(
  leg: LegFlow,
  rungIndex: number,
  direct: boolean,
): string {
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
 * What a pool member is doing, in the one word the diagram shows for it. A
 * member holding connections is active; one held in reserve is on standby,
 * as an idle rung is, whether or not the pool has measured it yet.
 */
export function memberState(
  member: PoolMemberFlow | undefined,
  pinned: boolean,
  enabled: boolean,
): string {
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

/**
 * A chain hop's state. Only the first failing hop can be known: the hops
 * before it carried the attempt that far, and the hops after it were never
 * reached.
 */
export function hopState(
  position: number,
  failingAt: number,
  status: string,
  enabled: boolean,
): string {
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

/** What a consumer carries: HTTP (Default outbound, the feeds), Usenet (the servers), Usenet posting (a server's posting) or torrents. */
export type ConsumerType = "HTTP" | "USENET" | "POSTING" | "TORRENT";

export function consumerType(kind: ConsumerKind): ConsumerType {
  switch (kind) {
    case "SERVER":
      return "USENET";
    case "SERVER_POSTING":
      return "POSTING";
    case "RSS":
    case "OUTBOUND":
      return "HTTP";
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
  TORRENT: "next.networking.routes.typeTorrent",
};

/** The state a consumer's legs add up to: carrying, broken, or waiting. */
export function consumerState(
  flow: Pick<NetworkFlow, "legs">,
  consumer: { key: string },
): string {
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
