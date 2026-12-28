// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * What a proxy's own box says, apart from how it is drawn: its state, a
 * pool's members, a chain's hops, and what it is doing for each leg through
 * it. The diagram's proxy lane and the touch layout's Proxies cards read it.
 */

import type { Translate } from "@/lib/context/translate-context";
import {
  isDown,
  type LegFlow,
  type PathOverride,
  type PoolFlow,
  type PoolMemberFlow,
  type ProxyPool,
} from "@/lib/networking";
import { proxyLabel, type ProxyProfile } from "@/lib/proxies";
import {
  hopState,
  rungFailure,
  rungMark,
  rungReport,
  rungStatus,
  sharedMember,
  stepNames,
  type MemberState,
  type RungStatus,
} from "./flow-facts";
import { formatRate } from "./presentation";
import {
  boxState,
  sharedFailure,
  type BoxState,
  type LaneBox,
  type LaneTarget,
} from "./proxy-lane";

/** One leg through a box, and what the box is doing for it. */
export type BoxSlot = {
  /** The leg's key. */
  key: string;
  leg: LegFlow;
  rung: number;
  /** What the leg's line wears. */
  status: RungStatus | "BLOCKED";
  /** What the slot's mark says. */
  state: RungStatus | "BLOCKED";
  /** The failure this leg met at the box, in our words. */
  reason: string | null;
  /** That failure, when neither the box nor a pool member already says it. */
  said: string | null;
  /** The pool members holding connections on the egress the leg leaves by, while the pool carries it. */
  holding: PoolMemberFlow[];
};
export type BoxMember = {
  id: number;
  state: MemberState | "DOWN";
  live: PoolMemberFlow | undefined;
  /** The pool has timed the member's connections or measured what they deliver. */
  measured: boolean;
  /** The member holds connections for the pool right now. */
  carrying: boolean;
  /** Why the member is out of use; empty when nothing says so. */
  said: string;
};
/** One hop of a chain, and the failures legs met at it. */
export type BoxHop = { id: number; state: BoxState; reasons: string[] };
export type BoxFacts = {
  /** What holds of the box whichever leg asks. */
  state: BoxState | "BLOCKED";
  /** Every failure met at the box, once each. */
  reasons: string[];
  /** The failure every leg through the box met, and the proxy it was met at. */
  shared: { proxyId: number; reason: string } | null;
  hops: BoxHop[];
  /** What carries the pool's traffic first, then the quickest to connect; the unmeasured last. */
  members: BoxMember[];
  slots: BoxSlot[];
};

export function boxFacts(
  { target, slots: through }: LaneBox,
  {
    t,
    legs,
    flows,
    pools,
    profiles,
    overrides,
  }: {
    t: Translate;
    legs: Map<string, LegFlow>;
    flows: PoolFlow[];
    pools: ProxyPool[];
    profiles: ProxyProfile[];
    overrides?: PathOverride;
  },
): BoxFacts {
  const enabled = (id: number | null) =>
    profiles.find((profile) => profile.id === id)?.enabled !== false;
  const switchedOff = (id: number | null) =>
    id !== null &&
    overrides !== undefined &&
    isDown(overrides, { kind: "proxy", id });
  const uses = through.flatMap(({ leg: key, rung }) => {
    const leg = legs.get(key);
    return leg ? [{ key, leg, rung, failing: rungFailure(t, leg, rung) }] : [];
  });
  type Use = (typeof uses)[number];
  /** What a leg says of the box. A pool's one failing member says nothing of the pool. */
  const report = ({ leg, rung, failing }: Use) => {
    const said = rungReport(
      leg,
      rung,
      target.kind !== "POOL" && failing !== null,
    );
    // A lone proxy that just failed is failing, whatever it still holds open.
    return target.kind === "PROXY" && failing && said === "ACTIVE"
      ? "FAILING"
      : said;
  };
  const reasonsAt = (id: number) => [
    ...new Set(
      uses.flatMap(({ failing }) =>
        failing?.proxyId === id ? [failing.reason] : [],
      ),
    ),
  ];

  const configured =
    target.kind === "POOL"
      ? pools.find((candidate) => candidate.id === target.id)
      : undefined;
  // A pool is measured on each egress it leaves by; its box adds up those its legs use.
  const live =
    target.kind === "POOL"
      ? flows.filter(
          (flow) =>
            flow.poolId === target.id &&
            uses.some(({ leg }) => leg.egressId === flow.egressId),
        )
      : [];
  const memberIds =
    target.kind === "POOL"
      ? (configured?.memberIds ?? [
          ...new Set(
            live.flatMap((flow) => flow.members.map((member) => member.id)),
          ),
        ])
      : [];
  // A failing hop says why inside its own box: the hop's in a chain, the member's row in a pool. What
  // every leg met alike is the box's to say; otherwise each leg's slot says what that leg met.
  const met = uses.map(({ failing }) =>
    failing && !memberIds.includes(failing.proxyId) ? failing : null,
  );
  const shared = sharedFailure(met);

  const members = memberIds.map((id): BoxMember => {
    const { member, state } = sharedMember(live, id, enabled(id));
    return {
      id,
      live: member,
      state: switchedOff(id) ? "DOWN" : state,
      measured:
        member != null &&
        (member.connectMs != null || member.bytesPerSecond != null),
      carrying: (member?.open ?? 0) > 0,
      said: member?.blocked ?? reasonsAt(id).join(" "),
    };
  });
  const latency = (member: BoxMember) =>
    member.live?.connectMs ?? Number.POSITIVE_INFINITY;
  members.sort(
    (a, b) =>
      Number(b.state === "ACTIVE") - Number(a.state === "ACTIVE") ||
      latency(a) - latency(b) ||
      0,
  );

  const reports = uses.map(report);
  const chainIds = target.kind === "CHAIN" ? target.ids : [];
  return {
    state:
      target.kind === "KILL_SWITCH"
        ? "BLOCKED"
        : (target.kind === "PROXY" && !enabled(target.id)) ||
            configured?.enabled === false
          ? "DISABLED"
          : target.kind === "PROXY" && switchedOff(target.id)
            ? "DOWN"
            : boxState(reports),
    reasons: [
      ...new Set(met.flatMap((failing) => (failing ? [failing.reason] : []))),
    ],
    shared,
    hops: chainIds.map((id, position) => ({
      id,
      state: switchedOff(id)
        ? "DOWN"
        : enabled(id)
          ? boxState(
              uses.map(({ failing }, index) =>
                hopState(
                  position,
                  failing ? chainIds.indexOf(failing.proxyId) : -1,
                  reports[index]!,
                  true,
                ),
              ),
            )
          : "DISABLED",
      reasons: reasonsAt(id),
    })),
    members,
    slots: uses.map(({ key, leg, rung, failing }, index) => {
      const carried = rungStatus(leg, rung, false);
      return {
        key,
        leg,
        rung,
        status: target.kind === "KILL_SWITCH" ? "BLOCKED" : carried,
        state:
          target.kind === "KILL_SWITCH"
            ? "BLOCKED"
            : rungMark(leg, rung, target.kind, failing !== null),
        reason: failing?.reason ?? null,
        said: shared ? null : (met[index]?.reason ?? null),
        holding:
          carried === "ACTIVE"
            ? (live
                .find((flow) => flow.egressId === leg.egressId)
                ?.members.filter((member) => member.open > 0) ?? [])
            : [],
      };
    }),
  };
}

/** What a box is called: a proxy's name and kind, a pool's name, a chain's proxies in order, or the kill switch. */
export function boxTitle(
  t: Translate,
  target: LaneTarget,
  shared: { profiles: ProxyProfile[]; pools: ProxyPool[] },
): string {
  const { name, poolName } = stepNames(t, shared);
  switch (target.kind) {
    case "PROXY": {
      const proxy = shared.profiles.find(
        (candidate) => candidate.id === target.id,
      );
      return `${name(target.id ?? 0)} · ${proxy ? proxyLabel(t, proxy) : t("next.networking.flow.proxy")}`;
    }
    case "POOL":
      return poolName(target.id);
    case "CHAIN":
      return target.ids.map(name).join(" > ");
    case "KILL_SWITCH":
      return t("next.networking.killSwitch");
  }
}

/** How many connections a pool's members hold between them. */
export const heldBy = (members: BoxMember[]) =>
  members.reduce((sum, member) => sum + (member.live?.open ?? 0), 0);

/**
 * What a pool member's row says under its name: what it carries now, else
 * what the pool has measured of it. A figure the pool has not taken is left
 * out, not dashed.
 */
export function memberWords(
  t: Translate,
  member: BoxMember,
): {
  detail: string | null;
  /** The measured figures, spelled out. */
  timing: string | null;
  /** `detail` starts with how long the member takes to connect. */
  signal: boolean;
} {
  const ms = member.measured ? member.live?.connectMs : null;
  const speed =
    member.measured && member.live?.bytesPerSecond != null
      ? t("next.networking.flow.memberSpeed", {
          rate: formatRate(member.live.bytesPerSecond),
        })
      : null;
  const timings = (latency: string | null) =>
    member.measured
      ? [latency, speed].filter((part) => part !== null).join(" · ")
      : null;
  return {
    detail: member.carrying
      ? t("next.networking.flow.egressLoad", {
          open: member.live?.open ?? 0,
          rate: formatRate(member.live?.liveBytesPerSecond ?? 0),
        })
      : timings(
          ms == null
            ? null
            : t("next.networking.flow.memberLatency", { ms: ms.toFixed(0) }),
        ),
    timing: timings(
      ms == null
        ? null
        : t("next.networking.flow.memberConnect", { ms: ms.toFixed(0) }),
    ),
    signal: !member.carrying && ms != null,
  };
}
