// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { androidApp } from "@/lib/android-bridge";
import {
  memo,
  useEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
  type FocusEvent,
  type ReactNode,
} from "react";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import {
  closedPath,
  isDown,
  CROSS_SEED_SEARCH_CONSUMER,
  OUTBOUND_CONSUMER,
  SIGN_IN_CONSUMER,
  type DownTarget,
  type Egress,
  type LegFlow,
  type NetworkFlow as Flow,
  type PathOverride,
  type PoolFlow,
  type PoolMemberFlow,
  type ProxyPool,
} from "@/lib/networking";
import {
  legLookup,
  serverPill,
  SYSTEM_DNS_PROFILE_ID,
  type FlowDnsList,
  type FlowDnsProfile,
  type LegLookup,
  type LookupDestination,
} from "@/lib/dns";
import { proxyFaultSentence } from "@/lib/proxy-fault";
import { proxyLabel, type ProxyProfile } from "@/lib/proxies";
import { networkIds } from "@/next/testids";
import { EmptyState } from "../../components/chrome";
import { SecondaryButton, Select } from "../../components/controls";
import { Icon } from "../../components/icons";
import { onTv } from "../../components/tv-frame";
import { formatWhen } from "../../data/format";
import { countLabel } from "../../i18n/labels";
import {
  metered,
  quotaHeldState,
  quotaStateLabel,
  quotaSummary,
} from "./egress-quota";
import {
  canCheck,
  heldPublicCheck,
  DNS_PAGE,
  endpointIcon,
  EGRESS_PAGE,
  hopState,
  legKey,
  PROXIES_PAGE,
  routeOrder,
  routePage,
  rungReport,
  rungStatus,
  sharedMember,
  sustained,
  usePublicChecks,
  type FlowConsumer,
  type FlowEndpoint,
  type FlowTarget,
  type MemberState,
  type PublicCheck,
  type RungStatus,
} from "./flow-facts";
import {
  boxState,
  proxyLane,
  stackLane,
  type BoxState,
  type LaneBox,
} from "./proxy-lane";
import { formatRate, stateColor, stateLabel, stateTone } from "./presentation";

export type { FlowEndpoint, FlowTarget } from "./flow-facts";

/** When the figures were taken: the TV app tells it as its lists tell a moment. */
function sampledText(sampledAt: number): string {
  const epochMs = sampledAt * 1000;
  return onTv() ? formatWhen(epochMs) : new Date(epochMs).toISOString();
}

/** The flow's colours: the theme's own tokens, as literal values. The accent stays a variable. */
const INK = {
  ground: "var(--color-wv-app)",
  card: "var(--color-wv-chrome)",
  row: "var(--color-wv-input)",
  rowActive: "var(--color-wv-ok-bg)",
  line: "var(--color-wv-line-strong)",
  control: "var(--color-wv-control)",
  fg: "var(--color-wv-fg)",
  secondary: "var(--color-wv-secondary)",
  muted: "var(--color-wv-muted)",
  faint: "var(--color-wv-faint)",
  accent: "var(--wv-accent)",
  warn: "var(--color-wv-warn)",
  track: "var(--color-wv-track-dash)",
  /** DNS: the lookups, the boxes they leave from and the servers that answer them. */
  dns: "var(--color-wv-dns)",
  dnsFill: "var(--color-wv-dns-fill)",
} as const;
const FONT =
  '"Fira Code Variable", ui-monospace, "SFMono-Regular", Menlo, monospace';
const TITLE_FONT = '"Sora Variable", ui-sans-serif, system-ui, sans-serif';

type Lane = { x: number; width: number; end: number };
const lane = (x: number, width: number): Lane => ({ x, width, end: x + width });
/** The four lanes, left to right: each route's legs, the egress each leaves on, its proxies, its endpoint. Ribbons cross the gaps between them. */
const LEGS = lane(16, 300);
const EGRESS = lane(372, 214);
/** The proxy lane is wide only when a chain lays its hops side by side across it. */
const PROXY_WIDE = lane(642, 440);
const PROXY_REGULAR = lane(642, 260);
const ENDPOINTS_WIDE = lane(1138, 214);
const WIDTH_WIDE = 1368;
const HOP_GAP = 26;
/** How wide each hop of a chain of `hops` is, side by side across the proxy lane. */
const hopWidth = (proxy: Lane, hops: number) =>
  (proxy.width - (hops - 1) * HOP_GAP) / hops;
/** Where each gap between a chain's hops starts and ends across the proxy lane. */
const chainGaps = (proxy: Lane, hops: number): [number, number][] =>
  Array.from({ length: hops - 1 }, (_, gap) => {
    const from = proxy.x + (gap + 1) * hopWidth(proxy, hops) + gap * HOP_GAP;
    return [from, from + HOP_GAP];
  });
const ENDPOINT_BOX_HEIGHT = 76;
const EGRESS_HEIGHT = 108;
/** The row an egress card adds at its bottom for each limit it is held to. */
const EGRESS_LIMIT_ROW = 20;
const EGRESS_GAP = 20;
/** The line each address after an egress's first adds to its card: they stack, one to a line. */
const ADDRESS_LINE = 14;
const LEG_HEIGHT = 64;
const BOX_HEIGHT = 44;
const NOTE_LINE = 12;
/** The space a pool box keeps between its member rows and its head above, and its edge below. */
const MEMBER_GAP = 8;
/** How far a pool's member rows sit in from its box's sides. */
const MEMBER_INSET = 8;
/**
 * The words written on a line where it goes direct: their size, where they start in from the
 * proxy lane's side, and the space the line breaks off for either side of them.
 */
const DIRECT_SIZE = 9.5;
const DIRECT_X = 14;
const DIRECT_GAP = 6;
/** The height a line going direct takes in the proxy lane. */
const DIRECT_ROW = 20;
/** The space between one leg's card and the next, and between what stands in the proxy lane. */
const ROW_GAP = 18;
/** The connections that fill the widest ribbon, unless a cap is larger: twenty is not many. */
const RIBBON_FULL = 100;
/** How thick the widest ribbon is. */
const RIBBON_WIDEST = 28;
/** The row a proxy lane box keeps for each line through it: a full ribbon's height, so no two overlap. */
const SLOT_ROW = RIBBON_WIDEST;
/** The space a box keeps below its last slot. */
const SLOT_END = 6;
/** The row a box adds at its bottom for a DNS pill, the pill's own height, and its words' size. */
const DNS_ROW = 28;
const DNS_PILL = 20;
const DNS_SIZE = 9.5;
/** A DNS answer card: its title's line, then a row for each server or a line saying who it is. */
const DNS_CARD_HEAD = 30;
const DNS_SERVER_ROW = 26;
const DNS_CARD_NOTE = 18;
/** How far a DNS line runs on level, in the gap below a row, before it turns toward its answer. */
const DNS_TURN = 28;

type Point = [number, number];
type Member = {
  id: number;
  state: MemberState | "DOWN";
  live: PoolMemberFlow | undefined;
  /** The pool has timed the member's connections or measured what they deliver. */
  measured: boolean;
  /** The member holds connections for the pool right now. */
  carrying: boolean;
  /** Why the member is out of use, broken to fit its row. */
  note: string[];
  /** Where the member's row starts, below its box's top. */
  top: number;
  height: number;
};
/** One leg's line through a box: what the box is doing for that leg, and where the line meets it. */
type Slot = {
  leg: LegFlow;
  rung: number;
  /** What the line wears. */
  status: RungStatus | "BLOCKED";
  /** What the slot's mark says. */
  state: RungStatus | "BLOCKED";
  /** The failure this leg met at the box, in our words. */
  reason: string | null;
  /** That failure broken to fit the slot, when the box does not already say it for every leg. */
  note: string[];
  /** Where the slot's row starts, below the box's top. */
  top: number;
  height: number;
  /**
   * The pool members carrying the leg: where its line meets each one's row, below the box's top, and
   * the connections the member holds. With none, the line meets the slot's own row.
   */
  carriers: { at: number; open: number }[];
};
/** One hop of a chain, and the failures legs met at it. */
type Hop = { id: number; state: BoxState; reasons: string[] };
/** The lookups that leave through a box for one DNS profile, and the legs they are for. */
type BoxAsk = {
  legs: LegFlow[];
  lookup: LegLookup;
  profile: FlowDnsProfile;
  /** The middle of their pill, below the box's top. */
  mid: number;
};
/** One box of the proxy lane, whatever number of legs pass through it. */
type Block = {
  box: LaneBox;
  height: number;
  /** How tall the box's own words are, above its members and slots. */
  head: number;
  /** What holds of the box whichever leg asks. */
  state: BoxState | "BLOCKED";
  /** The box carries a leg right now. */
  active: boolean;
  /** Every failure met at the box, once each. */
  reasons: string[];
  /** The failure every leg through the box met, broken to fit it, and the chain's hop that says it. */
  note: string[];
  noteHop: number;
  hops: Hop[];
  members: Member[];
  slots: Slot[];
  asks: BoxAsk[];
};
/** One of a leg's lines as it is drawn: the box it passes, null going direct, and where it breaks off and resumes. */
type LegLine = {
  box: string | null;
  branches: { at: number; share: number }[];
  stop: number;
  resume: number;
  /** The gaps between a chain's hops, where the line runs on. */
  gaps: [number, number][];
  status: Slot["status"];
};
/** One leg's row: where its card stands and how tall it is. */
type Row = {
  leg: LegFlow;
  y: number;
  cardHeight: number;
  /** The rows the card adds for its public address and the button that asks it. */
  publicHeight: number;
  note: string[];
};

/**
 * What the reader is pointing at. Its routes are the legs that pass through
 * it; a proxy lane box narrows those to their lines through that box.
 */
type Focus =
  | { kind: "egress"; id: number }
  | { kind: "endpoint"; key: string }
  | { kind: "legs"; keys: string[] }
  | { kind: "box"; key: string };
/** How far everything off the pointed-at routes fades. */
const FADE = 0.2;

/** The line each of a leg's public address rows adds to its card. */
const PUBLIC_ROW = 16;
/** The rows a leg's card adds for its public address: the address shown, and the button that asks. */
const publicRows = (
  leg: LegFlow,
  checks: Record<string, PublicCheck>,
  publicLookup: boolean,
) =>
  (heldPublicCheck(leg, checks)?.kind === "answer" || leg.publicAddress
    ? 1
    : 0) + (canCheck(leg, publicLookup) ? 1 : 0);

/** The limits an egress is held to, each a row at the bottom of its card: its speed limit, then its quota. */
const heldTo = (egress: Egress) => [
  ...(egress.downloadBps !== null || egress.uploadBps !== null
    ? (["speed"] as const)
    : []),
  ...(metered(egress) ? (["quota"] as const) : []),
];

/** An egress's own speed limits, each direction that has one. */
const speedSummary = (egress: Egress) =>
  [
    ...(egress.downloadBps !== null
      ? [`↓ ${formatRate(egress.downloadBps)}`]
      : []),
    ...(egress.uploadBps !== null ? [`↑ ${formatRate(egress.uploadBps)}`] : []),
  ].join(" · ");

/** Monospaced text cut to the width it has, ending in an ellipsis when it was cut. */
function fit(text: string, width: number, size: number) {
  const room = Math.max(1, Math.floor(width / (size * 0.6)));
  return text.length > room ? `${text.slice(0, room - 1)}…` : text;
}

/** Monospaced text broken at its spaces into at most `limit` lines of the width it has. */
function wrap(text: string, width: number, size: number, limit: number) {
  const room = Math.max(1, Math.floor(width / (size * 0.6)));
  const lines: string[] = [];
  for (const word of text.split(/\s+/).filter(Boolean)) {
    const last = lines.length - 1;
    // Whatever is past the last line joins it and is cut there.
    if (
      last >= 0 &&
      (lines.length === limit || `${lines[last]} ${word}`.length <= room)
    ) {
      lines[last] = `${lines[last]} ${word}`;
    } else {
      lines.push(word);
    }
  }
  return lines.map((line) => fit(line, width, size));
}

/** The room a box makes for the lines written under its state. */
const noteHeight = (lines: number) => (lines ? lines * NOTE_LINE + 4 : 0);

/** What answers a lookup, as one key: two lookups with the same one share a card. */
const answerKey = (destination: LookupDestination) =>
  destination.kind === "host"
    ? "host"
    : destination.kind === "list"
      ? `list:${destination.id}`
      : destination.kind === "tunnel"
        ? `tunnel:${destination.proxyId}`
        : `proxy:${destination.proxyId}:${destination.poolId}`;

/**
 * One box of the proxy lane, from its top down: its own words, a slot for
 * each line through it, a pool's members, then the DNS pills of the lookups
 * that leave through it. The box says only what holds of it for every leg; the
 * slots say what it is doing for each.
 */
function laneBlock(
  box: LaneBox,
  {
    t,
    legs,
    flows,
    pools,
    profiles,
    overrides,
    lookups,
    proxyLaneAt,
    toggleWidth,
  }: {
    t: Translate;
    legs: Map<string, LegFlow>;
    flows: PoolFlow[];
    pools: ProxyPool[];
    profiles: ProxyProfile[];
    overrides: PathOverride | undefined;
    lookups: Map<string, { lookup: LegLookup; profile: FlowDnsProfile }>;
    proxyLaneAt: Lane;
    toggleWidth: number;
  },
): Block {
  const { target } = box;
  const enabled = (id: number | null) =>
    profiles.find((profile) => profile.id === id)?.enabled !== false;
  const switchedOff = (id: number | null) =>
    id !== null &&
    overrides !== undefined &&
    isDown(overrides, { kind: "proxy", id });
  const uses = box.slots.flatMap(({ leg: key, rung }) => {
    const leg = legs.get(key);
    if (!leg) return [];
    const hop = leg.failingHops?.find((candidate) => candidate.rung === rung);
    // The hop's failure in our sentence for its code.
    const failing = hop && {
      ...hop,
      reason: proxyFaultSentence(t, { ...hop, message: hop.reason }),
    };
    return [{ key, leg, rung, failing }];
  });
  type Use = (typeof uses)[number];
  /** What a leg says of the box. A pool's one failing member says nothing of the pool. */
  const report = ({ leg, rung, failing }: Use) => {
    const said = rungReport(
      leg,
      rung,
      target.kind !== "POOL" && failing !== undefined,
    );
    // A lone proxy that just failed is failing, whatever it still holds open.
    return target.kind === "PROXY" && failing && said === "ACTIVE"
      ? "FAILING"
      : said;
  };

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
  /** The members holding connections for the pool on the egress a leg carried by it leaves by. */
  const holding = ({ leg, rung }: Use) =>
    rungStatus(leg, rung, false) === "ACTIVE"
      ? (live
          .find((flow) => flow.egressId === leg.egressId)
          ?.members.filter((member) => member.open > 0) ?? [])
      : [];
  const linesTo = new Map<number, Use[]>();
  for (const use of uses) {
    for (const { id } of holding(use)) {
      linesTo.set(id, [...(linesTo.get(id) ?? []), use]);
    }
  }

  const chainIds = target.kind === "CHAIN" ? target.ids : [];
  const boxWidth = chainIds.length
    ? hopWidth(proxyLaneAt, chainIds.length)
    : proxyLaneAt.width;
  const noteLines = chainIds.length ? 4 : 2;
  // A failing hop says why inside its own box: the hop's in a chain, the member's row in a pool. What
  // every leg met alike is the box's to say; otherwise each leg's slot says what that leg met.
  const met = uses.map(({ failing }) =>
    failing && !memberIds.includes(failing.proxyId) ? failing : null,
  );
  const [firstMet] = met;
  const shared =
    firstMet &&
    met.every(
      (failing) =>
        failing?.proxyId === firstMet.proxyId &&
        failing.reason === firstMet.reason,
    )
      ? firstMet
      : null;
  const note = shared ? wrap(shared.reason, boxWidth - 26, 9.5, noteLines) : [];
  const head = BOX_HEIGHT + noteHeight(note.length);

  const members = memberIds.map((id) => {
    const { member, state } = sharedMember(live, id, enabled(id));
    const measured =
      member != null &&
      (member.connectMs != null || member.bytesPerSecond != null);
    const carrying = (member?.open ?? 0) > 0;
    const said =
      member?.blocked ??
      [
        ...new Set(
          uses.flatMap(({ failing }) =>
            failing?.proxyId === id ? [failing.reason] : [],
          ),
        ),
      ].join(" ");
    const lines = said
      ? wrap(said, proxyLaneAt.width - 45 - toggleWidth, 9.5, 2)
      : [];
    return {
      id,
      live: member,
      state: switchedOff(id) ? ("DOWN" as const) : state,
      measured,
      carrying,
      note: lines,
      top: 0,
      // Each line into the member has a ribbon's height of its row.
      height: Math.max(
        (measured || carrying ? 32 : 20) + lines.length * NOTE_LINE,
        (linesTo.get(id)?.length ?? 0) * SLOT_ROW + 2,
      ),
    };
  });
  // What carries the pool's traffic first, then the quickest to connect; the unmeasured last.
  const latency = (member: Member) =>
    member.live?.connectMs ?? Number.POSITIVE_INFINITY;
  members.sort(
    (a, b) =>
      Number(b.state === "ACTIVE") - Number(a.state === "ACTIVE") ||
      latency(a) - latency(b) ||
      0,
  );
  // The slots follow the box's own words, then a pool's members a gap below them.
  const slotNotes = met.map((failing) =>
    failing && !shared
      ? wrap(failing.reason, boxWidth - 45, 9.5, noteLines)
      : [],
  );
  let bottom =
    head +
    slotNotes.reduce(
      (sum, lines) => sum + SLOT_ROW + noteHeight(lines.length),
      0,
    ) +
    (members.length ? MEMBER_GAP : SLOT_END);
  for (const member of members) {
    member.top = bottom;
    bottom += member.height;
  }
  bottom += members.length ? MEMBER_GAP : 0;

  let slotTop = head;
  const slots = uses.map((use, index): Slot => {
    const { leg, rung, failing } = use;
    const status =
      target.kind === "KILL_SWITCH" ? "BLOCKED" : rungStatus(leg, rung, false);
    const lines = slotNotes[index]!;
    const slot: Slot = {
      leg,
      rung,
      status,
      state:
        target.kind === "PROXY" &&
        failing &&
        status !== "DOWN" &&
        status !== "COOLDOWN"
          ? "FAILING"
          : status,
      reason: failing?.reason ?? null,
      note: lines,
      top: slotTop,
      height: SLOT_ROW + noteHeight(lines.length),
      carriers: holding(use).flatMap(({ id, open }) => {
        const member = members.find((candidate) => candidate.id === id);
        const sharing = linesTo.get(id);
        if (!member || !sharing) return [];
        return [
          {
            at:
              member.top +
              ((member.height - 2) * (sharing.indexOf(use) + 0.5)) /
                sharing.length,
            open,
          },
        ];
      }),
    };
    // The lines split between the members in the order those stand.
    slot.carriers.sort((a, b) => a.at - b.at);
    slotTop += slot.height;
    return slot;
  });

  // A lookup at the proxy carrying a leg stands at the bottom of that rung's box, one pill for each
  // profile and way of asking, with the legs it asks for.
  const asks = new Map<string, BoxAsk>();
  for (const { key, leg, rung } of uses) {
    const found = lookups.get(key);
    if (found?.lookup.at !== "proxy" || rung !== (leg.selectedRung ?? 0)) {
      continue;
    }
    const { lookup, profile } = found;
    const same = [
      profile.id,
      lookup.refused,
      lookup.exit?.proxyId,
      lookup.destination && answerKey(lookup.destination),
    ].join("|");
    const ask = asks.get(same);
    if (ask) {
      ask.legs.push(leg);
    } else {
      asks.set(same, {
        legs: [leg],
        lookup,
        profile,
        mid: bottom + 4 + DNS_PILL / 2,
      });
      bottom += DNS_ROW;
    }
  }

  const reports = uses.map(report);
  return {
    box,
    height: bottom,
    head,
    state:
      target.kind === "KILL_SWITCH"
        ? "BLOCKED"
        : (target.kind === "PROXY" && !enabled(target.id)) ||
            configured?.enabled === false
          ? "DISABLED"
          : target.kind === "PROXY" && switchedOff(target.id)
            ? "DOWN"
            : boxState(reports),
    active: slots.some((slot) => slot.status === "ACTIVE"),
    reasons: [
      ...new Set(met.flatMap((failing) => (failing ? [failing.reason] : []))),
    ],
    note,
    noteHop: shared ? Math.max(0, chainIds.indexOf(shared.proxyId)) : 0,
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
      reasons: [
        ...new Set(
          uses.flatMap(({ failing }) =>
            failing?.proxyId === id ? [failing.reason] : [],
          ),
        ),
      ],
    })),
    members,
    slots,
    asks: [...asks.values()],
  };
}

/** The steps from each waypoint to the next: level stretches run straight, the rest ease between heights. */
function steps(points: Point[], shift: number) {
  return points
    .slice(1)
    .map(([x, y], index) => {
      const [fromX, fromY] = points[index]!;
      const mid = (fromX + x) / 2;
      return fromY === y
        ? `L ${x} ${y + shift}`
        : `C ${mid} ${fromY + shift},${mid} ${y + shift},${x} ${y + shift}`;
    })
    .join(" ");
}

/** The line a path with nothing open is drawn as. */
function thread(points: Point[]) {
  const [x, y] = points[0]!;
  return `M ${x} ${y} ${steps(points, 0)}`;
}

/** A ribbon whose thickness is the open connections it carries. */
function band(points: Point[], width: number) {
  const half = width / 2;
  const back = [...points].reverse();
  const [x, y] = points[0]!;
  const [endX, endY] = back[0]!;
  return `M ${x} ${y - half} ${steps(points, -half)} L ${endX} ${endY + half} ${steps(back, half)} Z`;
}

// A route card draws one box per connection. A full row holds this many; more
// connections wrap onto further rows of the same size instead of thinning the boxes.
const CELLS_PER_ROW = 20;
const CELL_ROW_PITCH = 13;
const CELL_HEIGHT = 10;
const MAX_CELLS = 100;
const ENDPOINT_HEIGHT = 106;
const ENDPOINT_GAP = 20;
// Only a server's card counts its connections. A feed's card is its name over
// what it is; Default outbound's, the sign-in provider's and the cross-seed
// search's are their names, which already say it.
const FEED_HEIGHT = 56;
const OUTBOUND_HEIGHT = 38;
const nameOnly = (consumer: string) =>
  consumer === OUTBOUND_CONSUMER ||
  consumer === SIGN_IN_CONSUMER ||
  consumer === CROSS_SEED_SEARCH_CONSUMER;

type EndpointCard = {
  cap: number;
  cells: number;
  rows: number;
  y: number;
  height: number;
  anchor: number;
};

/** Whether a route's card is a small one: a feed's or a share's, which counts no connections. */
const brief = (consumer: string) => !nameOnly(consumer) && !sustained(consumer);

/**
 * Where each route card sits, and where its legs meet it: halfway down, or on
 * a server's card halfway down its first row of connection boxes. A server's
 * card is as tall as those rows need.
 */
function endpointCards(
  consumers: FlowConsumer[],
  legs: LegFlow[],
): Map<string, EndpointCard> {
  const cards = new Map<string, EndpointCard>();
  let y = 58;
  for (const consumer of consumers) {
    const own = legs.filter((leg) => leg.consumer === consumer.key);
    const cap = consumer.cap ?? own.reduce((sum, leg) => sum + leg.target, 0);
    const cells = Math.min(cap, MAX_CELLS);
    const rows = Math.max(1, Math.ceil(cells / CELLS_PER_ROW));
    const height = nameOnly(consumer.key)
      ? OUTBOUND_HEIGHT
      : brief(consumer.key)
        ? FEED_HEIGHT
        : ENDPOINT_HEIGHT + (rows - 1) * CELL_ROW_PITCH;
    cards.set(consumer.key, {
      cap,
      cells,
      rows,
      y,
      height,
      anchor: y + Math.min(height, ENDPOINT_HEIGHT) / 2,
    });
    y += height + ENDPOINT_GAP;
  }
  return cards;
}

/** A linear map from [0, domain] onto [0, range], clamped at both ends. */
function scale(domain: number, range: number) {
  return (value: number) =>
    Math.max(0, Math.min(range, (value / Math.max(1, domain)) * range));
}

/**
 * Animate measurements only: configuration and card positions change once per sample.
 * A flow that arrives with the same legs, each count where it already stands, draws nothing more.
 */
function useMeasurements(legs: LegFlow[]) {
  const [counts, setCounts] = useState<Record<string, number>>({});
  const current = useRef<Record<string, number>>({});
  useEffect(() => {
    const values = legs.map((leg) => ({
      key: legKey(leg),
      from: current.current[legKey(leg)] ?? leg.open,
      to: leg.open,
    }));
    // Every frame would set the counts already held, key for key.
    if (
      Object.keys(current.current).length ===
        new Set(values.map((value) => value.key)).size &&
      values.every(
        (value) =>
          Object.hasOwn(current.current, value.key) && value.from === value.to,
      )
    ) {
      return;
    }
    let start: number | undefined;
    let frame: number;
    const step = (now: number) => {
      if (start === undefined) {
        start = now;
      }
      const progress = Math.min(1, (now - start) / 300);
      const next = Object.fromEntries(
        values.map((value) => [
          value.key,
          value.from + (value.to - value.from) * progress,
        ]),
      );
      current.current = next;
      setCounts(next);
      if (progress < 1) {
        frame = requestAnimationFrame(step);
      }
    };
    frame = requestAnimationFrame(step);
    return () => cancelAnimationFrame(frame);
  }, [legs]);
  return counts;
}

/** A state in the diagram: the square, then the word, in the state's colour. */
const StateText = memo(function StateText({
  x,
  y,
  state,
  label,
  size = 10.5,
  testId,
}: {
  x: number;
  y: number;
  state: string;
  label: string;
  size?: number;
  testId?: string;
}) {
  const color = stateColor(state);
  return (
    <g data-testid={testId}>
      <rect x={x} y={y - 7} width="7" height="7" fill={color} />
      <text x={x + 13} y={y} fill={color} fontSize={size} fontFamily={FONT}>
        {label}
      </text>
    </g>
  );
});

/** The bar down a box's left edge, in the colour of the state the box is in. */
const StateBar = memo(function StateBar({
  x,
  y,
  height,
  state,
}: {
  x: number;
  y: number;
  height: number;
  state: string;
}) {
  return (
    <rect x={x} y={y} width="3" height={height} fill={stateColor(state)} />
  );
});

/** Lines written under a box's state: what went wrong with what the box stands for. */
const Note = memo(
  function Note({ x, y, lines }: { x: number; y: number; lines: string[] }) {
    return (
      <>
        {lines.map((line, index) => (
          <text
            key={index}
            x={x}
            y={y + index * NOTE_LINE}
            fill={INK.muted}
            fontSize="9.5"
          >
            {line}
          </text>
        ))}
      </>
    );
  },
  // The lines are worked out afresh on every sample; the same words draw nothing more.
  (before, after) =>
    before.x === after.x &&
    before.y === after.y &&
    before.lines.length === after.lines.length &&
    before.lines.every((line, index) => line === after.lines[index]),
);

/** A proxy in the lane: its name, then its state, then what is wrong with it, behind its state bar. */
function HopBox({
  x,
  y,
  width,
  height = BOX_HEIGHT,
  title,
  aside,
  state,
  label,
  note = [],
  active,
  toggle,
  toggleWidth = 0,
}: {
  x: number;
  y: number;
  width: number;
  height?: number;
  title: string;
  /** A figure set against the right edge of the title's line. */
  aside?: string;
  state: string;
  label: string;
  note?: string[];
  active: boolean;
  /** The box's Up/Down switch, drawn at the right of the title's line. */
  toggle?: (x: number, y: number) => ReactNode;
  toggleWidth?: number;
}) {
  const down = state === "DOWN";
  const switchRoom = toggle ? toggleWidth + 8 : 0;
  return (
    <g opacity={state === "DISABLED" ? 0.6 : 1}>
      <rect
        x={x}
        y={y}
        width={width}
        height={height}
        fill={active ? INK.rowActive : INK.card}
        stroke={down ? stateColor("DOWN") : INK.line}
        strokeDasharray={down ? "4 4" : undefined}
      />
      <StateBar x={x} y={y} height={height} state={state} />
      <text x={x + 14} y={y + 18} fill={INK.fg} fontSize="11">
        {fit(
          title,
          width - 26 - switchRoom - (aside ? aside.length * 6 + 10 : 0),
          11,
        )}
      </text>
      {aside ? (
        <text
          x={x + width - 12 - switchRoom}
          y={y + 18}
          fill={INK.fg}
          fontSize="10"
          textAnchor="end"
        >
          {aside}
        </text>
      ) : null}
      <StateText
        x={x + 14}
        y={y + 35}
        size={9.5}
        state={state}
        label={fit(label, width - 39, 9.5)}
      />
      <Note x={x + 14} y={y + BOX_HEIGHT + 5} lines={note} />
      {toggle ? toggle(x + width - 10 - toggleWidth, y + 6) : null}
    </g>
  );
}

/** How wide each half of an Up/Down switch is: room for the longer of its two words. */
const switchHalf = (words: readonly string[]) =>
  Math.max(
    24,
    Math.ceil(Math.max(...words.map((word) => word.length)) * 9 * 0.6) + 8,
  );

/**
 * An Up/Down switch drawn inside a box, Up until it is turned: Down leaves the
 * box out of the route a speed test measures. A click does not leave a focus
 * ring behind; the keyboard still shows where it is. On a TV the arrows only
 * pass over it, and OK turns it.
 */
function UpDownSwitch({
  x,
  y,
  half,
  down,
  label,
  words,
  onToggle,
  testId,
}: {
  x: number;
  y: number;
  half: number;
  down: boolean;
  label: string;
  words: readonly [string, string];
  onToggle: () => void;
  testId: string;
}) {
  const tv = androidApp() === "tv";
  const pick = (wantDown: boolean) => {
    if (wantDown !== down) {
      onToggle();
    }
  };
  const turn = (group: Element, wantDown: boolean) => {
    pick(wantDown);
    (group.children[wantDown ? 1 : 0] as SVGGElement | undefined)?.focus();
  };
  return (
    <g
      role="radiogroup"
      aria-label={label}
      data-testid={testId}
      onKeyDown={(event) => {
        const wantDown = ["ArrowRight", "ArrowDown"].includes(event.key)
          ? true
          : ["ArrowLeft", "ArrowUp"].includes(event.key)
            ? false
            : null;
        if (wantDown === null || tv) {
          return;
        }
        event.preventDefault();
        event.stopPropagation();
        turn(event.currentTarget, wantDown);
      }}
    >
      {words.map((word, index) => {
        const isDown = index === 1;
        const checked = isDown === down;
        const color = stateColor(isDown ? "DOWN" : "UP");
        const left = x + index * half;
        return (
          <g
            key={index}
            role="radio"
            data-testid={networkIds.switchSide(testId, isDown ? "down" : "up")}
            aria-checked={checked}
            tabIndex={checked ? 0 : -1}
            className="group wv-own-ring cursor-pointer outline-none"
            onMouseDown={(event) => event.preventDefault()}
            onClick={(event) => {
              event.preventDefault();
              event.stopPropagation();
              pick(isDown);
            }}
            onKeyDown={(event) => {
              if (event.key === "Enter" || event.key === " ") {
                event.preventDefault();
                event.stopPropagation();
                const group = event.currentTarget.parentElement;
                if (tv && group !== null) {
                  turn(group, !down);
                } else {
                  pick(isDown);
                }
              }
            }}
          >
            <rect
              x={left}
              y={y}
              width={half}
              height="16"
              fill={checked ? color : INK.row}
              stroke={checked ? color : INK.control}
            />
            <rect
              x={left + 1.5}
              y={y + 1.5}
              width={half - 3}
              height="13"
              fill="none"
              stroke={tv && checked ? INK.ground : INK.fg}
              strokeWidth={tv ? 2 : undefined}
              className="opacity-0 group-focus-visible:opacity-100"
            />
            <text
              x={left + half / 2}
              y={y + 11.5}
              textAnchor="middle"
              fontSize="9"
              fill={checked ? INK.ground : INK.muted}
            >
              {word}
            </text>
          </g>
        );
      })}
    </g>
  );
}

/** How wide a DNS pill is for its words, with room for a lock before them. */
const pillWidth = (label: string, locked: boolean) =>
  Math.ceil(label.length * DNS_SIZE * 0.6) + 20 + (locked ? 12 : 0);

/** A padlock, centred on `x`, `y`: DNSSEC on the one asking, DoT or DoH on the line. */
function Lock({ x, y, color }: { x: number; y: number; color: string }) {
  return (
    <g aria-hidden="true">
      <rect
        x={x - 4}
        y={y - 1.5}
        width="8"
        height="6"
        rx="1"
        fill="none"
        stroke={color}
        strokeWidth="1.1"
      />
      <path
        d={`M ${x - 2.5} ${y - 1.5} V ${y - 3.5} A 2.5 2.5 0 0 1 ${x + 2.5} ${y - 3.5} V ${y - 1.5}`}
        fill="none"
        stroke={color}
        strokeWidth="1.1"
      />
    </g>
  );
}

/** A round DNS pill: who asks, how a line is carried, or a server that answers. A refused lookup's is in the blocked colour. */
function DnsPill({
  x,
  mid,
  label,
  locked = false,
  refused = false,
  width,
  wire,
}: {
  x: number;
  mid: number;
  label: string;
  locked?: boolean;
  refused?: boolean;
  width?: number;
  /** An encrypted server's transport, locked at the pill's right end. */
  wire?: string;
}) {
  const color = refused ? stateColor("BLOCKED") : INK.dns;
  const shown = width ?? pillWidth(label, locked);
  const textX = x + 10 + (locked ? 12 : 0);
  const wireX = x + shown - 10;
  const wireStart = wire
    ? wireX - Math.ceil(wire.length * DNS_SIZE * 0.6) - 12
    : x + shown - 8;
  return (
    <g>
      <rect
        x={x}
        y={mid - DNS_PILL / 2}
        width={shown}
        height={DNS_PILL}
        rx={DNS_PILL / 2}
        fill={INK.dnsFill}
        stroke={color}
      />
      {locked ? <Lock x={x + 15} y={mid} color={color} /> : null}
      <text x={textX} y={mid + 3.5} fill={INK.secondary} fontSize={DNS_SIZE}>
        {fit(label, wireStart - textX - (wire ? 6 : 0), DNS_SIZE)}
      </text>
      {wire ? (
        <>
          <Lock x={wireStart + 4} y={mid} color={color} />
          <text
            x={wireX}
            y={mid + 3.5}
            fill={color}
            fontSize={DNS_SIZE}
            textAnchor="end"
          >
            {wire}
          </text>
        </>
      ) : null}
    </g>
  );
}

const LESS_MOTION = "(prefers-reduced-motion: reduce)";
const lessMotion = () => window.matchMedia?.(LESS_MOTION).matches === true;
const onMotionChange = (changed: () => void) => {
  const query = window.matchMedia?.(LESS_MOTION);
  query?.addEventListener("change", changed);
  return () => query?.removeEventListener("change", changed);
};

/** Whether the reader asks for less motion, followed while the flow is shown; traffic then stands still. */
const useLessMotion = () =>
  useSyncExternalStore(onMotionChange, lessMotion, () => false);

/** Traffic on a line: dashes that crawl from the egress out toward the endpoint. */
function Traffic({
  points,
  width,
  still,
}: {
  points: Point[];
  width: number;
  still: boolean;
}) {
  return (
    <path
      d={thread(points)}
      fill="none"
      stroke={stateColor("ACTIVE")}
      strokeWidth={width}
      strokeLinecap="round"
      strokeDasharray="18 30"
    >
      {still ? null : (
        <animate
          attributeName="stroke-dashoffset"
          from="48"
          to="0"
          dur="0.8s"
          repeatCount="indefinite"
        />
      )}
    </path>
  );
}

/**
 * Which route leg carries every connection, where it leaves, what it tunnels
 * through, and which endpoint it serves: each route's legs on the left, a
 * split route's with their shares, then the egress each leaves on, then the
 * proxies they tunnel through, then the endpoints, joined by ribbons as thick
 * as the connections they carry. A path with nothing open is a dashed line.
 * Only what a route uses is drawn: an egress with no leg on it has no card.
 *
 * Everything in the proxy lane is drawn once, whatever number of legs use it.
 * A proxy is one box, a chain is its hops in order with its lines running on
 * between them, and a pool lists its members. Every rung of a leg's ladder has
 * a line in to its box and out to the endpoint, whether or not it is the one
 * carrying the leg, at a slot of its own that says whose it is, which rung,
 * and what the box is doing for that leg. A line carrying a pool runs inside
 * its box to the members carrying it, split between them. Going direct has no
 * box: the line crosses the lane, broken where it says it goes direct. A leg
 * behind a kill switch has no rung and may not go direct, so its line stops
 * at the kill switch, one box for every such leg.
 *
 * Every box wears its state as a bar down its left edge, and says what is
 * wrong with it inside itself. A proxy lane box wears only what holds of it
 * for every leg through it. Pointing at a box, with the pointer or by moving
 * keyboard focus to it, lights the routes through it, from egress to endpoint,
 * and fades the rest. Picking a box opens the editor for what it stands for,
 * through `onEdit`; without one the flow is only shown.
 *
 * With `endpoint` it is one route's flow, ending at that box instead of the
 * route's own card: the far end a speed test measures against. It then has no
 * endpoint picker, egress groups or sample time. With `traffic` the lines carrying a leg that is moving
 * bytes move, except those a pointed-at box fades. With `trace`, pointing at
 * a box sets the routes it lights moving the same way, each in its ribbon,
 * along the way each leg takes (or its way through the proxy pointed at); a line that is
 * down, failing or blocked stays still. Nothing moves for a reader who asks
 * for less motion.
 */
export const NetworkFlow = memo(function NetworkFlow({
  flow,
  egresses,
  profiles,
  pools,
  consumers,
  onEdit,
  endpoint,
  traffic = false,
  trace = false,
  toggles,
  fitWidth = false,
  dns,
  publicLookup = false,
}: {
  flow: Flow;
  egresses: Egress[];
  profiles: ProxyProfile[];
  pools: ProxyPool[];
  consumers: FlowConsumer[];
  onEdit?: (target: FlowTarget) => void;
  endpoint?: FlowEndpoint;
  traffic?: boolean;
  trace?: boolean;
  /**
   * What a speed test leaves out, and with `onToggle` a Down switch on every
   * egress, leg, rung, chain hop and pool member to change it. Downed proxies
   * are drawn down here; the caller draws downed legs and rungs into `flow`.
   */
  toggles?: {
    overrides: PathOverride;
    onToggle?: (target: DownTarget) => void;
  };
  /**
   * Drawn scaled to the width it is given, with no route picker: routes
   * chosen by the caller, as a job's panel and its enlarged view show them.
   */
  fitWidth?: boolean;
  /**
   * The route DNS profiles and the server lists they ask. Given them, each
   * leg's lookup is a blue pill in the box it leaves from (the leg for the
   * host, its egress for Weaver's list asked from there, the proxy carrying
   * it for anything asked at or through it), with a blue line to the card of
   * what answers it, below the endpoints.
   */
  dns?: { profiles: FlowDnsProfile[]; lists: FlowDnsList[] };
  /**
   * A button on each up leg of a server or torrent route that asks once,
   * through that leg, which address the internet sees it at. Nothing asks
   * on its own. A torrent leg shows what its trackers report either way.
   */
  publicLookup?: boolean;
}) {
  const t = useTranslate();
  const [hover, setHover] = useState<Focus | null>(null);
  /** The box whose editor was opened last, until focus next lands in the flow. */
  const picked = useRef<Element | null>(null);
  const tv = androidApp() === "tv";
  const {
    checks: publicChecks,
    heldCheck,
    checkPublic,
  } = usePublicChecks(flow.legs);
  const canCheckPublic = (leg: LegFlow) => canCheck(leg, publicLookup);
  const [filter, setFilter] = useState("");
  const [group, setGroup] = useState<number | null>(null);
  const counts = useMeasurements(flow.legs);
  const still = useLessMotion();
  const single = endpoint !== undefined;
  const onToggle = toggles?.onToggle;
  const overrides = toggles?.overrides;
  const switchWords = [
    t("next.networking.speed.upSwitch"),
    t("next.networking.speed.downSwitch"),
  ] as const;
  const half = switchHalf(switchWords);
  const toggleWidth = onToggle ? 2 * half : 0;
  // With one route picked, the flow is that route alone: its legs, the
  // egresses they leave through and its own card.
  const shownLegs = useMemo(
    () =>
      filter ? flow.legs.filter((leg) => leg.consumer === filter) : flow.legs,
    [flow.legs, filter],
  );
  const shown = useMemo(
    () =>
      filter
        ? consumers.filter((consumer) => consumer.key === filter)
        : consumers,
    [consumers, filter],
  );
  // An egress no route leaves through is not part of the flow, so it has no card.
  const used = useMemo(() => {
    const leaving = new Set(shownLegs.map((leg) => leg.egressId));
    return egresses.filter((egress) => leaving.has(egress.id));
  }, [egresses, shownLegs]);
  const grouped = !single && (used.length > 6 || shownLegs.length > 40);
  const order = useMemo(
    () =>
      routeOrder(
        shown,
        shownLegs.filter((leg) => !grouped || group === leg.egressId),
        used,
      ),
    [shown, shownLegs, grouped, group, used],
  );
  const byKey = useMemo(
    () => new Map(consumers.map((consumer) => [consumer.key, consumer])),
    [consumers],
  );
  // How many legs each route splits across: only a split is numbered and shared out.
  const legCounts = useMemo(() => {
    const counted = new Map<string, number>();
    for (const leg of flow.legs)
      counted.set(leg.consumer, (counted.get(leg.consumer) ?? 0) + 1);
    return counted;
  }, [flow.legs]);
  // Each leg's lookup, as its route's profile has it. A leg behind a kill switch dials nothing, so it looks nothing up.
  const lookups = useMemo(() => {
    const found = new Map<
      string,
      { lookup: LegLookup; profile: FlowDnsProfile }
    >();
    if (!dns) return found;
    const profileById = new Map(
      dns.profiles.map((candidate) => [candidate.id, candidate]),
    );
    for (const leg of shownLegs) {
      const chosen = profileById.get(
        byKey.get(leg.consumer)?.route?.dnsProfileId ?? SYSTEM_DNS_PROFILE_ID,
      );
      if (chosen && !closedPath(leg.path)) {
        found.set(legKey(leg), {
          lookup: legLookup(leg, chosen, profiles),
          profile: chosen,
        });
      }
    }
    return found;
  }, [dns, shownLegs, byKey, profiles]);
  // The DNS pills in each egress card, in the order of the legs that reach them, so the lines in never cross.
  // A lookup asked at the egress or from the leg itself stands there, one pill for each profile asking, with
  // the legs it asks for. A leg whose names a proxy looks up gets a pill of its own to pass through, so its
  // line is never lost inside the card.
  const egressSlots = useMemo(() => {
    type Slot =
      | {
          kind: "ask";
          at: string;
          profile: FlowDnsProfile;
          lookup: LegLookup;
          legs: LegFlow[];
        }
      | { kind: "pass"; key: string };
    const slots = new Map<number, Slot[]>();
    for (const leg of order.legs) {
      const found = lookups.get(legKey(leg));
      if (!found) continue;
      const here = slots.get(leg.egressId) ?? [];
      if (found.lookup.at === "proxy") {
        if (found.lookup.refused !== null) continue;
        here.push({ kind: "pass", key: legKey(leg) });
      } else {
        const same = here.find(
          (slot) =>
            slot.kind === "ask" &&
            slot.at === found.lookup.at &&
            slot.profile.id === found.profile.id,
        );
        if (same?.kind === "ask") same.legs.push(leg);
        else
          here.push({
            kind: "ask",
            at: found.lookup.at,
            ...found,
            legs: [leg],
          });
      }
      slots.set(leg.egressId, here);
    }
    return slots;
  }, [order.legs, lookups]);
  // Each egress card in the lane, from the top; one with a speed limit is a row taller, and so is one for each DNS pill.
  const egressCards = useMemo(() => {
    const placed: {
      egress: Egress;
      y: number;
      shift: number;
      base: number;
      height: number;
    }[] = [];
    let top = 58;
    for (const egress of order.egresses) {
      // Everything below the addresses moves down by the ones stacked after the first.
      const shift =
        Math.max(0, (egress.addresses?.length ?? 0) - 1) * ADDRESS_LINE;
      const base =
        EGRESS_HEIGHT + shift + heldTo(egress).length * EGRESS_LIMIT_ROW;
      const pills = egressSlots.get(egress.id)?.length ?? 0;
      const card = {
        egress,
        y: top,
        shift,
        base,
        height: base + pills * DNS_ROW,
      };
      placed.push(card);
      top += card.height + EGRESS_GAP;
    }
    return placed;
  }, [order.egresses, egressSlots]);
  const egressCardById = new Map(
    egressCards.map((placed) => [placed.egress.id, placed]),
  );
  const egressBottom = egressCards.reduce(
    (bottom, card) => Math.max(bottom, card.y + card.height),
    38,
  );
  const cards = useMemo(
    () => endpointCards(shown, flow.legs),
    [shown, flow.legs],
  );
  const cardsBottom = [...cards.values()].reduce(
    (bottom, card) => Math.max(bottom, card.y + card.height),
    0,
  );

  // A chain draws its hops side by side and needs the wide lane; every other proxy box keeps a card's width.
  const chained = order.legs.some(
    (leg) =>
      leg.path.kind !== "DIRECT" &&
      leg.path.rungs.some(
        (rung) => rung.kind === "CHAIN" && rung.chainIds.length > 1,
      ),
  );
  const PROXY = chained ? PROXY_WIDE : PROXY_REGULAR;
  const ENDPOINTS = lane(
    ENDPOINTS_WIDE.x + PROXY.width - PROXY_WIDE.width,
    ENDPOINTS_WIDE.width,
  );
  const WIDTH = WIDTH_WIDE + PROXY.width - PROXY_WIDE.width;
  const layout = useMemo(() => {
    let offset = 58;
    const rows: Row[] = [];
    for (const leg of order.legs) {
      const note = leg.reason ? wrap(leg.reason, LEGS.width - 28, 9.5, 2) : [];
      // The host's lookup, or one refused for want of a proxy, stands at the bottom of the leg's own card.
      // Its public address rows stand under its own lines, above its note.
      const publicHeight =
        publicRows(leg, publicChecks, publicLookup) * PUBLIC_ROW;
      const cardHeight = LEG_HEIGHT + publicHeight + noteHeight(note.length);
      rows.push({ leg, y: offset, cardHeight, publicHeight, note });
      offset += cardHeight + ROW_GAP;
    }
    const lane = proxyLane(
      order.legs.map((leg) => ({ key: legKey(leg), path: leg.path })),
    );
    const legs = new Map(order.legs.map((leg) => [legKey(leg), leg]));
    const rowTops = new Map(rows.map((row) => [legKey(row.leg), row.y]));
    const stacked = lane.items.map((item) =>
      item.kind === "box"
        ? {
            block: laneBlock(item.box, {
              t,
              legs,
              flows: flow.pools,
              pools,
              profiles,
              overrides,
              lookups,
              proxyLaneAt: PROXY,
              toggleWidth,
            }),
          }
        : { direct: item },
    );
    // A leg that only goes direct crosses level with its card where the lane is free there; a direct way
    // backing up a ladder stands among the boxes, after its rungs.
    const measured = stacked.map(({ block, direct }) => {
      const rowTop =
        direct?.beneath === 0 ? rowTops.get(direct.leg) : undefined;
      return {
        height: block ? block.height : DIRECT_ROW,
        level:
          rowTop === undefined
            ? null
            : rowTop + LEG_HEIGHT / 2 - DIRECT_ROW / 2,
      };
    });
    const tops = stackLane(measured, 58, ROW_GAP);
    const blocks: (Block & { y: number })[] = [];
    /** Where each leg's line going direct crosses the lane. */
    const directs = new Map<string, number>();
    for (const [index, { block, direct }] of stacked.entries()) {
      const y = tops[index]!;
      if (block) blocks.push({ ...block, y });
      else directs.set(direct.leg, y + DIRECT_ROW / 2);
    }
    // A flow no leg tunnels through has no proxy lane: the endpoints stand where it would start, and
    // a leg's line runs straight to its endpoint with nothing written on it.
    const tunnelled = blocks.length > 0;
    const laneBottoms = tunnelled
      ? tops.map((y, index) => y + measured[index]!.height)
      : [];
    const laneBottom = laneBottoms.at(-1) ?? 0;
    // The one endpoint stands level with the middle of everything that leads to it.
    const middle =
      (58 + Math.max(offset - ROW_GAP, egressBottom, laneBottom)) / 2;
    const endpointY = Math.max(
      58,
      Math.round(middle - ENDPOINT_BOX_HEIGHT / 2),
    );
    const bottom = Math.max(
      offset - 16,
      egressBottom,
      laneBottom,
      single ? endpointY + ENDPOINT_BOX_HEIGHT : cardsBottom,
    );
    return {
      rows,
      blocks,
      directs,
      lines: lane.lines,
      tunnelled,
      // The gaps a DNS line may run along past what stands right of the egresses.
      gaps: (tunnelled
        ? laneBottoms
        : rows.map((row) => row.y + row.cardHeight)
      ).map((bottom) => bottom + ROW_GAP / 2),
      endpointY,
      height: single ? bottom + 12 : Math.max(bottom + 52, 260),
    };
  }, [
    order.legs,
    flow.pools,
    pools,
    profiles,
    egressBottom,
    cardsBottom,
    single,
    toggleWidth,
    overrides,
    t,
    lookups,
    PROXY,
    publicChecks,
    publicLookup,
  ]);

  const { tunnelled } = layout;
  const blockByKey = new Map(
    layout.blocks.map((block) => [block.box.key, block]),
  );
  const endpoints = tunnelled ? ENDPOINTS : lane(PROXY.x, ENDPOINTS.width);
  const span = tunnelled ? WIDTH : endpoints.end + 16;
  const width = scale(
    Math.max(RIBBON_FULL, ...consumers.map((consumer) => consumer.cap ?? 1)),
    RIBBON_WIDEST,
  );
  const profile = (id: number | null) =>
    profiles.find((candidate) => candidate.id === id);
  const name = (id: number) =>
    profile(id)?.name ?? t("next.networking.proxyNumber", { id });
  /** The public address a leg's card shows: one checked just now first, else the one trackers and peers report. */
  const publicText = (leg: LegFlow) => {
    const check = heldCheck(leg);
    if (check?.kind === "answer") {
      const { address, proxyId } = check.answer;
      return proxyId === null
        ? t("next.networking.flow.publicChecked", { address })
        : t("next.networking.flow.publicCheckedVia", {
            address,
            proxy: name(proxyId),
          });
    }
    return leg.publicAddress
      ? t("next.networking.flow.publicReported", {
          address: leg.publicAddress,
        })
      : null;
  };
  /**
   * The button that asks once which address the internet sees a leg at. It sits inside the card's
   * link, so its click and keys go no further.
   */
  const publicButton = (leg: LegFlow, x: number, top: number, room: number) => {
    const check = heldCheck(leg);
    const asking = check?.kind === "asking";
    const label = asking
      ? t("next.networking.flow.checkingPublic")
      : check?.kind === "failed"
        ? t("next.networking.flow.publicFailed", { error: check.error })
        : t("next.networking.flow.checkPublic");
    const shown = fit(label, room - 12, 9.5);
    const width = Math.min(room, shown.length * 9.5 * 0.6 + 12);
    const ask = () => {
      if (!asking) {
        void checkPublic(leg);
      }
    };
    return (
      <g
        role="button"
        tabIndex={0}
        aria-label={label}
        aria-disabled={asking || undefined}
        data-testid={networkIds.flowPublicCheck(leg.consumer, leg.position)}
        className={`group outline-none ${asking ? "cursor-wait" : "cursor-pointer"}`}
        onMouseDown={(event) => event.preventDefault()}
        onClick={(event) => {
          event.preventDefault();
          event.stopPropagation();
          ask();
        }}
        onKeyDown={(event) => {
          if (event.key === "Enter" || event.key === " ") {
            event.preventDefault();
            event.stopPropagation();
            ask();
          }
        }}
      >
        <title>{label}</title>
        <rect
          x={x}
          y={top}
          width={width}
          height="14"
          fill={INK.row}
          stroke={check?.kind === "failed" ? INK.warn : INK.control}
        />
        <rect
          x={x + 1.5}
          y={top + 1.5}
          width={width - 3}
          height="11"
          fill="none"
          stroke={INK.fg}
          className="opacity-0 group-focus-visible:opacity-100"
        />
        <text
          x={x + 6}
          y={top + 10.5}
          fill={check?.kind === "failed" ? INK.warn : INK.fg}
          fontSize="9.5"
        >
          {shown}
        </text>
      </g>
    );
  };
  /** A leg's source address, labelled as the one it leaves from. */
  const sourceText = (leg: LegFlow, none: string) =>
    leg.sourceAddress
      ? t("next.networking.flow.sourceAddress", { address: leg.sourceAddress })
      : t(none);
  const poolName = (id: number | null) =>
    pools.find((pool) => pool.id === id)?.name ??
    t("next.networking.flow.pool");
  const consumerName = (leg: LegFlow) =>
    byKey.get(leg.consumer)?.name ?? leg.consumer;
  const holds = (leg: LegFlow) =>
    byKey.get(leg.consumer)?.route?.failover === "HOLD";

  // The box under the pointer or the keyboard picks the routes to light. Everything else fades, and
  // with nothing pointed at the whole flow is lit.
  const focus = hover;
  const focusLegs = new Set(
    focus?.kind === "legs"
      ? focus.keys
      : focus?.kind === "box"
        ? blockByKey.get(focus.key)?.slots.map((slot) => legKey(slot.leg))
        : [],
  );
  const onRoute = (leg: LegFlow) =>
    !focus ||
    (focus.kind === "egress"
      ? leg.egressId === focus.id
      : focus.kind === "endpoint"
        ? leg.consumer === focus.key
        : focusLegs.has(legKey(leg)));
  /** Whether a leg's line through a proxy lane box is lit; `box` is null for its line going direct. */
  const onWay = (leg: LegFlow, box: string | null) =>
    onRoute(leg) && (focus?.kind !== "box" || focus.key === box);
  const lit = layout.rows.filter(({ leg }) => onRoute(leg));
  const egressLit = (id: number) =>
    !focus ||
    (focus.kind === "egress"
      ? focus.id === id
      : lit.some(({ leg }) => leg.egressId === id));
  const endpointLit = (key: string) =>
    !focus ||
    (focus.kind === "endpoint"
      ? focus.key === key
      : lit.some(({ leg }) => leg.consumer === key));
  const point = (target: Focus) => ({
    onPointerEnter: () => setHover(target),
    onPointerLeave: () => setHover(null),
    // The keyboard and a TV's remote point by moving focus. A click's focus is the pointer's, and the
    // focus an editor hands back to the box it was opened from is not the reader pointing at it.
    onFocus: (event: FocusEvent<SVGGElement>) => {
      const handedBack = picked.current === event.target;
      picked.current = null;
      if (tv || (!handedBack && event.target.matches(":focus-visible"))) {
        setHover(target);
      }
    },
    onBlur: () => setHover(null),
  });
  /**
   * A box that opens the editor for what it stands for. It is a real link to that thing's page; on
   * screen the editor opens over the flow instead. Where the flow is only shown, it is just the box.
   */
  function card(
    target: FlowTarget | null,
    href: string,
    children: ReactNode,
    label?: string,
    key?: number,
    testId?: string,
  ) {
    if (!onEdit || !target) {
      return <g key={key}>{children}</g>;
    }
    return (
      <a
        key={key}
        href={href}
        aria-label={label}
        data-testid={testId}
        onClick={(event) => {
          event.preventDefault();
          // The editor covers the box, so the pointer leaves it without saying so.
          setHover(null);
          picked.current = event.currentTarget;
          onEdit(target);
        }}
      >
        {children}
      </a>
    );
  }
  const proxyTarget = (id: number | null): FlowTarget | null =>
    id == null ? null : { kind: "proxy", id };
  /** The test ID of the switch that takes `target` down. */
  const switchId = (target: DownTarget) =>
    target.kind === "leg"
      ? networkIds.legSwitch(target.position)
      : target.kind === "rung"
        ? networkIds.rungSwitch(target.leg, target.rung)
        : target.kind === "proxy"
          ? networkIds.proxySwitch(target.id)
          : networkIds.egressSwitch(target.id);
  /** The Up/Down switch for one box, while a speed test is being set up. */
  const toggle = (target: DownTarget, label: string) =>
    toggles && onToggle
      ? (x: number, y: number) => (
          <UpDownSwitch
            x={x}
            y={y}
            half={half}
            down={isDown(toggles.overrides, target)}
            label={label}
            words={switchWords}
            onToggle={() => onToggle(target)}
            testId={switchId(target)}
          />
        )
      : undefined;
  /** What a leg's line going direct is doing, past the rungs of its ladder. */
  const directStatus = (leg: LegFlow) =>
    rungStatus(
      leg,
      leg.path.kind === "DIRECT" ? 0 : leg.path.rungs.length,
      true,
    );
  const directLabel = (leg: LegFlow) =>
    `${t("next.networking.route.direct")} · ${stateLabel(t, directStatus(leg))}`;

  // DNS: a pill for each lookup in the box it leaves from, a card below the endpoints for each
  // thing that answers, and a line from one to the other.
  const exitName = (
    exit: { proxyId: number | null; poolId: number | null } | null,
  ) =>
    exit?.proxyId != null ? name(exit.proxyId) : poolName(exit?.poolId ?? null);
  const listById = new Map((dns?.lists ?? []).map((list) => [list.id, list]));
  const rowByKey = new Map(layout.rows.map((row) => [legKey(row.leg), row]));
  /** The box a lookup leaves from, where its pill stands in it, and the gap below the row its line runs along. */
  type Origin = { x: number; mid: number; boxEnd: number; gapY: number | null };
  const origins: {
    origin: Origin;
    lookup: LegLookup;
    profile: FlowDnsProfile;
    legs: LegFlow[];
  }[] = [];
  for (const { box, y, asks } of layout.blocks) {
    const hops = box.target.kind === "CHAIN" ? box.target.ids.length : 1;
    const x = PROXY.x + (hops - 1) * (hopWidth(PROXY, hops) + HOP_GAP) + 14;
    for (const { mid, lookup, profile, legs } of asks) {
      origins.push({
        origin: { x, mid: y + mid, boxEnd: PROXY.end, gapY: null },
        lookup,
        profile,
        legs,
      });
    }
  }
  // A line out of an egress runs along the first gap between rows at or below its pill, so it never jogs up;
  // below every row, nothing stands in its way and it runs straight to its answer. Lines sharing a gap
  // run a few pixels apart in it, in the order their pills stand.
  const egressOrigins: (typeof origins)[number][] = [];
  for (const { egress, y, base } of egressCards) {
    for (const [index, ask] of (egressSlots.get(egress.id) ?? []).entries()) {
      if (ask.kind !== "ask") continue;
      const mid = y + base + index * DNS_ROW + 4 + DNS_PILL / 2;
      egressOrigins.push({
        origin: {
          x: EGRESS.x + 14,
          mid,
          boxEnd: EGRESS.end,
          gapY: layout.gaps.find((gap) => gap >= mid - 2) ?? null,
        },
        lookup: ask.lookup,
        profile: ask.profile,
        legs: ask.legs,
      });
    }
  }
  const sharing = new Map<number, typeof egressOrigins>();
  for (const found of egressOrigins) {
    if (found.origin.gapY !== null)
      sharing.set(found.origin.gapY, [
        ...(sharing.get(found.origin.gapY) ?? []),
        found,
      ]);
  }
  for (const [gap, sharers] of sharing) {
    sharers.sort((a, b) => a.origin.mid - b.origin.mid);
    for (const [index, { origin }] of sharers.entries()) {
      origin.gapY =
        gap + Math.max(-7, Math.min(7, (index - (sharers.length - 1) / 2) * 5));
    }
  }
  origins.push(...egressOrigins);
  // Lines run to their answers in the order they leave, top first, and the answers stack in that order, so
  // no line crosses another on its way down.
  origins.sort(
    (a, b) => (a.origin.gapY ?? a.origin.mid) - (b.origin.gapY ?? b.origin.mid),
  );
  // What answers, in the order the lookups reach it, stacked below the endpoints.
  const answers: {
    key: string;
    destination: LookupDestination;
    y: number;
    height: number;
    title: string;
    note: string | null;
    servers: { label: string; wire: string | undefined }[];
    target: FlowTarget | null;
    lit: boolean;
  }[] = [];
  const answerByKey = new Map<string, (typeof answers)[number]>();
  const wireWords = { TLS: "dnsWireTls", HTTPS: "dnsWireHttps" } as const;
  let answerTop =
    (single ? layout.endpointY + ENDPOINT_BOX_HEIGHT : cardsBottom) +
    ENDPOINT_GAP +
    18;
  for (const { lookup, legs } of origins) {
    const destination = lookup.destination;
    if (!destination) continue;
    const key = answerKey(destination);
    const lit = legs.some(onRoute);
    const seen = answerByKey.get(key);
    if (seen) {
      seen.lit ||= lit;
      continue;
    }
    const list =
      destination.kind === "list" && destination.id !== null
        ? listById.get(destination.id)
        : undefined;
    const tunnel =
      destination.kind === "tunnel" ? profile(destination.proxyId) : undefined;
    // A plain server says nothing of its transport; DoT and DoH are named on it. A tunnel's servers are asked plainly inside it.
    const servers =
      destination.kind === "list"
        ? (list?.servers.map((server) => ({
            label: serverPill(server),
            wire:
              server.wire === "PLAIN"
                ? undefined
                : t(`next.networking.flow.${wireWords[server.wire]}`),
          })) ?? [])
        : destination.kind === "tunnel"
          ? (tunnel?.dnsServers ?? []).map((label) => ({
              label,
              wire: undefined,
            }))
          : [];
    const title =
      destination.kind === "host"
        ? t("next.networking.flow.dnsHostCard")
        : destination.kind === "list"
          ? (list?.name ?? t("next.networking.flow.dnsListMissing"))
          : destination.kind === "tunnel"
            ? t("next.networking.flow.dnsTunnelCard", {
                proxy: name(destination.proxyId),
              })
            : t("next.networking.flow.dnsProxyCard", {
                proxy: exitName(destination),
              });
    const note =
      destination.kind === "host"
        ? t("next.networking.flow.dnsHostNote")
        : destination.kind === "tunnel"
          ? t("next.networking.flow.dnsTunnelNote")
          : destination.kind === "proxy"
            ? t("next.networking.flow.dnsProxyNote")
            : null;
    const target: FlowTarget | null =
      destination.kind === "list"
        ? destination.id === null
          ? null
          : { kind: "dnsList", id: destination.id }
        : destination.kind === "tunnel"
          ? { kind: "proxy", id: destination.proxyId }
          : destination.kind === "proxy"
            ? destination.proxyId != null
              ? { kind: "proxy", id: destination.proxyId }
              : destination.poolId != null
                ? { kind: "pool", id: destination.poolId }
                : null
            : null;
    const height =
      DNS_CARD_HEAD +
      (note ? DNS_CARD_NOTE : 0) +
      servers.length * DNS_SERVER_ROW +
      6;
    const answer = {
      key,
      destination,
      y: answerTop,
      height,
      title,
      note,
      servers,
      target,
      lit,
    };
    answers.push(answer);
    answerByKey.set(key, answer);
    answerTop += height + ENDPOINT_GAP;
  }
  const egressNames = new Map(
    egresses.map((egress) => [egress.id, egress.name]),
  );
  // Where a lookup's line turns from the gap below its row toward its answer: the higher the gap, the
  // further right it turns, so a line turning down passes in front of the gaps below it, not across them.
  const gaps = [
    ...new Set(
      origins.flatMap(({ origin }) =>
        origin.gapY === null ? [] : [origin.gapY],
      ),
    ),
  ].sort((a, b) => a - b);
  const approachAt = (gapY: number) =>
    endpoints.x - 28 - gaps.indexOf(gapY) * 10;
  const asks = origins.map(
    ({ origin, lookup, profile: chosen, legs }, index) => {
      const leg = legs[0]!;
      // The pill says only that names are looked up here; who asks, and how, is in its tooltip.
      const label = t(
        lookup.asker === null
          ? "next.networking.flow.dnsRefused"
          : "next.networking.flow.dnsAsk",
      );
      const list =
        lookup.destination?.kind === "list" && lookup.destination.id !== null
          ? listById.get(lookup.destination.id)
          : undefined;
      const egressName = egressNames.get(leg.egressId) ?? "";
      const values = {
        profile: chosen.name,
        proxy: exitName(lookup.exit),
        list: list?.name ?? chosen.name,
        from: egressName,
      };
      const says = [
        lookup.refused === "NO_PROXY"
          ? t("next.networking.flow.dnsRefusedNoProxy", values)
          : lookup.refused === "NO_TUNNEL_DNS"
            ? t("next.networking.flow.dnsRefusedNoTunnelDns", values)
            : lookup.refused === "ONLY_WIREGUARD_VALIDATES"
              ? t("next.networking.flow.dnsRefusedValidate", values)
              : lookup.asker === "HOST"
                ? t(
                    lookup.fallback
                      ? "next.networking.flow.dnsSaysFallback"
                      : "next.networking.flow.dnsSaysHost",
                    values,
                  )
                : lookup.asker === "PROXY"
                  ? t("next.networking.flow.dnsSaysProxy", values)
                  : lookup.destination?.kind === "tunnel"
                    ? t("next.networking.flow.dnsSaysTunnel", values)
                    : t(
                        lookup.at === "proxy"
                          ? "next.networking.flow.dnsSaysListThrough"
                          : "next.networking.flow.dnsSaysList",
                        values,
                      ),
        ...(lookup.validates && !lookup.refused
          ? [t("next.networking.flow.dnsSaysValidates")]
          : []),
      ].join(" ");
      const answer = lookup.destination
        ? answerByKey.get(answerKey(lookup.destination))
        : undefined;
      const destY = answer ? answer.y + 17 : undefined;
      // Where a leg's line meets its own pill in the egress it leaves on, below that egress's own pills.
      const passOf = (fed: LegFlow) => {
        const through = egressCardById.get(fed.egressId);
        const passIndex =
          egressSlots
            .get(fed.egressId)
            ?.findIndex(
              (slot) => slot.kind === "pass" && slot.key === legKey(fed),
            ) ?? -1;
        return through && passIndex >= 0
          ? through.y + through.base + passIndex * DNS_ROW + 4 + DNS_PILL / 2
          : null;
      };
      // Out of its box, along the gap below its row where it has one, then to its answer.
      const line: Point[] | null =
        destY === undefined
          ? null
          : origin.gapY !== null &&
              approachAt(origin.gapY) - origin.boxEnd > 2 * DNS_TURN
            ? [
                [origin.boxEnd, origin.mid],
                [origin.boxEnd + DNS_TURN, origin.gapY],
                [approachAt(origin.gapY), origin.gapY],
                [endpoints.x, destY],
              ]
            : [
                [origin.boxEnd, origin.mid],
                [endpoints.x, destY],
              ];
      // A line from each leg's card to the box that asks for it says which route the lookup is for: into the
      // egress it leaves through, or on through that egress to the proxy carrying it.
      const entry = origin.x - 14;
      const feeds = legs.flatMap((fed) => {
        const row = rowByKey.get(legKey(fed));
        if (!row) return [];
        const start: Point = [LEGS.end, row.y + row.cardHeight - 14];
        const pass = lookup.at === "proxy" ? passOf(fed) : null;
        const paths: Point[][] =
          lookup.at !== "proxy"
            ? [[start, [EGRESS.x, origin.mid]]]
            : pass !== null
              ? [
                  [start, [EGRESS.x, pass]],
                  [
                    [EGRESS.end, pass],
                    [entry, origin.mid],
                  ],
                ]
              : [[start, [entry, origin.mid]]];
        return [
          { key: legKey(fed), y: start[1], paths, pass, lit: onRoute(fed) },
        ];
      });
      return {
        key: `${index}:${legKey(leg)}:${chosen.id}`,
        ...origin,
        legs,
        profile: chosen,
        label,
        says,
        locked: lookup.validates && !lookup.refused,
        refused: lookup.refused !== null,
        width: Math.min(
          pillWidth(label, lookup.validates),
          origin.boxEnd - origin.x - 14,
        ),
        line,
        feeds,
        entry,
        // A pill reached from a leg's card has its line come in at the box's edge.
        enters: feeds.length > 0,
        target:
          chosen.id === SYSTEM_DNS_PROFILE_ID
            ? ({ kind: "route", consumer: leg.consumer } as const)
            : ({ kind: "dnsProfile", id: chosen.id } as const),
        lit: legs.some(onRoute),
      };
    },
  );
  const drawnHeight = answers.length
    ? Math.max(layout.height, answerTop + 32)
    : layout.height;

  /** Whether a leg's route is split across several: only then are its legs told apart by number. */
  const isSplit = (leg: LegFlow) =>
    sustained(leg.consumer) && (legCounts.get(leg.consumer) ?? 1) > 1;
  /** A leg's name as its card has it, the route's own name cut so the whole fits `room`. */
  const legName = (leg: LegFlow, room: number, size: number) => {
    const position = leg.position + 1;
    if (single && sustained(leg.consumer)) {
      return t("next.networking.flow.legShort", { position });
    }
    if (!isSplit(leg)) return fit(consumerName(leg), room, size);
    const bare = t("next.networking.flow.legTitle", { name: "", position });
    return t("next.networking.flow.legTitle", {
      name: fit(consumerName(leg), room - bare.length * size * 0.6, size),
      position,
    });
  };
  /**
   * The rows of a box's lines: whose each is, which rung of that leg's ladder it is where the ladder
   * has more ways than one, and what the box is doing for that leg. A chain says whose in its last hop,
   * and what it is doing in its first.
   */
  function slotRows(block: Block & { y: number }) {
    const { target, key: boxKey } = block.box;
    const hops = target.kind === "CHAIN" ? target.ids.length : 1;
    const boxWidth = hopWidth(PROXY, hops);
    const boxLit = block.slots.some(({ leg }) => onWay(leg, boxKey));
    return block.slots.map((slot) => {
      const { leg, rung, state } = slot;
      const key = `${legKey(leg)}:${rung}`;
      const top = block.y + slot.top;
      const baseline = top + SLOT_ROW / 2 + 3.5;
      const switched = target.kind === "PROXY" || target.kind === "POOL";
      const rungName = t("next.networking.route.rungTarget", {
        leg: leg.position + 1,
        rung: rung + 1,
      });
      const rungToggle = switched
        ? toggle({ kind: "rung", leg: leg.position, rung }, rungName)
        : undefined;
      const room = boxWidth - 45 - (rungToggle ? toggleWidth + 8 : 0);
      const ordinal =
        (layout.lines.get(legKey(leg))?.length ?? 1) > 1
          ? [String(rung + 1)]
          : [];
      const said = stateLabel(t, state);
      /** Whose the line is and which of their rungs, in `chars` characters. */
      const whose = (chars: number) =>
        [
          ...ordinal,
          legName(
            leg,
            (chars - (ordinal.length ? ordinal[0]!.length + 3 : 0)) * 9.5 * 0.6,
            9.5,
          ),
        ].join(" · ");
      const chars = room / (9.5 * 0.6);
      const words =
        hops > 1 ? said : `${whose(chars - said.length - 3)} · ${said}`;
      const row = (
        <>
          <title>
            {[
              consumerName(leg),
              ...(target.kind === "KILL_SWITCH" ? [] : [rungName]),
              said,
              ...(slot.reason ? [slot.reason] : []),
            ].join(" · ")}
          </title>
          {Array.from({ length: hops }, (_, hop) => (
            <rect
              key={hop}
              x={PROXY.x + hop * (boxWidth + HOP_GAP) + MEMBER_INSET}
              y={top + 2}
              width={boxWidth - 2 * MEMBER_INSET}
              height={slot.height - 4}
              fill={INK.row}
            />
          ))}
          <StateText
            x={PROXY.x + 16}
            y={baseline}
            size={9.5}
            state={state}
            label={fit(words, room, 9.5)}
            testId={
              target.kind === "KILL_SWITCH"
                ? undefined
                : networkIds.flowRung(leg.position, rung, state)
            }
          />
          {hops > 1 ? (
            <text
              x={PROXY.end - boxWidth + 16}
              y={baseline}
              fill={INK.secondary}
              fontSize="9.5"
            >
              {whose((boxWidth - 32) / (9.5 * 0.6))}
            </text>
          ) : null}
          <Note x={PROXY.x + 29} y={top + SLOT_ROW + 5} lines={slot.note} />
          {rungToggle?.(PROXY.end - 16 - toggleWidth, top + 6)}
        </>
      );
      return (
        // A box that is faded whole fades its slots with it.
        <g key={key} opacity={boxLit && !onWay(leg, boxKey) ? FADE : undefined}>
          {target.kind === "KILL_SWITCH"
            ? card(
                { kind: "route", consumer: leg.consumer },
                routePage(leg.consumer),
                row,
                t("next.networking.flow.openKillSwitch", {
                  name: consumerName(leg),
                }),
              )
            : row}
        </g>
      );
    });
  }

  /** One box of the proxy lane: a proxy, a pool, a chain or the kill switch, with the lines of every leg through it. */
  function laneBox(block: Block & { y: number }) {
    const { box, y, state, active, members, height } = block;
    const { target } = box;
    const around = {
      opacity: block.slots.some(({ leg }) => onWay(leg, box.key))
        ? undefined
        : FADE,
      ...point({ kind: "box", key: box.key }),
    };
    // The whole box answers the pointer, the gaps between its parts included.
    const ground = (
      <rect
        x={PROXY.x}
        y={y}
        width={PROXY.width}
        height={height}
        fill="transparent"
      />
    );
    const why = block.reasons.length ? (
      <title>{block.reasons.join(" · ")}</title>
    ) : null;

    switch (target.kind) {
      case "CHAIN": {
        const boxWidth = hopWidth(PROXY, target.ids.length);
        return (
          <g
            key={box.key}
            role="group"
            aria-label={target.ids.map(name).join(" > ")}
            {...around}
          >
            {ground}
            {block.hops.map((hop, position) => (
              <g key={hop.id}>
                <title>{[name(hop.id), ...hop.reasons].join(" · ")}</title>
                {card(
                  proxyTarget(hop.id),
                  PROXIES_PAGE,
                  <HopBox
                    x={PROXY.x + position * (boxWidth + HOP_GAP)}
                    y={y}
                    width={boxWidth}
                    height={height}
                    title={name(hop.id)}
                    state={hop.state}
                    label={stateLabel(t, hop.state)}
                    note={position === block.noteHop ? block.note : []}
                    active={active}
                    toggle={toggle({ kind: "proxy", id: hop.id }, name(hop.id))}
                    toggleWidth={toggleWidth}
                  />,
                )}
              </g>
            ))}
            {/* Written over the hops: picking a hop goes through to it. */}
            <g pointerEvents="none">{slotRows(block)}</g>
          </g>
        );
      }
      case "POOL": {
        const held = members.reduce(
          (sum, member) => sum + (member.live?.open ?? 0),
          0,
        );
        return (
          <g key={box.key} {...around}>
            {why}
            {/* The box itself is laid under the lines, so one carrying the pool runs inside it to the member. */}
            {ground}
            {card(
              target.id == null ? null : { kind: "pool", id: target.id },
              PROXIES_PAGE,
              <>
                <HopBox
                  x={PROXY.x}
                  y={y}
                  width={PROXY.width}
                  height={block.head}
                  title={t("next.networking.flow.poolRung", {
                    name: poolName(target.id),
                  })}
                  aside={
                    held > 0
                      ? countLabel(t, "next.networking.flow.holding", held)
                      : undefined
                  }
                  state={state}
                  label={stateLabel(t, state)}
                  note={block.note}
                  active={active}
                />
                {slotRows(block)}
              </>,
            )}
            <StateBar x={PROXY.x} y={y} height={height} state={state} />
            <g
              role="group"
              aria-label={t("next.networking.flow.poolMembers", {
                name: poolName(target.id),
              })}
            >
              {members.map((member) => {
                const top = y + member.top;
                // Only what the pool has measured: a figure it has not taken is left out, not dashed.
                const ms = member.measured ? member.live?.connectMs : null;
                const speed =
                  member.measured && member.live?.bytesPerSecond != null
                    ? t("next.networking.flow.memberSpeed", {
                        rate: formatRate(member.live.bytesPerSecond),
                      })
                    : null;
                const timings = (latency: string | null) =>
                  member.measured
                    ? [latency, speed]
                        .filter((part) => part !== null)
                        .join(" · ")
                    : null;
                // The hover has no room for the signal mark, so it says what the figure is.
                const timing = timings(
                  ms == null
                    ? null
                    : t("next.networking.flow.memberConnect", {
                        ms: ms.toFixed(0),
                      }),
                );
                // A member carrying traffic shows what it carries now; its timings move to the hover.
                const signal = !member.carrying && ms != null;
                const detail = member.carrying
                  ? t("next.networking.flow.egressLoad", {
                      open: member.live?.open ?? 0,
                      rate: formatRate(member.live?.liveBytesPerSecond ?? 0),
                    })
                  : timings(
                      ms == null
                        ? null
                        : t("next.networking.flow.memberLatency", {
                            ms: ms.toFixed(0),
                          }),
                    );
                const detailX = PROXY.x + 29 + (signal ? 14 : 0);
                return card(
                  proxyTarget(member.id),
                  PROXIES_PAGE,
                  <g opacity={member.state === "DISABLED" ? 0.6 : 1}>
                    {member.carrying && timing ? <title>{timing}</title> : null}
                    <rect
                      x={PROXY.x + MEMBER_INSET}
                      y={top}
                      width={PROXY.width - 2 * MEMBER_INSET}
                      height={member.height - 2}
                      fill={member.carrying ? INK.rowActive : INK.row}
                    />
                    <rect
                      x={PROXY.x + 16}
                      y={top + 6}
                      width="7"
                      height="7"
                      fill={stateColor(member.state)}
                    />
                    <text
                      x={PROXY.x + 29}
                      y={top + 13}
                      fill={INK.secondary}
                      fontSize="10"
                    >
                      {`${fit(name(member.id), PROXY.width / 2 - 20, 10)} · ${stateLabel(t, member.state)}`}
                    </text>
                    {signal ? (
                      <g
                        transform={`translate(${PROXY.x + 29} ${top + 17})`}
                        color={INK.muted}
                      >
                        <Icon name="signal" size={10} />
                      </g>
                    ) : null}
                    {detail ? (
                      <text
                        x={detailX}
                        y={top + 25}
                        fill={INK.muted}
                        fontSize="9.5"
                      >
                        {fit(detail, PROXY.end - 16 - detailX, 9.5)}
                      </text>
                    ) : null}
                    <Note
                      x={PROXY.x + 29}
                      y={top + (detail ? 37 : 25)}
                      lines={member.note}
                    />
                    {toggle(
                      { kind: "proxy", id: member.id },
                      name(member.id),
                    )?.(PROXY.end - 16 - toggleWidth, top + 2)}
                  </g>,
                  undefined,
                  member.id,
                );
              })}
            </g>
          </g>
        );
      }
      case "PROXY": {
        const hop = profile(target.id);
        return (
          <g key={box.key} {...around}>
            {why}
            {ground}
            {card(
              proxyTarget(target.id),
              PROXIES_PAGE,
              <>
                <HopBox
                  x={PROXY.x}
                  y={y}
                  width={PROXY.width}
                  height={height}
                  title={`${name(target.id ?? 0)} · ${hop ? proxyLabel(t, hop) : t("next.networking.flow.proxy")}`}
                  state={state}
                  label={stateLabel(t, state)}
                  note={block.note}
                  active={active}
                />
                {slotRows(block)}
              </>,
            )}
          </g>
        );
      }
      case "KILL_SWITCH":
        return (
          <g key={box.key} {...around}>
            {ground}
            <HopBox
              x={PROXY.x}
              y={y}
              width={PROXY.width}
              height={height}
              title={t("next.networking.killSwitch")}
              state={state}
              label={`${stateLabel(t, state)} · ${t("next.networking.flow.killSwitchNote")}`}
              active={false}
            />
            {slotRows(block)}
          </g>
        );
    }
  }

  if (consumers.length === 0 && egresses.length === 0) {
    return <EmptyState title={t("next.networking.flow.emptyTitle")} />;
  }

  return (
    <div className="flex min-w-0 flex-col">
      {single || fitWidth ? null : (
        <div className="flex flex-wrap items-center gap-[10px] border-b border-wv-hairline px-4 py-3 sm:px-6">
          <Select
            label={t("next.networking.flow.consumer")}
            value={filter}
            onChange={setFilter}
            className="min-w-[180px]"
            options={[
              { value: "", label: t("next.networking.flow.allConsumers") },
              ...consumers.map((consumer) => ({
                value: consumer.key,
                label: consumer.name,
              })),
            ]}
          />
        </div>
      )}
      {grouped ? (
        <div
          aria-label={t("next.networking.flow.groups")}
          className="flex flex-wrap gap-2 border-b border-wv-hairline px-4 py-3 sm:px-6"
        >
          {used.map((egress) => (
            <SecondaryButton
              key={egress.id}
              size="compact"
              icon={group === egress.id ? "dropdown" : "expand"}
              onClick={() => setGroup(group === egress.id ? null : egress.id)}
              className={group === egress.id ? "!border-wv-accent" : undefined}
            >
              {egress.name} ·{" "}
              {countLabel(
                t,
                "next.networking.legCount",
                shownLegs.filter((leg) => leg.egressId === egress.id).length,
              )}
            </SecondaryButton>
          ))}
        </div>
      ) : null}
      <div
        className={cn(
          "min-w-0 bg-wv-app",
          tv ? "px-[var(--wv-safe-x)]" : "overflow-x-auto",
        )}
      >
        <svg
          xmlns="http://www.w3.org/2000/svg"
          // On a TV the screen's own inset is the only margin: the drawing's is cut off.
          viewBox={
            tv
              ? `${LEGS.x} 0 ${span - 2 * LEGS.x} ${drawnHeight}`
              : `0 0 ${span} ${drawnHeight}`
          }
          role="group"
          aria-label={t("next.networking.flow.diagram")}
          data-testid={networkIds.flowDiagram}
          className={tv ? "block overflow-visible" : "block"}
          style={
            fitWidth
              ? { background: INK.ground, fontFamily: FONT, width: "100%" }
              : {
                  background: INK.ground,
                  fontFamily: FONT,
                  // A TV has no sideways scroll: the drawing takes the screen's width.
                  width: tv ? "100%" : `${(100 * span) / WIDTH}%`,
                  minWidth: tv ? undefined : (1160 * span) / WIDTH,
                }
          }
        >
          {[
            [EGRESS.x, t("next.networking.flow.egressColumn")],
            [LEGS.x, t("next.networking.flow.legsColumn")],
            ...(tunnelled
              ? [[PROXY.x, t("next.networking.flow.proxyColumn")]]
              : []),
            [
              endpoints.x,
              t(
                single
                  ? "next.networking.flow.endpointColumn"
                  : "next.networking.flow.consumersColumn",
              ),
            ],
          ].map(([x, label]) => (
            <text
              key={String(x)}
              x={Number(x) + 4}
              y="30"
              fill={INK.faint}
              fontSize="10.5"
              fontWeight="600"
              letterSpacing="1.5"
              fontFamily={TITLE_FONT}
            >
              {String(label).toUpperCase()}
            </text>
          ))}

          {layout.blocks
            .filter(({ box }) => box.target.kind === "POOL")
            .map(({ box, y, height, slots }) => (
              <rect
                key={`pool:${box.key}`}
                x={PROXY.x}
                y={y}
                width={PROXY.width}
                height={height}
                fill={INK.card}
                stroke={INK.line}
                opacity={
                  slots.some(({ leg }) => onWay(leg, box.key))
                    ? undefined
                    : FADE
                }
              />
            ))}

          {layout.rows.map(({ leg, y }) => {
            const egressCard =
              egressCardById.get(leg.egressId) ?? egressCards[0];
            const egressY = egressCard ? egressCard.y + EGRESS_HEIGHT / 2 : 112;
            const consumerY = endpoint
              ? layout.endpointY + ENDPOINT_BOX_HEIGHT / 2
              : (cards.get(leg.consumer)?.anchor ?? 58 + ENDPOINT_HEIGHT / 2);
            const legY = y + LEG_HEIGHT / 2;
            const count = counts[legKey(leg)] ?? leg.open;
            const flowing =
              traffic && leg.open > 0 && (leg.bytesPerSecond ?? 0) > 0;
            const color = stateColor(leg.state);
            const tip = [
              t("next.networking.flow.connections", {
                open: leg.open,
                target: leg.target,
              }),
              formatRate(leg.bytesPerSecond),
              sourceText(leg, "next.networking.flow.noSource"),
              ...(publicText(leg) ? [publicText(leg)] : []),
              ...(leg.reason ? [leg.reason] : []),
            ].join(" · ");
            // Every way the leg can take is drawn: a line stops at its slot in a box and resumes past it, and
            // the way with no tunnel crosses the lane, broken where it says so. The one carrying the leg is the ribbon.
            const ways = (layout.lines.get(legKey(leg)) ?? []).flatMap(
              (line): LegLine[] => {
                if (line.kind === "direct") {
                  const at = layout.directs.get(legKey(leg)) ?? legY;
                  return [
                    {
                      box: null,
                      branches: [{ at, share: 1 }],
                      stop: PROXY.x + DIRECT_X - DIRECT_GAP,
                      // The words are monospaced, after their state's square.
                      resume:
                        PROXY.x +
                        DIRECT_X +
                        13 +
                        directLabel(leg).length * DIRECT_SIZE * 0.6 +
                        DIRECT_GAP,
                      gaps: [],
                      status: directStatus(leg),
                    },
                  ];
                }
                const block = blockByKey.get(line.box);
                const slot = block?.slots[line.slot];
                if (!block || !slot) return [];
                const { target } = block.box;
                // A pool carrying the leg is met where its traffic goes: inside its box, split between
                // the members carrying it as they share its connections.
                const { carriers } = slot;
                const held = carriers.reduce(
                  (sum, carrier) => sum + carrier.open,
                  0,
                );
                const inset = carriers.length ? MEMBER_INSET : 0;
                return [
                  {
                    box: line.box,
                    branches: carriers.length
                      ? carriers.map((carrier) => ({
                          at: block.y + carrier.at,
                          share: carrier.open / held,
                        }))
                      : [{ at: block.y + slot.top + SLOT_ROW / 2, share: 1 }],
                    stop: PROXY.x + inset,
                    resume: PROXY.end - inset,
                    // A chain's line runs on through the gap between each hop and the next.
                    gaps:
                      target.kind === "CHAIN"
                        ? chainGaps(PROXY, target.ids.length)
                        : [],
                    status: slot.status,
                  },
                ];
              },
            );
            const taken =
              ways.find((way) => way.status === "ACTIVE") ??
              ways[leg.selectedRung ?? 0] ??
              ways[0];
            const passable = stateTone(leg.state) !== "bad";
            // `moves`: what a pointed-at route sets moving, the way the leg takes or the one pointed at.
            // A line split between pool members fans out of the end its branches share: `fan`.
            const lines: {
              branches: { points: Point[]; share: number }[];
              fan: "start" | "end";
              carries: boolean;
              color: string;
              lit: boolean;
              moves: boolean;
            }[] = [
              {
                branches: [
                  {
                    points: [
                      [LEGS.end, legY],
                      [EGRESS.x, egressY],
                    ],
                    share: 1,
                  },
                ],
                fan: "start",
                carries: true,
                color,
                lit: onRoute(leg),
                moves: passable,
              },
              ...ways.flatMap((way) => {
                const line = {
                  carries: way === taken,
                  color: way === taken ? color : stateColor(way.status),
                  lit: onWay(leg, way.box),
                  moves:
                    passable &&
                    stateTone(way.status) !== "bad" &&
                    (way === taken || focus?.kind === "box"),
                };
                const enter = way.branches.map(({ at, share }) => ({
                  points: tunnelled
                    ? ([
                        [EGRESS.end, egressY],
                        [PROXY.x, at],
                        ...(way.stop > PROXY.x
                          ? [[way.stop, at] satisfies Point]
                          : []),
                      ] satisfies Point[])
                    : ([
                        [EGRESS.end, egressY],
                        [endpoints.x, consumerY],
                      ] satisfies Point[]),
                  share,
                }));
                const leave = way.branches.map(({ at, share }) => ({
                  points: [
                    ...(way.resume < PROXY.end
                      ? [[way.resume, at] satisfies Point]
                      : []),
                    [PROXY.end, at],
                    [endpoints.x, consumerY],
                  ] satisfies Point[],
                  share,
                }));
                const across = way.gaps.map(([from, to]) => ({
                  ...line,
                  branches: way.branches.map(({ at, share }) => ({
                    points: [
                      [from, at],
                      [to, at],
                    ] satisfies Point[],
                    share,
                  })),
                  fan: "start" as const,
                }));
                return [
                  { ...line, branches: enter, fan: "start" as const },
                  ...across,
                  ...(tunnelled
                    ? [{ ...line, branches: leave, fan: "end" as const }]
                    : []),
                ];
              }),
            ];
            return (
              <g key={`ribbon:${legKey(leg)}`}>
                <title>{tip}</title>
                {lines.map((line, index) => {
                  const traced =
                    trace && focus !== null && line.lit && line.moves;
                  // What a pointed-at box fades stands still, so only what it lights moves.
                  const moving = traced || (flowing && line.lit);
                  const open = line.carries && count > 0;
                  // A traced line with nothing open is drawn as the live ribbon its leg's connections would fill.
                  const carried = open
                    ? count
                    : traced
                      ? Math.max(1, leg.target)
                      : 0;
                  if (carried === 0) {
                    return line.branches.map(({ points }, branch) => (
                      <path
                        key={`${index}:${branch}`}
                        d={thread(points)}
                        fill="none"
                        stroke={line.color}
                        strokeWidth={focus && line.lit ? 2 : 1.4}
                        strokeDasharray="4 5"
                        opacity={line.lit ? undefined : FADE}
                      />
                    ));
                  }
                  // Each branch is as thick as its share and no thinner than a line, and they leave their
                  // shared end side by side, as the one ribbon they make there.
                  const thicknesses = line.branches.map(({ share }) =>
                    Math.max(2, width(carried) * share),
                  );
                  let edge =
                    -thicknesses.reduce(
                      (sum, thickness) => sum + thickness,
                      0,
                    ) / 2;
                  return line.branches.map(({ points }, branch) => {
                    const thickness = thicknesses[branch]!;
                    const shift = edge + thickness / 2;
                    edge += thickness;
                    const shared = line.fan === "start" ? 0 : points.length - 1;
                    const spread = points.map(([x, height], at): Point => [
                      x,
                      at === shared ? height + shift : height,
                    ]);
                    return (
                      <g key={`${index}:${branch}`}>
                        <path
                          d={band(spread, thickness)}
                          fill={open ? line.color : stateColor("ACTIVE")}
                          opacity={
                            line.lit ? (focus ? 0.5 : 0.28) : 0.28 * FADE
                          }
                        />
                        {moving ? (
                          <Traffic
                            points={spread}
                            width={Math.min(4, Math.max(2, thickness / 2))}
                            still={still}
                          />
                        ) : null}
                      </g>
                    );
                  });
                })}
              </g>
            );
          })}

          {/* From each leg to the box that looks its names up, under the cards it passes. */}
          {asks.flatMap((ask) =>
            ask.feeds.map((feed) => (
              <g
                key={`dns-feed:${ask.key}:${feed.key}`}
                opacity={feed.lit ? undefined : FADE}
              >
                <circle cx={LEGS.end} cy={feed.y} r="2.5" fill={INK.dns} />
                {feed.paths.map((points, part) => (
                  <path
                    key={part}
                    d={thread(points)}
                    fill="none"
                    stroke={INK.dns}
                    strokeWidth="1.25"
                  />
                ))}
              </g>
            )),
          )}

          {/* Each lookup's line, laid under the boxes it passes, out to what answers it. */}
          {asks.map((ask) =>
            ask.line ? (
              <g
                key={`dns-line:${ask.key}`}
                opacity={ask.lit ? undefined : FADE}
              >
                <path
                  d={thread(ask.line)}
                  fill="none"
                  stroke={INK.dns}
                  strokeWidth="1.5"
                />
                <circle
                  cx={endpoints.x}
                  cy={ask.line.at(-1)![1]}
                  r="2.5"
                  fill={INK.dns}
                />
              </g>
            ) : null,
          )}

          {egressCards.map(({ egress, y, shift, height }) => {
            const legs = flow.legs.filter((leg) => leg.egressId === egress.id);
            const down = egress.health === "DOWN";
            const open = Math.round(
              legs.reduce(
                (sum, leg) => sum + (counts[legKey(leg)] ?? leg.open),
                0,
              ),
            );
            const x = EGRESS.x + 14;
            const room = EGRESS.width - 28;
            return (
              <g
                key={egress.id}
                opacity={egressLit(egress.id) ? undefined : FADE}
                {...point({ kind: "egress", id: egress.id })}
              >
                <title>{egress.reason ?? egress.name}</title>
                {card(
                  { kind: "egress", id: egress.id },
                  EGRESS_PAGE,
                  <>
                    <rect
                      x={EGRESS.x}
                      y={y}
                      width={EGRESS.width}
                      height={height}
                      fill={INK.card}
                      stroke={down ? stateColor("DOWN") : INK.line}
                      strokeDasharray={down ? "4 4" : undefined}
                    />
                    <StateBar
                      x={EGRESS.x}
                      y={y}
                      height={height}
                      state={egress.health}
                    />
                    <text
                      x={x}
                      y={y + 24}
                      fill={INK.fg}
                      fontSize="13"
                      fontFamily={TITLE_FONT}
                      fontWeight="600"
                    >
                      {fit(
                        egress.name,
                        room - (toggleWidth ? toggleWidth + 6 : 0),
                        13,
                      )}
                    </text>
                    {toggle({ kind: "egress", id: egress.id }, egress.name)?.(
                      EGRESS.end - 12 - toggleWidth,
                      y + 10,
                    )}
                    <StateText
                      x={x}
                      y={y + 46}
                      state={egress.health}
                      label={stateLabel(t, egress.health)}
                      testId={networkIds.flowEgress(egress.id, egress.health)}
                    />
                    {(egress.addresses?.length
                      ? egress.addresses
                      : [
                          egress.sourceAddress ||
                            egress.interfaceName ||
                            t("next.networking.binding.system"),
                        ]
                    ).map((address, line) => (
                      <text
                        key={line}
                        x={x}
                        y={y + 66 + line * ADDRESS_LINE}
                        fill={INK.muted}
                        fontSize="10"
                      >
                        {fit(address, room, 10)}
                      </text>
                    ))}
                    {down && egress.reason ? (
                      <Note
                        x={x}
                        y={y + shift + 85}
                        lines={wrap(egress.reason, room, 9.5, 2)}
                      />
                    ) : (
                      <text
                        x={x}
                        y={y + shift + 86}
                        fill={INK.muted}
                        fontSize="10"
                      >
                        {down
                          ? t("next.networking.state.down")
                          : t("next.networking.flow.egressLoad", {
                              open,
                              rate: formatRate(
                                legs.reduce(
                                  (sum, leg) => sum + (leg.bytesPerSecond ?? 0),
                                  0,
                                ),
                              ),
                            })}
                      </text>
                    )}
                    {heldTo(egress).map((limit, row) => {
                      const baseline =
                        y + EGRESS_HEIGHT + shift + 7 + row * EGRESS_LIMIT_ROW;
                      const held =
                        limit === "quota" ? quotaHeldState(egress) : null;
                      const tone = held ? stateColor("HOLD") : INK.muted;
                      return (
                        <g key={limit} color={tone}>
                          <title>
                            {t(
                              limit === "speed"
                                ? "next.networking.egress.limit"
                                : "next.networking.egress.quota",
                            )}
                          </title>
                          <g transform={`translate(${x} ${baseline - 10})`}>
                            <Icon
                              name={limit === "speed" ? "bandwidth" : "quota"}
                              size={12}
                            />
                          </g>
                          <text
                            x={x + 18}
                            y={baseline}
                            fill={tone}
                            fontSize="10"
                          >
                            {limit === "speed"
                              ? speedSummary(egress)
                              : held
                                ? `${quotaSummary(egress)} · ${quotaStateLabel(t, held)}`
                                : quotaSummary(egress)}
                          </text>
                        </g>
                      );
                    })}
                  </>,
                  undefined,
                  undefined,
                  networkIds.flowBox("egress", egress.id),
                )}
              </g>
            );
          })}

          {layout.rows.map(
            ({ leg, y, cardHeight: height, publicHeight, note }) => {
              const key = legKey(leg);
              const open = Math.round(counts[key] ?? leg.open);
              const x = LEGS.x + 14;
              const room = LEGS.width - 28;
              const split = isSplit(leg);
              const weight = t("next.networking.flow.legWeight", {
                weight: leg.weight,
              });
              const toggleRoom = toggleWidth ? toggleWidth + 8 : 0;
              const weightRoom = split ? weight.length * 12 * 0.6 + 8 : 0;
              return (
                <g
                  key={key}
                  opacity={onRoute(leg) ? undefined : FADE}
                  {...point({ kind: "legs", keys: [key] })}
                >
                  <title>
                    {[
                      ...(sustained(leg.consumer)
                        ? [
                            t("next.networking.flow.detailConnectionsValue", {
                              open: leg.open,
                              opening: leg.opening,
                              target: leg.target,
                              rate: formatRate(leg.bytesPerSecond),
                            }),
                          ]
                        : []),
                      sourceText(leg, "next.networking.flow.noSocket"),
                      ...(publicText(leg) ? [publicText(leg)] : []),
                      ...(leg.pinnedAddress
                        ? [
                            `${t("next.networking.flow.detailPin")} ${leg.pinnedAddress}`,
                          ]
                        : []),
                      ...(leg.reason ? [leg.reason] : []),
                    ].join(" · ")}
                  </title>
                  {card(
                    { kind: "route", consumer: leg.consumer },
                    routePage(leg.consumer),
                    <>
                      <rect
                        x={LEGS.x}
                        y={y}
                        width={LEGS.width}
                        height={height}
                        fill={INK.card}
                        stroke={INK.line}
                      />
                      <StateBar
                        x={LEGS.x}
                        y={y}
                        height={height}
                        state={leg.state}
                      />
                      <text x={x} y={y + 21} fill={INK.fg} fontSize="12">
                        {/* A feed, Default outbound or any route on one leg has no split to number it by. */}
                        {!split
                          ? fit(
                              single && sustained(leg.consumer)
                                ? t("next.networking.flow.legShort", {
                                    position: 1,
                                  })
                                : consumerName(leg),
                              room - toggleRoom,
                              12,
                            )
                          : single
                            ? t("next.networking.flow.legShort", {
                                position: leg.position + 1,
                              })
                            : t("next.networking.flow.legTitle", {
                                name: fit(
                                  consumerName(leg),
                                  room - toggleRoom - weightRoom - 64,
                                  12,
                                ),
                                position: leg.position + 1,
                              })}
                      </text>
                      {/* Each leg of a split route shows its share of the route. */}
                      {split ? (
                        <text
                          x={LEGS.end - 12 - toggleRoom}
                          y={y + 21}
                          fill={INK.fg}
                          fontSize="12"
                          fontWeight="600"
                          textAnchor="end"
                        >
                          {weight}
                        </text>
                      ) : null}
                      <StateText
                        x={x}
                        y={y + 38}
                        state={leg.state}
                        testId={networkIds.flowLeg(leg.position, leg.state)}
                        label={fit(
                          sustained(leg.consumer)
                            ? `${stateLabel(t, leg.state)} · ${t("next.networking.flow.connections", { open, target: leg.target })} · ${formatRate(leg.bytesPerSecond)}`
                            : stateLabel(t, leg.state),
                          room - 13,
                          10.5,
                        )}
                      />
                      {leg.open ? (
                        <text x={x} y={y + 54} fill={INK.muted} fontSize="9.5">
                          {fit(
                            sourceText(leg, "next.networking.flow.noSource"),
                            room,
                            9.5,
                          )}
                        </text>
                      ) : leg.state === "DOWN" || sustained(leg.consumer) ? (
                        <text
                          x={x}
                          y={y + 54}
                          fill={holds(leg) ? INK.warn : INK.muted}
                          fontSize="9.5"
                        >
                          {holds(leg) && leg.state === "DOWN"
                            ? t("next.networking.flow.parkedHold")
                            : leg.state === "DOWN"
                              ? t("next.networking.flow.shareMoved")
                              : t("next.networking.flow.planned", {
                                  count: leg.target,
                                })}
                        </text>
                      ) : null}
                      {publicText(leg) ? (
                        <text
                          x={x}
                          y={y + LEG_HEIGHT + 6}
                          fill={INK.muted}
                          fontSize="9.5"
                          data-testid={networkIds.flowPublicAddress(
                            leg.consumer,
                            leg.position,
                          )}
                        >
                          <title>{publicText(leg)}</title>
                          {fit(publicText(leg) ?? "", room, 9.5)}
                        </text>
                      ) : null}
                      {canCheckPublic(leg)
                        ? publicButton(
                            leg,
                            x,
                            y +
                              LEG_HEIGHT +
                              (publicText(leg) ? PUBLIC_ROW : 0) -
                              4,
                            room,
                          )
                        : null}
                      <Note
                        x={x}
                        y={y + LEG_HEIGHT + publicHeight + 4}
                        lines={note}
                      />
                      {toggle(
                        { kind: "leg", position: leg.position },
                        t("next.networking.route.leg", {
                          position: leg.position + 1,
                        }),
                      )?.(LEGS.end - 12 - toggleWidth, y + 8)}
                    </>,
                    t("next.networking.flow.editLeg", {
                      name: consumerName(leg),
                      position: leg.position + 1,
                    }),
                  )}
                </g>
              );
            },
          )}

          {layout.blocks.map(laneBox)}

          {/* Written on each line going direct, in the break the line leaves for it. */}
          {tunnelled
            ? layout.rows.map(({ leg }) => {
                const at = layout.directs.get(legKey(leg));
                return at === undefined ? null : (
                  <g
                    key={`direct:${legKey(leg)}`}
                    opacity={onWay(leg, null) ? undefined : FADE}
                  >
                    <StateText
                      x={PROXY.x + DIRECT_X}
                      y={at + 3.5}
                      size={DIRECT_SIZE}
                      state={directStatus(leg)}
                      label={directLabel(leg)}
                      testId={networkIds.flowDirect(
                        leg.position,
                        directStatus(leg),
                      )}
                    />
                  </g>
                );
              })
            : null}

          {/* Who asks, in the box the lookup leaves from, with its line out to that box's edge. */}
          {asks.map((ask) => (
            <g
              key={ask.key}
              opacity={ask.lit ? undefined : FADE}
              {...point({ kind: "legs", keys: ask.legs.map(legKey) })}
            >
              <title>{ask.says}</title>
              {ask.refused ? null : (
                <path
                  d={`M ${ask.x + ask.width} ${ask.mid} L ${ask.boxEnd} ${ask.mid}`}
                  stroke={INK.dns}
                  strokeWidth="1.5"
                />
              )}
              {ask.enters ? (
                <path
                  d={`M ${ask.entry} ${ask.mid} L ${ask.x} ${ask.mid}`}
                  stroke={INK.dns}
                  strokeWidth="1.25"
                />
              ) : null}
              {card(
                ask.target,
                ask.target?.kind === "route"
                  ? routePage(ask.legs[0]!.consumer)
                  : DNS_PAGE,
                <DnsPill
                  x={ask.x}
                  mid={ask.mid}
                  label={ask.label}
                  locked={ask.locked}
                  refused={ask.refused}
                  width={ask.width}
                />,
                t(
                  ask.target?.kind === "route"
                    ? "next.networking.flow.editLeg"
                    : "next.networking.flow.dnsEditProfile",
                  {
                    name: consumerName(ask.legs[0]!),
                    position: ask.legs[0]!.position + 1,
                    profile: ask.profile.name,
                  },
                ),
              )}
              {ask.feeds.map((feed) =>
                feed.pass === null ? null : (
                  <g
                    key={`dns-pass:${feed.key}`}
                    opacity={ask.lit && !feed.lit ? FADE : undefined}
                  >
                    <path
                      d={`M ${EGRESS.x} ${feed.pass} L ${EGRESS.x + 14} ${feed.pass} M ${EGRESS.x + 14 + ask.width} ${feed.pass} L ${EGRESS.end} ${feed.pass}`}
                      stroke={INK.dns}
                      strokeWidth="1.25"
                    />
                    <DnsPill
                      x={EGRESS.x + 14}
                      mid={feed.pass}
                      label={ask.label}
                      locked={ask.locked}
                      refused={ask.refused}
                      width={ask.width}
                    />
                  </g>
                ),
              )}
            </g>
          ))}

          {endpoint ? (
            <g
              opacity={
                consumers[0] && !endpointLit(consumers[0].key)
                  ? FADE
                  : undefined
              }
              {...(consumers[0]
                ? point({ kind: "endpoint", key: consumers[0].key })
                : {})}
            >
              <title>{`${endpoint.title} · ${endpoint.detail}`}</title>
              <rect
                x={endpoints.x}
                y={layout.endpointY}
                width={endpoints.width}
                height={ENDPOINT_BOX_HEIGHT}
                fill={INK.card}
                stroke={INK.line}
              />
              <StateBar
                x={endpoints.x}
                y={layout.endpointY}
                height={ENDPOINT_BOX_HEIGHT}
                state={endpoint.state}
              />
              <text
                x={endpoints.x + 14}
                y={layout.endpointY + 23}
                fill={INK.fg}
                fontSize="12.5"
                fontFamily={TITLE_FONT}
                fontWeight="600"
              >
                {fit(endpoint.title, endpoints.width - 28, 12.5)}
              </text>
              <text
                x={endpoints.x + 14}
                y={layout.endpointY + 41}
                fill={INK.muted}
                fontSize="9.5"
              >
                {fit(endpoint.detail, endpoints.width - 28, 9.5)}
              </text>
              <StateText
                x={endpoints.x + 14}
                y={layout.endpointY + 61}
                state={endpoint.state}
                label={fit(endpoint.label, endpoints.width - 41, 10.5)}
              />
            </g>
          ) : (
            shown.map((consumer) => {
              const legs = flow.legs.filter(
                (leg) => leg.consumer === consumer.key,
              );
              const { cap, cells, y, height } = cards.get(consumer.key)!;
              const open = legs.reduce(
                (sum, leg) => sum + (counts[legKey(leg)] ?? leg.open),
                0,
              );
              const parked =
                consumer.route?.failover === "HOLD"
                  ? Math.max(
                      0,
                      cap - legs.reduce((sum, leg) => sum + leg.target, 0),
                    )
                  : 0;
              const down =
                legs.length > 0 &&
                legs.every(
                  (leg) => leg.state === "DOWN" || leg.state === "BLOCKED",
                );
              // One row stretches across the card; past a full row the boxes keep their size and wrap.
              const cellX = scale(
                Math.max(1, Math.min(cells, CELLS_PER_ROW)),
                188,
              );
              // A feed or a share says under its name what it is.
              const small = brief(consumer.key);
              const rss = consumer.key.startsWith("rss:");
              const outbound = nameOnly(consumer.key);
              // Only a server's card counts its connections.
              const server = !small && !outbound;
              const x = endpoints.x + 14;
              return (
                <g
                  key={consumer.key}
                  opacity={
                    (down ? 0.65 : 1) * (endpointLit(consumer.key) ? 1 : FADE)
                  }
                  {...point({ kind: "endpoint", key: consumer.key })}
                >
                  {card(
                    { kind: "route", consumer: consumer.key },
                    routePage(consumer.key),
                    <>
                      <rect
                        x={endpoints.x}
                        y={y}
                        width={endpoints.width}
                        height={height}
                        fill={INK.card}
                        stroke={down ? stateColor("DOWN") : INK.line}
                      />
                      <StateBar
                        x={endpoints.x}
                        y={y}
                        height={height}
                        state={down ? "DOWN" : open > 0 ? "UP" : "IDLE"}
                      />
                      <text
                        x={x}
                        y={y + 23}
                        fill={INK.fg}
                        fontSize="12.5"
                        fontFamily={TITLE_FONT}
                        fontWeight="600"
                      >
                        {small
                          ? fit(consumer.name, endpoints.width - 50, 12.5)
                          : consumer.name.slice(0, 24)}
                      </text>
                      {small ? (
                        <g
                          transform={`translate(${endpoints.end - 26} ${y + 12})`}
                          color={INK.muted}
                        >
                          <Icon
                            name={endpointIcon(rss ? "RSS" : "SHARE")}
                            size={12}
                          />
                        </g>
                      ) : null}
                      {small ? (
                        <text x={x} y={y + 41} fill={INK.muted} fontSize="9.5">
                          {t(
                            rss
                              ? "next.networking.routes.rssFeed"
                              : "next.networking.routes.typeSmb",
                          )}
                        </text>
                      ) : null}
                      {server ? (
                        <>
                          <text x={x} y={y + 49} fill={INK.fg} fontSize="20">
                            {`${Math.round(open)} / ${cap}`}
                          </text>
                          <text x={x} y={y + 67} fill={INK.muted} fontSize="10">
                            {formatRate(
                              legs.reduce(
                                (sum, leg) => sum + (leg.bytesPerSecond ?? 0),
                                0,
                              ),
                            )}
                            {parked
                              ? ` · ${t("next.networking.flow.parked", { count: parked })}`
                              : ""}
                          </text>
                          {Array.from({ length: cells }, (_, cell) => {
                            const boundary = (cell * cap) / cells;
                            const reserved = boundary >= cap - parked;
                            return (
                              <rect
                                key={cell}
                                x={x + cellX(cell % CELLS_PER_ROW)}
                                y={
                                  y +
                                  80 +
                                  Math.floor(cell / CELLS_PER_ROW) *
                                    CELL_ROW_PITCH
                                }
                                width={Math.max(1, cellX(1) - 2)}
                                height={CELL_HEIGHT}
                                fill={boundary < open ? INK.accent : "none"}
                                stroke={reserved ? INK.warn : INK.track}
                                strokeDasharray={reserved ? "2 2" : undefined}
                              />
                            );
                          })}
                        </>
                      ) : null}
                    </>,
                    undefined,
                    undefined,
                    networkIds.flowBox("endpoint", consumer.key),
                  )}
                </g>
              );
            })
          )}

          {answers.length ? (
            <text
              x={endpoints.x + 4}
              y={answers[0]!.y - 12}
              fill={INK.faint}
              fontSize="10.5"
              fontWeight="600"
              letterSpacing="1.5"
              fontFamily={TITLE_FONT}
            >
              {t("next.networking.flow.dnsColumn").toUpperCase()}
            </text>
          ) : null}
          {answers.map((answer) => (
            <g key={answer.key} opacity={answer.lit ? undefined : FADE}>
              {card(
                answer.target,
                answer.target?.kind === "dnsList" ? DNS_PAGE : PROXIES_PAGE,
                <>
                  <rect
                    x={endpoints.x}
                    y={answer.y}
                    width={endpoints.width}
                    height={answer.height}
                    fill={INK.card}
                    stroke={INK.dns}
                    strokeOpacity="0.55"
                  />
                  <text
                    x={endpoints.x + 14}
                    y={answer.y + 20}
                    fill={INK.fg}
                    fontSize="11.5"
                    fontFamily={TITLE_FONT}
                    fontWeight="600"
                  >
                    {fit(answer.title, endpoints.width - 28, 11.5)}
                  </text>
                  {answer.note ? (
                    <text
                      x={endpoints.x + 14}
                      y={answer.y + DNS_CARD_HEAD + 6}
                      fill={INK.muted}
                      fontSize="9.5"
                    >
                      {fit(answer.note, endpoints.width - 28, 9.5)}
                    </text>
                  ) : null}
                </>,
                answer.target?.kind === "dnsList"
                  ? t("next.networking.flow.dnsEditList", {
                      list: answer.title,
                    })
                  : answer.title,
              )}
              {answer.servers.map((server, index) => (
                <DnsPill
                  key={index}
                  x={endpoints.x + 10}
                  mid={
                    answer.y +
                    DNS_CARD_HEAD +
                    (answer.note ? DNS_CARD_NOTE : 0) +
                    index * DNS_SERVER_ROW +
                    DNS_PILL / 2
                  }
                  label={server.label}
                  wire={server.wire}
                  width={endpoints.width - 20}
                />
              ))}
            </g>
          ))}

          {layout.rows.length || grouped ? null : (
            <text x={LEGS.x} y="85" fill={INK.muted} fontSize="12">
              {t("next.networking.flow.noLegs")}
            </text>
          )}
          {single ? null : (
            <text x="20" y={drawnHeight - 15} fill={INK.faint} fontSize="10">
              {`Weaver · ${flow.sampledAt ? sampledText(flow.sampledAt) : t("next.networking.flow.waiting")}`}
            </text>
          )}
        </svg>
      </div>
    </div>
  );
});
