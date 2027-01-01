// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { closedPath, type Leg, type Rung } from "../../../lib/networking.ts";

/** What a box of the proxy lane stands for. */
export type LaneTarget =
  | { kind: "PROXY"; id: number | null }
  | { kind: "POOL"; id: number | null }
  | { kind: "CHAIN"; ids: number[] }
  | { kind: "KILL_SWITCH" };

/** Where one leg's line passes through a box: which leg, and which rung of its ladder the box is. */
export type LaneSlot = { leg: string; rung: number };

/** One proxy, pool, chain or kill switch, drawn once whatever number of legs name it. */
export type LaneBox = { key: string; target: LaneTarget; slots: LaneSlot[] };

/**
 * What stands in the lane, top to bottom: a box, or a leg's own line going
 * direct. `beneath` is how many rungs that line backs up: none on a leg that
 * only goes direct.
 */
export type LaneItem =
  | { kind: "box"; box: LaneBox }
  | { kind: "direct"; leg: string; beneath: number };

/** One of a leg's lines: through a box at one of its slots, or direct. */
export type LaneLine =
  { kind: "box"; box: string; slot: number } | { kind: "direct" };

export type ProxyLane = {
  items: LaneItem[];
  /** Each leg's lines in the order its ladder tries them, by the leg's key. */
  lines: Map<string, LaneLine[]>;
};

const rungTarget = (rung: Rung): LaneTarget => {
  switch (rung.kind) {
    case "PROXY":
      return { kind: "PROXY", id: rung.proxyId };
    case "POOL":
      return { kind: "POOL", id: rung.poolId };
    case "CHAIN":
      return { kind: "CHAIN", ids: rung.chainIds };
  }
};

const targetKey = (target: LaneTarget): string => {
  switch (target.kind) {
    case "PROXY":
    case "POOL":
      return `${target.kind}:${target.id}`;
    case "CHAIN":
      return `${target.kind}:${target.ids.join(">")}`;
    case "KILL_SWITCH":
      return target.kind;
  }
};

/** The mean of the rows that reach each thing: a lane stacked in that order has few lines crossing. */
export function meanRows<K>(reached: Iterable<readonly [K, number]>) {
  const sums = new Map<K, { sum: number; count: number }>();
  for (const [key, row] of reached) {
    const at = sums.get(key) ?? { sum: 0, count: 0 };
    sums.set(key, { sum: at.sum + row, count: at.count + 1 });
  }
  return new Map([...sums].map(([key, { sum, count }]) => [key, sum / count]));
}

/**
 * The legs in the order their lines cross the lane. A route's legs end at
 * one endpoint and leave from their egresses, so within a route they follow
 * the egresses top to bottom, and two of them never cross on the way in.
 * Routes keep the order they are given in.
 */
export function laneOrder<
  L extends { consumer: string; egressId: number | null },
>(
  legs: readonly L[],
  egresses: readonly (number | null)[],
): { leg: L; ends: LaneEnds }[] {
  const routes = new Map<string, number>();
  for (const leg of legs) {
    if (!routes.has(leg.consumer)) routes.set(leg.consumer, routes.size);
  }
  const rows = new Map(egresses.map((id, row) => [id, row]));
  const row = (leg: L) => rows.get(leg.egressId) ?? egresses.length;
  return legs
    .map((leg, given) => ({ leg, given }))
    .sort(
      (a, b) =>
        routes.get(a.leg.consumer)! - routes.get(b.leg.consumer)! ||
        row(a.leg) - row(b.leg) ||
        a.given - b.given,
    )
    .map(({ leg }) => ({
      leg,
      ends: { left: row(leg), right: routes.get(leg.consumer)! },
    }));
}

/** The rows a leg's line runs between: its egress on the way in, its endpoint on the way out. */
export type LaneEnds = { left: number; right: number };

/** How many lines of `above` cross lines of `below` when it stands over it. */
function crossings(above: readonly LaneEnds[], below: readonly LaneEnds[]) {
  let count = 0;
  for (const a of above) {
    for (const b of below) {
      if (a.left > b.left) count += 1;
      if (a.right > b.right) count += 1;
    }
  }
  return count;
}

/** Passes over the lane are bounded: each is one walk down it, and a lane that still changes after these is left as it stands. */
const UNCROSS_PASSES = 8;

/**
 * Moves neighbours past each other while that leaves fewer lines crossing.
 * A line into something comes from its leg's egress and leaves for its
 * endpoint, so two things standing in the other order than their legs' ends
 * cross there. Things whose lines cross the same either way stay as given.
 */
function uncross<T>(given: readonly T[], ends: (item: T) => LaneEnds[]): T[] {
  const items = given.map((item) => ({ item, ends: ends(item) }));
  for (let pass = 0; pass < UNCROSS_PASSES; pass += 1) {
    let moved = false;
    for (let at = 0; at + 1 < items.length; at += 1) {
      const above = items[at]!;
      const below = items[at + 1]!;
      if (
        crossings(above.ends, below.ends) > crossings(below.ends, above.ends)
      ) {
        items[at] = below;
        items[at + 1] = above;
        moved = true;
      }
    }
    if (!moved) break;
  }
  return items.map(({ item }) => item);
}

/**
 * The proxy lane for `legs`, given in the order their rows are drawn. Each
 * thing a ladder names is one box with a slot for every leg and rung that
 * names it, in the legs' order, so lines into a box do not cross. The boxes
 * stand at the mean row of their legs, as egresses do; those at the same row
 * stand in ladder order. A leg that may go direct has a line of its own
 * there too, after its rungs. Neighbours then change places while that
 * leaves fewer lines crossing between the egresses, the lane and the
 * endpoints.
 */
export function proxyLane(
  legs: readonly { key: string; path: Leg["path"]; ends?: LaneEnds }[],
): ProxyLane {
  type Placed = { item: LaneItem; first: number };
  const placed = new Map<string, Placed>();
  const boxes = new Map<string, LaneBox>();
  const reached: [string, number][] = [];
  const lines = new Map<string, LaneLine[]>();
  const through = new Map<string, LaneEnds[]>();
  const passes = (key: string, ends: LaneEnds) => {
    const held = through.get(key);
    if (held) held.push(ends);
    else through.set(key, [ends]);
  };
  for (const [row, { key: leg, path, ends: given }] of legs.entries()) {
    // Without its ends a leg's line runs level with its row, and nothing is moved for it.
    const ends = given ?? { left: row, right: row };
    const own: LaneLine[] = [];
    const direct = path.kind === "DIRECT";
    const rungs = direct ? [] : path.rungs;
    const targets: LaneTarget[] = closedPath(path)
      ? [{ kind: "KILL_SWITCH" }]
      : rungs.map(rungTarget);
    for (const [rung, target] of targets.entries()) {
      const key = targetKey(target);
      let box = boxes.get(key);
      if (!box) {
        box = { key, target, slots: [] };
        boxes.set(key, box);
        placed.set(key, { item: { kind: "box", box }, first: rung });
      }
      const at = placed.get(key)!;
      at.first = Math.min(at.first, rung);
      reached.push([key, row]);
      passes(key, ends);
      own.push({ kind: "box", box: key, slot: box.slots.length });
      box.slots.push({ leg, rung });
    }
    if (direct || path.directFallback) {
      const key = `DIRECT:${leg}`;
      placed.set(key, {
        item: { kind: "direct", leg, beneath: rungs.length },
        first: rungs.length,
      });
      reached.push([key, row]);
      passes(key, ends);
      own.push({ kind: "direct" });
    }
    lines.set(leg, own);
  }
  const rows = meanRows(reached);
  const stood = [...placed].sort(
    ([a, one], [b, other]) =>
      rows.get(a)! - rows.get(b)! || one.first - other.first,
  );
  const items = uncross(stood, ([key]) => through.get(key) ?? []).map(
    ([, { item }]) => item,
  );
  return { items, lines };
}

/** How many pairs of lines cross between two lanes, each line given by its row in the one and in the other. */
export function crossed(lines: readonly (readonly [number, number])[]): number {
  // Lines from one row fan out in the order they arrive, so they never cross each other.
  const far = [...lines]
    .sort((a, b) => a[0] - b[0] || a[1] - b[1])
    .map(([, row]) => row);
  // Inversions by merge sort: a line ending above one that started above it.
  let count = 0;
  const sort = (rows: number[]): number[] => {
    if (rows.length < 2) return rows;
    const half = rows.length >> 1;
    const left = sort(rows.slice(0, half));
    const right = sort(rows.slice(half));
    const merged: number[] = [];
    let l = 0;
    let r = 0;
    while (l < left.length && r < right.length) {
      if (left[l]! <= right[r]!) merged.push(left[l++]!);
      else {
        count += left.length - l;
        merged.push(right[r++]!);
      }
    }
    return merged.concat(left.slice(l), right.slice(r));
  };
  sort(far);
  return count;
}

type DrawnLeg = {
  consumer: string;
  egressId: number | null;
  path: Leg["path"];
};

/** The lane for legs in their rows' order, with the egresses standing as `egresses` has them. */
function laneOver(legs: readonly DrawnLeg[], egresses: readonly number[]) {
  const keyed = legs.map((leg, row) => ({ ...leg, key: String(row) }));
  return proxyLane(
    laneOrder(keyed, egresses).map(({ leg, ends }) => ({
      key: leg.key,
      path: leg.path,
      ends,
    })),
  );
}

/** Every line crossing in the flow: legs to egresses, egresses to the lane, the lane to the endpoints. */
function flowCrossings(legs: readonly DrawnLeg[], egresses: readonly number[]) {
  const egressRow = new Map(egresses.map((id, row) => [id, row]));
  const routes = new Map<string, number>();
  for (const leg of legs) {
    if (!routes.has(leg.consumer)) routes.set(leg.consumer, routes.size);
  }
  const out = (leg: DrawnLeg) =>
    egressRow.get(leg.egressId ?? Number.NaN) ?? egresses.length;
  const lane = laneOver(legs, egresses);
  const intoLane: [number, number][] = [];
  const outOfLane: [number, number][] = [];
  for (const [row, item] of lane.items.entries()) {
    const through =
      item.kind === "box" ? item.box.slots.map((slot) => slot.leg) : [item.leg];
    for (const key of through) {
      const leg = legs[Number(key)]!;
      intoLane.push([out(leg), row]);
      outOfLane.push([row, routes.get(leg.consumer)!]);
    }
  }
  return (
    crossed(legs.map((leg, row) => [row, out(leg)] as const)) +
    crossed(intoLane) +
    crossed(outOfLane)
  );
}

/** Up to this many egresses every order is tried (120 of them); past it, neighbours change places while that helps. */
const EVERY_ORDER = 5;
const SWAP_PASSES = 8;

function* orders<T>(items: readonly T[]): Generator<T[]> {
  if (items.length < 2) {
    yield [...items];
    return;
  }
  for (const [at, first] of items.entries()) {
    for (const rest of orders(items.filter((_, index) => index !== at))) {
      yield [first, ...rest];
    }
  }
}

/**
 * The order to stand the egresses in so the fewest lines cross in the whole
 * flow, the routes and endpoints keeping their rows. `egresses` is where
 * they would stand otherwise, and they stay so when nothing is fewer. A few
 * egresses are tried in every order, so that is the fewest there can be;
 * with more, it is the fewest that changing neighbours reaches.
 */
export function fewestCrossings(
  legs: readonly DrawnLeg[],
  egresses: readonly number[],
): number[] {
  let best = [...egresses];
  let fewest = flowCrossings(legs, best);
  if (fewest === 0) return best;
  if (egresses.length <= EVERY_ORDER) {
    for (const order of orders(egresses)) {
      const count = flowCrossings(legs, order);
      if (count < fewest) [best, fewest] = [order, count];
    }
    return best;
  }
  for (let pass = 0; pass < SWAP_PASSES; pass += 1) {
    let moved = false;
    for (let at = 0; at + 1 < best.length; at += 1) {
      const order = [...best];
      [order[at], order[at + 1]] = [order[at + 1]!, order[at]!];
      const count = flowCrossings(legs, order);
      if (count < fewest) {
        [best, fewest, moved] = [order, count, true];
      }
    }
    if (!moved) break;
  }
  return best;
}

/**
 * Where each item of a lane starts, stacked from `top` with `gap` between
 * them. One with a place of its own (`level`) waits for it when the ones
 * above leave it free.
 */
export function stackLane(
  items: readonly { height: number; level: number | null }[],
  top: number,
  gap: number,
): number[] {
  let next = top;
  return items.map(({ height, level }) => {
    const y = Math.max(next, level ?? next);
    next = y + height + gap;
    return y;
  });
}

/** What one leg says of a box it names: that it carries the leg, how it failed it, or nothing. */
export type RungReport = "ACTIVE" | "IDLE" | "FAILING" | "COOLDOWN" | "DOWN";
/** What a chain's hop is seen doing for one leg: its rung's report, or how far an attempt that failed got. */
export type HopReport = RungReport | "UP" | "UNREACHED" | "DISABLED";
/** A box's own state: what holds of it whichever leg asks. */
export type BoxState = Exclude<HopReport, "ACTIVE">;

/**
 * A box's own state out of what each leg using it reports. Carrying any leg
 * proves it up. Otherwise it wears a state all of them agree on, and is
 * failing when it fails each of them in its own way; while they differ it
 * claims none of them.
 */
export function boxState(reports: readonly HopReport[]): BoxState {
  const [first] = reports;
  if (first === undefined) return "IDLE";
  if (reports.some((report) => report === "ACTIVE" || report === "UP")) {
    return "UP";
  }
  if (reports.every((report) => report === first)) {
    return first === "ACTIVE" ? "UP" : first;
  }
  return reports.every(
    (report) =>
      report === "FAILING" || report === "COOLDOWN" || report === "DOWN",
  )
    ? "FAILING"
    : "IDLE";
}

/**
 * The failure every leg through a box met, which is the box's own to say:
 * null while any leg met another one, or none.
 */
export function sharedFailure<
  Failure extends { proxyId: number; reason: string },
>(met: readonly (Failure | null)[]): Failure | null {
  const [first] = met;
  return first &&
    met.every(
      (failure) =>
        failure?.proxyId === first.proxyId && failure.reason === first.reason,
    )
    ? first
    : null;
}

/** The boxes of a lane top to bottom, without the lines going direct. */
export const laneBoxes = (lane: ProxyLane): LaneBox[] =>
  lane.items.flatMap((item) => (item.kind === "box" ? [item.box] : []));

/** Which of its leg's ways a slot is, counted from one, or null for a leg with a single way. */
export function slotOrdinal(
  lines: ReadonlyMap<string, readonly unknown[]>,
  { leg, rung }: LaneSlot,
): number | null {
  return (lines.get(leg)?.length ?? 1) > 1 ? rung + 1 : null;
}
