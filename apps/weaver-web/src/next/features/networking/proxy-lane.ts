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
>(legs: readonly L[], egresses: readonly (number | null)[]): L[] {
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
    .map(({ leg }) => leg);
}

/**
 * The proxy lane for `legs`, given in the order their rows are drawn. Each
 * thing a ladder names is one box with a slot for every leg and rung that
 * names it, in the legs' order, so lines into a box do not cross. The boxes
 * stand at the mean row of their legs, as egresses do; those at the same row
 * stand in ladder order. A leg that may go direct has a line of its own
 * there too, after its rungs.
 */
export function proxyLane(
  legs: readonly { key: string; path: Leg["path"] }[],
): ProxyLane {
  type Placed = { item: LaneItem; first: number };
  const placed = new Map<string, Placed>();
  const boxes = new Map<string, LaneBox>();
  const reached: [string, number][] = [];
  const lines = new Map<string, LaneLine[]>();
  for (const [row, { key: leg, path }] of legs.entries()) {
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
      own.push({ kind: "direct" });
    }
    lines.set(leg, own);
  }
  const rows = meanRows(reached);
  const items = [...placed]
    .sort(
      ([a, one], [b, other]) =>
        rows.get(a)! - rows.get(b)! || one.first - other.first,
    )
    .map(([, { item }]) => item);
  return { items, lines };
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
