// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import type { Leg, Rung } from "../src/lib/networking.ts";
import {
  boxState,
  crossed,
  fewestCrossings,
  laneBoxes,
  laneOrder,
  proxyLane,
  sharedFailure,
  slotOrdinal,
  stackLane,
  type LaneItem,
} from "../src/next/features/networking/proxy-lane.ts";

const proxy = (id: number): Rung => ({
  kind: "PROXY",
  proxyId: id,
  poolId: null,
  chainIds: [],
});
const pool = (id: number): Rung => ({
  kind: "POOL",
  proxyId: null,
  poolId: id,
  chainIds: [],
});
const chain = (...ids: number[]): Rung => ({
  kind: "CHAIN",
  proxyId: null,
  poolId: null,
  chainIds: ids,
});
const ladder = (rungs: Rung[], directFallback = false): Leg["path"] => ({
  kind: "LADDER",
  rungs,
  directFallback,
});
const direct: Leg["path"] = {
  kind: "DIRECT",
  rungs: [],
  directFallback: false,
};
const names = (items: LaneItem[]) =>
  items.map((item) =>
    item.kind === "box" ? item.box.key : `direct ${item.leg}`,
  );
const slotsOf = (items: LaneItem[], key: string) =>
  items.flatMap((item) =>
    item.kind === "box" && item.box.key === key ? item.box.slots : [],
  );

test("two legs sharing a proxy pass through one box, each at its own slot", () => {
  const { items, lines } = proxyLane([
    { key: "a", path: ladder([proxy(1)]) },
    { key: "b", path: ladder([proxy(1)]) },
  ]);
  assert.deepEqual(names(items), ["PROXY:1"]);
  assert.deepEqual(slotsOf(items, "PROXY:1"), [
    { leg: "a", rung: 0 },
    { leg: "b", rung: 0 },
  ]);
  assert.deepEqual(lines.get("a"), [{ kind: "box", box: "PROXY:1", slot: 0 }]);
  assert.deepEqual(lines.get("b"), [{ kind: "box", box: "PROXY:1", slot: 1 }]);
});

test("a leg's lines run to its rungs' boxes in ladder order, then direct", () => {
  const { items, lines } = proxyLane([
    { key: "a", path: ladder([proxy(2), proxy(1)], true) },
  ]);
  assert.deepEqual(names(items), ["PROXY:2", "PROXY:1", "direct a"]);
  assert.deepEqual(lines.get("a"), [
    { kind: "box", box: "PROXY:2", slot: 0 },
    { kind: "box", box: "PROXY:1", slot: 0 },
    { kind: "direct" },
  ]);
  assert.deepEqual(slotsOf(items, "PROXY:1"), [{ leg: "a", rung: 1 }]);
  assert.deepEqual(items.at(-1), { kind: "direct", leg: "a", beneath: 2 });
});

test("a box stands at the mean row of its legs, with a slot that keeps each leg's own rung", () => {
  const { items, lines } = proxyLane([
    { key: "a", path: ladder([proxy(1), proxy(2)]) },
    { key: "b", path: ladder([proxy(3)]) },
    { key: "c", path: ladder([proxy(4), proxy(1)]) },
    { key: "d", path: ladder([proxy(1)]) },
  ]);
  // Proxy 2 is reached from row 0, 3 from row 1, 1 from rows 0, 2 and 3, 4 from row 2.
  assert.deepEqual(names(items), ["PROXY:2", "PROXY:3", "PROXY:1", "PROXY:4"]);
  assert.deepEqual(slotsOf(items, "PROXY:1"), [
    { leg: "a", rung: 0 },
    { leg: "c", rung: 1 },
    { leg: "d", rung: 0 },
  ]);
  assert.deepEqual(lines.get("c"), [
    { kind: "box", box: "PROXY:4", slot: 0 },
    { kind: "box", box: "PROXY:1", slot: 1 },
  ]);
});

test("kill-switched legs stop at one kill switch and a direct leg has a line and no box", () => {
  const { items, lines } = proxyLane([
    { key: "held", path: ladder([]) },
    { key: "open", path: direct },
    { key: "shut", path: ladder([]) },
    { key: "bare", path: ladder([], true) },
  ]);
  assert.deepEqual(names(items), ["KILL_SWITCH", "direct open", "direct bare"]);
  assert.deepEqual(slotsOf(items, "KILL_SWITCH"), [
    { leg: "held", rung: 0 },
    { leg: "shut", rung: 0 },
  ]);
  assert.deepEqual(lines.get("open"), [{ kind: "direct" }]);
  assert.deepEqual(lines.get("shut"), [
    { kind: "box", box: "KILL_SWITCH", slot: 1 },
  ]);
});

test("a pool and a chain shared by two legs are one box each, apart from the proxies in them", () => {
  const { items } = proxyLane([
    { key: "a", path: ladder([pool(1), chain(1, 2)]) },
    { key: "b", path: ladder([pool(1), chain(1, 2)]) },
    { key: "c", path: ladder([proxy(1), chain(2, 1)]) },
  ]);
  assert.deepEqual(names(items), [
    "POOL:1",
    "CHAIN:1>2",
    "PROXY:1",
    "CHAIN:2>1",
  ]);
  for (const [key, rung] of [
    ["POOL:1", 0],
    ["CHAIN:1>2", 1],
  ] as const) {
    assert.deepEqual(slotsOf(items, key), [
      { leg: "a", rung },
      { leg: "b", rung },
    ]);
  }
});

test("a lane stacks its items, holding one for its own level only while that is free", () => {
  assert.deepEqual(
    stackLane(
      [
        { height: 40, level: null },
        { height: 20, level: 150 },
        { height: 20, level: 160 },
        { height: 40, level: null },
      ],
      50,
      10,
    ),
    [50, 150, 180, 210],
  );
});

test("a box wears what holds of it for every leg and claims no one leg's state", () => {
  assert.equal(boxState([]), "IDLE");
  assert.equal(boxState(["IDLE", "ACTIVE", "FAILING"]), "UP");
  assert.equal(boxState(["FAILING", "FAILING"]), "FAILING");
  assert.equal(boxState(["COOLDOWN"]), "COOLDOWN");
  assert.equal(boxState(["COOLDOWN", "FAILING"]), "FAILING");
  assert.equal(boxState(["IDLE", "FAILING"]), "IDLE");
  assert.equal(boxState(["UNREACHED", "FAILING"]), "IDLE");
});

test("a lane's boxes leave its direct lines out, and a slot is numbered only on a leg with several ways", () => {
  const lane = proxyLane([
    { key: "a", path: ladder([proxy(1)]) },
    { key: "b", path: ladder([pool(1), proxy(1)]) },
    { key: "c", path: ladder([proxy(1)], true) },
    { key: "d", path: direct },
  ]);
  const boxes = laneBoxes(lane);
  assert.deepEqual(boxes.map(({ key }) => key).sort(), ["POOL:1", "PROXY:1"]);
  const shared = boxes.find(({ key }) => key === "PROXY:1")!;
  assert.deepEqual(
    shared.slots.map((slot) => [slot.leg, slotOrdinal(lane.lines, slot)]),
    [
      ["a", null],
      ["b", 2],
      ["c", 1],
    ],
  );
});

test("a failure is the box's own only when every leg met the same one there", () => {
  const refused = { proxyId: 1, reason: "refused" };
  assert.equal(sharedFailure([]), null);
  assert.equal(sharedFailure([null, refused]), null);
  assert.equal(sharedFailure([refused, null]), null);
  assert.equal(
    sharedFailure([refused, { proxyId: 1, reason: "timed out" }]),
    null,
  );
  assert.equal(
    sharedFailure([refused, { proxyId: 2, reason: "refused" }]),
    null,
  );
  assert.equal(sharedFailure([refused, { ...refused }]), refused);
});

test("a route's legs cross the lane in the order of their egresses", () => {
  const legs = [
    { key: "a1", consumer: "a", egressId: 2 },
    { key: "a2", consumer: "a", egressId: 3 },
    { key: "a3", consumer: "a", egressId: 1 },
    { key: "b1", consumer: "b", egressId: 1 },
    { key: "a4", consumer: "a", egressId: null },
  ];
  // Egress 1 stands above 3, which stands above 2; routes keep their order.
  assert.deepEqual(
    laneOrder(legs, [1, 3, 2]).map(({ leg }) => leg.key),
    ["a3", "a2", "a1", "a4", "b1"],
  );
});

test("things in the lane change places while fewer lines cross", () => {
  // Route a leaves from the lower egress and route b from the upper one,
  // and both end at their own endpoints, a above b. Standing a's proxy first
  // crosses on the way in; b's first crosses on the way out: neither is better.
  const tied = proxyLane([
    { key: "a", path: ladder([proxy(1)]), ends: { left: 1, right: 0 } },
    { key: "b", path: ladder([proxy(2)]), ends: { left: 0, right: 1 } },
  ]);
  assert.deepEqual(names(tied.items), ["PROXY:1", "PROXY:2"]);

  // Two legs of b through its proxy from above, against one of a from below:
  // b's proxy stands first, crossing a's one line out instead of b's two in.
  const moved = proxyLane([
    { key: "a", path: ladder([proxy(1)]), ends: { left: 2, right: 0 } },
    { key: "b1", path: ladder([proxy(2)]), ends: { left: 0, right: 0 } },
    { key: "b2", path: ladder([proxy(2)]), ends: { left: 1, right: 0 } },
  ]);
  assert.deepEqual(names(moved.items), ["PROXY:2", "PROXY:1"]);

  // Legs given no ends stand as their rows have them.
  const plain = proxyLane([
    { key: "a", path: ladder([proxy(1)]) },
    { key: "b", path: ladder([proxy(2)]) },
  ]);
  assert.deepEqual(names(plain.items), ["PROXY:1", "PROXY:2"]);
});

test("lines cross when they end in the other order than they start", () => {
  assert.equal(crossed([]), 0);
  assert.equal(
    crossed([
      [0, 0],
      [1, 1],
      [2, 2],
    ]),
    0,
  );
  assert.equal(
    crossed([
      [0, 1],
      [1, 0],
    ]),
    1,
  );
  assert.equal(
    crossed([
      [0, 2],
      [1, 1],
      [2, 0],
    ]),
    3,
  );
  // Lines from one row, or into one row, do not cross each other.
  assert.equal(
    crossed([
      [0, 1],
      [0, 0],
      [1, 1],
      [2, 1],
    ]),
    0,
  );
});

test("the egresses stand in the order that crosses the fewest lines", () => {
  const direct = { kind: "DIRECT" } as Parameters<
    typeof proxyLane
  >[0][0]["path"];
  // Nothing crosses as given: the order stays.
  assert.deepEqual(
    fewestCrossings(
      [
        { consumer: "a", egressId: 1, path: direct },
        { consumer: "b", egressId: 2, path: direct },
      ],
      [1, 2],
    ),
    [1, 2],
  );
  // Route a leaves on egress 2 and b on egress 1: standing 2 first uncrosses them.
  assert.deepEqual(
    fewestCrossings(
      [
        { consumer: "a", egressId: 2, path: direct },
        { consumer: "b", egressId: 1, path: direct },
      ],
      [1, 2],
    ),
    [2, 1],
  );
  // Three routes on three egresses in reverse: every order is tried, and none crosses.
  assert.deepEqual(
    fewestCrossings(
      [
        { consumer: "a", egressId: 3, path: direct },
        { consumer: "b", egressId: 2, path: direct },
        { consumer: "c", egressId: 1, path: direct },
      ],
      [1, 2, 3],
    ),
    [3, 2, 1],
  );
});
