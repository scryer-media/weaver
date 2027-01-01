// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import {
  closedPath,
  isDown,
  testedPlan,
  type DownTarget,
  type Egress,
  type NetworkFlow as Flow,
  type NetworkRoute,
  type PathOverride,
  type PoolFlow,
  type ProxyPool,
} from "@/lib/networking";
import type { ProxyProfile } from "@/lib/proxies";
import { cn } from "@/lib/utils";
import { networkIds } from "@/next/testids";
import { Card } from "../../components/cards";
import { useTouchLayout } from "../../components/use-touch-layout";
import type { Consumer } from "./data";
import { NetworkFlow, type FlowEndpoint } from "./NetworkFlow";
import { TouchFlow } from "./TouchFlow";

/** One leg while a test measures: its connections, the rung they went by (null for direct), and its rate now. */
export type LiveLeg = {
  connections: number;
  rung: number | null | undefined;
  bytesPerSecond: number;
};

/**
 * A route as a speed test takes it: the overview's flow of one consumer, drawn
 * from a route that need not be the saved one (a draft, or the snapshot a run
 * kept), with what is down drawn down and each leg's share as the test gives it.
 * With `onToggle` every box carries the Down switch that changes it. While a
 * test measures, `live` has each leg's connections and rate, and the lines
 * that carry them move; `livePools` has the pool members those connections hold.
 */
export function RoutePlanView({
  consumer,
  cards = true,
  route,
  targets,
  overrides,
  egresses,
  profiles,
  pools,
  legDown,
  live,
  livePools,
  endpoint,
  onToggle,
}: {
  consumer: Pick<Consumer, "key" | "name" | "cap" | "kind">;
  /** Whether the flow is drawn as cards at touch width, as it is unless told otherwise. */
  cards?: boolean;
  route: NetworkRoute;
  /** The connections each leg is given. */
  targets: number[];
  overrides: PathOverride;
  egresses: Egress[];
  profiles: ProxyProfile[];
  pools: ProxyPool[];
  /** Which legs were down, when the daemon has said; otherwise worked out from `overrides`. */
  legDown?: boolean[];
  live?: LiveLeg[];
  livePools?: PoolFlow[];
  /** What the test measures against, drawn as the box the flow ends at. */
  endpoint?: FlowEndpoint;
  onToggle?: (target: DownTarget) => void;
}) {
  const touch = useTouchLayout();
  const plan = testedPlan(route, overrides, pools);
  const down = legDown ?? plan.legDown;
  const flow: Flow = {
    pools: livePools ?? [],
    legs: route.legs.map((leg, position) => {
      const rungs = leg.path.kind === "DIRECT" ? [] : leg.path.rungs;
      const now = down[position] ? undefined : live?.[position];
      const open = now?.connections ?? 0;
      const firstUp =
        plan.rungDown[position]?.findIndex((rungDown) => !rungDown) ?? 0;
      return {
        ...leg,
        consumer: consumer.key,
        consumerKind: consumer.kind,
        position,
        target: Math.max(targets[position] ?? 0, open),
        open,
        opening: 0,
        bytesPerSecond: now?.bytesPerSecond ?? 0,
        // Unknown until a connection says, so the first rung still up stands in, then going direct.
        selectedRung:
          now?.rung !== undefined
            ? now.rung
            : rungs.length && firstUp >= 0
              ? firstUp
              : null,
        state: closedPath(leg.path)
          ? "BLOCKED"
          : down[position]
            ? "DOWN"
            : open > 0
              ? "ACTIVE"
              : "IDLE",
        reason: null,
        pinnedAddress: null,
        // The rungs, then going direct.
        rungStates: down[position]
          ? [...rungs, null].map(() => "DOWN")
          : [
              ...rungs.map((_, rung) =>
                plan.rungDown[position]?.[rung] ? "DOWN" : "STANDBY",
              ),
              "STANDBY",
            ],
      };
    }),
  };
  const drawn = egresses.map((egress) =>
    overrides.downEgresses.includes(egress.id)
      ? { ...egress, health: "DOWN" as const, reason: null }
      : egress,
  );
  if (touch && cards) {
    return (
      <div className="flex flex-col gap-2">
        <TouchFlow
          flow={flow}
          egresses={drawn}
          profiles={profiles}
          pools={pools}
          consumers={[{ ...consumer, id: 0, route }]}
          endpoint={endpoint}
        />
        {onToggle ? (
          <TouchSwitches
            route={route}
            overrides={overrides}
            egresses={egresses}
            profiles={profiles}
            pools={pools}
            onToggle={onToggle}
          />
        ) : null}
      </div>
    );
  }
  return (
    <NetworkFlow
      flow={flow}
      egresses={drawn}
      profiles={profiles}
      pools={pools}
      consumers={[{ ...consumer, route }]}
      endpoint={endpoint}
      traffic={!!live}
      trace
      toggles={{ overrides, onToggle }}
    />
  );
}

/** The test ID of the switch that takes `target` down, as the wide drawing names it. */
function switchId(target: DownTarget) {
  return target.kind === "leg"
    ? networkIds.legSwitch(target.position)
    : target.kind === "rung"
      ? networkIds.rungSwitch(target.leg, target.rung)
      : target.kind === "proxy"
        ? networkIds.proxySwitch(target.id)
        : networkIds.egressSwitch(target.id);
}

/**
 * At touch width, the Down switches the wide drawing puts on its boxes, as a
 * list: each leg, its egress and each rung of its ladder, with a pool's or a
 * chain's proxies one by one. A box two legs share has one switch.
 */
function TouchSwitches({
  route,
  overrides,
  egresses,
  profiles,
  pools,
  onToggle,
}: {
  route: NetworkRoute;
  overrides: PathOverride;
  egresses: Egress[];
  profiles: ProxyProfile[];
  pools: ProxyPool[];
  onToggle: (target: DownTarget) => void;
}) {
  const t = useTranslate();
  const name = (id: number) =>
    profiles.find((profile) => profile.id === id)?.name ??
    t("next.networking.proxyNumber", { id });
  const rows: { target: DownTarget; title: string; label: string }[] = [];
  const seen = new Set<string>();
  const add = (target: DownTarget, title: string, label = title) => {
    const id = switchId(target);
    if (seen.has(id)) return;
    seen.add(id);
    rows.push({ target, title, label });
  };
  route.legs.forEach((leg, position) => {
    const legName = t("next.networking.route.leg", { position: position + 1 });
    add({ kind: "leg", position }, legName);
    const egress = egresses.find((candidate) => candidate.id === leg.egressId);
    if (egress) add({ kind: "egress", id: egress.id }, egress.name);
    const rungs = leg.path.kind === "DIRECT" ? [] : leg.path.rungs;
    rungs.forEach((rung, index) => {
      const rungName = t("next.networking.route.rungTarget", {
        leg: position + 1,
        rung: index + 1,
      });
      if (rung.kind === "CHAIN") {
        rung.chainIds.forEach((id) => add({ kind: "proxy", id }, name(id)));
        return;
      }
      if (rung.kind === "POOL") {
        const pool = pools.find((candidate) => candidate.id === rung.poolId);
        add(
          { kind: "rung", leg: position, rung: index },
          `${rungName} · ${pool?.name ?? t("next.networking.flow.pool")}`,
          rungName,
        );
        pool?.memberIds.forEach((id) => add({ kind: "proxy", id }, name(id)));
        return;
      }
      add(
        { kind: "rung", leg: position, rung: index },
        `${rungName} · ${rung.proxyId == null ? "" : name(rung.proxyId)}`,
        rungName,
      );
    });
  });
  const words = [
    t("next.networking.speed.upSwitch"),
    t("next.networking.speed.downSwitch"),
  ] as const;
  return (
    <Card>
      {rows.map(({ target, title, label }) => {
        const id = switchId(target);
        const down = isDown(overrides, target);
        return (
          <div
            key={id}
            className="flex min-h-[60px] items-center gap-3 border-b border-wv-hairline px-4 py-2 last:border-b-0"
          >
            <span className="min-w-0 flex-1 font-wv-mono text-[14px] [overflow-wrap:anywhere] text-wv-fg">
              {title}
            </span>
            <div
              role="radiogroup"
              aria-label={label}
              data-testid={id}
              className="flex flex-none overflow-hidden rounded-wv-segment border border-wv-control"
            >
              {words.map((word, index) => {
                const isDownSide = index === 1;
                const checked = isDownSide === down;
                return (
                  <button
                    key={word}
                    type="button"
                    role="radio"
                    aria-checked={checked}
                    data-testid={networkIds.switchSide(
                      id,
                      isDownSide ? "down" : "up",
                    )}
                    onClick={() => {
                      if (!checked) onToggle(target);
                    }}
                    className={cn(
                      "flex h-11 min-w-[60px] cursor-pointer items-center justify-center px-3 font-wv-mono text-[13px]",
                      index > 0 && "border-l border-wv-control",
                      checked
                        ? "bg-wv-chosen font-medium text-wv-strong"
                        : "text-wv-muted",
                    )}
                  >
                    {word}
                  </button>
                );
              })}
            </div>
          </div>
        );
      })}
    </Card>
  );
}
