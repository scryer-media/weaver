// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import {
  adjustWeight,
  appendLeg,
  removeLeg,
  routeProblem,
  routeTargets,
  rungProxyIds,
  isTorrentConsumer,
  torrentRouteFault,
  type ConsumerKind,
  type Egress,
  type Leg,
  type LegFlow,
  type NetworkRoute,
  type ProxyPool,
  type Rung,
} from "@/lib/networking";
import {
  chainHopProfiles,
  ladderEnd,
  mixesI2p,
  proxyLabels,
  routeOffers,
  withChainHop,
  type ChainLimits,
  type ProxyProfile,
} from "@/lib/proxies";
import {
  SYSTEM_DNS_PROFILE_ID,
  dnsRouteProblem,
  dnsRouteProblemKey,
  wireGuardWithoutDns,
  type DnsProfileChoice,
} from "@/lib/dns";
import { cn } from "@/lib/utils";
import { networkIds, testIds } from "@/next/testids";
import { Square } from "../../components/chrome";
import { Icon } from "../../components/icons";
import {
  NumberField,
  SecondaryButton,
  Segmented,
  Select,
} from "../../components/controls";
import { WV } from "../../data/palette";
import {
  CheckRow,
  ControlLabel,
  IconButton,
  routeProblemText,
  stateLabel,
  StatusMark,
} from "./presentation";

/** One hue per leg, repeated past four: the weight bar and each leg's marker agree. */
const LEG_COLORS = [WV.info, WV.violet, WV.gold, WV.green] as const;
export const legColor = (position: number) =>
  LEG_COLORS[position % LEG_COLORS.length]!;

const MAX_LEGS = 8;
const MAX_RUNGS = 8;

function move<T>(items: T[], index: number, delta: number): T[] {
  const next = [...items];
  [next[index], next[index + delta]] = [next[index + delta]!, next[index]!];
  return next;
}

const emptyRung = (): Rung => ({
  kind: "PROXY",
  proxyId: null,
  poolId: null,
  chainIds: [],
});

/** The arrow from one step of a leg's ladder down to the next. */
function LadderArrow() {
  return (
    <div className="flex justify-center py-1 text-wv-fg">
      <Icon name="moveDown" size={20} />
    </div>
  );
}

/** The egress fields a route editor reads. */
export type RouteEgress = Pick<Egress, "id" | "name" | "enabled">;
/** The proxy fields a route editor reads. */
export type RouteProxy = Pick<
  ProxyProfile,
  "id" | "name" | "kind" | "enabled" | "dnsServers"
>;

/**
 * A consumer's route: its legs and the path each leg takes from its egress.
 * A server's connections are split across the legs by weight, and the route
 * says what happens to a leg's share when it drops. Anything else fetches one
 * request at a time, so it gets one leg and nothing about shares; a route
 * saved with more keeps them listed until they are removed. A torrent route
 * is one leg whose every rung, and its direct fallback, is an exit it runs on
 * one at a time; it is offered no more than eight of them.
 *
 * Built narrow-first. It lives in the routes page's dialog and in a server's
 * or feed's own editor, where it gets a third of the dialog, so every row
 * wraps rather than asking for width.
 */
export function RouteEditor({
  value,
  onChange,
  egresses,
  profiles: allProfiles,
  pools: allPools,
  cap = 1,
  kind = "SERVER",
  status = [],
  dnsProfiles,
}: {
  value: NetworkRoute;
  onChange: (route: NetworkRoute) => void;
  egresses: RouteEgress[];
  profiles: RouteProxy[];
  pools: ProxyPool[];
  cap?: number;
  /** What owns the route. Only a server's connections are split across legs; anything else has one. */
  kind?: ConsumerKind;
  status?: LegFlow[];
  /** The saved DNS profiles the route can follow; without them the route's DNS is not offered. */
  dnsProfiles?: readonly DnsProfileChoice[];
}) {
  const t = useTranslate();
  // Only a server's connections, downloading or posting, are shared out across legs by weight.
  const split = kind === "SERVER" || kind === "SERVER_POSTING";
  const torrent = isTorrentConsumer(kind);
  const profiles = routeOffers(allProfiles, torrent);
  const pools = routeOffers(allPools, torrent);
  // A lone leg is the whole route, so it is not boxed and numbered as one of several.
  const framed = value.legs.length > 1;
  const Frame = framed ? "fieldset" : "div";
  // Weights, the split they make and what a dropped leg does to its share matter once a second leg is added.
  const shared = split && framed;
  const [down, setDown] = useState<Set<number>>(new Set());
  const withLeg = (index: number, leg: Leg): NetworkRoute => ({
    ...value,
    legs: value.legs.map((current, position) =>
      position === index ? leg : current,
    ),
  });
  const update = (index: number, leg: Leg) => onChange(withLeg(index, leg));
  /** Whether the owner may run on the route a change makes: a torrent route stays one leg of at most eight exits, and reaches nothing else once it reaches I2P. */
  const allows = (route: NetworkRoute) =>
    !torrent ||
    (torrentRouteFault(route) === null && !mixesI2p(route, profiles, pools));
  const targets = routeTargets(value, cap, down);
  const assigned = targets.reduce((sum, target) => sum + target, 0);
  const weight = (index: number, next: number) =>
    onChange({ ...value, legs: adjustWeight(value.legs, index, next) });
  const problem = routeProblem(value, { egresses, pools, kind });
  const dnsProfileId = value.dnsProfileId ?? SYSTEM_DNS_PROFILE_ID;
  const dnsProblem = dnsProfiles
    ? dnsRouteProblem(
        value,
        dnsProfiles.find((choice) => choice.id === dnsProfileId),
        { proxies: profiles, pools },
      )
    : null;
  const reorder = (legs: Leg[]) => {
    setDown(new Set());
    onChange({ ...value, legs });
  };
  /** What the ladder's other rungs and its fallback leave a chain on rung `own`: a ladder uses a proxy once, and I2P is not mixed with anything else. */
  const chainLimits = (
    rungs: Rung[],
    own: number,
    directFallback: boolean,
  ): ChainLimits => ({
    taken: new Set(
      rungs.flatMap((rung, position) =>
        position === own ? [] : rungProxyIds(rung, pools),
      ),
    ),
    end: ladderEnd(rungs, own, directFallback, profiles, pools),
  });
  /** What rung `own` may target besides its current choice: the daemon refuses a repeat, an empty pool or I2P beside anything else. */
  const rungTargets = (rungs: Rung[], own: number, directFallback: boolean) => {
    const rung = rungs[own]!;
    const { taken, end } = chainLimits(rungs, own, directFallback);
    const usable = (ids: number[]) => ids.every((id) => !taken?.has(id));
    const fits = (kind: ProxyProfile["kind"]) =>
      !end || (kind === "I2P") === (end === "I2P");
    return rung.kind === "PROXY"
      ? profiles.filter(
          (profile) =>
            profile.id === rung.proxyId ||
            (usable([profile.id]) && fits(profile.kind)),
        )
      : pools.filter(
          (pool) =>
            pool.id === rung.poolId ||
            (pool.memberIds.length > 0 &&
              usable(pool.memberIds) &&
              fits(pool.kind)),
        );
  };
  /** The first choice that is turned on, else the first: a new pick starts on something that carries traffic. */
  const firstOf = (options: { id: number; enabled: boolean }[]) =>
    options.find((option) => option.enabled) ?? options[0];
  /** A chain with its two required hops filled, each with the first proxy that still leaves the hop above it a choice, and with a third that leads into I2P when it must. */
  const fillChain = (chainIds: number[], limits: ChainLimits): number[] => {
    let ids = chainIds;
    const open = () =>
      limits.end === "I2P" &&
      profiles.find((profile) => profile.id === ids.at(-1))?.kind !== "I2P";
    for (let hop = ids.length; hop < 2 || (hop < 3 && open()); hop += 1) {
      const options = chainHopProfiles(profiles, ids, hop, limits);
      const carrying =
        hop === 0
          ? options.filter(
              (profile) =>
                chainHopProfiles(profiles, [profile.id], 1, limits).length > 0,
            )
          : options;
      const first = firstOf(carrying.length ? carrying : options);
      if (!first) break;
      ids = withChainHop(profiles, ids, hop, first.id, limits);
    }
    return ids;
  };
  /** The ladder with rung `own` made a `kind` rung on the first target the other rungs and the fallback leave it. */
  const seedRung = (
    rungs: Rung[],
    own: number,
    kind: Rung["kind"],
    directFallback: boolean,
  ): Rung[] => {
    const next = rungs.map((current, n) =>
      n === own ? { ...emptyRung(), kind } : current,
    );
    const blank = next[own]!;
    const target =
      kind === "CHAIN"
        ? null
        : (firstOf(rungTargets(next, own, directFallback))?.id ?? null);
    const seeded: Rung =
      kind === "CHAIN"
        ? {
            ...blank,
            chainIds: fillChain([], chainLimits(next, own, directFallback)),
          }
        : kind === "PROXY"
          ? { ...blank, proxyId: target }
          : { ...blank, poolId: target };
    return next.map((current, n) => (n === own ? seeded : current));
  };

  return (
    <div className="flex min-w-0 flex-col gap-4">
      {shared ? (
        <p className="text-[12.5px] leading-[1.5] text-pretty text-wv-muted">
          {t("next.networking.route.intro", { count: cap })}
        </p>
      ) : null}

      {shared ? (
        <div
          aria-label={t("next.networking.route.distribution")}
          className="flex h-8 min-w-0 border border-wv-control"
        >
          {value.legs.map((leg, index) => (
            <div
              key={index}
              className="relative flex min-w-0 items-center justify-center font-wv-mono text-[11.5px] font-medium"
              style={{
                flex: leg.weight,
                background: legColor(index),
                color: WV.onSpan,
              }}
            >
              <span className="truncate px-1">{leg.weight}%</span>
              {index < value.legs.length - 1 ? (
                <div
                  role="slider"
                  tabIndex={0}
                  aria-label={t("next.networking.route.legWeight", {
                    position: index + 1,
                  })}
                  aria-valuemin={1}
                  aria-valuemax={leg.weight + value.legs[index + 1]!.weight - 1}
                  aria-valuenow={leg.weight}
                  className="absolute -top-[5px] -right-[5px] z-[1] h-[40px] w-[10px] cursor-ew-resize touch-none border-2 border-wv-app bg-wv-fg outline-none focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-wv-control-focus"
                  onPointerDown={(event) =>
                    event.currentTarget.setPointerCapture(event.pointerId)
                  }
                  onPointerMove={(event) => {
                    if (
                      !event.currentTarget.hasPointerCapture(event.pointerId)
                    ) {
                      return;
                    }
                    const bounds =
                      event.currentTarget.parentElement!.parentElement!.getBoundingClientRect();
                    const prior = value.legs
                      .slice(0, index)
                      .reduce((sum, current) => sum + current.weight, 0);
                    weight(
                      index,
                      ((event.clientX - bounds.left) / bounds.width) * 100 -
                        prior,
                    );
                  }}
                  onPointerUp={(event) =>
                    event.currentTarget.releasePointerCapture(event.pointerId)
                  }
                  onKeyDown={(event) => {
                    if (
                      event.key === "ArrowLeft" ||
                      event.key === "ArrowRight"
                    ) {
                      event.preventDefault();
                      weight(
                        index,
                        leg.weight + (event.key === "ArrowLeft" ? -1 : 1),
                      );
                    }
                  }}
                />
              ) : null}
            </div>
          ))}
        </div>
      ) : null}

      {down.size > 0 ? (
        <p
          role="status"
          className="border-l-2 border-wv-warn pl-3 text-[12px] leading-[1.5] text-wv-secondary"
        >
          {t("next.networking.route.preview", {
            assigned,
            parked: cap - assigned,
          })}
        </p>
      ) : null}

      {value.legs.map((leg, index) => {
        const path = leg.path;
        const withRungs = (rungs: Rung[]) =>
          withLeg(index, { ...leg, path: { ...path, rungs } });
        const setRungs = (rungs: Rung[]) => onChange(withRungs(rungs));
        const added = [...path.rungs, emptyRung()];
        const falling = withLeg(index, {
          ...leg,
          path: { ...path, directFallback: true },
        });
        const live = status.find((sample) => sample.position === index);
        return (
          <Frame
            key={index}
            className={cn(
              "flex min-w-0 flex-col gap-3",
              framed &&
                "border border-wv-control bg-wv-chrome px-3 pt-1 pb-3 sm:px-4",
            )}
          >
            {framed ? (
              <legend className="flex items-center gap-2 px-1 font-wv-title text-[12.5px] font-semibold text-wv-fg">
                {split ? <Square color={legColor(index)} /> : null}
                {t("next.networking.route.leg", { position: index + 1 })}
              </legend>
            ) : null}
            {live ? (
              <StatusMark
                state={live.state}
                label={stateLabel(t, live.state)}
                detail={
                  split
                    ? t("next.networking.route.live", {
                        open: live.open,
                        target: live.target,
                        source:
                          live.sourceAddress ??
                          t("next.networking.route.noSource"),
                      })
                    : (live.sourceAddress ??
                      t("next.networking.route.noSource"))
                }
              />
            ) : null}
            <div className="flex min-w-0 flex-wrap items-end gap-3">
              <ControlLabel
                label={t("next.networking.route.egress")}
                className="flex-[1_1_180px]"
              >
                <Select
                  label={t("next.networking.route.egress")}
                  value={String(leg.egressId)}
                  onChange={(next) =>
                    update(index, { ...leg, egressId: Number(next) })
                  }
                  testId={networkIds.routeLegEgress(index)}
                  className="w-full min-w-0"
                  options={egresses
                    .filter(
                      (egress) => egress.enabled || egress.id === leg.egressId,
                    )
                    .map((egress) => ({
                      value: String(egress.id),
                      label: egress.enabled
                        ? egress.name
                        : `${egress.name} · ${t("next.networking.disabled")}`,
                    }))}
                />
              </ControlLabel>
              {shared ? (
                <ControlLabel label={t("next.networking.route.weight")}>
                  <NumberField
                    label={t("next.networking.route.weight")}
                    value={leg.weight}
                    min={1}
                    max={100}
                    suffix="%"
                    onChange={(next) => weight(index, next)}
                  />
                </ControlLabel>
              ) : null}
            </div>
            <ControlLabel label={t("next.networking.route.path")}>
              <Segmented
                label={t("next.networking.route.path")}
                value={path.kind}
                onChange={(kind) => {
                  // A new ladder falls back to direct until that is turned off, where the route may fall back.
                  const rungs =
                    kind === "LADDER"
                      ? seedRung([emptyRung()], 0, "PROXY", false)
                      : [];
                  const next = withLeg(index, {
                    ...leg,
                    path: { kind, rungs, directFallback: kind === "LADDER" },
                  });
                  onChange(
                    allows(next)
                      ? next
                      : withLeg(index, {
                          ...leg,
                          path: { kind, rungs, directFallback: false },
                        }),
                  );
                }}
                className="self-start"
                options={[
                  { value: "DIRECT", label: t("next.networking.route.direct") },
                  { value: "LADDER", label: t("next.networking.route.ladder") },
                ]}
              />
            </ControlLabel>

            {path.kind === "LADDER" ? (
              <div className="flex min-w-0 flex-col">
                <ol className="flex min-w-0 flex-col">
                  {path.rungs.map((rung, rungIndex) => (
                    <li key={rungIndex} className="flex min-w-0 flex-col">
                      {rungIndex > 0 ? <LadderArrow /> : null}
                      <div className="flex min-w-0 flex-wrap items-center gap-2 border border-wv-control bg-wv-app px-3 py-[10px]">
                        <span className="w-[52px] flex-none font-wv-mono text-[11px] text-wv-muted">
                          {t("next.networking.route.rung", {
                            position: rungIndex + 1,
                          })}
                        </span>
                        <Segmented
                          size="compact"
                          label={t("next.networking.route.rungType", {
                            leg: index + 1,
                            rung: rungIndex + 1,
                          })}
                          value={rung.kind}
                          onChange={(kind) =>
                            setRungs(
                              seedRung(
                                path.rungs,
                                rungIndex,
                                kind,
                                path.directFallback,
                              ),
                            )
                          }
                          options={[
                            {
                              value: "PROXY",
                              label: t("next.networking.route.proxy"),
                            },
                            ...(rung.kind === "POOL" ||
                            allows(
                              withRungs(
                                seedRung(
                                  path.rungs,
                                  rungIndex,
                                  "POOL",
                                  path.directFallback,
                                ),
                              ),
                            )
                              ? [
                                  {
                                    value: "POOL" as const,
                                    label: t("next.networking.route.pool"),
                                  },
                                ]
                              : []),
                            {
                              value: "CHAIN",
                              label: t("next.networking.route.chain"),
                            },
                          ]}
                        />
                        <div className="ml-auto flex flex-none items-center gap-1">
                          <IconButton
                            icon="moveUp"
                            label={t("next.networking.route.rungUp")}
                            disabled={rungIndex === 0}
                            onClick={() =>
                              setRungs(move(path.rungs, rungIndex, -1))
                            }
                          />
                          <IconButton
                            icon="moveDown"
                            label={t("next.networking.route.rungDown")}
                            disabled={rungIndex === path.rungs.length - 1}
                            onClick={() =>
                              setRungs(move(path.rungs, rungIndex, 1))
                            }
                          />
                          <IconButton
                            icon="remove"
                            label={t("next.networking.route.removeRung")}
                            disabled={path.rungs.length === 1}
                            onClick={() =>
                              setRungs(
                                path.rungs.filter((_, n) => n !== rungIndex),
                              )
                            }
                          />
                        </div>
                        {rung.kind === "CHAIN" ? (
                          // The three hops share one row, or stack when the rung is too narrow for three.
                          <div className="@container w-full min-w-0">
                            <div className="grid grid-cols-1 gap-2 @lg:grid-cols-3">
                              {[0, 1, 2].map((hop) => (
                                <div
                                  key={hop}
                                  className="flex min-w-0 flex-col gap-1"
                                >
                                  <Select
                                    label={t("next.networking.route.hop", {
                                      position: hop + 1,
                                    })}
                                    value={
                                      rung.chainIds[hop] == null
                                        ? ""
                                        : String(rung.chainIds[hop])
                                    }
                                    className="w-full min-w-0"
                                    disabled={hop > rung.chainIds.length}
                                    onChange={(next) => {
                                      const limits = chainLimits(
                                        path.rungs,
                                        rungIndex,
                                        path.directFallback,
                                      );
                                      // A required hop the change cut is filled again from the top of its list.
                                      const chainIds = fillChain(
                                        withChainHop(
                                          profiles,
                                          rung.chainIds,
                                          hop,
                                          next ? Number(next) : null,
                                          limits,
                                        ),
                                        limits,
                                      );
                                      setRungs(
                                        path.rungs.map((current, n) =>
                                          n === rungIndex
                                            ? { ...current, chainIds }
                                            : current,
                                        ),
                                      );
                                    }}
                                    options={[
                                      ...(hop < 2
                                        ? []
                                        : [
                                            {
                                              value: "",
                                              label: t(
                                                "next.networking.route.noHop",
                                              ),
                                            },
                                          ]),
                                      ...chainHopProfiles(
                                        profiles,
                                        rung.chainIds,
                                        hop,
                                        chainLimits(
                                          path.rungs,
                                          rungIndex,
                                          path.directFallback,
                                        ),
                                      ).map((profile) => ({
                                        value: String(profile.id),
                                        label: `${profile.name} · ${proxyLabels[profile.kind]}`,
                                      })),
                                    ]}
                                  />
                                  <span className="font-wv-mono text-[11px] text-wv-muted">
                                    {hop < 2
                                      ? t("next.networking.route.hopRequired")
                                      : t("next.networking.route.hopOptional")}
                                  </span>
                                </div>
                              ))}
                            </div>
                          </div>
                        ) : (
                          <div className="flex w-full min-w-0 flex-wrap gap-2">
                            <Select
                              label={t("next.networking.route.rungTarget", {
                                leg: index + 1,
                                rung: rungIndex + 1,
                              })}
                              value={String(
                                (rung.kind === "PROXY"
                                  ? rung.proxyId
                                  : rung.poolId) ?? "",
                              )}
                              className="w-full min-w-0 sm:w-[200px]"
                              onChange={(next) =>
                                setRungs(
                                  path.rungs.map((current, n) =>
                                    n !== rungIndex
                                      ? current
                                      : current.kind === "PROXY"
                                        ? {
                                            ...current,
                                            proxyId: next ? Number(next) : null,
                                          }
                                        : {
                                            ...current,
                                            poolId: next ? Number(next) : null,
                                          },
                                  ),
                                )
                              }
                              options={rungTargets(
                                path.rungs,
                                rungIndex,
                                path.directFallback,
                              ).map((target) => ({
                                value: String(target.id),
                                label: target.enabled
                                  ? target.name
                                  : `${target.name} · ${t("next.networking.disabled")}`,
                              }))}
                            />
                          </div>
                        )}
                      </div>
                    </li>
                  ))}
                </ol>
                {path.rungs.length === 0 ? (
                  <p className="text-[12px] text-wv-muted">
                    {t("next.networking.route.noRungs")}
                  </p>
                ) : null}
                {allows(withRungs(added)) ? (
                  // A new rung goes in below the last, so Add sits on the ladder where it lands.
                  <>
                    <LadderArrow />
                    <SecondaryButton
                      size="compact"
                      icon="add"
                      className="self-center"
                      disabled={path.rungs.length >= MAX_RUNGS}
                      onClick={() =>
                        setRungs(
                          seedRung(
                            added,
                            path.rungs.length,
                            "PROXY",
                            path.directFallback,
                          ),
                        )
                      }
                    >
                      {t("next.networking.route.addRung")}
                    </SecondaryButton>
                  </>
                ) : null}
                {path.directFallback || allows(falling) ? (
                  <>
                    <LadderArrow />
                    <div className="flex min-w-0 items-center border border-wv-control bg-wv-app px-3 py-[10px]">
                      <CheckRow
                        checked={path.directFallback}
                        onChange={(checked) =>
                          update(index, {
                            ...leg,
                            path: { ...path, directFallback: checked },
                          })
                        }
                        label={t("next.networking.route.directFallback")}
                      />
                    </div>
                  </>
                ) : null}
              </div>
            ) : null}

            {framed ? (
              <div className="flex flex-wrap items-center gap-x-4 gap-y-2 border-t border-wv-hairline pt-3">
                {shared ? (
                  <>
                    <span className="font-wv-mono text-[11.5px] text-wv-muted">
                      {t("next.networking.route.target", {
                        count: targets[index] ?? 0,
                      })}
                    </span>
                    <CheckRow
                      checked={down.has(index)}
                      label={t("next.networking.route.simulateDown")}
                      onChange={(checked) =>
                        setDown((current) => {
                          const next = new Set(current);
                          if (checked) {
                            next.add(index);
                          } else {
                            next.delete(index);
                          }
                          return next;
                        })
                      }
                    />
                  </>
                ) : null}
                <div className="ml-auto flex flex-none items-center gap-1">
                  <IconButton
                    icon="moveUp"
                    label={t("next.networking.route.legUp")}
                    disabled={index === 0}
                    onClick={() => reorder(move(value.legs, index, -1))}
                  />
                  <IconButton
                    icon="moveDown"
                    label={t("next.networking.route.legDown")}
                    disabled={index === value.legs.length - 1}
                    onClick={() => reorder(move(value.legs, index, 1))}
                  />
                  <IconButton
                    icon="remove"
                    label={t("next.networking.route.removeLeg")}
                    onClick={() => reorder(removeLeg(value.legs, index))}
                  />
                </div>
              </div>
            ) : null}
          </Frame>
        );
      })}

      {split ? (
        <div className="flex flex-wrap items-end gap-x-4 gap-y-3">
          <SecondaryButton
            icon="add"
            disabled={value.legs.length >= MAX_LEGS}
            onClick={() => onChange({ ...value, legs: appendLeg(value.legs) })}
          >
            {t("next.networking.route.addLeg")}
          </SecondaryButton>
          {shared ? (
            <ControlLabel label={t("next.networking.route.failover")}>
              <Segmented
                label={t("next.networking.route.failover")}
                value={value.failover}
                onChange={(failover) => onChange({ ...value, failover })}
                options={[
                  {
                    value: "REDISTRIBUTE",
                    label: t("next.networking.route.redistribute"),
                  },
                  { value: "HOLD", label: t("next.networking.route.hold") },
                ]}
              />
            </ControlLabel>
          ) : null}
        </div>
      ) : null}

      {dnsProfiles ? (
        <ControlLabel
          label={t("next.dns.routeProfile")}
          className="w-[268px] max-w-full"
        >
          <Select<string>
            label={t("next.dns.routeProfile")}
            value={String(dnsProfileId)}
            options={dnsProfiles.map((choice) => ({
              value: String(choice.id),
              label: choice.name,
            }))}
            testId={testIds.field("dnsProfile")}
            onChange={(id) => onChange({ ...value, dnsProfileId: Number(id) })}
          />
        </ControlLabel>
      ) : null}

      {problem ? (
        <p
          role="alert"
          className={cn("text-[12.5px] leading-[1.5] text-wv-error-text")}
        >
          {routeProblemText(t, problem)}
        </p>
      ) : null}
      {dnsProblem ? (
        <p
          role="alert"
          data-testid={testIds.fieldHelp("dnsProfile")}
          data-problem={dnsProblem}
          className="text-[12.5px] leading-[1.5] text-wv-error-text"
        >
          {t(dnsRouteProblemKey(dnsProblem), {
            proxies: wireGuardWithoutDns(value, { proxies: profiles, pools })
              .map(
                (id) =>
                  profiles.find((profile) => profile.id === id)?.name ??
                  t("next.networking.proxyNumber", { id }),
              )
              .join(", "),
          })}
        </p>
      ) : null}
    </div>
  );
}
