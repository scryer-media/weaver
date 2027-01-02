// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { Fragment, useEffect, useState, type ReactNode } from "react";
import { useLocation } from "react-router";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { networkIds } from "@/next/testids";
import {
  blockedRoute,
  closedPath,
  isTorrentConsumer,
  noOverrides,
  routeInput,
  routeTargets,
  testedPlan,
  testedRoute,
  toggleDown,
  type BandwidthProvider,
  type Egress,
  type PathOverride,
  type PoolFlow,
  type ProxyPool,
  type SpeedTestInput,
  type SpeedTestRun,
  type SpeedTestNamedKind,
} from "@/lib/networking";
import { reasonText } from "@/lib/network-reason";
import type { ProxyProfile } from "@/lib/proxies";
import { Chart } from "../../components/Chart";
import { CheckBox, SecondaryButton, Select } from "../../components/controls";
import { Cell } from "../../components/rows";
import { Eyebrow } from "../../components/chrome";
import { splitBytes, splitSpeed } from "../../data/format";
import {
  SettingsBlocks,
  type SettingsBlock,
} from "../../pages/settings/framework";
import {
  consumerName,
  defaultRoute,
  type Consumer,
  type NetworkingData,
} from "./data";
import type { FlowEndpoint } from "./NetworkFlow";
import { RecordStatus } from "../../components/cards";
import {
  ControlLabel,
  StatusMark,
  stateColor,
  stateLabel,
  type FlowState,
} from "./presentation";
import { RoutePlanView, type LiveLeg } from "./RouteView";
import {
  betterStats,
  defaultForm,
  formEndpoint,
  lastSecond,
  phaseLabel,
  RunResult,
  sabLabel,
  SpeedTestRunner,
  TestControls,
  urlHost,
  useProviderServers,
  useSpeedTestData,
  useSpeedTestRun,
  type BetterStats,
  type TestForm,
} from "./SpeedTest";

const bytesLabel = (bytes: number) => {
  const { value, unit } = splitBytes(bytes);
  return `${value} ${unit}`;
};
const rateLabel = (bytesPerSecond: number) => {
  const { value, unit } = splitSpeed(bytesPerSecond);
  return `${value} ${unit}`;
};

/** A run's status as the networking screens draw a state. */
const RUN_STATE: Record<SpeedTestRun["status"], FlowState> = {
  RUNNING: "PROBING",
  COMPLETED: "UP",
  CANCELLED: "HOLD",
  FAILED: "FAILING",
};

/** The egresses, proxies and pools a run took, under the names they had when it ran. */
function namedAsTested(run: SpeedTestRun, data: NetworkingData) {
  const names = (kind: SpeedTestNamedKind) =>
    new Map(
      run.tested.names
        .filter((entry) => entry.kind === kind)
        .map((entry) => [entry.id, entry.name]),
    );
  const egressNames = names("EGRESS");
  const proxyNames = names("PROXY");
  const poolNames = names("POOL");
  const egresses: Egress[] = data.egressInterfaces.map((egress) => ({
    ...egress,
    name: egressNames.get(egress.id) ?? egress.name,
  }));
  for (const [id, name] of egressNames) {
    if (!egresses.some((egress) => egress.id === id)) {
      egresses.push({
        id,
        name,
        bindingKind: "SYSTEM",
        interfaceName: null,
        sourceAddress: null,
        enabled: true,
        downloadBps: null,
        uploadBps: null,
        health: "UNKNOWN",
        reasons: [],
      });
    }
  }
  const profiles: ProxyProfile[] = data.proxyProfiles.map((profile) => ({
    ...profile,
    name: proxyNames.get(profile.id) ?? profile.name,
  }));
  const pools: ProxyPool[] = data.proxyPools.map((pool) => ({
    ...pool,
    name: poolNames.get(pool.id) ?? pool.name,
  }));
  return {
    egresses,
    profiles,
    pools,
    proxyName: (id: number) =>
      proxyNames.get(id) ?? profiles.find((profile) => profile.id === id)?.name,
  };
}

/** What a run had down, shortly: "leg 2", "leg 1 rung 2", an egress's or a proxy's name. */
function downSummary(
  t: Translate,
  overrides: PathOverride,
  name: (kind: "EGRESS" | "PROXY", id: number) => string,
): ReactNode {
  const parts = [
    ...overrides.downEgresses.map((id) => ({
      key: `egress-${id}`,
      text: name("EGRESS", id),
    })),
    ...overrides.downLegs.map((leg) => ({
      key: `leg-${leg}`,
      text: t("next.networking.speed.downLeg", { position: leg + 1 }),
    })),
    ...overrides.downRungs.map((rung) => ({
      key: `rung-${rung.leg}-${rung.rung}`,
      text: t("next.networking.speed.downRung", {
        leg: rung.leg + 1,
        rung: rung.rung + 1,
      }),
    })),
    ...overrides.downProxies.map((id) => ({
      key: `proxy-${id}`,
      text: name("PROXY", id),
    })),
  ];
  return parts.length
    ? parts.map((part, index) => (
        <Fragment key={part.key}>
          {index > 0 ? ", " : null}
          <span data-testid={networkIds.speedRunDown(part.key)}>
            {part.text}
          </span>
        </Fragment>
      ))
    : "—";
}

/** The NZB a Usenet run measured with, as the operator would know it. */
function nzbLabel(
  t: Translate,
  usenet: NonNullable<SpeedTestRun["request"]["usenet"]>,
): string {
  if (usenet.sabSize) {
    return sabLabel(t, usenet.sabSize);
  }
  return (
    usenet.nzbFilename ??
    urlHost(usenet.nzbUrl ?? "") ??
    t("next.networking.speed.nzbUrl")
  );
}

/** What a run measured with, as a key: a provider or a custom URL, the NZB's source, or a torrent. */
function kindKey(run: SpeedTestRun): string {
  const { bandwidth, usenet, torrent } = run.request;
  if (torrent) {
    return "torrent";
  }
  if (bandwidth) {
    return bandwidth.providerId ? "bandwidth-provider" : "bandwidth-custom";
  }
  return usenet?.sabSize
    ? "usenet-sab"
    : usenet?.nzbFilename
      ? "usenet-file"
      : "usenet-url";
}

/** What a run measured with, as it was asked: the provider, the NZB, or how long it pulled a torrent. */
function kindSummary(
  t: Translate,
  run: SpeedTestRun,
  providers: BandwidthProvider[],
): string {
  const { bandwidth, usenet, torrent } = run.request;
  if (torrent) {
    return t("next.networking.speed.kindTorrent", {
      seconds: torrent.maxDurationSeconds,
    });
  }
  if (bandwidth) {
    const id = bandwidth.providerId;
    return id
      ? (providers.find((provider) => provider.id === id)?.name ?? id)
      : t("next.networking.speed.customUrl");
  }
  return t("next.networking.speed.kindUsenet", {
    size: usenet?.sabSize
      ? sabLabel(t, usenet.sabSize)
      : (usenet?.nzbFilename ?? t("next.networking.speed.url")),
  });
}

/** What a run measured against, as the box its route's flow ends at: its name, then where it is. */
function runEndpoint(
  t: Translate,
  run: SpeedTestRun,
  providers: BandwidthProvider[],
): { title: string; detail: string } {
  const { bandwidth, usenet, torrent } = run.request;
  if (usenet) {
    return {
      title: consumerName(t, run.consumerKind, run.consumerName),
      detail: `${t("next.networking.speed.usenet")} · ${nzbLabel(t, usenet)}`,
    };
  }
  if (torrent) {
    return {
      title: consumerName(t, run.consumerKind, run.consumerName),
      detail: t("next.networking.speed.kindTorrent", {
        seconds: torrent.maxDurationSeconds,
      }),
    };
  }
  const id = bandwidth?.providerId;
  return {
    title: id
      ? (providers.find((provider) => provider.id === id)?.name ?? id)
      : t("next.networking.speed.customUrl"),
    detail:
      urlHost(run.result?.bandwidth?.url ?? bandwidth?.customUrl ?? "") ??
      t("next.networking.speed.bandwidth"),
  };
}

/** Each leg of a running test as it is now: the connections it holds, the rung they went by, and its rate. */
function liveLegs(run: SpeedTestRun): LiveLeg[] {
  const now = lastSecond(run);
  const connections = run.result?.connections ?? [];
  return run.tested.legs.map((leg) => {
    const held = connections.filter(
      (connection) =>
        connection.leg === leg.position && connection.error === null,
    );
    const rungs = leg.path.kind === "LADDER" ? leg.path.rungs.length : 0;
    const rung = held.at(-1)?.path.rung;
    return {
      connections: held.length,
      // A rung past the ladder's own is its direct fallback.
      rung:
        rung === undefined
          ? undefined
          : rung === null || rung >= rungs
            ? null
            : rung,
      bytesPerSecond: now.legs.get(leg.position) ?? 0,
    };
  });
}

/** The pool members a running test's connections hold, by pool and egress, and what each carries now. */
function livePools(run: SpeedTestRun): PoolFlow[] {
  const pools: PoolFlow[] = [];
  for (const connection of run.result?.connections ?? []) {
    const { egressId, poolId, memberId } = connection.path;
    if (connection.error !== null || poolId == null || memberId == null) {
      continue;
    }
    let pool = pools.find(
      (candidate) =>
        candidate.poolId === poolId && candidate.egressId === egressId,
    );
    if (!pool) {
      pool = { poolId, egressId, pinnedMember: null, members: [] };
      pools.push(pool);
    }
    let member = pool.members.find((candidate) => candidate.id === memberId);
    if (!member) {
      member = {
        id: memberId,
        open: 0,
        opening: 0,
        warmed: true,
        blocked: null,
        connectMs: null,
        bytesPerSecond: null,
        liveBytesPerSecond: 0,
        samples: 0,
        failures: 0,
      };
      pool.members.push(member);
    }
    member.open += 1;
    member.liveBytesPerSecond += connection.bytesPerSecond;
  }
  return pools;
}

/**
 * A run's request as a new request for the same consumer: the response's own objects carry
 * fields an input does not take. An uploaded NZB is not sent again; the daemon still holds it
 * with the run, so the new run names the run instead.
 */
function requestInput(run: SpeedTestRun, owner: Consumer): SpeedTestInput {
  const { bandwidth, usenet, torrent } = run.request;
  return {
    kind: owner.kind,
    id: owner.id,
    // The route as it was measured, not as it is now.
    route: routeInput(testedRoute(run)),
    overrides: {
      downLegs: run.tested.overrides.downLegs,
      downRungs: run.tested.overrides.downRungs.map(({ leg, rung }) => ({
        leg,
        rung,
      })),
      downProxies: run.tested.overrides.downProxies,
      downEgresses: run.tested.overrides.downEgresses,
    },
    ...(bandwidth
      ? {
          bandwidth: {
            providerId: bandwidth.providerId,
            server: bandwidth.server,
            customUrl: bandwidth.customUrl,
            uploadMib: bandwidth.uploadMib,
          },
        }
      : {}),
    ...(usenet
      ? {
          usenet: {
            ...(usenet.nzbFilename !== null
              ? { nzbRunId: run.id }
              : { sabSize: usenet.sabSize, nzbUrl: usenet.nzbUrl }),
            connections: usenet.connections,
            maxDurationSeconds: usenet.maxDurationSeconds,
          },
        }
      : {}),
    ...(torrent
      ? { torrent: { maxDurationSeconds: torrent.maxDurationSeconds } }
      : {}),
  };
}

/**
 * One small table inside a run: a header row and its rows on the same tracks. `table` and
 * `cellIds` key its test IDs: the table's own name, and each column's.
 */
function MiniTable({
  table,
  label,
  columns,
  headers,
  cellIds,
  rows,
}: {
  table: string;
  label: string;
  columns: string;
  headers: string[];
  cellIds?: readonly string[];
  rows: ReactNode[][];
}) {
  return (
    <div
      role="table"
      aria-label={label}
      data-testid={networkIds.speedTable(table)}
      className="min-w-0 overflow-x-auto"
    >
      <div className="min-w-[560px]">
        <div
          role="row"
          className="grid gap-4 border-b border-wv-hairline py-2"
          style={{ gridTemplateColumns: columns }}
        >
          {headers.map((header) => (
            <Eyebrow key={header} tone="rail" className="truncate">
              <span role="columnheader">{header}</span>
            </Eyebrow>
          ))}
        </div>
        {rows.map((cells, index) => (
          <div
            key={index}
            role="row"
            data-testid={networkIds.speedTableRow(table)}
            className="grid gap-4 border-b border-wv-hairline py-2 text-[12.5px]"
            style={{ gridTemplateColumns: columns }}
          >
            {cells.map((cell, column) => (
              <div
                key={column}
                role="cell"
                data-testid={
                  cellIds?.[column] === undefined
                    ? undefined
                    : networkIds.speedTableCell(table, cellIds[column])
                }
                className="min-w-0 truncate font-wv-mono text-[12px] text-wv-secondary"
              >
                {cell}
              </div>
            ))}
          </div>
        ))}
      </div>
    </div>
  );
}

/**
 * One run as it was: the route it measured, drawn from the snapshot it kept, what
 * each leg and connection did, the Usenet counts, and its bytes second by second.
 *
 * Its parts are always the same eight in the same order, one empty where a run has
 * none, so two runs set side by side can share a row per part and line up.
 */
function RunDetail({
  run,
  data,
  providers,
  onRunAgain,
  busy,
  better,
  className,
  kind,
}: {
  run: SpeedTestRun;
  data: NetworkingData;
  providers: BandwidthProvider[];
  /** What kind of route the run tested, while that route is still configured. */
  kind?: Consumer["kind"];
  onRunAgain: (run: SpeedTestRun) => void;
  busy: boolean;
  better?: BetterStats;
  className?: string;
}) {
  const t = useTranslate();
  const named = namedAsTested(run, data);
  const route = testedRoute(run);
  const result = run.result;
  const egressName = (id: number) =>
    named.egresses.find((egress) => egress.id === id)?.name ?? String(id);
  const legs = [
    ...new Set((result?.samples ?? []).map((sample) => sample.leg)),
  ].sort((a, b) => a - b);
  const seconds = [
    ...new Set((result?.samples ?? []).map((sample) => sample.atMs)),
  ].sort((a, b) => a - b);
  const series = legs.map((leg, index) => ({
    key: `leg-${leg}`,
    label: t("next.networking.speed.legRate", { position: leg + 1 }),
    color: [
      "var(--wv-accent)",
      "var(--color-wv-dns)",
      "var(--color-wv-violet)",
      "var(--color-wv-warn)",
    ][index % 4]!,
    values: seconds.map((at) =>
      (result?.samples ?? [])
        .filter((sample) => sample.leg === leg && sample.atMs === at)
        .reduce((sum, sample) => sum + sample.bytes, 0),
    ),
    value: rateLabel(
      result?.legs.find((entry) => entry.position === leg)?.averageBps ?? 0,
    ),
  }));
  const usenet = result?.usenet;
  const rungCount = (position: number) => {
    const path = run.tested.legs.find((leg) => leg.position === position)?.path;
    return path?.kind === "LADDER" ? path.rungs.length : 0;
  };
  const parts: ReactNode[] = [
    <RoutePlanView
      key="flow"
      consumer={{
        key: run.consumer,
        name: consumerName(t, run.consumerKind, run.consumerName),
        cap: run.tested.legs.reduce((sum, leg) => sum + leg.target, 0),
        kind: run.consumerKind,
      }}
      cards={kind !== undefined}
      route={route}
      targets={run.tested.legs.map((leg) => leg.target)}
      legDown={run.tested.legs.map((leg) => leg.down)}
      overrides={run.tested.overrides}
      egresses={named.egresses}
      profiles={named.profiles}
      pools={named.pools}
      endpoint={{
        ...runEndpoint(t, run, providers),
        state: RUN_STATE[run.status],
        label: t(`next.networking.speed.status.${run.status}`),
      }}
    />,
    <RunResult key="result" run={run} better={better} />,
    result ? (
      <MiniTable
        key="legs"
        table="legs"
        label={t("next.networking.speed.legs")}
        columns="64px 96px 104px 104px 64px minmax(0, 1fr)"
        headers={[
          t("next.networking.speed.leg"),
          t("next.networking.speed.downloaded"),
          t("next.networking.speed.average"),
          t("next.networking.speed.peak"),
          t("next.networking.speed.connections"),
          t("next.networking.speed.source"),
        ]}
        rows={run.tested.legs.map((leg) => {
          const measured = result.legs.find(
            (entry) => entry.position === leg.position,
          );
          return [
            t("next.networking.speed.downLeg", { position: leg.position + 1 }),
            leg.down
              ? t("next.networking.speed.downSwitch")
              : bytesLabel(measured?.bytes ?? 0),
            leg.down
              ? (reasonText(t, leg.downReasons) ?? "—")
              : rateLabel(measured?.averageBps ?? 0),
            leg.down ? "—" : rateLabel(measured?.peakBps ?? 0),
            leg.down ? "0" : String(measured?.connections ?? 0),
            measured?.sourceAddresses.join(", ") || "—",
          ];
        })}
      />
    ) : null,
    result ? (
      <MiniTable
        key="connections"
        table="connections"
        cellIds={["leg", "path", "source", "connect", "downloaded", "error"]}
        label={t("next.networking.speed.connectionsTable")}
        columns="64px minmax(0, 1.4fr) minmax(0, 1fr) 72px 96px minmax(0, 1fr)"
        headers={[
          t("next.networking.speed.leg"),
          t("next.networking.speed.path"),
          t("next.networking.speed.source"),
          t("next.networking.speed.connect"),
          t("next.networking.speed.downloaded"),
          t("next.networking.speed.error"),
        ]}
        rows={result.connections.map((connection) => [
          t("next.networking.speed.downLeg", { position: connection.leg + 1 }),
          [
            egressName(connection.path.egressId),
            // Through a pool, the member it dialled; otherwise each proxy in turn.
            ...(connection.path.poolId !== null
              ? [
                  named.pools.find((pool) => pool.id === connection.path.poolId)
                    ?.name ?? String(connection.path.poolId),
                  ...(connection.path.memberId !== null
                    ? [
                        named.proxyName(connection.path.memberId) ??
                          String(connection.path.memberId),
                      ]
                    : []),
                ]
              : connection.path.proxyIds.map(
                  (id) => named.proxyName(id) ?? String(id),
                )),
            // A rung past the ladder's own is its direct fallback.
            ...(connection.path.rung !== null &&
            connection.path.rung >= rungCount(connection.leg)
              ? [t("next.networking.speed.direct")]
              : []),
          ].join(" > "),
          connection.sourceAddress ?? "—",
          `${connection.connectMs} ms`,
          bytesLabel(connection.bytes),
          connection.error ?? "—",
        ])}
      />
    ) : null,
    usenet ? (
      <MiniTable
        key="articles"
        table="articles"
        cellIds={[
          "requested",
          "delivered",
          "missing",
          "failed",
          "declared",
          "transport",
          "pipelining",
        ]}
        label={t("next.networking.speed.articles")}
        columns="repeat(7, minmax(0, 1fr))"
        headers={[
          t("next.networking.speed.requested"),
          t("next.networking.speed.delivered"),
          t("next.networking.speed.missing"),
          t("next.networking.speed.failed"),
          t("next.networking.speed.declared"),
          t("next.networking.speed.transport"),
          t("next.networking.speed.pipelining"),
        ]}
        rows={[
          [
            String(usenet.articlesRequested),
            String(usenet.delivered),
            String(usenet.missing),
            String(usenet.failed),
            bytesLabel(usenet.declaredBytes),
            usenet.tls
              ? `TLS${usenet.tlsCipherSuite ? ` · ${usenet.tlsCipherSuite}` : ""}`
              : t("next.networking.speed.plaintext"),
            usenet.pipelining ? t("next.common.on") : t("next.common.off"),
          ],
        ]}
      />
    ) : null,
    result?.bandwidth ? (
      <p key="url" className="truncate font-wv-mono text-[12px] text-wv-muted">
        {result.bandwidth.server
          ? `${result.bandwidth.url} · ${result.bandwidth.server}`
          : result.bandwidth.url}
      </p>
    ) : null,
    seconds.length ? (
      <Chart
        key="chart"
        title={t("next.networking.speed.chart")}
        series={series}
        xLabels={[
          "0 s",
          `${Math.round(seconds.length / 2)} s`,
          `${seconds.length} s`,
        ]}
        formatValue={rateLabel}
      />
    ) : null,
    <div key="again" className="flex">
      <SecondaryButton
        icon="refresh"
        size="compact"
        disabled={busy || run.status === "RUNNING"}
        onClick={() => onRunAgain(run)}
      >
        {t("next.networking.speed.runAgain")}
      </SecondaryButton>
    </div>,
  ];
  return (
    <div className={cn("flex min-w-0 flex-col", className)}>
      {parts.map((part, index) => (
        <div key={index} className={cn("min-w-0", part && index > 0 && "pt-4")}>
          {part}
        </div>
      ))}
    </div>
  );
}

/**
 * Networking → Speed test: pick a route, take legs, rungs, proxies or egresses
 * down, run a bandwidth or a Usenet test through exactly what is left, and read
 * it against the runs before it.
 */
export function SpeedPage({
  data,
  consumers,
}: {
  data: NetworkingData;
  consumers: Consumer[];
}) {
  const t = useTranslate();
  const location = useLocation();
  const requested = new URLSearchParams(location.search).get("consumer");
  // Unasked, the page opens on the first route something can leave by.
  const first =
    consumers.find(({ route }) => !blockedRoute(route ?? defaultRoute())) ??
    consumers[0];
  const [selected, setSelected] = useState<string>(
    requested ?? first?.key ?? "",
  );
  const consumer =
    consumers.find((candidate) => candidate.key === selected) ?? first;
  const [overrides, setOverrides] = useState<PathOverride>(noOverrides());
  const [form, setForm] = useState<TestForm>(() =>
    defaultForm(consumer ?? { kind: "SERVER", cap: 1 }),
  );
  const [open, setOpen] = useState<Set<number>>(new Set());
  // Compare mode, and the run picked into each side of it: left first, then right.
  const [comparing, setComparing] = useState(false);
  const [picked, setPicked] = useState<[number | null, number | null]>([
    null,
    null,
  ]);
  const { providers, runs, refresh } = useSpeedTestData();
  const speedTest = useSpeedTestRun(refresh);
  const { run: active, setRun } = speedTest;
  const provider = providers.find(
    (candidate) => candidate.id === form.providerId,
  );
  const servers = useProviderServers(
    form,
    consumer ?? { kind: "SERVER", id: 0 },
    provider,
  );

  // A run already going when the page opens is followed here as if started here.
  const running = runs.find((run) => run.status === "RUNNING");
  useEffect(() => {
    if (running && !active) {
      setRun(running);
    }
  }, [running, active, setRun]);

  if (!consumer) {
    return (
      <SettingsBlocks
        blocks={[
          {
            kind: "table",
            id: "speed-runs",
            title: t("next.networking.speed.runs"),
            columns: "1fr",
            headers: [],
            rows: [],
            empty: t("next.networking.routes.empty"),
          },
        ]}
      />
    );
  }

  const choose = (key: string) => {
    const next = consumers.find((candidate) => candidate.key === key);
    setSelected(key);
    setOverrides(noOverrides());
    // The runs listed are the route's own, so a comparison does not outlive it.
    setComparing(false);
    setPicked([null, null]);
    if (next) {
      // The test carries over; only what the new route cannot take gives way: only
      // a server has a Usenet test, and it takes no more connections than its cap;
      // only a torrent route has a torrent test.
      setForm((current) =>
        (current.kind === "USENET" && next.kind !== "SERVER") ||
        (current.kind === "TORRENT" && !isTorrentConsumer(next.kind))
          ? { ...current, kind: "BANDWIDTH" }
          : {
              ...current,
              connections: Math.min(current.connections, Math.max(1, next.cap)),
            },
      );
    }
  };
  const route = consumer.route ?? defaultRoute();
  // The legs that take no connections: those down, and those closed.
  const { legDown } = testedPlan(route, overrides, data.proxyPools);
  const down = new Set(
    route.legs.flatMap((leg, position) =>
      legDown[position] || closedPath(leg.path) ? [position] : [],
    ),
  );
  // A bandwidth test opens one connection on each leg still up and adds more while the rate keeps rising;
  // a torrent test joins the swarm on the first leg still up.
  const firstUp = route.legs.findIndex((_, position) => !down.has(position));
  const targets =
    form.kind === "USENET"
      ? routeTargets(route, form.connections, down)
      : form.kind === "TORRENT"
        ? route.legs.map((_, position) => (position === firstUp ? 1 : 0))
        : route.legs.map((_, position) => (down.has(position) ? 0 : 1));
  // While this route's test runs, the flow is the route it took, moving as it measures.
  const measuring =
    active?.status === "RUNNING" && active.consumer === consumer.key
      ? active
      : null;
  const endpoint: FlowEndpoint = measuring
    ? {
        ...runEndpoint(t, measuring, providers),
        ...(measuring.phase === "MEASURING"
          ? {
              state: "ACTIVE",
              label: `${stateLabel(t, "ACTIVE")} · ${rateLabel(lastSecond(measuring).total)}`,
            }
          : { state: "PROBING", label: phaseLabel(t, measuring) }),
      }
    : {
        ...formEndpoint(t, form, consumer, provider, servers),
        state: "IDLE",
        label: stateLabel(t, "IDLE"),
      };
  const name = (kind: "EGRESS" | "PROXY", id: number) => {
    if (kind === "EGRESS")
      return (
        data.egressInterfaces.find((egress) => egress.id === id)?.name ??
        String(id)
      );
    return (
      data.proxyProfiles.find((profile) => profile.id === id)?.name ??
      String(id)
    );
  };

  const runAgain = (run: SpeedTestRun) => {
    const owner = consumers.find((candidate) => candidate.key === run.consumer);
    if (!owner) {
      return;
    }
    speedTest.start(requestInput(run, owner));
  };

  const shown = runs.filter((run) => run.consumer === consumer.key);
  const pick = (id: number) =>
    setPicked(([left, right]) => {
      if (left === id) return [null, right];
      if (right === id) return [left, null];
      if (left === null) return [id, right];
      if (right === null) return [left, id];
      // Both sides taken: the left gives way and the newest pick takes the right.
      return [right, id];
    });
  const compared = picked.map((id) => runs.find((run) => run.id === id));
  const detail = (
    run: SpeedTestRun,
    compare?: { better: BetterStats; className: string },
  ) => (
    <RunDetail
      run={run}
      data={data}
      providers={providers}
      kind={consumers.find((candidate) => candidate.key === run.consumer)?.kind}
      onRunAgain={runAgain}
      busy={speedTest.busy}
      {...compare}
    />
  );

  const blocks: (SettingsBlock | null)[] = [
    {
      kind: "custom",
      id: "speed-route",
      title: t("next.networking.speed.routeBlock"),
      touchCards: true,
      searchText: consumer.name,
      body: (
        <div className="flex min-w-0 flex-col">
          {measuring ? (
            <RoutePlanView
              consumer={consumer}
              route={testedRoute(measuring)}
              targets={measuring.tested.legs.map((leg) => leg.target)}
              legDown={measuring.tested.legs.map((leg) => leg.down)}
              overrides={measuring.tested.overrides}
              egresses={data.egressInterfaces}
              profiles={data.proxyProfiles}
              pools={data.proxyPools}
              live={liveLegs(measuring)}
              livePools={livePools(measuring)}
              endpoint={endpoint}
            />
          ) : (
            <RoutePlanView
              consumer={consumer}
              route={route}
              targets={targets}
              overrides={overrides}
              egresses={data.egressInterfaces}
              profiles={data.proxyProfiles}
              pools={data.proxyPools}
              endpoint={endpoint}
              onToggle={(target) =>
                setOverrides((current) => toggleDown(current, target))
              }
            />
          )}
        </div>
      ),
    },
    {
      kind: "custom",
      id: "speed-test",
      title: t("next.networking.speed.title"),
      searchText: [
        ...consumers.map((candidate) => candidate.name),
        t("next.networking.speed.bandwidth"),
        t("next.networking.speed.usenet"),
        ...providers.map((provider) => provider.name),
      ].join(" "),
      body: (
        <>
          <div className="flex px-4 pt-4 sm:px-6">
            <ControlLabel label={t("next.networking.speed.route")}>
              <Select
                label={t("next.networking.speed.route")}
                testId={networkIds.speedConsumer}
                value={consumer.key}
                onChange={choose}
                className="min-w-[240px]"
                options={consumers.map((candidate) => ({
                  value: candidate.key,
                  label: candidate.name,
                }))}
              />
            </ControlLabel>
          </div>
          <TestControls
            form={form}
            onChange={(next) => {
              speedTest.edited();
              setForm(next);
            }}
            consumer={consumer}
            providers={providers}
            refused={speedTest.refusal?.url ?? null}
          />
          <SpeedTestRunner
            consumer={consumer}
            overrides={overrides}
            form={form}
            providers={providers}
            speedTest={speedTest}
          />
        </>
      ),
    },
    {
      kind: "table",
      id: "speed-runs",
      title: t("next.networking.speed.runs"),
      wide: true,
      columns:
        "20px 72px minmax(0, 1fr) minmax(0, 0.8fr) minmax(0, 0.8fr) 36px minmax(0, 0.9fr) minmax(0, 0.9fr) minmax(0, 0.8fr) minmax(0, 0.8fr) 80px",
      headers: [
        "",
        t("next.networking.speed.started"),
        t("next.networking.speed.route"),
        t("next.networking.speed.kind"),
        t("next.networking.speed.down"),
        t("next.networking.speed.width"),
        t("next.networking.speed.average"),
        t("next.networking.speed.peak"),
        t("next.networking.speed.downloaded"),
        t("next.networking.speed.decoded"),
        t("next.networking.speed.statusColumn"),
      ],
      empty: t("next.networking.speed.runsEmpty"),
      // While comparing, a row picks its run rather than opening.
      onRowClick: (id) =>
        comparing
          ? pick(Number(id))
          : setOpen((current) => {
              const next = new Set(current);
              if (!next.delete(Number(id))) {
                next.add(Number(id));
              }
              return next;
            }),
      rows: shown.map((run) => {
        const result = run.result;
        const startedAt = new Date(run.startedAt);
        const owner = consumerName(t, run.consumerKind, run.consumerName);
        return {
          id: String(run.id),
          searchText: `${owner} ${run.kind}`,
          expanded: comparing ? undefined : open.has(run.id),
          detail: !comparing && open.has(run.id) ? detail(run) : undefined,
          touch: {
            name: owner,
            title: [
              kindSummary(t, run, providers),
              ...(result ? [rateLabel(result.averageBps)] : []),
            ].join(" · "),
            status: (
              <RecordStatus color={stateColor(RUN_STATE[run.status])}>
                {t(`next.networking.speed.status.${run.status}`)}
              </RecordStatus>
            ),
            lines: [
              `${owner} · ${startedAt.toLocaleString([], {
                month: "short",
                day: "numeric",
                hour: "2-digit",
                minute: "2-digit",
              })}`,
            ],
            end: comparing ? (
              <CheckBox
                checked={picked.includes(run.id)}
                label={t("next.networking.speed.compareRun", { id: run.id })}
                testId={networkIds.speedCompareRun(run.id)}
                onChange={() => pick(run.id)}
              />
            ) : undefined,
          },
          cells: [
            // The box keeps its column while hidden, so the row does not shift when comparing starts.
            comparing ? (
              <CheckBox
                key="compare"
                checked={picked.includes(run.id)}
                label={t("next.networking.speed.compareRun", { id: run.id })}
                testId={networkIds.speedCompareRun(run.id)}
                onChange={() => pick(run.id)}
              />
            ) : (
              <span key="compare" />
            ),
            <Cell key="started" mono title={startedAt.toLocaleString()}>
              {startedAt.toLocaleTimeString([], {
                hour: "2-digit",
                minute: "2-digit",
                second: "2-digit",
              })}
            </Cell>,
            <Cell key="route" title={owner}>
              {owner}
            </Cell>,
            <Cell
              key="kind"
              mono
              className="text-wv-secondary"
              testId={networkIds.speedRunKind(kindKey(run))}
            >
              {kindSummary(t, run, providers)}
            </Cell>,
            <Cell key="down" mono className="text-wv-secondary">
              {downSummary(
                t,
                run.tested.overrides,
                (kind, id) =>
                  run.tested.names.find(
                    (entry) => entry.kind === kind && entry.id === id,
                  )?.name ?? name(kind, id),
              )}
            </Cell>,
            <Cell key="width" mono>
              {run.tested.legs.reduce((sum, leg) => sum + leg.target, 0)}
            </Cell>,
            <Cell key="average" mono>
              {result ? rateLabel(result.averageBps) : "—"}
            </Cell>,
            <Cell key="peak" mono>
              {result ? rateLabel(result.peakBps) : "—"}
            </Cell>,
            <Cell key="downloaded" mono>
              {result ? bytesLabel(result.bytes) : "—"}
            </Cell>,
            <Cell key="decoded" mono>
              {run.kind === "USENET" && result?.usenet
                ? bytesLabel(result.usenet.decodedBytes)
                : ""}
            </Cell>,
            <StatusMark
              key="status"
              state={RUN_STATE[run.status]}
              label={t(`next.networking.speed.status.${run.status}`)}
              testId={networkIds.speedRunStatus(run.status)}
            />,
          ],
        };
      }),
      // Two runs are the least there is to compare.
      action: comparing
        ? {
            label: t("next.networking.speed.stopComparing"),
            icon: "close",
            onClick: () => setComparing(false),
          }
        : shown.length < 2
          ? undefined
          : {
              label: t("next.networking.speed.compare"),
              icon: "compare",
              onClick: () => {
                setComparing(true);
                setOpen(new Set());
                setPicked([null, null]);
              },
            },
      below: comparing ? (
        // Side by side, each run's eight parts sit on rows the two share, so like lines up with like.
        // A side with no run picked yet holds its place with a hint.
        <section
          aria-label={t("next.networking.speed.compare")}
          data-testid={networkIds.speedCompare}
          className="grid min-w-0 items-center gap-6 border-b border-wv-hairline px-4 pb-6 pt-3 sm:px-6 xl:grid-cols-[minmax(0,1fr)_auto_minmax(0,1fr)] xl:gap-y-0"
        >
          {compared.map((run, index) => {
            const other = compared[1 - index];
            return (
              <Fragment key={run?.id ?? `side-${index}`}>
                {index > 0 ? (
                  <span
                    aria-hidden="true"
                    className="text-center font-wv-title text-[44px] font-semibold leading-none text-wv-accent xl:row-span-8"
                  >
                    {t("next.networking.speed.versus")}
                  </span>
                ) : null}
                {run ? (
                  detail(run, {
                    better: other ? betterStats(run, other) : {},
                    className:
                      "self-stretch border-2 border-wv-accent p-6 sm:p-8 xl:row-span-8 xl:grid xl:grid-rows-subgrid",
                  })
                ) : (
                  <div className="flex min-h-[140px] items-center justify-center self-stretch border-2 border-wv-faint p-6 text-center text-[13px] text-wv-muted xl:row-span-8">
                    {t("next.networking.speed.pickResult")}
                  </div>
                )}
              </Fragment>
            );
          })}
        </section>
      ) : undefined,
    },
  ];

  return (
    <>
      <SettingsBlocks blocks={blocks} />
      {speedTest.dialog}
    </>
  );
}
