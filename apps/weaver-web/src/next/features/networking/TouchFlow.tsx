// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { memo, type ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { SYSTEM_DNS_PROFILE_ID, type FlowDnsProfile } from "@/lib/dns";
import {
  closedPath,
  type Egress,
  type LegFlow,
  type NetworkFlow as Flow,
  type ProxyPool,
  type Rung,
} from "@/lib/networking";
import { proxyFaultSentence } from "@/lib/proxy-fault";
import { proxyLabels, type ProxyProfile } from "@/lib/proxies";
import { cn } from "@/lib/utils";
import { networkIds } from "@/next/testids";
import { EmptyState } from "../../components/chrome";
import { Card } from "../../components/cards";
import { SecondaryButton } from "../../components/controls";
import { Icon, type IconName } from "../../components/icons";
import { countLabel } from "../../i18n/labels";
import type { Consumer } from "./data";
import {
  canCheck,
  consumerState,
  consumerType,
  hopState,
  rungStatus,
  sustained,
  TYPE_KEYS,
  usePublicChecks,
  type FlowEndpoint,
  type FlowTarget,
} from "./flow-facts";
import { formatRate, stateColor, stateLabel } from "./presentation";

/** One way through a leg: a rung of its ladder, or going direct. */
type Way = { index: number; rung: Rung | null; status: string };

/** A leg's ways in the order it tries them: its rungs, then going direct where it may. */
function legWays(leg: LegFlow): Way[] {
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

const FAILED = new Set(["DOWN", "FAILING", "COOLDOWN"]);

/** The way a leg goes now: the one carrying it, else the first that has not failed, else its first. */
function wayInUse(ways: Way[]): number {
  const active = ways.findIndex((way) => way.status === "ACTIVE");
  if (active >= 0) return active;
  const standing = ways.findIndex((way) => !FAILED.has(way.status));
  return standing >= 0 ? standing : 0;
}

/** A square of a state's colour, then its word. */
function StateWord({
  state,
  label,
  testId,
}: {
  state: string;
  label?: string;
  testId?: string;
}) {
  const t = useTranslate();
  return (
    <span
      data-testid={testId}
      className="flex flex-none items-center gap-2 font-wv-mono text-[13px] text-wv-secondary"
    >
      <span
        aria-hidden="true"
        className="size-[7px] flex-none"
        style={{ background: stateColor(state) }}
      />
      {label ?? stateLabel(t, state)}
    </span>
  );
}

/** One box of a leg's way: what it is, a line on it, and what it is doing. */
function Hop({
  icon,
  title,
  detail,
  state,
  stateLabel: word,
  stateTestId,
  label,
  onOpen,
  children,
}: {
  icon: IconName;
  title: string;
  detail?: string;
  state: string;
  /** Said in place of the state's own word. */
  stateLabel?: string;
  stateTestId?: string;
  /** What opening it edits. */
  label?: string;
  onOpen?: () => void;
  children?: ReactNode;
}) {
  const bad = FAILED.has(state) || state === "BLOCKED";
  const body = (
    <>
      <span className="flex min-h-[56px] items-center gap-3 px-3 py-2">
        <Icon name={icon} size={22} className="flex-none text-wv-muted" />
        <span className="flex min-w-0 flex-1 flex-col gap-0.5">
          <span className="truncate font-wv-mono text-[14px] leading-5 font-medium text-wv-fg">
            {title}
          </span>
          {detail ? (
            <span className="font-wv-mono text-[12px] leading-4 text-wv-muted [overflow-wrap:anywhere]">
              {detail}
            </span>
          ) : null}
        </span>
        <StateWord state={state} label={word} testId={stateTestId} />
      </span>
      {children}
    </>
  );
  const frame = cn(
    "flex w-full flex-col rounded-[12px] border bg-wv-chrome text-left",
    bad ? "border-wv-error" : "border-wv-card-line",
  );
  return onOpen ? (
    <button
      type="button"
      aria-label={label}
      onClick={onOpen}
      className={cn(frame, "cursor-pointer active:bg-wv-row-hover")}
    >
      {body}
    </button>
  ) : (
    <div className={frame}>{body}</div>
  );
}

/** The link between two boxes: a bar in the leg's colour, solid while it carries, and what it says. */
function Link({
  state,
  carrying,
  text,
  testId,
}: {
  state: string;
  carrying: boolean;
  text?: string;
  testId?: string;
}) {
  return (
    <div className="flex min-h-[36px] items-stretch gap-3 pl-[30px]">
      <span
        aria-hidden="true"
        className={cn(
          "w-[4px] flex-none",
          carrying ? "" : "border-l-2 border-dashed bg-transparent",
        )}
        style={
          carrying
            ? { background: stateColor(state) }
            : { borderColor: stateColor(state) }
        }
      />
      {text ? (
        <span
          data-testid={testId}
          className="self-center font-wv-mono text-[12px] text-wv-muted"
        >
          {text}
        </span>
      ) : null}
    </div>
  );
}

type Shared = {
  egresses: Map<number, Egress>;
  profiles: ProxyProfile[];
  pools: ProxyPool[];
  flow: Flow;
  onEdit?: (target: FlowTarget) => void;
  /** What the flow ends at in place of the route itself, such as what a speed test measures against. */
  endpoint?: FlowEndpoint;
};

/** The name of each box a way passes, from its egress to the route it ends at. */
function wayNames(
  leg: LegFlow,
  way: Way | undefined,
  consumer: string,
  shared: Shared,
  name: (id: number) => string,
  poolName: (id: number | null) => string,
): string[] {
  const egress = shared.egresses.get(leg.egressId)?.name ?? "";
  const rung = way?.rung;
  const proxies = !rung
    ? []
    : rung.kind === "CHAIN"
      ? rung.chainIds.map(name)
      : rung.kind === "POOL"
        ? [poolName(rung.poolId)]
        : rung.proxyId == null
          ? []
          : [name(rung.proxyId)];
  return [egress, ...proxies, consumer];
}

/** One route as a card: each leg's way through, box by box, or a line of it while it is idle. */
const RouteCard = memo(function RouteCard({
  consumer,
  legs,
  shared,
  dnsProfiles,
  publicLookup,
  publicChecks,
}: {
  consumer: Consumer;
  legs: LegFlow[];
  shared: Shared;
  dnsProfiles?: FlowDnsProfile[];
  publicLookup: boolean;
  publicChecks: ReturnType<typeof usePublicChecks>;
}) {
  const t = useTranslate();
  const { onEdit } = shared;
  const state = consumerState(shared.flow, consumer);
  const steady = sustained(consumer.key);
  const profile = (id: number | null) =>
    shared.profiles.find((candidate) => candidate.id === id);
  const name = (id: number) =>
    profile(id)?.name ?? t("next.networking.proxyNumber", { id });
  const poolName = (id: number | null) =>
    t("next.networking.flow.poolRung", {
      name:
        shared.pools.find((pool) => pool.id === id)?.name ??
        t("next.networking.flow.pool"),
    });
  const openRoute = onEdit
    ? () => onEdit({ kind: "route", consumer: consumer.key })
    : undefined;
  const killSwitch = legs.some((leg) => closedPath(leg.path));
  const kind = [
    t(TYPE_KEYS[consumerType(consumer.kind)]),
    ...(killSwitch ? [t("next.networking.killSwitch")] : []),
  ].join(" · ");
  const rate = legs.reduce((sum, leg) => sum + (leg.bytesPerSecond ?? 0), 0);
  const waysOf = legs.map(legWays);
  const onFallback = waysOf.some(
    (ways) => wayInUse(ways) > 0 && ways[wayInUse(ways)]?.status === "ACTIVE",
  );
  const blocked = legs.some((leg) => leg.state === "BLOCKED");
  const head =
    state === "ACTIVE" && steady ? (
      <span
        className="font-wv-mono text-[15px]"
        style={{
          color: onFallback ? stateColor("COOLDOWN") : stateColor("UP"),
        }}
      >
        {formatRate(rate)}
      </span>
    ) : (
      <span
        className="font-wv-mono text-[15px]"
        style={{
          color:
            state === "IDLE"
              ? "var(--color-wv-secondary)"
              : stateColor(state === "DOWN" && blocked ? "BLOCKED" : state),
        }}
      >
        {stateLabel(t, state === "DOWN" && blocked ? "BLOCKED" : state)}
      </span>
    );
  const title = (
    <span className="flex flex-col gap-0.5">
      <span className="font-wv-mono text-[17px] leading-6 font-semibold [overflow-wrap:anywhere] text-wv-fg">
        {consumer.name}
      </span>
      <span className="font-wv-mono text-[13px] text-wv-muted">{kind}</span>
    </span>
  );

  if (state === "IDLE" && legs.length > 0) {
    // A line for each leg, its way out box by box.
    const paths = legs.map((leg, legIndex) => {
      const ways = waysOf[legIndex]!;
      return (
        closedPath(leg.path)
          ? [
              shared.egresses.get(leg.egressId)?.name ?? "",
              t("next.networking.killSwitch"),
            ]
          : wayNames(
              leg,
              ways[wayInUse(ways)],
              shared.endpoint?.title ?? consumer.name,
              shared,
              name,
              poolName,
            )
      ).join(" → ");
    });
    const inner = (
      <>
        <span className="flex min-w-0 flex-1 flex-col gap-1">
          {title}
          {paths.map((path, index) => (
            <span
              key={index}
              className="font-wv-mono text-[13px] leading-[18px] [overflow-wrap:anywhere] text-wv-secondary"
            >
              {path}
            </span>
          ))}
        </span>
        <span className="flex flex-none items-center gap-2">
          {head}
          {openRoute ? (
            <Icon name="next" size={18} className="text-wv-muted" />
          ) : null}
        </span>
      </>
    );
    const frame = "flex w-full items-center gap-3 px-4 py-4 text-left";
    return (
      <Card className="mb-2">
        {openRoute ? (
          <button
            type="button"
            onClick={openRoute}
            aria-label={t("next.networking.flow.openKillSwitch", {
              name: consumer.name,
            })}
            className={cn(frame, "cursor-pointer active:bg-wv-row-hover")}
          >
            {inner}
          </button>
        ) : (
          <div className={frame}>{inner}</div>
        )}
      </Card>
    );
  }

  const split = legs.length > 1;
  const fallbacks = Math.max(0, ...waysOf.map((ways) => ways.length - 1));
  const dnsProfile = dnsProfiles?.find(
    (candidate) =>
      candidate.id === (consumer.route?.dnsProfileId ?? SYSTEM_DNS_PROFILE_ID),
  );
  const footer = [
    fallbacks
      ? countLabel(t, "next.networking.flow.fallbacks", fallbacks)
      : t("next.networking.flow.noFallback"),
    ...(dnsProfile
      ? [`${t("next.networking.flow.dnsAsk")} ${dnsProfile.name}`]
      : []),
  ].join(" · ");

  return (
    <Card className="mb-2">
      <div className="flex items-start gap-3 px-4 pt-4 pb-2">
        <span className="min-w-0 flex-1">{title}</span>
        <span className="flex-none pt-0.5">{head}</span>
      </div>
      <div className="flex flex-col gap-3 px-3 pb-1">
        {legs.map((leg, legIndex) => (
          <LegWay
            key={leg.position}
            leg={leg}
            ways={waysOf[legIndex]!}
            split={split}
            consumer={consumer}
            shared={shared}
            name={name}
            poolName={poolName}
            publicLookup={publicLookup}
            publicChecks={publicChecks}
          />
        ))}
      </div>
      {openRoute ? (
        <button
          type="button"
          onClick={openRoute}
          aria-label={t("next.networking.flow.openKillSwitch", {
            name: consumer.name,
          })}
          className="flex min-h-[52px] w-full cursor-pointer items-center gap-3 px-4 text-left font-wv-mono text-[14px] text-wv-fg active:bg-wv-row-hover"
        >
          <span className="min-w-0 flex-1 truncate">{footer}</span>
          <Icon name="next" size={18} className="flex-none text-wv-muted" />
        </button>
      ) : (
        <div className="flex min-h-[52px] items-center px-4 font-wv-mono text-[14px] text-wv-fg">
          {footer}
        </div>
      )}
    </Card>
  );
});

/** One leg: the ways it tried and lost, then the way it goes now, box by box. */
function LegWay({
  leg,
  ways,
  split,
  consumer,
  shared,
  name,
  poolName,
  publicLookup,
  publicChecks,
}: {
  leg: LegFlow;
  ways: Way[];
  split: boolean;
  consumer: Consumer;
  shared: Shared;
  name: (id: number) => string;
  poolName: (id: number | null) => string;
  publicLookup: boolean;
  publicChecks: ReturnType<typeof usePublicChecks>;
}) {
  const t = useTranslate();
  const { onEdit } = shared;
  const egress = shared.egresses.get(leg.egressId);
  const holds = consumer.route?.failover === "HOLD";
  const inUse = wayInUse(ways);
  const carrying = leg.open > 0;
  const profile = (id: number | null) =>
    shared.profiles.find((candidate) => candidate.id === id);

  const egressHop = (direct: boolean) =>
    egress ? (
      <Hop
        icon="egress"
        title={egress.name}
        detail={[
          ...(direct ? [t("next.networking.route.direct")] : []),
          ...(egress.addresses?.length
            ? egress.addresses
            : [
                egress.sourceAddress ||
                  egress.interfaceName ||
                  t("next.networking.binding.system"),
              ]),
        ].join(" · ")}
        state={egress.health}
        stateTestId={networkIds.flowEgress(egress.id, egress.health)}
        label={egress.name}
        onOpen={
          onEdit ? () => onEdit({ kind: "egress", id: egress.id }) : undefined
        }
      />
    ) : null;

  const linkText = (open: boolean) =>
    !open
      ? leg.state === "DOWN"
        ? holds
          ? t("next.networking.flow.parkedHold")
          : t("next.networking.flow.shareMoved")
        : sustained(leg.consumer)
          ? t("next.networking.flow.connections", {
              open: leg.open,
              target: leg.target,
            })
          : undefined
      : sustained(leg.consumer)
        ? t("next.networking.flow.connections", {
            open: leg.open,
            target: leg.target,
          })
        : undefined;

  /** The proxy boxes of one rung. */
  const rungHops = (way: Way) => {
    const rung = way.rung;
    if (!rung) return [];
    const hop = leg.failingHops?.find(
      (candidate) => candidate.rung === way.index,
    );
    const failing = hop && {
      ...hop,
      reason: proxyFaultSentence(t, { ...hop, message: hop.reason }),
    };
    const rungTestId = (state: string) =>
      networkIds.flowRung(leg.position, way.index, state);
    if (rung.kind === "POOL") {
      const pool = shared.pools.find(
        (candidate) => candidate.id === rung.poolId,
      );
      const state = pool?.enabled === false ? "DISABLED" : way.status;
      const live = shared.flow.pools.find(
        (candidate) =>
          candidate.poolId === rung.poolId &&
          candidate.egressId === leg.egressId,
      );
      const held = (live?.members ?? []).reduce(
        (sum, member) => sum + member.open,
        0,
      );
      return [
        <Hop
          key={`pool:${way.index}`}
          icon="proxies"
          title={poolName(rung.poolId)}
          detail={[
            ...(held > 0
              ? [countLabel(t, "next.networking.flow.holding", held)]
              : []),
            ...(failing ? [failing.reason] : []),
          ].join(" · ")}
          state={state}
          stateTestId={rungTestId(state)}
          label={poolName(rung.poolId)}
          onOpen={
            onEdit && rung.poolId != null
              ? () => onEdit({ kind: "pool", id: rung.poolId! })
              : undefined
          }
        />,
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
      const kind = profile(id)?.kind;
      return (
        <Hop
          key={`proxy:${way.index}:${id}`}
          icon="proxies"
          title={name(id)}
          detail={[
            ...(kind ? [proxyLabels[kind]] : []),
            ...(failing && (position === failingAt || failingAt < 0)
              ? [failing.reason]
              : []),
          ].join(" · ")}
          state={state}
          stateTestId={rungTestId(state)}
          label={name(id)}
          onOpen={onEdit ? () => onEdit({ kind: "proxy", id }) : undefined}
        />
      );
    });
  };

  /** Boxes one after another, with the link between each two. */
  const linked = (boxes: ReactNode[], state: string, open: boolean) =>
    boxes.flatMap((box, index) => [
      ...(index > 0
        ? [<Link key={`to:${index}`} state={state} carrying={open} />]
        : []),
      box,
    ]);

  const check = publicChecks.heldCheck(leg);
  const publicText =
    check?.kind === "answer"
      ? check.answer.proxyId === null
        ? t("next.networking.flow.publicChecked", {
            address: check.answer.address,
          })
        : t("next.networking.flow.publicCheckedVia", {
            address: check.answer.address,
            proxy: name(check.answer.proxyId),
          })
      : leg.publicAddress
        ? t("next.networking.flow.publicReported", {
            address: leg.publicAddress,
          })
        : null;
  const asking = check?.kind === "asking";
  const ends = [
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
    ...(leg.reason ? [leg.reason] : []),
  ].join(" · ");

  const closed = closedPath(leg.path);
  const failed = closed ? [] : ways.slice(0, inUse);
  const way = closed ? undefined : ways[inUse];

  return (
    <div className="flex flex-col">
      {split ? (
        <div className="flex items-center gap-2 px-1 pb-2 font-wv-mono text-[13px] text-wv-secondary">
          <span>
            {t("next.networking.flow.legShort", { position: leg.position + 1 })}
          </span>
          <span className="ml-auto">
            {t("next.networking.flow.legWeight", { weight: leg.weight })}
          </span>
        </div>
      ) : null}
      {failed.map((lost) => (
        <div key={`lost:${lost.index}`} className="flex flex-col">
          {egressHop(false)}
          <Link state={lost.status} carrying={false} text={linkText(false)} />
          {linked(rungHops(lost), lost.status, false)}
          <div className="flex min-h-[36px] items-center gap-3 pl-[28px] font-wv-mono text-[13px] text-wv-warn">
            <Icon name="moveDown" size={16} className="flex-none" />
            {t("next.networking.flow.fallbackInUse")}
          </div>
        </div>
      ))}
      {egressHop(!!way && way.rung === null && ways.length > 1)}
      <Link
        state={leg.state}
        carrying={carrying}
        text={linkText(carrying)}
        testId={networkIds.flowLeg(leg.position, leg.state)}
      />
      {closed ? (
        <Hop
          icon="lock"
          title={t("next.networking.killSwitch")}
          detail={t("next.networking.flow.killSwitchNote")}
          state="BLOCKED"
        />
      ) : way ? (
        <>
          {linked(rungHops(way), leg.state, carrying)}
          {way.rung ? (
            <Link
              state={leg.state}
              carrying={carrying}
              text={linkText(carrying)}
            />
          ) : null}
          <Hop
            icon={
              consumerType(consumer.kind) === "TORRENT"
                ? "downloads"
                : consumer.kind === "SERVER" ||
                    consumer.kind === "SERVER_POSTING"
                  ? "providers"
                  : "rss"
            }
            title={shared.endpoint?.title ?? consumer.name}
            detail={shared.endpoint?.detail ?? ends}
            state={shared.endpoint?.state ?? leg.state}
            stateLabel={shared.endpoint?.label}
          >
            {publicText ? (
              <span
                data-testid={networkIds.flowPublicAddress(
                  leg.consumer,
                  leg.position,
                )}
                className="px-3 pb-2 font-wv-mono text-[12px] text-wv-muted [overflow-wrap:anywhere]"
              >
                {publicText}
              </span>
            ) : null}
            {canCheck(leg, publicLookup) ? (
              <span className="flex flex-col gap-1 px-3 pb-3">
                {check?.kind === "failed" ? (
                  <span className="font-wv-mono text-[12px] text-wv-warn [overflow-wrap:anywhere]">
                    {t("next.networking.flow.publicFailed", {
                      error: check.error,
                    })}
                  </span>
                ) : null}
                <SecondaryButton
                  testId={networkIds.flowPublicCheck(
                    leg.consumer,
                    leg.position,
                  )}
                  disabled={asking}
                  onClick={() => {
                    if (!asking) void publicChecks.checkPublic(leg);
                  }}
                >
                  {asking
                    ? t("next.networking.flow.checkingPublic")
                    : t("next.networking.flow.checkPublic")}
                </SecondaryButton>
              </span>
            ) : null}
          </Hop>
        </>
      ) : null}
    </div>
  );
}

/**
 * The connection flow at touch width: a card for each route, holding each
 * leg's way out box by box (its egress, its proxies, the route it ends at)
 * with the connections between them, or one line of it while it is idle.
 * Picking a box edits what it stands for, as it does in the wide drawing.
 */
export const TouchFlow = memo(function TouchFlow({
  flow,
  egresses,
  profiles,
  pools,
  consumers,
  onEdit,
  dnsProfiles,
  publicLookup = false,
  endpoint,
}: {
  flow: Flow;
  egresses: Egress[];
  profiles: ProxyProfile[];
  pools: ProxyPool[];
  consumers: Consumer[];
  onEdit?: (target: FlowTarget) => void;
  dnsProfiles?: FlowDnsProfile[];
  publicLookup?: boolean;
  endpoint?: FlowEndpoint;
}) {
  const t = useTranslate();
  const publicChecks = usePublicChecks(flow.legs);
  const shared: Shared = {
    egresses: new Map(egresses.map((egress) => [egress.id, egress])),
    profiles,
    pools,
    flow,
    onEdit,
    endpoint,
  };
  if (consumers.length === 0 && egresses.length === 0) {
    return (
      <EmptyState
        title={t("next.networking.flow.emptyTitle")}
        body={t("next.networking.flow.emptyBody")}
      />
    );
  }
  return (
    <div className="flex flex-col">
      {consumers.map((consumer) => (
        <RouteCard
          key={consumer.key}
          consumer={consumer}
          legs={flow.legs
            .filter((leg) => leg.consumer === consumer.key)
            .sort((a, b) => a.position - b.position)}
          shared={shared}
          dnsProfiles={dnsProfiles}
          publicLookup={publicLookup}
          publicChecks={publicChecks}
        />
      ))}
    </div>
  );
});
