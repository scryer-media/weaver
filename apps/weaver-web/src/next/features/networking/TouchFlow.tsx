// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { memo, type ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import type { FlowDnsProfile } from "@/lib/dns";
import {
  closedPath,
  type Egress,
  type LegFlow,
  type NetworkFlow as Flow,
  type ProxyPool,
} from "@/lib/networking";
import type { ProxyProfile } from "@/lib/proxies";
import { cn } from "@/lib/utils";
import { networkIds } from "@/next/testids";
import { EmptyState, Eyebrow } from "../../components/chrome";
import { Card } from "../../components/cards";
import { SecondaryButton } from "../../components/controls";
import { Icon, type IconName } from "../../components/icons";
import { countLabel } from "../../i18n/labels";
import {
  boxFacts,
  boxTitle,
  heldBy,
  memberWords,
  type BoxFacts,
} from "./box-facts";
import type { Consumer } from "./data";
import {
  canCheck,
  consumerState,
  egressStep,
  endpointIcon,
  FAILED_STATES,
  legEnds,
  legKey,
  legWays,
  linkThickness,
  linkWords,
  publicLine,
  routeFooter,
  routeHead,
  routeKind,
  routeOrder,
  rungReferences,
  rungSteps,
  stepNames,
  usePublicChecks,
  wayInUse,
  type FlowEndpoint,
  type FlowStep,
  type FlowTarget,
  type Way,
} from "./flow-facts";
import { stateColor, stateLabel, type FlowState } from "./presentation";
import { laneBoxes, proxyLane, slotOrdinal, type LaneBox } from "./proxy-lane";
import { SideRouteCard, sidewaysWidth, useElementWidth } from "./SideFlow";

/** A square of a state's colour, then its word. */
function StateWord({
  state,
  label,
  testId,
}: {
  state: FlowState;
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
  reference = false,
  children,
}: {
  icon: IconName;
  title: string;
  detail?: string;
  state: FlowState;
  /** Said in place of the state's own word. */
  stateLabel?: string;
  stateTestId?: string;
  /** What opening it edits. */
  label?: string;
  onOpen?: () => void;
  /** It names a box drawn elsewhere, so it has no frame of its own. */
  reference?: boolean;
  children?: ReactNode;
}) {
  const bad = FAILED_STATES.has(state) || state === "BLOCKED";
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
    "flex w-full flex-col rounded-[12px] border text-left",
    reference
      ? "border-transparent"
      : ["bg-wv-chrome", bad ? "border-wv-error" : "border-wv-card-line"],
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

/**
 * The link between two boxes: a bar in the leg's colour, as thick as the
 * connections open on it while it carries, dashed while it carries none,
 * and what it says. The bar is centred on one line down the card whatever
 * its thickness, and its words start at one place.
 */
function Link({
  state,
  carrying,
  open,
  text,
  testId,
}: {
  state: FlowState;
  carrying: boolean;
  open: number;
  text?: string;
  testId?: string;
}) {
  const width = carrying ? linkThickness(open) : 4;
  return (
    <div className="flex min-h-[36px] items-stretch pl-[30px]">
      <span
        aria-hidden="true"
        className={cn(
          "flex-none",
          carrying ? "" : "border-l-2 border-dashed bg-transparent",
        )}
        style={{
          width,
          marginLeft: 2 - width / 2,
          marginRight: 14 - width / 2,
          ...(carrying
            ? { background: stateColor(state) }
            : { borderColor: stateColor(state) }),
        }}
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
  /** Each proxy's box is drawn once in a section of its own, so a route's steps through proxies only name them. */
  proxiesApart: boolean;
  /** Every route is its one-card summary: its name, its state and each leg's way out in a line. */
  summary: boolean;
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
  const { name, poolName } = stepNames(t, shared);
  const openRoute = onEdit
    ? () => onEdit({ kind: "route", consumer: consumer.key })
    : undefined;
  const kind = routeKind(t, consumer, legs);
  const waysOf = legs.map(legWays);
  const said = routeHead(t, shared.flow, consumer, legs, waysOf);
  const head = (
    <span className="font-wv-mono text-[15px]" style={{ color: said.color }}>
      {said.text}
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

  if ((shared.summary || state === "IDLE") && legs.length > 0) {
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
          {shared.summary ? (
            <span className="font-wv-mono text-[13px] leading-[18px] [overflow-wrap:anywhere] text-wv-muted">
              {routeFooter(t, waysOf, consumer.route, dnsProfiles)}
            </span>
          ) : null}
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
  const footer = routeFooter(t, waysOf, consumer.route, dnsProfiles);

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

  const hopOf = (step: FlowStep, reference = false) => (
    <Hop
      key={step.key}
      icon={step.icon}
      title={step.title}
      detail={step.detail}
      state={step.state}
      stateTestId={step.stateTestId}
      label={step.title}
      onOpen={onEdit && step.target ? () => onEdit(step.target!) : undefined}
      reference={reference}
    />
  );
  const egressHop = (direct: boolean) =>
    egress ? hopOf(egressStep(t, egress, direct)) : null;

  const linkText = (open: boolean) => linkWords(t, leg, holds, open);

  /** The proxy steps of one rung: boxes, or their names where the boxes are drawn apart. */
  const rungHops = (way: Way) =>
    shared.proxiesApart
      ? rungReferences(t, leg, way, name, poolName).map((step) =>
          hopOf(step, true),
        )
      : rungSteps(t, leg, way, shared, name, poolName).map((step) =>
          hopOf(step),
        );

  /** Boxes one after another, with the link between each two. */
  const linked = (boxes: ReactNode[], state: FlowState, open: boolean) =>
    boxes.flatMap((box, index) => [
      ...(index > 0
        ? [
            <Link
              key={`to:${index}`}
              state={state}
              carrying={open}
              open={leg.open}
            />,
          ]
        : []),
      box,
    ]);

  const check = publicChecks.heldCheck(leg);
  const publicText = publicLine(t, leg, check, name);
  const asking = check?.kind === "asking";
  const ends = legEnds(t, leg);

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
          <Link
            state={lost.status}
            carrying={false}
            open={0}
            text={linkText(false)}
          />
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
        open={leg.open}
        text={linkText(carrying)}
        testId={networkIds.flowLeg(leg.position, leg.state)}
      />
      {closed ? (
        <Hop
          icon="lock"
          title={t("next.networking.killSwitch")}
          detail={
            shared.proxiesApart
              ? undefined
              : t("next.networking.flow.killSwitchNote")
          }
          state="BLOCKED"
          reference={shared.proxiesApart}
        />
      ) : way ? (
        <>
          {linked(rungHops(way), leg.state, carrying)}
          {way.rung ? (
            <Link
              state={leg.state}
              carrying={carrying}
              open={leg.open}
              text={linkText(carrying)}
            />
          ) : null}
          <Hop
            icon={endpointIcon(consumer.kind)}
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

/** One line of a proxy's card: what it is of, what that is doing, and what is said under it. */
function ProxyRow({
  title,
  state,
  testId,
  detail,
  notes = [],
  label,
  onOpen,
}: {
  title: string;
  state: BoxFacts["state"] | BoxFacts["members"][number]["state"];
  testId?: string;
  detail?: string | null;
  notes?: string[];
  label?: string;
  onOpen?: () => void;
}) {
  const body = (
    <>
      <span className="flex items-center gap-3">
        <span className="min-w-0 flex-1 font-wv-mono text-[13px] leading-[18px] [overflow-wrap:anywhere] text-wv-secondary">
          {title}
        </span>
        <StateWord state={state} testId={testId} />
      </span>
      {detail ? (
        <span className="font-wv-mono text-[12px] leading-4 text-wv-muted">
          {detail}
        </span>
      ) : null}
      {notes.map((note) => (
        <span
          key={note}
          className="font-wv-mono text-[12px] leading-4 [overflow-wrap:anywhere] text-wv-warn"
        >
          {note}
        </span>
      ))}
    </>
  );
  const frame =
    "flex min-h-11 w-full flex-col justify-center gap-0.5 border-t border-wv-hairline px-4 py-2 text-left";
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
    <span className={frame}>{body}</span>
  );
}

/**
 * One proxy, pool, chain or kill switch: what holds of it whichever route
 * asks, a pool's members or a chain's hops, then a row for each leg through
 * it. Picking a proxy's or a pool's card edits it; a chain's hops each open
 * their own proxy, and what the kill switch holds each opens its route.
 */
function ProxyCard({
  box,
  facts,
  shared,
  slotTitle,
  routeName,
}: {
  box: LaneBox;
  facts: BoxFacts;
  shared: Shared;
  /** Whose a slot is, and which of its leg's ways. */
  slotTitle: (slot: BoxFacts["slots"][number]) => string;
  routeName: (consumer: string) => string;
}) {
  const t = useTranslate();
  const { onEdit } = shared;
  const { target } = box;
  const { name } = stepNames(t, shared);
  const held = heldBy(facts.members);
  // A failure met at a proxy the chain no longer lists is said at its first hop, as in the diagram.
  const failedHop = Math.max(
    0,
    facts.hops.findIndex((hop) => hop.id === facts.shared?.proxyId),
  );
  const open = (edited: FlowTarget | null) =>
    onEdit && edited ? () => onEdit(edited) : undefined;
  const detail =
    target.kind === "KILL_SWITCH"
      ? t("next.networking.flow.killSwitchNote")
      : held > 0
        ? countLabel(t, "next.networking.flow.holding", held)
        : null;
  const body = (
    <>
      <span className="flex min-h-[56px] items-center gap-3 px-4 py-2">
        <Icon
          name={target.kind === "KILL_SWITCH" ? "lock" : "proxies"}
          size={22}
          className="flex-none text-wv-muted"
        />
        <span className="flex min-w-0 flex-1 flex-col gap-0.5">
          <span className="font-wv-mono text-[14px] leading-5 font-medium [overflow-wrap:anywhere] text-wv-fg">
            {boxTitle(t, target, shared)}
          </span>
          {detail ? (
            <span className="font-wv-mono text-[12px] leading-4 text-wv-muted">
              {detail}
            </span>
          ) : null}
          {/* A chain's failure is said at the hop it was met at. */}
          {facts.shared && target.kind !== "CHAIN" ? (
            <span className="font-wv-mono text-[12px] leading-4 [overflow-wrap:anywhere] text-wv-warn">
              {facts.shared.reason}
            </span>
          ) : null}
        </span>
        <StateWord state={facts.state} />
      </span>
      {facts.hops.map((hop, position) => (
        <ProxyRow
          key={`hop:${hop.id}`}
          title={name(hop.id)}
          state={hop.state}
          notes={
            facts.shared && position === failedHop
              ? [facts.shared.reason]
              : undefined
          }
          onOpen={open({ kind: "proxy", id: hop.id })}
        />
      ))}
      {facts.members.map((member) => (
        <ProxyRow
          key={`member:${member.id}`}
          title={name(member.id)}
          state={member.state}
          detail={memberWords(t, member).detail}
          notes={member.said ? [member.said] : undefined}
        />
      ))}
      {facts.slots.map((slot) => (
        <ProxyRow
          key={`slot:${slot.key}:${slot.rung}`}
          title={slotTitle(slot)}
          state={slot.state}
          testId={
            target.kind === "KILL_SWITCH"
              ? undefined
              : networkIds.flowRung(slot.leg.position, slot.rung, slot.state)
          }
          notes={slot.said ? [slot.said] : undefined}
          label={
            target.kind === "KILL_SWITCH"
              ? t("next.networking.flow.openKillSwitch", {
                  name: routeName(slot.leg.consumer),
                })
              : undefined
          }
          onOpen={
            target.kind === "KILL_SWITCH"
              ? open({ kind: "route", consumer: slot.leg.consumer })
              : undefined
          }
        />
      ))}
    </>
  );
  const edited: FlowTarget | null =
    (target.kind === "PROXY" || target.kind === "POOL") && target.id !== null
      ? target.kind === "PROXY"
        ? { kind: "proxy", id: target.id }
        : { kind: "pool", id: target.id }
      : null;
  const pick = open(edited);
  return (
    <Card className="mb-2">
      <div data-testid={networkIds.flowProxy(box.key)}>
        {pick ? (
          <button
            type="button"
            onClick={pick}
            className="flex w-full cursor-pointer flex-col text-left active:bg-wv-row-hover"
          >
            {body}
          </button>
        ) : (
          <div className="flex flex-col">{body}</div>
        )}
      </div>
    </Card>
  );
}

/** Every proxy, pool, chain and kill switch the drawn routes name, each once. */
function ProxiesSection({
  consumers,
  shared,
}: {
  consumers: Consumer[];
  shared: Shared;
}) {
  const t = useTranslate();
  const names = new Map(
    consumers.map((consumer) => [consumer.key, consumer.name]),
  );
  const { legs } = routeOrder(
    consumers,
    shared.flow.legs.filter((leg) => names.has(leg.consumer)),
    [],
  );
  const lane = proxyLane(
    legs.map((leg) => ({ key: legKey(leg), path: leg.path })),
  );
  const boxes = laneBoxes(lane);
  if (boxes.length === 0) return null;
  const byKey = new Map(legs.map((leg) => [legKey(leg), leg]));
  const legCounts = new Map<string, number>();
  for (const leg of legs) {
    legCounts.set(leg.consumer, (legCounts.get(leg.consumer) ?? 0) + 1);
  }
  const routeName = (consumer: string) => names.get(consumer) ?? consumer;
  const slotTitle = ({ key, leg, rung }: BoxFacts["slots"][number]) => {
    const ordinal = slotOrdinal(lane.lines, { leg: key, rung });
    const whose = routeName(leg.consumer);
    return [
      ...(ordinal === null ? [] : [String(ordinal)]),
      (legCounts.get(leg.consumer) ?? 1) > 1
        ? t("next.networking.flow.legTitle", {
            name: whose,
            position: leg.position + 1,
          })
        : whose,
    ].join(" · ");
  };
  const heading = t("next.networking.flow.proxyColumn");
  return (
    <section
      data-testid={networkIds.flowProxies}
      aria-label={heading}
      className="flex min-w-0 flex-col"
    >
      <div className="flex min-h-11 items-center px-7">
        <Eyebrow tone="rail">{heading}</Eyebrow>
      </div>
      {boxes.map((box) => (
        <ProxyCard
          key={box.key}
          box={box}
          facts={boxFacts(box, {
            t,
            legs: byKey,
            flows: shared.flow.pools,
            pools: shared.pools,
            profiles: shared.profiles,
          })}
          shared={shared}
          slotTitle={slotTitle}
          routeName={routeName}
        />
      ))}
    </section>
  );
}

/**
 * The connection flow at touch width: a card for each route, holding each
 * leg's way out box by box (its egress, its proxies, the route it ends at)
 * with the connections between them, or one line of it while it is idle.
 * Picking a box edits what it stands for, as it does in the wide drawing.
 *
 * With several routes, each proxy has one card below theirs, and the routes'
 * own cards name it where they pass through it. One route, or one measured
 * against an endpoint, keeps its proxies' boxes in its card.
 *
 * A route whose boxes fit side by side in the width the flow is given is
 * drawn left to right; the others top to bottom.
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
  summary = false,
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
  /** Each route as its one-card summary, with no boxes: for a screen that only shows what was chosen. */
  summary?: boolean;
}) {
  const t = useTranslate();
  const publicChecks = usePublicChecks(flow.legs);
  const [frame, width] = useElementWidth();
  const shared: Shared = {
    egresses: new Map(egresses.map((egress) => [egress.id, egress])),
    profiles,
    pools,
    flow,
    onEdit,
    endpoint,
    proxiesApart: !summary && endpoint === undefined && consumers.length > 1,
    summary,
  };
  if (consumers.length === 0 && egresses.length === 0) {
    return <EmptyState title={t("next.networking.flow.emptyTitle")} />;
  }
  return (
    // Its width is the space it is given, never its cards': a card drawn
    // sideways must not hold the flow wide enough to stay sideways.
    <div ref={frame} className="@container flex flex-col">
      {consumers.map((consumer) => {
        const legs = flow.legs
          .filter((leg) => leg.consumer === consumer.key)
          .sort((a, b) => a.position - b.position);
        const Drawn =
          !summary &&
          legs.length > 0 &&
          width >= sidewaysWidth(legs, shared.proxiesApart)
            ? SideRouteCard
            : RouteCard;
        return (
          <Drawn
            key={consumer.key}
            consumer={consumer}
            legs={legs}
            shared={shared}
            dnsProfiles={dnsProfiles}
            publicLookup={publicLookup}
            publicChecks={publicChecks}
          />
        );
      })}
      {shared.proxiesApart ? (
        <ProxiesSection consumers={consumers} shared={shared} />
      ) : null}
    </div>
  );
});
