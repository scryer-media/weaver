// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { memo, useLayoutEffect, useState, type ReactNode } from "react";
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
import { Card } from "../../components/cards";
import { SecondaryButton } from "../../components/controls";
import { Icon, type IconName } from "../../components/icons";
import type { Consumer } from "./data";
import {
  canCheck,
  egressStep,
  endpointIcon,
  FAILED_STATES,
  legEnds,
  legWays,
  linkThickness,
  linkWords,
  publicLine,
  routeFooter,
  routeHead,
  routeKind,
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

/** A box's width, and the box a route ends at, which is wider. */
const BOX_WIDTH = 196;
const END_WIDTH = 232;
/** A step that only names a proxy: a box's width without the padding its frame adds. */
const REFERENCE_WIDTH = 184;
/** The shortest line between two boxes. */
const LINK_MIN = 54;
/** What a card adds around its boxes: its margin on the page and its padding. */
const CARD_FRAME = 24 + 32;

/** How many boxes a way passes between its egress and where it ends. */
function rungBoxes(way: Way | undefined): number {
  const rung = way?.rung;
  if (!rung) return 0;
  if (rung.kind === "POOL") return 1;
  if (rung.kind === "CHAIN") return rung.chainIds.length;
  return rung.proxyId == null ? 0 : 1;
}

/**
 * The width a route's card needs to lay its widest row of boxes side by side:
 * the egress, the proxies, and the box it ends at, with the shortest line
 * between each two. With `proxiesApart` its proxies are named, not boxed.
 */
export function sidewaysWidth(legs: LegFlow[], proxiesApart: boolean): number {
  const step = proxiesApart ? REFERENCE_WIDTH : BOX_WIDTH;
  let widest = 0;
  for (const leg of legs) {
    const ways = legWays(leg);
    const inUse = wayInUse(ways);
    const closed = closedPath(leg.path);
    const now = closed
      ? BOX_WIDTH + step
      : BOX_WIDTH + step * rungBoxes(ways[inUse]) + END_WIDTH;
    const boxes = closed ? 2 : 2 + rungBoxes(ways[inUse]);
    widest = Math.max(widest, now + LINK_MIN * (boxes - 1));
    if (!closed) {
      for (const lost of ways.slice(0, inUse)) {
        widest = Math.max(
          widest,
          BOX_WIDTH + (step + LINK_MIN) * rungBoxes(lost),
        );
      }
    }
  }
  return widest + CARD_FRAME;
}

/**
 * The width of the element the returned ref is set on, measured before it is
 * painted and again whenever it changes, so a layout that depends on it never
 * shows the other one first. Zero while no element holds the ref.
 */
export function useElementWidth(): [
  (element: HTMLElement | null) => void,
  number,
] {
  const [element, setElement] = useState<HTMLElement | null>(null);
  const [width, setWidth] = useState(0);
  useLayoutEffect(() => {
    if (!element) return;
    setWidth(element.getBoundingClientRect().width);
    const observer = new ResizeObserver((entries) => {
      const entry = entries[entries.length - 1];
      if (entry) setWidth(entry.contentRect.width);
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, [element]);
  return [setElement, element ? width : 0];
}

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
      className="ml-auto flex flex-none items-center gap-[7px] font-wv-mono text-[12px] leading-[17px] text-wv-secondary"
    >
      <span
        aria-hidden="true"
        className="size-2 flex-none"
        style={{ background: stateColor(state) }}
      />
      {label ?? stateLabel(t, state)}
    </span>
  );
}

/** One box of a row: its icon and state, what it is, and a line on it. */
function Box({
  icon,
  title,
  detail,
  state,
  stateLabel: word,
  stateTestId,
  end,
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
  /** The box a route ends at, which is wider. */
  end?: boolean;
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
      <span className="flex items-center gap-2">
        <Icon name={icon} size={19} className="flex-none text-wv-secondary" />
        <StateWord state={state} label={word} testId={stateTestId} />
      </span>
      <span className="font-wv-mono text-[14px] leading-[19px] font-medium [overflow-wrap:anywhere] text-wv-fg">
        {title}
      </span>
      {detail ? (
        <span className="font-wv-mono text-[12px] leading-4 [overflow-wrap:anywhere] text-wv-muted">
          {detail}
        </span>
      ) : null}
      {children}
    </>
  );
  const frame = cn(
    "flex min-h-[92px] flex-none flex-col gap-[5px] rounded-wv-control border py-3 text-left",
    reference
      ? "w-[184px] border-transparent px-2"
      : [
          "bg-wv-chrome px-[14px]",
          end ? "w-[232px]" : "w-[196px]",
          bad ? "border-wv-error" : "border-wv-card-line",
        ],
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

/** The line between two boxes: as thick as the connections it carries, dashed while it carries none. */
function Line({
  state,
  open,
  carrying,
  text,
  testId,
}: {
  state: FlowState;
  open: number;
  carrying: boolean;
  text?: string;
  testId?: string;
}) {
  return (
    <div className="relative flex min-w-[54px] flex-1 items-center self-center">
      <span
        aria-hidden="true"
        className={cn("w-full", carrying ? "" : "border-t-2 border-dashed")}
        style={
          carrying
            ? { height: linkThickness(open), background: stateColor(state) }
            : { borderColor: stateColor(state) }
        }
      />
      {text ? (
        <span
          data-testid={testId}
          className="absolute top-[calc(50%+17px)] right-0 left-0 text-center font-wv-mono text-[11px] leading-[14px] text-wv-muted"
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
};

/** One leg as rows of boxes: each way it tried and lost, then the way it goes now. */
function LegRows({
  leg,
  ways,
  split,
  consumer,
  shared,
  publicLookup,
  publicChecks,
}: {
  leg: LegFlow;
  ways: Way[];
  split: boolean;
  consumer: Consumer;
  shared: Shared;
  publicLookup: boolean;
  publicChecks: ReturnType<typeof usePublicChecks>;
}) {
  const t = useTranslate();
  const { onEdit } = shared;
  const { name, poolName } = stepNames(t, shared);
  const egress = shared.egresses.get(leg.egressId);
  const holds = consumer.route?.failover === "HOLD";
  const inUse = wayInUse(ways);
  const carrying = leg.open > 0;

  const boxOf = (step: FlowStep, reference = false) => (
    <Box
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
  const egressBox = (direct: boolean) =>
    egress ? boxOf(egressStep(t, egress, direct)) : null;
  /** The proxy steps of one rung: boxes, or their names where the boxes are drawn apart. */
  const rungBoxesOf = (way: Way) =>
    shared.proxiesApart
      ? rungReferences(t, leg, way, name, poolName).map((step) =>
          boxOf(step, true),
        )
      : rungSteps(t, leg, way, shared, name, poolName).map((step) =>
          boxOf(step),
        );
  /** Boxes one after another, the line between each two; the first line says what the leg carries. */
  const row = (
    boxes: ReactNode[],
    state: FlowState,
    open: boolean,
    words?: { text?: string; testId?: string },
    lastWords?: string,
  ) => (
    <div className="flex items-stretch">
      {boxes.flatMap((box, index) => [
        ...(index > 0
          ? [
              <Line
                key={`to:${index}`}
                state={state}
                open={leg.open}
                carrying={open}
                text={
                  index === 1
                    ? words?.text
                    : index === boxes.length - 1
                      ? lastWords
                      : undefined
                }
                testId={index === 1 ? words?.testId : undefined}
              />,
            ]
          : []),
        box,
      ])}
    </div>
  );

  const check = publicChecks.heldCheck(leg);
  const publicText = publicLine(t, leg, check, name);
  const asking = check?.kind === "asking";
  const closed = closedPath(leg.path);
  const failed = closed ? [] : ways.slice(0, inUse);
  const way = closed ? undefined : ways[inUse];
  const text = linkWords(t, leg, holds, carrying);

  const end = way ? (
    <Box
      key="end"
      end
      icon={endpointIcon(consumer.kind)}
      title={shared.endpoint?.title ?? consumer.name}
      detail={shared.endpoint?.detail ?? legEnds(t, leg)}
      state={shared.endpoint?.state ?? leg.state}
      stateLabel={shared.endpoint?.label}
    >
      {publicText ? (
        <span
          data-testid={networkIds.flowPublicAddress(leg.consumer, leg.position)}
          className="font-wv-mono text-[12px] leading-4 [overflow-wrap:anywhere] text-wv-muted"
        >
          {publicText}
        </span>
      ) : null}
      {canCheck(leg, publicLookup) ? (
        <span className="flex flex-col gap-1 pt-1">
          {check?.kind === "failed" ? (
            <span className="font-wv-mono text-[12px] [overflow-wrap:anywhere] text-wv-warn">
              {t("next.networking.flow.publicFailed", { error: check.error })}
            </span>
          ) : null}
          <SecondaryButton
            testId={networkIds.flowPublicCheck(leg.consumer, leg.position)}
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
    </Box>
  ) : null;

  const now = closed
    ? [
        egressBox(false),
        <Box
          key="closed"
          icon="lock"
          title={t("next.networking.killSwitch")}
          detail={
            shared.proxiesApart
              ? undefined
              : t("next.networking.flow.killSwitchNote")
          }
          state="BLOCKED"
          reference={shared.proxiesApart}
        />,
      ]
    : way
      ? [
          egressBox(way.rung === null && ways.length > 1),
          ...rungBoxesOf(way),
          end,
        ]
      : [egressBox(false)];

  return (
    <div className="flex flex-col gap-2">
      {split ? (
        <div className="flex items-center gap-2 px-1 font-wv-mono text-[13px] text-wv-secondary">
          <span>
            {t("next.networking.flow.legShort", { position: leg.position + 1 })}
          </span>
          <span className="ml-auto">
            {t("next.networking.flow.legWeight", { weight: leg.weight })}
          </span>
        </div>
      ) : null}
      {failed.map((lost) => (
        <div key={`lost:${lost.index}`} className="flex flex-col gap-2">
          {row([egressBox(false), ...rungBoxesOf(lost)], lost.status, false, {
            text: linkWords(t, leg, holds, false),
          })}
          <div className="flex min-h-[28px] items-center gap-3 pl-[14px] font-wv-mono text-[13px] text-wv-warn">
            <Icon name="moveDown" size={16} className="flex-none" />
            {t("next.networking.flow.fallbackInUse")}
          </div>
        </div>
      ))}
      {row(
        now.filter((box) => box !== null),
        leg.state,
        carrying,
        { text, testId: networkIds.flowLeg(leg.position, leg.state) },
        way?.rung ? text : undefined,
      )}
    </div>
  );
}

/**
 * One route as a card, its ways laid out sideways: each leg's egress, its
 * proxies and the route it ends at, left to right, with the connections
 * between them. Picking a box edits what it stands for.
 */
export const SideRouteCard = memo(function SideRouteCard({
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
  const openRoute = onEdit
    ? () => onEdit({ kind: "route", consumer: consumer.key })
    : undefined;
  const waysOf = legs.map(legWays);
  const head = routeHead(t, shared.flow, consumer, legs, waysOf);
  const footer = routeFooter(t, waysOf, consumer.route, dnsProfiles);
  const split = legs.length > 1;
  return (
    <Card className="mb-2">
      <div className="px-4 pt-[13px] pb-[6px]">
        <div className="flex items-baseline gap-[10px] pb-3">
          <span className="min-w-0 font-wv-mono text-[15px] leading-[21px] font-medium [overflow-wrap:anywhere] text-wv-fg">
            {consumer.name}
          </span>
          <span className="flex-none font-wv-mono text-[12px] leading-[17px] text-wv-muted">
            {routeKind(t, consumer, legs)}
          </span>
          <span
            className="ml-auto flex-none font-wv-mono text-[13px] leading-[18px]"
            style={{ color: head.color }}
          >
            {head.text}
          </span>
        </div>
        <div className="flex flex-col gap-3">
          {legs.map((leg, legIndex) => (
            <LegRows
              key={leg.position}
              leg={leg}
              ways={waysOf[legIndex]!}
              split={split}
              consumer={consumer}
              shared={shared}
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
            className="mt-[2px] flex min-h-12 w-full cursor-pointer items-center rounded-wv-chip pr-[2px] pl-1 text-left font-wv-mono text-[13px] leading-[18px] text-wv-secondary active:bg-wv-row-hover"
          >
            <span className="min-w-0 flex-1 truncate">{footer}</span>
            <Icon name="next" size={18} className="flex-none text-wv-muted" />
          </button>
        ) : (
          <div className="mt-[2px] flex min-h-12 items-center pr-[2px] pl-1 font-wv-mono text-[13px] leading-[18px] text-wv-secondary">
            {footer}
          </div>
        )}
      </div>
    </Card>
  );
});
