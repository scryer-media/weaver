// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  Fragment,
  memo,
  useLayoutEffect,
  useRef,
  useState,
  type ReactNode,
} from "react";
import { Link, NavLink, useLocation } from "react-router";
import { useQuery } from "urql";
import {
  JOB_TAGS_QUERY,
  SERVERS_QUERY,
  SYSTEM_INFO_QUERY,
} from "@/graphql/queries";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import type {
  DownloadBlockState,
  ScheduleHoldReason,
} from "@/lib/context/live-data-context";
import type { JobProtocol } from "@/lib/job-types";
import { cn } from "@/lib/utils";
import { RailBlock, RailMetric } from "./NextShell";
import { Bar, Square } from "../components/chrome";
import { Icon, type IconName } from "../components/icons";
import { UNCATEGORISED, type CategoryEntry } from "../data/categories";
import {
  useNextData,
  useNextDataSelector,
  type NextData,
  type ProviderHealth,
} from "../data/next-data";
import { sameItems } from "../data/settled";
import { categoryColor, UNCATEGORISED_COLOR, WV } from "../data/palette";
import { UNTAGGED } from "../data/tags";
import { jobIds, testIds } from "../testids";
import { useNow } from "../data/clock";
import { useTorrentsEnabled } from "../data/use-torrents-shown";
import {
  formatClock,
  formatDayClock,
  formatLatency,
  formatRate,
  splitUptime,
} from "../data/format";
import {
  providerActivityLabel,
  type ProviderActivity,
} from "../data/provider-activity";
import { countLabel, knownLabel, providerStateLabel } from "../i18n/labels";

/**
 * The rail's reusable bottom blocks.
 *
 * Screens pick the ones that belong to them rather than each building its own:
 * Downloads takes Providers, Settings takes the config path, and the diagnostic
 * screens take Attention + Uptime. Throughput is not among them; the shell pins
 * it under whatever a screen picks.
 */

/** The colour of the state word for each activity tone; the bars keep their own. */
const ACTIVITY_TONE: Record<ProviderActivity["tone"], string | undefined> = {
  accent: undefined,
  warn: WV.warn,
  error: WV.error,
  inert: undefined,
};

/** Connected sockets, whether or not they carry a request. */
const OPEN_COLOR = WV.green;
/** Sockets with a request in flight, drawn over the connected ones. */
const BUSY_COLOR = WV.info;

function connectionPercent(count: number, provider: ProviderHealth): number {
  const max = provider.connectionsMax || provider.connectionsConfigured;
  if (!max) {
    return 0;
  }
  return (count / max) * 100;
}

export function providerLoadPercent(provider: ProviderHealth): number {
  const max = provider.connectionsMax || provider.connectionsConfigured;
  if (!max) {
    return 0;
  }
  return (provider.connectionsActive / max) * 100;
}

/** How many providers the rail shows before the rest scroll. */
const PROVIDERS_IN_VIEW = 4;

/** Busiest first: most active connections, then most open, then the daemon's own order. */
export function providersByActivity(
  providers: readonly ProviderHealth[],
): ProviderHealth[] {
  return [...providers].sort(
    (a, b) =>
      b.connectionsActive - a.connectionsActive ||
      b.connectionsOpen - a.connectionsOpen,
  );
}

/**
 * The height that shows the first `count` children of a list whole, or none
 * while the list holds no more than that. Rows differ in height (a cause line
 * comes and goes), so it is measured, and measured again as they change.
 */
function useListWindow(count: number) {
  const ref = useRef<HTMLDivElement>(null);
  const [height, setHeight] = useState<number | undefined>(undefined);
  useLayoutEffect(() => {
    const list = ref.current;
    if (!list) return;
    const measure = () => {
      const rows = list.children;
      if (rows.length <= count) {
        setHeight(undefined);
        return;
      }
      const last = rows[count - 1] as HTMLElement;
      setHeight(last.offsetTop + last.offsetHeight);
    };
    measure();
    const observer = new ResizeObserver(measure);
    for (const row of Array.from(list.children)) observer.observe(row);
    return () => observer.disconnect();
  });
  return { ref, height };
}

export const ProvidersBlock = memo(function ProvidersBlock() {
  const t = useTranslate();
  const { providers, providersLoaded } = useNextData(
    "providers",
    "providersLoaded",
  );
  // A holdoff counts down in the rail, so the clock has to be a value React
  // knows about; it ticks only while something is actually counting down.
  const counting = providers.some(
    (provider) => provider.activityUntilEpochMs != null,
  );
  const now = useNow(1000, counting);

  // Server health lists the live pool, and the pool leaves out every server
  // that is switched off, so only the configured list can say there are none.
  // It is asked only once health has answered empty. Reading it takes the same
  // admin rights as adding a provider, so a viewer who could not act on the
  // call to action never sees it.
  const healthEmpty = providersLoaded && providers.length === 0;
  const [{ data: configuredData }] = useQuery<{ servers: { id: number }[] }>({
    query: SERVERS_QUERY,
    pause: !healthEmpty,
  });
  const configured = healthEmpty ? configuredData?.servers : undefined;
  const ordered = providersByActivity(providers);
  const list = useListWindow(PROVIDERS_IN_VIEW);

  return (
    <RailBlock eyebrow={t("next.rail.providers")} className="gap-3">
      {providers.length === 0 ? (
        <>
          <div className="font-wv-mono text-[11px] text-wv-muted">
            {configured?.length
              ? t("next.rail.noneEnabled")
              : t("next.rail.noneConfigured")}
          </div>
          {configured?.length === 0 ? <AddProviderButton /> : null}
        </>
      ) : (
        <div
          ref={list.ref}
          className={cn(
            "relative flex flex-col gap-3",
            list.height !== undefined &&
              "-mr-3 overflow-y-auto overscroll-contain pr-3",
          )}
          style={{ maxHeight: list.height }}
          data-testid={testIds.shellProviders}
        >
          {ordered.map((provider) => {
            const activity = providerActivityLabel(provider, t, now);
            const open = connectionPercent(provider.connectionsOpen, provider);
            const busy = connectionPercent(provider.connectionsBusy, provider);
            return (
              <div
                key={`${provider.host}:${provider.port}`}
                className="flex flex-col gap-[5px]"
              >
                <div className="flex items-baseline justify-between gap-2 text-[12.5px]">
                  <span className="truncate text-wv-tertiary">
                    {provider.host}
                  </span>
                  <span
                    className="flex-none font-wv-mono text-[11px] text-wv-muted"
                    style={{ color: ACTIVITY_TONE[activity.tone] }}
                    title={activity.fraction}
                  >
                    {activity.word}
                  </span>
                </div>
                {/* Two readings on one track: the connected sockets underneath,
                  the ones carrying a request on top. Where the two part company
                  is exactly where "1 / 100" used to look like a fault. */}
                <div className="relative">
                  <Bar percent={open} color={OPEN_COLOR} height={10} live />
                  <Bar
                    percent={busy}
                    color={BUSY_COLOR}
                    height={10}
                    live
                    className="absolute inset-0"
                    style={{ backgroundImage: "none" }}
                  />
                </div>
                {/* The counts never leave: the state word answers "why", and the
                  summary under the bar stays the thing you can check. The cause
                  sits below it in the state word's own colour, so the two read
                  as one statement. */}
                <div className="text-center font-wv-mono text-[10.5px] leading-[1.35] text-wv-faint">
                  {activity.fraction}
                </div>
                {activity.cause ? (
                  <div
                    className="font-wv-mono text-[10.5px] leading-[1.35] text-wv-muted"
                    style={{ color: ACTIVITY_TONE[activity.tone] }}
                  >
                    {activity.cause}
                  </div>
                ) : null}
              </div>
            );
          })}
        </div>
      )}
    </RailBlock>
  );
});

/**
 * The rail's one loud control. With no provider nothing can download, so the
 * empty state is an instruction rather than a caption, and it opens the add
 * form itself instead of the list the form sits behind. It calls for attention
 * only while torrents are off too: with them on there is something to download
 * with, and Usenet may never be wanted.
 */
function AddProviderButton() {
  const t = useTranslate();
  const torrents = useTorrentsEnabled();
  return (
    <Link
      to="/settings/servers?add"
      className={cn(
        "flex h-[40px] items-center justify-between gap-2 bg-wv-accent px-3 text-[13px] font-medium tracking-[0.08em] text-wv-on-accent uppercase hover:bg-wv-accent-hover",
        !torrents && "wv-ping",
      )}
    >
      <span className="flex items-center gap-2">
        <Icon name="add" size={15} className="-ml-[1px] flex-none" />
        {t("next.rail.addProvider")}
      </span>
      <Icon name="go" size={16} className="flex-none" />
    </Link>
  );
}

export interface AttentionItem {
  id: string;
  text: string;
  meta: string;
  color: string;
}

/**
 * What the daemon currently wants someone to know.
 *
 * Derived from state weaver already publishes — provider holdoffs from the
 * metrics stream, unhealthy servers from server health, and an active download
 * block — rather than from a dedicated alerts API.
 */
/**
 * What holds every download back, in the words the attention list uses: the
 * device off Wi-Fi, a quota or a schedule. Null while nothing does, and for a
 * quota or schedule while the queue is paused anyway.
 */
const HOLD_LABELS: Record<ScheduleHoldReason, string> = {
  INITIAL_REPLAY: "next.attention.hold.initial_replay",
  STATE_UNAVAILABLE: "next.attention.hold.state_unavailable",
  ACTION_FAILED: "next.attention.hold.action_failed",
  EVALUATION_FAILED: "next.attention.hold.evaluation_failed",
};

export function downloadHoldText(
  t: Translate,
  downloadBlock: DownloadBlockState,
  isPaused: boolean,
): string | null {
  if (downloadBlock.kind === "WIFI") return t("next.attention.waitingForWifi");
  if (downloadBlock.kind === "NONE" || isPaused) return null;
  return downloadBlock.kind === "EGRESS_QUOTA"
    ? t("next.attention.egressQuotaReached", {
        name: downloadBlock.egressName ?? "",
      })
    : downloadBlock.kind === "SERVER_QUOTA"
      ? t("next.attention.quotaReached")
      : downloadBlock.kind === "SCHEDULED" && downloadBlock.scheduleHoldReason
        ? knownLabel(t, HOLD_LABELS, downloadBlock.scheduleHoldReason)
        : t("next.attention.scheduleHold");
}

export function useAttentionItems(): AttentionItem[] {
  const t = useTranslate();
  const counting = useNextDataSelector((data) =>
    data.providers.some((provider) => provider.activityUntilEpochMs != null),
  );
  const now = useNow(1000, counting);
  // The rows are worked out from each new value and handed back unchanged while
  // they read the same, so the block draws again only when one of them moves.
  return useNextDataSelector((data) => attentionItems(data, t, now), sameItems);
}

function attentionItems(
  { providers, holdoffs, downloadBlock, diskVolumes, isPaused }: NextData,
  t: Translate,
  now: number,
): AttentionItem[] {
  const items: AttentionItem[] = [];

  for (const holdoff of holdoffs) {
    items.push({
      id: `holdoff:${holdoff.label}`,
      text: t("next.attention.overLimit", { server: holdoff.label }),
      meta: t("next.attention.backingOff", {
        time: formatClock(holdoff.untilEpochMs),
      }),
      color: WV.warn,
    });
  }

  // A holdoff the metrics stream already named does not deserve a second row
  // just because server health saw the same episode.
  const named = new Set(holdoffs.map((holdoff) => holdoff.label));
  for (const provider of providers) {
    const held =
      provider.activity === "OVER_LIMIT" ||
      provider.activity === "COOLING_DOWN" ||
      provider.activity === "DISABLED";
    if (!held && provider.state === "HEALTHY") {
      continue;
    }
    if (provider.activity === "OVER_LIMIT" && named.has(provider.label)) {
      continue;
    }
    const activity = providerActivityLabel(provider, t, now);
    const consecutive = provider.consecutiveFailures;
    const failures = `${countLabel(t, "next.attention.consecutiveFailures", consecutive)} · ${formatLatency(provider.measuredLatencyMs)}`;
    items.push({
      id: `provider:${provider.host}:${provider.port}`,
      text: t("next.attention.providerState", {
        host: provider.host,
        // The activity is the more specific of the two: a healthy server the
        // provider is refusing reads as cooling, not as healthy.
        state: activity.word || providerStateLabel(t, provider.state),
      }),
      // Nothing the failure counters say explains a provider-side refusal, so
      // that one row carries the cause instead.
      meta:
        provider.activity === "OVER_LIMIT"
          ? (activity.cause ?? failures)
          : failures,
      color: provider.activity === "DISABLED" ? WV.error : WV.warn,
    });
  }

  const hold = downloadHoldText(t, downloadBlock, isPaused);
  if (downloadBlock.kind === "WIFI") {
    items.push({
      id: "download-block",
      text: hold!,
      meta: "",
      color: WV.warn,
    });
  } else if (hold !== null) {
    items.push({
      id: "download-block",
      text: hold,
      meta: downloadBlock.windowEndsAtEpochMs
        ? t("next.attention.resumes", {
            // An egress quota's window can run for days, so its end names the day too.
            time:
              downloadBlock.kind === "EGRESS_QUOTA"
                ? formatDayClock(downloadBlock.windowEndsAtEpochMs)
                : formatClock(downloadBlock.windowEndsAtEpochMs),
          })
        : t("next.monitoring.egressLink"),
      color: WV.warn,
    });
  }

  // One row per volume the daemon finds slow; each goes when its vote clears.
  for (const volume of diskVolumes) {
    if (!volume.slow) continue;
    items.push({
      id: `slow-disk:${volume.label}`,
      text:
        volume.writeRateBytesPerSec > 0
          ? t("next.attention.slowDisk", {
              rate: formatRate(volume.writeRateBytesPerSec),
            })
          : t("next.attention.slowDiskUnmeasured"),
      meta: volume.label,
      color: WV.warn,
    });
  }

  return items;
}

export const AttentionBlock = memo(function AttentionBlock() {
  const t = useTranslate();
  const items = useAttentionItems();

  // An empty block is noise: the rail only speaks up when something is wrong.
  if (items.length === 0) {
    return null;
  }

  return (
    <RailBlock
      eyebrow={t("next.attention.title")}
      position="middle"
      className="gap-3"
    >
      {items.map((item) => (
        <div key={item.id} className="flex gap-[9px]">
          <Square color={item.color} className="mt-[5px]" />
          <div className="flex min-w-0 flex-col gap-1">
            <div className="text-[12.5px] leading-[1.35] text-wv-secondary">
              {item.text}
            </div>
            {item.meta !== "" ? (
              <div className="font-wv-mono text-[10.5px] leading-[1.35] text-wv-faint">
                {item.meta}
              </div>
            ) : null}
          </div>
        </div>
      ))}
    </RailBlock>
  );
});

export const UptimeBlock = memo(function UptimeBlock() {
  const t = useTranslate();
  const [{ data }] = useQuery<{
    systemInfo: { uptimeSeconds: number; version: string };
  }>({
    query: SYSTEM_INFO_QUERY,
  });
  const uptime = splitUptime(data?.systemInfo?.uptimeSeconds ?? 0);

  return (
    <RailBlock eyebrow={t("next.rail.uptime")}>
      <RailMetric
        value={uptime.value}
        unit={uptime.unit}
        note={t("next.rail.sinceRestart")}
      />
    </RailBlock>
  );
});

/**
 * The rail's contextual middle block on the list screens: the configured
 * categories, as facets.
 *
 * Facets are additive and they union — picking Movies and TV asks for both,
 * not for the empty intersection. "All categories" is the cleared state rather
 * than a facet of its own, so it reads as selected exactly when nothing else
 * is, and clicking it clears the rest.
 *
 * A count is the size of that facet alone, computed before any facet is
 * applied, so the numbers beside the other rows never move as you select.
 */
export function CategoryListBlock({
  items,
  selected,
  onToggle,
  onClear,
}: {
  items: readonly CategoryEntry[];
  selected: ReadonlySet<string>;
  onToggle: (key: string) => void;
  onClear: () => void;
}) {
  const t = useTranslate();
  return (
    <RailBlock
      eyebrow={t("categories.title")}
      position="middle"
      className="gap-[9px]"
    >
      {items.map((item) => {
        const isActive =
          item.key === null ? selected.size === 0 : selected.has(item.key);
        // A facet's colour is the rail's business, not the list's: "all" and
        // "uncategorised" are the absence of a category and share its grey.
        const color =
          item.key === null || item.key === UNCATEGORISED
            ? UNCATEGORISED_COLOR
            : categoryColor(item.key);
        return (
          <FacetButton
            key={item.key ?? "*"}
            active={isActive}
            color={color}
            count={item.count}
            onClick={() => (item.key === null ? onClear() : onToggle(item.key))}
          >
            {item.key === null
              ? t("next.categories.all")
              : item.key === UNCATEGORISED
                ? t("next.categories.uncategorised")
                : item.label}
          </FacetButton>
        );
      })}
    </RailBlock>
  );
}

/** Which kind of download the list shows; null shows both. */
export type ProtocolFacet = JobProtocol | null;

/**
 * The rail's other facet block on Downloads: torrents, Usenet, or both.
 *
 * One pick at a time, since picking both is what All already means. A count is
 * the rows that pick would show under the other filters.
 */
export function ProtocolFilterBlock({
  counts,
  selected,
  onSelect,
}: {
  counts: Readonly<Record<JobProtocol | "ALL", number>>;
  selected: ProtocolFacet;
  onSelect: (facet: ProtocolFacet) => void;
}) {
  const t = useTranslate();
  const items: { facet: ProtocolFacet; label: string; count: number }[] = [
    { facet: null, label: t("history.filterAll"), count: counts.ALL },
    {
      facet: "TORRENT",
      label: t("next.protocol.torrent"),
      count: counts.TORRENT,
    },
    { facet: "NZB", label: t("next.protocol.usenet"), count: counts.NZB },
  ];
  return (
    <RailBlock
      eyebrow={t("next.protocol.type")}
      position="middle"
      className="gap-[9px]"
    >
      {items.map((item) => (
        <FacetButton
          key={item.facet ?? "*"}
          active={item.facet === selected}
          color={UNCATEGORISED_COLOR}
          count={item.count}
          onClick={() => onSelect(item.facet)}
        >
          {item.label}
        </FacetButton>
      ))}
    </RailBlock>
  );
}

/**
 * The rail's tag filter: one tag, jobs with none, or every job. Shown once a
 * tag is made.
 */
export function TagFilterBlock({
  selected,
  onSelect,
}: {
  selected: string | null;
  onSelect: (tag: string | null) => void;
}) {
  const t = useTranslate();
  const [{ data }] = useQuery<{ jobTags: { name: string; count: number }[] }>({
    query: JOB_TAGS_QUERY,
  });
  const tags = data?.jobTags ?? [];
  if (tags.length === 0 && selected === null) return null;
  const items: { tag: string | null; label: string }[] = [
    { tag: null, label: t("next.tags.all") },
    ...tags.map(({ name }) => ({ tag: name, label: name })),
    { tag: UNTAGGED, label: t("next.tags.none") },
  ];
  return (
    <RailBlock
      eyebrow={t("next.tags.title")}
      position="middle"
      className="gap-[9px]"
    >
      {items.map((item) => (
        <FacetButton
          key={item.tag ?? "*"}
          active={item.tag === selected}
          color={UNCATEGORISED_COLOR}
          count={undefined}
          onClick={() => onSelect(item.tag)}
          testId={item.tag === null ? undefined : jobIds.tagFilter(item.tag)}
        >
          {item.label}
        </FacetButton>
      ))}
    </RailBlock>
  );
}

/** One facet in a rail block: its swatch, its name, its count. */
function FacetButton({
  active,
  color,
  count,
  onClick,
  children,
  testId,
}: {
  active: boolean;
  color: string;
  count: number | undefined;
  onClick: () => void;
  children: ReactNode;
  testId?: string;
}) {
  return (
    <button
      type="button"
      data-testid={testId}
      onClick={onClick}
      aria-pressed={active}
      className={cn(
        "flex items-center gap-[9px] text-left text-[12.5px]",
        active
          ? "font-medium text-wv-strong"
          : "text-wv-fg hover:text-wv-secondary",
      )}
    >
      {/*
        The swatch doubles as the checkbox: solid once the facet is on,
        a ring of the same colour while it is off. One glyph, so a rail
        of eight categories does not grow a column of empty boxes.
      */}
      <Square color={color} hollow={!active} />
      <span className="min-w-0 truncate">{children}</span>
      {count === undefined ? null : (
        <span className="ml-auto flex-none font-wv-mono text-[11px] text-wv-faint">
          {count}
        </span>
      )}
    </button>
  );
}

/** One row of the Settings rail. */
export interface PanelListItem {
  to: string;
  label: string;
  icon?: IconName;
  tag?: ReactNode;
  /** Panels nested under this row, which then opens the first of them. */
  children?: readonly PanelListItem[];
}

const PANEL_ROW =
  "-mx-[10px] flex h-[30px] items-center gap-[10px] px-[10px] text-[12.5px] hover:bg-wv-nav-hover";

/** What a rail row draws inside its link: the active bar, the icon, the name, the tag. */
function PanelRowContent({
  item,
  active = false,
  open = false,
  nested = false,
}: {
  item: PanelListItem;
  /** This row's own panel is the one on screen. */
  active?: boolean;
  /** One of the panels nested under this row is the one on screen. */
  open?: boolean;
  nested?: boolean;
}) {
  return (
    <>
      <span
        aria-hidden="true"
        className={cn("h-[14px] w-[3px] flex-none", active && "bg-wv-accent")}
      />
      {/* As wide as an icon, so a nested row's icon starts under its parent's name. */}
      {nested ? (
        <span aria-hidden="true" className="w-[14px] flex-none" />
      ) : null}
      {item.icon === undefined ? null : (
        <Icon
          name={item.icon}
          size={15}
          className={cn(
            "-ml-[1px] flex-none",
            active ? "text-wv-accent" : open ? "text-wv-fg" : "text-wv-faint",
          )}
        />
      )}
      <span className="min-w-0 truncate">{item.label}</span>
      {item.tag === undefined ? null : (
        <span className="ml-auto flex-none font-wv-mono text-[10.5px] tracking-[0.1em] text-wv-faint uppercase">
          {item.tag}
        </span>
      )}
    </>
  );
}

/**
 * The rail's contextual middle block on Settings: one row per panel, with the
 * active background bleeding to the rail's edge. A row with panels of its own
 * lists them indented beneath it, and only a panel's own row is ever the
 * active one.
 */
export const PanelListBlock = memo(function PanelListBlock({
  eyebrow,
  items,
  testId,
}: {
  eyebrow: string;
  items: readonly PanelListItem[];
  testId?: string;
}) {
  const { pathname } = useLocation();
  const row = (item: PanelListItem, nested: boolean) => (
    <NavLink
      key={item.to}
      to={item.to}
      end
      className={({ isActive }) =>
        cn(
          PANEL_ROW,
          isActive
            ? "bg-wv-nav-active font-medium text-wv-strong"
            : "text-wv-fg",
        )
      }
    >
      {({ isActive }) => (
        <PanelRowContent item={item} active={isActive} nested={nested} />
      )}
    </NavLink>
  );
  return (
    <RailBlock eyebrow={eyebrow} position="middle" className="gap-0">
      <nav aria-label={eyebrow} data-testid={testId} className="flex flex-col">
        {items.map((item) => {
          if (item.children === undefined) {
            return row(item, false);
          }
          const open = item.children.some((child) => child.to === pathname);
          return (
            <Fragment key={`group:${item.to}`}>
              <Link
                to={item.to}
                className={cn(
                  PANEL_ROW,
                  open ? "text-wv-strong" : "text-wv-fg",
                )}
              >
                <PanelRowContent item={item} open={open} />
              </Link>
              <div
                role="group"
                aria-label={item.label}
                className="flex flex-col"
              >
                {item.children.map((child) => row(child, true))}
              </div>
            </Fragment>
          );
        })}
      </nav>
    </RailBlock>
  );
});
