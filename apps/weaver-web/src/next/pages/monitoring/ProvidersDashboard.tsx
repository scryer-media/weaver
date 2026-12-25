// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useMemo } from "react";
import { PROVIDERS_USAGE_QUERY } from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { SectionHeader, Square } from "../../components/chrome";
import { Chart, type ChartSeries } from "../../components/Chart";
import { useNow } from "../../data/clock";
import {
  averageDailySpeed,
  dayKey,
  foundPercent,
  providerRowName,
  providerRows,
  providerUp,
} from "../../data/dashboards";
import {
  EM_DASH,
  formatClock,
  formatDayClock,
  formatDuration,
  formatLatency,
  formatRate,
  formatSize,
  startOfDay,
} from "../../data/format";
import { useNextData } from "../../data/next-data";
import { WV } from "../../data/palette";
import { providerStateLabel } from "../../i18n/labels";
import { COLS_CLASS, columnStyle } from "../../components/columns";
import { onTv } from "../../components/tv-frame";
import { DashboardSlot } from "./shell-slots";
import { dayText } from "./day-text";
import { UsageRangeBar, useUsageRange } from "./RangeBar";
import { useUsageHistory } from "./usage";

// One colour per server line, in row order, wrapping after the last.
const SERIES_COLORS = [
  WV.accent,
  WV.info,
  WV.violet,
  WV.gold,
  WV.green,
  WV.warn,
  WV.error,
  WV.slate,
];

const COLUMNS =
  "minmax(180px, 2fr) repeat(5, minmax(76px, 1fr)) minmax(64px, 0.8fr) minmax(76px, 0.9fr) minmax(64px, 0.8fr) minmax(130px, 1.4fr) minmax(64px, 0.8fr)";

// Below 1024px a server is a card: its name across the top, then each column
// as a label over its value, two to a line on a phone and four from 640px.
const TRACKS = columnStyle({
  base: "repeat(2, minmax(0, 1fr))",
  sm: "repeat(4, minmax(0, 1fr))",
  lg: COLUMNS,
});

/** A TV is wide enough for the table's columns only with some of them cut off. */
const TV_TRACKS = columnStyle("repeat(5, minmax(0, 1fr))");

const CELL = "truncate text-left font-wv-mono text-wv-secondary";

/** A value's column header, drawn over it only while the row is a card. */
function CardLabel({ children }: { children: string }) {
  return (
    <span
      className={cn(
        "mb-1 block truncate font-wv-title uppercase",
        onTv()
          ? "text-[11px] font-semibold tracking-[0.1em] text-wv-muted"
          : "text-[9.5px] tracking-[0.12em] text-wv-faint lg:hidden wv-touch:text-[11px] wv-touch:font-semibold wv-touch:tracking-[0.1em] wv-touch:text-wv-muted",
      )}
    >
      {children}
    </span>
  );
}

export function ProvidersDashboard() {
  const t = useTranslate();
  // A card for each server at every width, rather than a table from 1024px.
  const tv = onTv();
  const tracks = tv ? TV_TRACKS : TRACKS;
  const cell = cn(
    CELL,
    tv ? "text-[14px]" : "text-[12.5px] lg:text-right wv-touch:text-[13px]",
  );
  const { providers } = useNextData("providers");
  const now = useNow(60_000);
  const today = dayKey(now);
  const rangeState = useUsageRange(now);
  const { usage, isLoading, error } = useUsageHistory(
    PROVIDERS_USAGE_QUERY,
    rangeState.range,
    "SERVER",
  );

  const rows = useMemo(
    () => providerRows(providers, usage?.consumers ?? []),
    [providers, usage?.consumers],
  );
  const removed = (id: string) => t("next.providers.removed", { id });

  const secondsIntoToday = Math.max(0, (now - startOfDay(now)) / 1000);
  const series: ChartSeries[] = rows
    .filter((row) => row.usage !== null)
    .map((row, index) => {
      const values = averageDailySpeed(
        row.usage!.days,
        usage?.today ?? today,
        secondsIntoToday,
      );
      const last = values[values.length - 1] ?? 0;
      return {
        key: row.key,
        label: providerRowName(row, removed),
        color: SERIES_COLORS[index % SERIES_COLORS.length]!,
        values,
        value: formatRate(last),
      };
    });
  const chartDays = rows.find((row) => row.usage !== null)?.usage?.days ?? [];
  const xLabels = [
    chartDays[0],
    chartDays[Math.floor(chartDays.length / 2)],
    chartDays[chartDays.length - 1],
  ].map((at) => (at === undefined ? "" : dayText(t, at.day)));

  return (
    <>
      {error ? <DashboardSlot slot="status">{error}</DashboardSlot> : null}
      <div className="flex min-h-0 flex-1 flex-col overflow-y-auto bg-wv-list wv-touch:bg-transparent wv-touch:pb-4">
        <UsageRangeBar
          state={rangeState}
          rangeStart={usage?.rangeStart}
          rangeEnd={usage?.rangeEnd}
        />

        <section className="flex flex-none flex-col">
          <SectionHeader label={t("next.rail.providers")} sticky={false} />
          <div className="overflow-x-auto">
            <div className={tv ? undefined : "lg:min-w-[1182px]"}>
              {tv ? null : (
                <div
                  className={`${COLS_CLASS} hidden items-center gap-x-4 border-b border-wv-hairline px-4 py-2 text-[10.5px] uppercase tracking-[0.12em] text-wv-faint sm:px-6 lg:grid`}
                  style={tracks}
                >
                  <span>{t("next.providers.server")}</span>
                  <span className="text-right">
                    {t("next.usage.period.today")}
                  </span>
                  <span className="text-right">
                    {t("next.usage.period.week")}
                  </span>
                  <span className="text-right">
                    {t("next.usage.period.month")}
                  </span>
                  <span className="text-right">{t("next.usage.allTime")}</span>
                  <span className="text-right">{t("next.usage.inRange")}</span>
                  <span className="text-right">
                    {t("next.providers.found")}
                  </span>
                  <span className="text-right">
                    {t("next.monitoring.roundTrip")}
                  </span>
                  <span className="text-right">
                    {t("next.providers.inUse")}
                  </span>
                  <span className="text-right">
                    {t("next.providers.state")}
                  </span>
                  <span className="text-right">{t("next.providers.down")}</span>
                </div>
              )}
              {rows.map((row) => {
                const provider = row.provider;
                const totals = row.usage;
                const up = provider ? providerUp(provider) : false;
                const found = totals ? foundPercent(totals.range) : null;
                const since = provider?.stateSinceEpochMs ?? null;
                const sinceText =
                  since === null
                    ? null
                    : t("next.providers.since", {
                        time:
                          since >= startOfDay(now)
                            ? formatClock(since)
                            : formatDayClock(since),
                      });
                return (
                  <div
                    key={row.key}
                    className={`${COLS_CLASS} grid ${tv ? "items-start" : "items-center"} gap-x-4 gap-y-3 border-b border-wv-hairline px-4 py-3 hover:bg-wv-cell-hover sm:px-6 ${tv ? "" : "lg:gap-y-0"} wv-touch:mx-3 wv-touch:mb-2 wv-touch:rounded-wv-card wv-touch:border wv-touch:border-wv-card-edge wv-touch:bg-wv-card wv-touch:pt-[13px] wv-touch:pb-[15px] wv-touch:hover:bg-wv-card`}
                    style={tracks}
                  >
                    <span
                      className={`col-span-full flex min-w-0 items-center gap-[9px] ${tv ? "" : "lg:col-span-1"}`}
                    >
                      <Square
                        color={
                          provider === null
                            ? WV.muted
                            : up
                              ? WV.accent
                              : WV.warn
                        }
                      />
                      <span
                        className={`truncate font-wv-mono ${tv ? "text-[15px] font-medium" : "text-[12.5px] wv-touch:text-[15px] wv-touch:font-medium"} ${provider === null ? "text-wv-muted" : "text-wv-fg"}`}
                      >
                        {providerRowName(row, removed)}
                      </span>
                    </span>
                    <span className={cell}>
                      <CardLabel>{t("next.usage.period.today")}</CardLabel>
                      {totals ? formatSize(totals.today.bytes) : EM_DASH}
                    </span>
                    <span className={cell}>
                      <CardLabel>{t("next.usage.period.week")}</CardLabel>
                      {totals ? formatSize(totals.week.bytes) : EM_DASH}
                    </span>
                    <span className={cell}>
                      <CardLabel>{t("next.usage.period.month")}</CardLabel>
                      {totals ? formatSize(totals.month.bytes) : EM_DASH}
                    </span>
                    <span className={cell}>
                      <CardLabel>{t("next.usage.allTime")}</CardLabel>
                      {totals ? formatSize(totals.allTime.bytes) : EM_DASH}
                    </span>
                    <span className={`${cell} text-wv-fg`}>
                      <CardLabel>{t("next.usage.inRange")}</CardLabel>
                      {totals ? formatSize(totals.range.bytes) : EM_DASH}
                    </span>
                    <span className={cell}>
                      <CardLabel>{t("next.providers.found")}</CardLabel>
                      {found === null ? EM_DASH : `${found.toFixed(1)}%`}
                    </span>
                    <span className={cell}>
                      <CardLabel>{t("next.monitoring.roundTrip")}</CardLabel>
                      {provider
                        ? formatLatency(provider.measuredLatencyMs)
                        : EM_DASH}
                    </span>
                    <span className={cell}>
                      <CardLabel>{t("next.providers.inUse")}</CardLabel>
                      {provider
                        ? `${provider.connectionsActive} / ${provider.connectionsConfigured}`
                        : EM_DASH}
                    </span>
                    <span
                      className={`${cell} ${provider && !up ? "text-wv-warn" : ""}`}
                      title={sinceText ?? undefined}
                    >
                      <CardLabel>{t("next.providers.state")}</CardLabel>
                      {provider
                        ? providerStateLabel(t, provider.state)
                        : EM_DASH}
                      {sinceText ? (
                        <span className="block text-[11px] text-wv-muted">
                          {sinceText}
                        </span>
                      ) : null}
                    </span>
                    <span className={cell}>
                      <CardLabel>{t("next.providers.down")}</CardLabel>
                      {totals
                        ? formatDuration(totals.range.downSeconds)
                        : EM_DASH}
                    </span>
                  </div>
                );
              })}
            </div>
          </div>
        </section>

        <section className="flex flex-none flex-col">
          <Chart
            title={t("next.providers.speed")}
            series={series}
            xLabels={xLabels}
            formatValue={formatRate}
            loading={isLoading}
          />
        </section>
      </div>
    </>
  );
}
