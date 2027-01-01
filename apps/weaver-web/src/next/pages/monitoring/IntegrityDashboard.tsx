// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { EmptyState, MetricCell, SectionHeader } from "../../components/chrome";
import { StatRow } from "../../components/cards";
import { columnStyle } from "../../components/columns";
import { useTouchLayout } from "../../components/use-touch-layout";
import { useNow } from "../../data/clock";
import {
  averageSeconds,
  dailyRepairShare,
  percentOf,
  stagesInOrder,
  type FailureGroup,
  type JobStage,
} from "../../data/dashboards";
import {
  EM_DASH,
  formatCount,
  formatDuration,
  formatSize,
} from "../../data/format";
import { knownLabel } from "../../i18n/labels";
import { WV } from "../../data/palette";
import { DailyBars } from "./DailyBars";
import { DashboardSlot } from "./shell-slots";
import { UsageRangeBar, useUsageRange } from "./RangeBar";
import { useIntegrityHistory } from "./usage";

const CAUSE_LABELS: Record<FailureGroup, string> = {
  REPAIR: "next.integrity.cause.repair",
  PASSWORD: "next.integrity.cause.password",
  DISK_FULL: "next.integrity.cause.disk_full",
  UNPACK: "next.integrity.cause.unpack",
  MOVE: "next.integrity.cause.move",
  HEALTH: "next.integrity.cause.health",
  DUPLICATE: "next.integrity.cause.duplicate",
};

const STAGE_COLUMNS = "minmax(140px, 2fr) repeat(3, minmax(76px, 1fr))";

const cell = "truncate text-right font-wv-mono text-[12.5px] text-wv-secondary";

function causeLabel(t: Translate, cause: FailureGroup | null): string {
  return t(
    (cause !== null ? CAUSE_LABELS[cause] : undefined) ??
      "next.integrity.cause.other",
  );
}

const STAGE_LABELS: Record<JobStage, string> = {
  download: "next.integrity.stage.download",
  verify: "next.integrity.stage.verify",
  repair: "next.integrity.stage.repair",
  extract: "next.integrity.stage.extract",
  move: "next.integrity.stage.move",
  post_process: "next.integrity.stage.post_process",
};

function stageLabel(t: Translate, stage: string): string {
  return knownLabel(t, STAGE_LABELS, stage);
}

function percentText(value: number | null): string {
  return value === null ? EM_DASH : `${value.toFixed(1)}%`;
}

export function IntegrityDashboard() {
  const t = useTranslate();
  const touch = useTouchLayout();
  const now = useNow(60_000);
  const rangeState = useUsageRange(now);
  const { integrity, isLoading, error } = useIntegrityHistory(rangeState.range);

  const finished = integrity?.finished.range.events ?? 0;
  const repaired = integrity?.repaired.range.events ?? 0;
  const recovery = integrity?.recovery ?? {
    availableBytes: 0,
    fetchedBytes: 0,
  };
  const failures = [...(integrity?.failures ?? [])].sort(
    (left, right) => right.count - left.count,
  );
  const failed = failures.reduce((sum, failure) => sum + failure.count, 0);
  const stages = stagesInOrder(integrity?.stages ?? []).filter(
    (stage) => stage.range.events > 0,
  );
  const days = integrity?.finished.days ?? [];
  const shares = dailyRepairShare(days, integrity?.repaired.days ?? []);

  return (
    <>
      {error ? <DashboardSlot slot="status">{error}</DashboardSlot> : null}
      <div className="flex min-h-0 flex-1 flex-col overflow-y-auto bg-wv-list wv-touch:bg-transparent wv-touch:pb-4">
        <UsageRangeBar
          state={rangeState}
          rangeStart={integrity?.rangeStart}
          rangeEnd={integrity?.rangeEnd}
        />

        <div
          className="wv-cols wv-touch-card grid flex-none border-b border-wv-hairline bg-wv-app wv-touch:mt-1 wv-touch:[&>*]:border-r-0 wv-touch:[&>*:first-child]:border-t-0"
          style={columnStyle({
            base: "repeat(1, minmax(0, 1fr))",
            sm: "repeat(3, minmax(0, 1fr))",
          })}
        >
          <MetricCell
            eyebrow={t("next.integrity.repaired")}
            value={percentText(percentOf(repaired, finished))}
            note={t("next.integrity.ofJobs", {
              repaired: formatCount(repaired),
              finished: formatCount(finished),
            })}
          />
          <MetricCell
            eyebrow={t("next.integrity.recovery")}
            value={percentText(
              percentOf(recovery.fetchedBytes, recovery.availableBytes),
            )}
            note={t("next.integrity.recoveryOf", {
              fetched: formatSize(recovery.fetchedBytes),
              available: formatSize(recovery.availableBytes),
            })}
          />
          <MetricCell
            last
            eyebrow={t("next.integrity.failed")}
            value={formatCount(failed)}
            valueClassName={failed > 0 ? "text-wv-warn" : undefined}
            note={failures[0] ? causeLabel(t, failures[0].cause) : EM_DASH}
          />
        </div>

        <section className="flex flex-none flex-col">
          <SectionHeader
            label={t("next.integrity.repairsPerDay")}
            sticky={false}
          />
          {repaired === 0 ? (
            <EmptyState
              className="wv-touch-card wv-touch:py-[14px]"
              testId="integrity-no-repairs"
              title={t("next.integrity.noRepairs")}
              loading={isLoading}
            />
          ) : (
            <div className="wv-touch-card">
              <DailyBars
                days={days.map((day) => day.day)}
                series={[
                  {
                    label: t("next.integrity.repairsPerDay"),
                    color: WV.accent,
                    values: shares,
                  },
                ]}
                format={(value) => `${value.toFixed(1)}%`}
                label={t("next.integrity.repairsPerDay")}
              />
            </div>
          )}
        </section>

        <section className="flex flex-none flex-col">
          <SectionHeader label={t("next.integrity.causes")} sticky={false} />
          {failures.length === 0 ? (
            <EmptyState
              className="wv-touch-card wv-touch:py-[14px]"
              testId="integrity-no-failures"
              title={t("next.integrity.noFailures")}
              loading={isLoading}
            />
          ) : (
            <div className="wv-touch-card">
              {failures.map((failure) => (
                <div
                  key={failure.cause}
                  data-testid={`integrity-cause-${failure.cause?.toLowerCase() ?? "other"}`}
                  className="flex items-center justify-between gap-4 border-b border-wv-hairline px-4 py-3 sm:px-6"
                >
                  <span className="truncate text-[13px] text-wv-fg">
                    {causeLabel(t, failure.cause)}
                  </span>
                  <span className={cell}>{formatCount(failure.count)}</span>
                </div>
              ))}
            </div>
          )}
        </section>

        <section className="flex flex-none flex-col">
          <SectionHeader label={t("next.integrity.stages")} sticky={false} />
          {stages.length === 0 ? (
            <EmptyState
              className="wv-touch-card wv-touch:py-[14px]"
              testId="integrity-no-stages"
              title={t("next.integrity.noStages")}
              loading={isLoading}
            />
          ) : touch ? (
            <div className="wv-touch-card">
              {stages.map((stage) => (
                <StatRow
                  key={stage.id}
                  testId={`integrity-stage-${stage.id}`}
                  name={stageLabel(t, stage.id)}
                  stats={[
                    [t("next.integrity.runs"), formatCount(stage.range.events)],
                    [
                      t("next.integrity.average"),
                      formatDuration(averageSeconds(stage.range) ?? 0),
                    ],
                    [
                      t("next.integrity.total"),
                      formatDuration(stage.range.durationMs / 1000),
                    ],
                  ]}
                />
              ))}
            </div>
          ) : (
            <div className="overflow-x-auto">
              <div className="min-w-[440px]">
                <div
                  className="grid items-center gap-x-4 border-b border-wv-hairline px-4 py-2 text-[10.5px] uppercase tracking-[0.12em] text-wv-faint sm:px-6"
                  style={{ gridTemplateColumns: STAGE_COLUMNS }}
                >
                  <span>{t("next.integrity.stage")}</span>
                  <span className="text-right">{t("next.integrity.runs")}</span>
                  <span className="text-right">
                    {t("next.integrity.average")}
                  </span>
                  <span className="text-right">
                    {t("next.integrity.total")}
                  </span>
                </div>
                {stages.map((stage) => (
                  <div
                    key={stage.id}
                    data-testid={`integrity-stage-${stage.id}`}
                    className="grid items-center gap-x-4 border-b border-wv-hairline px-4 py-3 hover:bg-wv-cell-hover sm:px-6"
                    style={{ gridTemplateColumns: STAGE_COLUMNS }}
                  >
                    <span className="truncate text-[13px] text-wv-fg">
                      {stageLabel(t, stage.id)}
                    </span>
                    <span className={cell}>
                      {formatCount(stage.range.events)}
                    </span>
                    <span className={cell}>
                      {formatDuration(averageSeconds(stage.range) ?? 0)}
                    </span>
                    <span className={cell}>
                      {formatDuration(stage.range.durationMs / 1000)}
                    </span>
                  </div>
                ))}
              </div>
            </div>
          )}
        </section>
      </div>
    </>
  );
}
