// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { memo, useEffect, useRef, useState, type ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { usePageVisible } from "@/lib/page-visible";
import { cn } from "@/lib/utils";
import { Bar, Square } from "../../components/chrome";
import { Card, GroupHeading, MiddleCut } from "../../components/cards";
import {
  CAVEAT_NOTE,
  storageMounts,
  type StorageVolume,
} from "../../components/storage";
import { formatSize, splitSpeed } from "../../data/format";
import type { ProviderHealth } from "../../data/next-data";
import { usageColor, WV } from "../../data/palette";
import { providerActivityLabel } from "../../data/provider-activity";
import { providersByActivity } from "../../shell/rail-blocks";

/** How often the speed trail takes a reading, and how many it keeps: a minute. */
const TRAIL_STEP_MS = 2000;
const TRAIL_LENGTH = 30;

/**
 * The last minute of download speed, one reading per step, taken from the
 * live figure the page already holds. It starts empty, and takes no
 * readings while the tab is hidden.
 */
function useSpeedTrail(speed: number): readonly number[] {
  const latest = useRef(speed);
  latest.current = speed;
  const visible = usePageVisible();
  const [trail, setTrail] = useState<readonly number[]>([]);
  useEffect(() => {
    if (!visible) return;
    const take = () =>
      setTrail((current) => [...current, latest.current].slice(-TRAIL_LENGTH));
    take();
    const timer = window.setInterval(take, TRAIL_STEP_MS);
    return () => window.clearInterval(timer);
  }, [visible]);
  return trail;
}

const TONE_COLOR = {
  accent: WV.accent,
  warn: WV.warn,
  error: WV.error,
  inert: WV.idle,
} as const;

// A provider's or a disk's name with its figure at the end of the line. A
// long name keeps at least 12rem, and the figure moves under it to the right.
const NAME_ROW =
  "flex min-w-0 flex-wrap items-center gap-x-[10px] gap-y-1 font-wv-mono text-[15px] leading-5 font-medium";
const NAME = "flex min-w-0 grow basis-48 items-center gap-[10px]";

export interface OverviewFigure {
  eyebrow: string;
  value: ReactNode;
  unit?: string;
  note?: ReactNode;
  valueClassName?: string;
}

/**
 * Monitoring's overview in the touch layout: the speed with its last minute,
 * the day's figures, each provider's connections, the disks and the last
 * 30 days, each a card. Given 54rem or more, the speed and the day's figures
 * take the left column and the rest the right.
 */
export const OverviewCards = memo(function OverviewCards({
  speed,
  speedNote,
  figures,
  providers,
  providersAside,
  now,
  last30,
  volumes,
}: {
  speed: number;
  /** The peak and the limit, beside the speed. */
  speedNote: string;
  figures: readonly OverviewFigure[];
  providers: readonly ProviderHealth[];
  providersAside: string;
  now: number;
  last30: { aside: string; chart: ReactNode };
  volumes: readonly StorageVolume[];
}) {
  const t = useTranslate();
  const trail = useSpeedTrail(speed);
  const shown = splitSpeed(speed);
  const tallest = Math.max(1, ...trail);
  const mounts = storageMounts(volumes);
  return (
    <div className="@container flex-none pt-1 pb-4">
      <div className="flex flex-col @min-[54rem]:grid @min-[54rem]:grid-cols-[minmax(0,1.55fr)_minmax(0,1fr)] @min-[54rem]:items-start @min-[54rem]:px-3">
        <div className="flex flex-col @min-[54rem]:pt-[30px]">
          <Card className="px-4 pt-4 pb-[14px] @min-[54rem]:px-[18px] @min-[54rem]:pt-[18px] @min-[54rem]:pb-4">
            <div className="flex items-baseline gap-3">
              <div className="font-wv-mono text-[36px] leading-[40px] font-semibold tracking-[-0.03em] whitespace-nowrap @min-[54rem]:text-[44px] @min-[54rem]:leading-[46px]">
                {shown.value}
                <span className="ml-2 text-[15px] font-normal tracking-normal text-wv-muted @min-[54rem]:text-[16px]">
                  {shown.unit}
                </span>
              </div>
              <span className="ml-auto min-w-0 text-right font-wv-mono text-[13px] leading-[22px] text-wv-muted">
                {speedNote}
              </span>
            </div>
            <div
              role="img"
              aria-label={t("next.overview.speedTrail")}
              className="mt-[14px] flex h-[92px] items-end gap-[2px] border-b border-wv-control @min-[54rem]:mt-[18px] @min-[54rem]:h-[260px] @min-[54rem]:gap-[3px]"
            >
              {Array.from({ length: TRAIL_LENGTH }, (_, index) => {
                const value = trail[index - (TRAIL_LENGTH - trail.length)];
                return (
                  <div
                    key={index}
                    className="min-w-0 flex-1"
                    style={{
                      height:
                        value === undefined
                          ? 0
                          : `${Math.max(value > 0 ? 2 : 0, (value / tallest) * 100)}%`,
                      backgroundColor: WV.accent,
                    }}
                  />
                );
              })}
            </div>
            <div className="mt-2 flex justify-between font-wv-mono text-[12px] leading-4 text-wv-muted">
              <span>{t("next.overview.minuteAgo")}</span>
              <span>{t("next.timeline.now")}</span>
            </div>
          </Card>

          <Card className="mt-2 grid grid-cols-2">
            {figures.map((figure, index) => (
              <div
                key={figure.eyebrow}
                className={cn(
                  "min-w-0 px-4 pt-[14px] pb-[15px]",
                  index % 2 === 1 && "border-l border-wv-card-line",
                  index >= 2 && "border-t border-wv-card-line",
                )}
              >
                <div className="font-wv-title text-[11px] leading-[14px] font-semibold tracking-[0.1em] text-wv-muted uppercase">
                  {figure.eyebrow}
                </div>
                <div
                  className={cn(
                    "mt-[7px] font-wv-mono text-[21px] leading-[25px] font-semibold tracking-[-0.01em] [overflow-wrap:anywhere]",
                    figure.valueClassName,
                  )}
                >
                  {figure.value}
                  {figure.unit === undefined ? null : (
                    <span className="ml-[6px] text-[13px] font-normal tracking-normal text-wv-muted">
                      {figure.unit}
                    </span>
                  )}
                </div>
                {figure.note === undefined ? null : (
                  <div className="wv-tap-kids mt-1 font-wv-mono text-[12px] leading-[17px] [overflow-wrap:anywhere] text-wv-muted">
                    {figure.note}
                  </div>
                )}
              </div>
            ))}
          </Card>
        </div>

        <div className="flex flex-col @min-[54rem]:-ml-4">
          {providers.length === 0 ? null : (
            <>
              <GroupHeading aside={providersAside}>
                {t("next.rail.providers")}
              </GroupHeading>
              <Card>
                {providersByActivity(providers).map((provider, index) => {
                  const activity = providerActivityLabel(provider, t, now);
                  const max =
                    provider.connectionsMax || provider.connectionsConfigured;
                  const share = (count: number) =>
                    max ? (count / max) * 100 : 0;
                  const tone = TONE_COLOR[activity.tone];
                  // A working server shows its counts; any other leads with
                  // the word for its state, and the counts follow.
                  const working = activity.tone === "accent";
                  return (
                    <div
                      key={`${provider.host}:${provider.port}`}
                      className={cn(
                        "flex flex-col gap-[10px] px-4 pt-[13px] pb-[15px]",
                        index > 0 && "border-t border-wv-card-line",
                      )}
                    >
                      <div className={NAME_ROW}>
                        <span className={NAME}>
                          <Square color={tone} size={8} />
                          <span className="min-w-0 truncate">
                            {provider.host}
                          </span>
                        </span>
                        <span
                          className="ml-auto flex-none text-[13px] leading-[18px] font-normal text-wv-muted"
                          style={working ? undefined : { color: tone }}
                        >
                          {working ? activity.fraction : activity.word}
                        </span>
                      </div>
                      <div className="relative">
                        <Bar
                          percent={share(provider.connectionsOpen)}
                          color={WV.green}
                          height={10}
                          live
                        />
                        <Bar
                          percent={share(provider.connectionsBusy)}
                          color={WV.info}
                          height={10}
                          live
                          className="absolute inset-0"
                          style={{ backgroundImage: "none" }}
                        />
                      </div>
                      {working ? null : (
                        <div className="font-wv-mono text-[12px] leading-4 text-wv-muted">
                          {activity.fraction}
                        </div>
                      )}
                      {activity.cause ? (
                        <div
                          className="font-wv-mono text-[12px] leading-4"
                          style={{ color: tone }}
                        >
                          {activity.cause}
                        </div>
                      ) : null}
                    </div>
                  );
                })}
              </Card>
            </>
          )}

          <GroupHeading>{t("next.storage.title")}</GroupHeading>
          <Card>
            {mounts.length === 0 ? (
              <div className="px-4 py-[14px] text-[13px] text-wv-muted">
                {t("next.storage.noneConfigured")}
              </div>
            ) : (
              mounts.map((mount, index) => {
                const percent =
                  mount.capacity && mount.capacity.totalBytes > 0
                    ? (mount.capacity.usedBytes / mount.capacity.totalBytes) *
                      100
                    : 0;
                const color = mount.capacity ? usageColor(percent) : WV.inert;
                return (
                  <div
                    key={mount.key}
                    title={mount.paths.join("\n")}
                    className={cn(
                      "flex flex-col gap-[10px] px-4 pt-[13px] pb-[15px]",
                      index > 0 && "border-t border-wv-card-line",
                    )}
                  >
                    <div className={NAME_ROW}>
                      <span className={NAME}>
                        <Square color={color} size={8} />
                        <MiddleCut path={mount.label} />
                      </span>
                      <span className="ml-auto flex-none text-[13px] leading-[18px] font-normal text-wv-muted">
                        {mount.capacity
                          ? t("next.storage.usage", {
                              percent: Math.round(percent),
                              free: formatSize(mount.capacity.freeBytes),
                            })
                          : null}
                      </span>
                    </div>
                    {mount.capacity ? (
                      <Bar
                        percent={percent}
                        color={color}
                        height={10}
                        label={mount.label}
                      />
                    ) : (
                      <div className="text-[12.5px] leading-[18px] text-wv-error-text">
                        {mount.error ?? t("next.storage.noCapacity")}
                      </div>
                    )}
                    {mount.capacity && mount.caveat ? (
                      <div
                        data-testid="storage-capacity-caveat"
                        className="text-[12.5px] leading-[18px] text-wv-warn"
                      >
                        {t(CAVEAT_NOTE[mount.caveat])}
                      </div>
                    ) : null}
                  </div>
                );
              })
            )}
          </Card>
          <GroupHeading aside={last30.aside}>
            {t("next.overview.last30")}
          </GroupHeading>
          <Card>{last30.chart}</Card>
        </div>
      </div>
    </div>
  );
});
