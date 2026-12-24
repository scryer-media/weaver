// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { Eyebrow, Pie } from "./chrome";
import { PathText } from "./PathText";
import {
  mountUsedPercent,
  storageMounts,
  type StorageCapacityCaveat,
  type StorageMount,
  type StorageVolume,
} from "../data/storage-mounts";
import { usageColor, WV } from "../data/palette";
import { formatSize } from "../data/format";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";

export { mountUsedPercent, storageMounts };
export type { StorageCapacityCaveat, StorageMount, StorageVolume };

/**
 * Every volume weaver writes to, and how full each one is.
 *
 * This replaced a menu that made you pick one path to look at: the question
 * "am I about to run out of room" is about all of them at once, and a disk you
 * have to go looking for is a disk you find out about too late.
 *
 * `stack` is the rail's column; `row` is the header strip.
 */
/**
 * One volume's pie and the two lines beside it: what it is, then how full.
 *
 * The same piece wherever a disk is shown, so a 70% disk reads the same on
 * Downloads, Completed and System info.
 */
export function StorageUsage({
  label,
  title,
  capacity,
  error,
  caveat = null,
  size = 46,
  wrap = false,
  className,
}: {
  label: string;
  /** Hover text for the label, when it stands for more than it says. */
  title?: string;
  capacity: StorageVolume["capacity"];
  error: string | null;
  /** Why the figures may be another disk's; said under them when set. */
  caveat?: StorageCapacityCaveat | null;
  size?: number;
  /** Wrap a long label rather than cut it off, for a grid cell with room below. */
  wrap?: boolean;
  className?: string;
}) {
  const t = useTranslate();
  const percent =
    capacity && capacity.totalBytes > 0
      ? (capacity.usedBytes / capacity.totalBytes) * 100
      : 0;
  return (
    <div className={cn("flex min-w-0 items-center gap-2.5", className)}>
      <Pie
        percent={percent}
        color={capacity ? usageColor(percent) : WV.inert}
        size={size}
      />
      <div className="min-w-0">
        <div
          className={cn(
            "font-wv-mono text-[11px] text-wv-tertiary",
            wrap ? "[overflow-wrap:anywhere]" : "truncate",
          )}
          title={title}
        >
          {wrap ? <PathText path={label} /> : label}
        </div>
        <div
          className="truncate text-[11px] text-wv-muted"
          title={capacity ? undefined : (error ?? undefined)}
        >
          {capacity
            ? t("next.storage.usage", {
                percent: Math.round(percent),
                free: formatSize(capacity.freeBytes),
              })
            : (error ?? t("next.storage.noCapacity"))}
        </div>
        {capacity && caveat ? (
          <div
            className={cn(
              "text-[11px] text-wv-warn",
              wrap ? "[overflow-wrap:anywhere]" : "truncate",
            )}
            title={t(CAVEAT_DETAIL[caveat])}
            data-testid="storage-capacity-caveat"
          >
            {t(CAVEAT_NOTE[caveat])}
          </div>
        ) : null}
      </div>
    </div>
  );
}

/** The line said under figures the daemon doubts, and what it means in full. */
export const CAVEAT_NOTE: Record<StorageCapacityCaveat, string> = {
  DOCKER_DESKTOP_FILE_SHARE: "next.storage.caveat.dockerDesktop",
};
const CAVEAT_DETAIL: Record<StorageCapacityCaveat, string> = {
  DOCKER_DESKTOP_FILE_SHARE: "next.storage.caveat.dockerDesktopDetail",
};

export function StorageMounts({
  volumes,
  layout = "row",
  className,
}: {
  volumes: readonly StorageVolume[];
  layout?: "row" | "stack";
  className?: string;
}) {
  const t = useTranslate();
  const mounts = storageMounts(volumes);
  const stacked = layout === "stack";

  if (mounts.length === 0) {
    return (
      <div className={cn("min-w-0", className)}>
        {stacked ? null : (
          <Eyebrow tone="rail">{t("next.storage.title")}</Eyebrow>
        )}
        <div className="mt-1.5 text-[12px] text-wv-muted">
          {t("next.storage.noneConfigured")}
        </div>
      </div>
    );
  }

  return (
    <div className={cn("min-w-0", className)}>
      {stacked ? null : (
        <Eyebrow tone="rail">{t("next.storage.title")}</Eyebrow>
      )}
      <div
        className={cn(
          "min-w-0",
          stacked
            ? "flex flex-col gap-3"
            : "mt-2 grid grid-cols-[repeat(auto-fill,minmax(min(100%,22rem),1fr))] items-center gap-x-7 gap-y-3",
        )}
      >
        {mounts.map((mount) => (
          <StorageUsage
            key={mount.key}
            label={mount.label}
            title={mount.paths.join("\n")}
            capacity={mount.capacity}
            error={mount.error}
            caveat={mount.caveat}
            size={stacked ? 34 : 46}
            wrap={!stacked}
          />
        ))}
      </div>
    </div>
  );
}
