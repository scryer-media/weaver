// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { memo, useContext, useEffect, useState } from "react";
import { useQuery } from "urql";
import { authHeaders } from "@/graphql/client";
import { SYSTEM_INFO_QUERY } from "@/graphql/queries";
import { copyText } from "@/lib/clipboard";
import { useTranslate } from "@/lib/context/translate-context";
import type { DecoderTier } from "@/lib/decoder-tier";
import {
  readDownloadErrorMessage,
  saveResponseAsDownload,
} from "@/lib/download";
import type { MetricsSnapshot } from "@/lib/metrics";
import { EmptyState, KeyValueRow } from "../components/chrome";
import { SectionGroup } from "../components/section-group";
import { MiddleCut } from "../components/cards";
import { useTouchLayout } from "../components/use-touch-layout";
import { PrimaryButton, SecondaryButton } from "../components/controls";
import { PhonePanel, PhoneRow } from "../components/phone-panel";
import {
  StorageUsage,
  type StorageCapacityCaveat,
} from "../components/storage";
import {
  EM_DASH,
  formatCount,
  formatDuration,
  formatRate,
  formatSize,
} from "../data/format";
import {
  MetricsSnapshotContext,
  useMetricsSnapshot,
} from "../data/use-metrics-series";
import { NextShell } from "../shell/NextShell";
import { AttentionBlock, UptimeBlock } from "../shell/rail-blocks";
import { ApplicationUpgradeSection } from "../features/ApplicationUpgradeSection";

interface DiskCapacity {
  totalBytes: number;
  usedBytes: number;
  freeBytes: number;
}

interface ConfiguredStorage {
  labels: string[];
  path: string;
  capacity: DiskCapacity | null;
  error: string | null;
  capacityCaveat: StorageCapacityCaveat | null;
}

type StorageKind = "SSD" | "PLATTER" | "NETWORK" | "UNKNOWN";

/** How a volume's kind reads, on the screen and in the report. */
const STORAGE_KIND_LABEL: Record<StorageKind, string> = {
  SSD: "ssd",
  PLATTER: "platter",
  NETWORK: "network",
  UNKNOWN: "unknown",
};

type StorageClass = "SSD" | "HDD" | "NETWORK" | "UNKNOWN";

const STORAGE_CLASS_LABEL: Record<StorageClass, string> = {
  SSD: "SSD",
  HDD: "HDD",
  NETWORK: "Network",
  UNKNOWN: "Unknown",
};

/** One volume as the operating system presents it, with its write rate when the page was fetched. */
interface VolumeWriteRate {
  label: string;
  storageKind: StorageKind;
  /** Bytes per second; null until the volume has been measured. */
  writeRateBytesPerSecond: number | null;
  throughputBytesPerSecond: number | null;
  bufferedBytes: number;
  /** The most that may wait for the volume; null until the volume has a limit. */
  bufferLimitBytes: number | null;
}

type KernelComponent =
  | "YENC_DECODE"
  | "YENC_CRC32"
  | "PAR2_REPAIR"
  | "PAR2_MD5"
  | "PAR2_CRC32"
  | "RAR_RECOVERY"
  | "RAR_CRC32"
  | "RAR_SHA1"
  | "RAR_AES";

interface KernelSelection {
  component: KernelComponent;
  library: string;
  /** Every kernel the library can pick on this architecture, fastest first. */
  ladder: string[];
  kernel: string;
  /** The environment variable that moved the pick off what the CPU alone chose. */
  pinnedBy: string | null;
}

/** Translation keys for the screen; the report keeps its own English names. */
const KERNEL_LABEL: Record<KernelComponent, { key: string; report: string }> = {
  YENC_DECODE: { key: "next.system.kernel.yencDecode", report: "yEnc decode" },
  YENC_CRC32: { key: "next.system.kernel.yencCrc32", report: "Article CRC32" },
  PAR2_REPAIR: { key: "next.system.kernel.par2Repair", report: "PAR2 repair" },
  PAR2_MD5: { key: "next.system.kernel.par2Md5", report: "PAR2 MD5" },
  PAR2_CRC32: { key: "next.system.kernel.par2Crc32", report: "PAR2 CRC32" },
  RAR_RECOVERY: {
    key: "next.system.kernel.rarRecovery",
    report: "RAR5 recovery records",
  },
  RAR_CRC32: { key: "next.system.kernel.rarCrc32", report: "RAR CRC32" },
  RAR_SHA1: { key: "next.system.kernel.rarSha1", report: "RAR SHA-1" },
  RAR_AES: { key: "next.system.kernel.rarAes", report: "RAR decryption" },
};

interface SystemInfo {
  version: string;
  uptimeSeconds: number;
  deployment: "NATIVE" | "DOCKER" | "CONTAINER";
  operatingSystem: "LINUX" | "MACOS" | "WINDOWS" | "UNKNOWN";
  architecture: string;
  databaseEngine: "SQLITE" | "POSTGRES";
  compute: {
    physicalCores: number;
    logicalCores: number;
    cgroupLimit: number | null;
    decoderTier: DecoderTier;
    simdFeatures: string[];
    kernels: KernelSelection[];
  };
  memory: {
    totalBytes: number;
    availableAtStartupBytes: number;
    cgroupLimitBytes: number | null;
    effectiveLimitBytes: number;
  };
  primaryStorage: {
    storageClass: StorageClass;
    filesystem: string;
    startupRandomReadIops: number;
  };
  volumes: VolumeWriteRate[];
  configuredStorage: ConfiguredStorage[];
}

/** GraphQL enums arrive SCREAMING_CASE; the design sets them in sentence case. */
function enumLabel(value: string): string {
  if (!value) return EM_DASH;
  return value.charAt(0) + value.slice(1).toLowerCase().replace(/_/g, " ");
}

/**
 * The bug-report text. It stays in English whatever the interface language: it
 * is read by whoever triages the report, not by the person who copied it.
 */
function reportText(
  info: SystemInfo,
  cacheBytes: number,
  cacheLimit: number,
): string {
  const cacheInUse =
    cacheLimit > 0
      ? `${formatSize(cacheBytes)} of ${formatSize(cacheLimit)}`
      : formatSize(cacheBytes);
  const lines = [
    `Weaver ${info.version}`,
    `Deployment: ${enumLabel(info.deployment)} · ${info.architecture}`,
    `Operating system: ${enumLabel(info.operatingSystem)}`,
    `Database: ${enumLabel(info.databaseEngine)}`,
    `Uptime: ${formatDuration(info.uptimeSeconds)}`,
    `Decoder tier: ${info.compute.decoderTier}`,
    `SIMD: ${info.compute.simdFeatures.join(", ") || "none detected"}`,
    `Cores: ${info.compute.physicalCores} physical · ${info.compute.logicalCores} logical`,
    `CPU quota: ${info.compute.cgroupLimit == null ? "not limited" : String(info.compute.cgroupLimit)}`,
    `Memory: ${formatSize(info.memory.totalBytes)} total · ${formatSize(info.memory.availableAtStartupBytes)} free at startup`,
    `Container memory limit: ${info.memory.cgroupLimitBytes == null ? "not limited" : formatSize(info.memory.cgroupLimitBytes)}`,
    `Article cache in use: ${cacheInUse}`,
    `Primary storage: ${info.primaryStorage.filesystem} · ${STORAGE_CLASS_LABEL[info.primaryStorage.storageClass]} · ${formatCount(info.primaryStorage.startupRandomReadIops)} IOPS`,
    // A volume's label is a path, so the report leaves it out.
    ...info.volumes.map(
      (volume, index) =>
        `Volume ${index + 1}: ${STORAGE_KIND_LABEL[volume.storageKind]} · ${
          volume.writeRateBytesPerSecond == null
            ? "write rate not measured"
            : `takes ${formatRate(volume.writeRateBytesPerSecond)}`
        } · ${
          volume.throughputBytesPerSecond == null
            ? "not writing"
            : `writing ${formatRate(volume.throughputBytesPerSecond)}`
        } · ${formatSize(volume.bufferedBytes)}${
          volume.bufferLimitBytes == null
            ? ""
            : ` of ${formatSize(volume.bufferLimitBytes)}`
        } buffered`,
    ),
    ...info.compute.kernels.map((entry) => {
      const pin = entry.pinnedBy ? `, pinned by ${entry.pinnedBy}` : "";
      return `Kernel · ${KERNEL_LABEL[entry.component]?.report ?? entry.component}: ${entry.kernel} (${entry.library}${pin})`;
    }),
  ];
  // Paths are deliberately omitted — the on-screen section says as much, and a
  // report pasted into a public tracker should not carry someone's library
  // layout.
  return lines.join("\n");
}

/**
 * One library's dispatch: what it runs, and where that sits on the ladder it
 * climbs down from. Rungs above the selected one are faster kernels this host
 * lacks the instructions for (or that a variable switched off); rungs below are
 * what it would fall back to.
 */
function KernelRow({ entry }: { entry: KernelSelection }) {
  const t = useTranslate();
  const label = KERNEL_LABEL[entry.component];
  const selected = entry.ladder.indexOf(entry.kernel);
  return (
    <div className="grid grid-cols-[minmax(0,max-content)_minmax(0,1fr)] items-baseline gap-x-6 gap-y-1 border-b border-wv-hairline px-4 sm:px-6 py-[11px] hover:bg-wv-cell-hover">
      <span className="text-[13px] text-wv-muted">
        {label ? t(label.key) : entry.component}
      </span>
      <span className="justify-self-end text-right font-wv-mono text-[12.5px] text-wv-fg">
        {entry.kernel}
      </span>
      <span className="font-wv-mono text-[11px] text-wv-faint">
        {entry.library}
      </span>
      {entry.ladder.length > 1 ? (
        <ol
          aria-label={t("next.system.kernelLadder")}
          className="flex flex-wrap justify-end gap-x-1.5 gap-y-0.5 text-right font-wv-mono text-[11px]"
        >
          {entry.ladder.map((rung, index) => (
            <li
              key={rung}
              aria-current={index === selected ? "true" : undefined}
              className={
                index === selected
                  ? "text-wv-accent"
                  : index < selected
                    ? "text-wv-disabled"
                    : "text-wv-faint"
              }
            >
              {index > 0 ? (
                <span className="mr-1.5 text-wv-disabled">›</span>
              ) : null}
              {rung}
            </li>
          ))}
        </ol>
      ) : (
        <span />
      )}
      {entry.pinnedBy ? (
        <span className="col-start-2 justify-self-end font-wv-mono text-[11px] text-wv-warn">
          {t("next.system.kernelPinned", { variable: entry.pinnedBy })}
        </span>
      ) : null}
    </div>
  );
}

/**
 * System info.
 *
 * Dense key/value sections, one row per fact, exactly as the handoff draws it;
 * the values are weaver's own `systemInfo` payload with nothing added.
 */
export function SystemInfoPage() {
  const t = useTranslate();
  const touch = useTouchLayout();
  const [{ data, error }] = useQuery<{ systemInfo: SystemInfo }>({
    query: SYSTEM_INFO_QUERY,
    requestPolicy: "cache-and-network",
  });
  const metrics = useMetricsSnapshot();
  const [copied, setCopied] = useState(false);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<string | null>(null);
  const [collectedAt] = useState(() => new Date());

  useEffect(() => {
    if (!copied) {
      return;
    }
    const timer = window.setTimeout(() => setCopied(false), 2_000);
    return () => window.clearTimeout(timer);
  }, [copied]);

  const info = data?.systemInfo;

  // Streamed straight off the endpoint: collection holds the request open for
  // the gap between two metrics samples, so the button stays busy throughout.
  async function downloadDiagnostics() {
    setBusy(true);
    setFailure(null);
    const failed = await saveDiagnostics(() =>
      t("systemInfo.diagnosticsFailed"),
    );
    if (failed !== null) {
      setFailure(failed);
    }
    setBusy(false);
  }

  return (
    <MetricsSnapshotContext value={metrics}>
      <NextShell
        title={t("next.nav.systemInfo")}
        controls={
          <>
            <CopyReportButton
              info={info}
              copied={copied}
              onCopied={() => setCopied(true)}
              onFailed={() => setFailure(t("next.system.copyFailed"))}
            />
            <PrimaryButton
              icon="downloadFile"
              disabled={busy}
              onClick={() => void downloadDiagnostics()}
            >
              {busy
                ? t("next.system.collecting")
                : t("next.system.downloadDiagnostics")}
            </PrimaryButton>
          </>
        }
        controlsFlyout={{
          // Both stay open on a tap, so the row can say it copied or is
          // still collecting.
          content: () => (
            <PhonePanel>
              <CopyReportButton
                phone
                info={info}
                copied={copied}
                onCopied={() => setCopied(true)}
                onFailed={() => setFailure(t("next.system.copyFailed"))}
              />
              <PhoneRow
                icon="downloadFile"
                disabled={busy}
                onClick={() => void downloadDiagnostics()}
                label={
                  busy
                    ? t("next.system.collecting")
                    : t("next.system.downloadDiagnostics")
                }
              />
              {failure === null ? null : (
                <span
                  role="alert"
                  className="font-wv-mono text-[12px] text-wv-error"
                >
                  {failure}
                </span>
              )}
            </PhonePanel>
          ),
        }}
        railMiddle={<AttentionBlock />}
        railFooter={<UptimeBlock />}
        statusRight={
          failure ??
          t("next.system.collectedAt", {
            time: collectedAt.toLocaleTimeString([], { hour12: false }),
          })
        }
      >
        <div className="flex min-h-0 flex-1 flex-col overflow-y-auto bg-wv-list">
          {!info ? (
            <EmptyState
              loading={!error}
              title={
                error ? t("next.system.unavailable") : t("next.common.loading")
              }
              body={error ? error.message : undefined}
            />
          ) : (
            <>
              <SectionGroup
                label={t("next.system.software")}
                note={t("next.system.softwareNote", {
                  version: info.version,
                  uptime: formatDuration(info.uptimeSeconds),
                })}
              >
                <KeyValueRow
                  label={t("next.system.version")}
                  value={info.version}
                />
                <KeyValueRow
                  label={t("next.system.deployment")}
                  value={`${enumLabel(info.deployment)} · ${info.architecture}`}
                />
                <KeyValueRow
                  label={t("next.system.operatingSystem")}
                  value={enumLabel(info.operatingSystem)}
                />
                <KeyValueRow
                  label={t("next.system.database")}
                  value={enumLabel(info.databaseEngine)}
                />
                <KeyValueRow
                  label={t("next.rail.uptime")}
                  value={formatDuration(info.uptimeSeconds)}
                />
              </SectionGroup>

              <ApplicationUpgradeSection />

              <SectionGroup label={t("next.system.compute")}>
                <KeyValueRow
                  label={t("next.system.decoderTier")}
                  value={info.compute.decoderTier}
                />
                <KeyValueRow
                  label={t("next.system.simd")}
                  value={
                    info.compute.simdFeatures.join(", ") ||
                    t("next.system.noneDetected")
                  }
                />
                <KeyValueRow
                  label={t("next.system.cores")}
                  value={t("next.system.coresValue", {
                    physical: info.compute.physicalCores,
                    logical: info.compute.logicalCores,
                  })}
                />
                <KeyValueRow
                  label={t("next.system.cpuQuota")}
                  value={
                    info.compute.cgroupLimit == null
                      ? t("next.system.notLimited")
                      : String(info.compute.cgroupLimit)
                  }
                />
              </SectionGroup>

              {info.compute.kernels.length > 0 ? (
                <SectionGroup label={t("next.system.kernels")}>
                  {info.compute.kernels.map((entry) => (
                    <KernelRow key={entry.component} entry={entry} />
                  ))}
                </SectionGroup>
              ) : null}

              <SectionGroup label={t("next.system.memory")}>
                <KeyValueRow
                  label={t("next.system.totalMemory")}
                  value={formatSize(info.memory.totalBytes)}
                />
                <KeyValueRow
                  label={t("next.system.availableAtStartup")}
                  value={formatSize(info.memory.availableAtStartupBytes)}
                />
                <KeyValueRow
                  label={t("next.system.containerLimit")}
                  value={
                    info.memory.cgroupLimitBytes == null
                      ? t("next.system.notLimited")
                      : formatSize(info.memory.cgroupLimitBytes)
                  }
                />
                <KeyValueRow
                  label={t("next.system.effectiveLimit")}
                  value={formatSize(info.memory.effectiveLimitBytes)}
                />
                <ArticleCacheRow />
              </SectionGroup>

              <SectionGroup label={t("next.system.primaryStorage")}>
                <KeyValueRow
                  label={t("next.system.filesystem")}
                  value={info.primaryStorage.filesystem}
                />
                <KeyValueRow
                  label={t("next.system.storageClass")}
                  value={STORAGE_CLASS_LABEL[info.primaryStorage.storageClass]}
                />
                <KeyValueRow
                  label={t("next.system.randomRead")}
                  value={`${formatCount(info.primaryStorage.startupRandomReadIops)} IOPS`}
                />
              </SectionGroup>

              <SectionGroup label={t("next.system.volumes")}>
                {info.volumes.length === 0 ? (
                  <div className="px-4 sm:px-6 py-5 text-[13px] text-wv-muted">
                    {t("next.system.noVolumes")}
                  </div>
                ) : (
                  info.volumes.map((volume, index) => (
                    <KeyValueRow
                      key={`${index}:${volume.label}`}
                      label={
                        <span
                          title={volume.label}
                          className="font-wv-mono text-[12px]"
                        >
                          {volume.label || t("next.system.storageFallback")}
                        </span>
                      }
                      value={[
                        STORAGE_KIND_LABEL[volume.storageKind],
                        volume.writeRateBytesPerSecond == null
                          ? t("next.system.volumeNotMeasured")
                          : t("next.system.volumeTakes", {
                              rate: formatRate(volume.writeRateBytesPerSecond),
                            }),
                        volume.throughputBytesPerSecond == null
                          ? t("next.system.volumeNotWriting")
                          : t("next.system.volumeWriting", {
                              rate: formatRate(volume.throughputBytesPerSecond),
                            }),
                        volume.bufferLimitBytes == null
                          ? t("next.system.volumeBuffered", {
                              size: formatSize(volume.bufferedBytes),
                            })
                          : t("next.system.volumeBufferedOf", {
                              size: formatSize(volume.bufferedBytes),
                              limit: formatSize(volume.bufferLimitBytes),
                            }),
                      ].join(" · ")}
                    />
                  ))
                )}
              </SectionGroup>

              <SectionGroup label={t("next.system.configuredStorage")}>
                {info.configuredStorage.length === 0 ? (
                  <div className="px-4 sm:px-6 py-5 text-[13px] text-wv-muted">
                    {t("next.system.noStorage")}
                  </div>
                ) : (
                  info.configuredStorage.map((volume) => (
                    <div
                      key={volume.path}
                      className="flex flex-wrap items-center gap-x-5 gap-y-3 border-b border-wv-hairline px-4 sm:px-6 py-[13px] hover:bg-wv-cell-hover"
                    >
                      <div className="flex min-w-0 flex-[1_1_260px] flex-col gap-1">
                        <span className="truncate text-[13.5px] font-medium tracking-[-0.005em] text-wv-fg">
                          {volume.labels.join(" · ") ||
                            t("next.system.storageFallback")}
                        </span>
                        {touch ? (
                          <MiddleCut
                            path={volume.path}
                            className="font-wv-mono text-[11.5px] text-wv-faint"
                          />
                        ) : (
                          <span
                            title={volume.path}
                            className="truncate font-wv-mono text-[11.5px] text-wv-faint"
                          >
                            {volume.path}
                          </span>
                        )}
                      </div>
                      <StorageUsage
                        label={
                          volume.capacity
                            ? t("next.system.usedOf", {
                                used: formatSize(volume.capacity.usedBytes),
                                total: formatSize(volume.capacity.totalBytes),
                              })
                            : EM_DASH
                        }
                        capacity={volume.capacity}
                        error={volume.error}
                        caveat={volume.capacityCaveat}
                        wrap
                        className="ml-auto w-[260px] max-w-full"
                      />
                    </div>
                  ))
                )}
              </SectionGroup>
            </>
          )}
        </div>
      </NextShell>
    </MetricsSnapshotContext>
  );
}

/** The article cache's bytes in use and its hard limit, from the latest sample. */
function articleCache(metrics: MetricsSnapshot | null): {
  bytes: number;
  limit: number;
} {
  return {
    bytes: metrics?.decodePendingBytes ?? 0,
    limit: metrics?.decodePressureHardLimitBytes ?? 0,
  };
}

/**
 * Fetches the diagnostics bundle and saves it. The message to show when that
 * fails, or null once it is saved.
 */
async function saveDiagnostics(failed: () => string): Promise<string | null> {
  try {
    const response = await fetch(
      new URL("api/system/diagnostics", document.baseURI).href,
      {
        headers: authHeaders(),
        credentials: "same-origin",
      },
    );
    if (!response.ok) {
      throw new Error(await readDownloadErrorMessage(response, failed()));
    }
    await saveResponseAsDownload(
      response,
      `weaver-diagnostics-${Date.now()}.tar.zst`,
    );
    return null;
  } catch (caught) {
    return caught instanceof Error ? caught.message : failed();
  }
}

/** Copies the report, with the article cache as the latest sample has it. */
const CopyReportButton = memo(function CopyReportButton({
  info,
  copied,
  onCopied,
  onFailed,
  phone = false,
}: {
  /** A full-width row for the phone panel, in place of the header button. */
  phone?: boolean;
  info: SystemInfo | undefined;
  copied: boolean;
  onCopied: () => void;
  onFailed: () => void;
}) {
  const t = useTranslate();
  const cache = articleCache(useContext(MetricsSnapshotContext));
  const label = copied ? t("next.system.copied") : t("next.system.copyReport");
  const onClick = () => {
    if (!info) return;
    void copyText(reportText(info, cache.bytes, cache.limit)).then((taken) =>
      taken ? onCopied() : onFailed(),
    );
  };
  return phone ? (
    <PhoneRow icon="copy" label={label} disabled={!info} onClick={onClick} />
  ) : (
    <SecondaryButton icon="copy" disabled={!info} onClick={onClick}>
      {label}
    </SecondaryButton>
  );
});

/** The article cache row; it follows the metrics sample on its own. */
const ArticleCacheRow = memo(function ArticleCacheRow() {
  const t = useTranslate();
  const cache = articleCache(useContext(MetricsSnapshotContext));
  const cacheInUse =
    cache.limit > 0
      ? t("next.system.usedOf", {
          used: formatSize(cache.bytes),
          total: formatSize(cache.limit),
        })
      : formatSize(cache.bytes);
  return (
    <KeyValueRow label={t("next.system.articleCache")} value={cacheInUse} />
  );
});
