// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { androidApp, openWithAndroid } from "@/lib/android-bridge";
import { copyText } from "@/lib/clipboard";
import { pathBelow } from "@/lib/path-below";
import { useTranslate } from "@/lib/context/translate-context";
import { jobIds } from "@/next/testids";
import { DetailBlock } from "../components/chrome";
import { SecondaryButton } from "../components/controls";
import { Icon, type IconName } from "../components/icons";
import { PathText } from "../components/PathText";
import { GridRow } from "../components/rows";
import { formatSize } from "../data/format";
import { countLabel } from "../i18n/labels";

export interface OutputFile {
  name: string;
  path: string;
  sizeBytes: number;
}

// The relative-size bar is the one cell here carrying no value of its own, so
// it is the one that goes when a phone cannot hold four tracks.
const FILE_COLUMNS = {
  base: "minmax(0, 1fr) 62px 34px 34px",
  sm: "minmax(0, 1fr) 68px 112px 78px",
};

// A file's actions fill their columns: an icon alone on a phone, the icon
// and its label from `sm` up.
const FILE_ACTION =
  "w-full px-0 sm:px-3 [&>svg]:mr-0 sm:[&>svg]:mr-[7px] [&>svg]:ml-0 sm:[&>svg]:-ml-[2px]";

function FileActionLabel({ children }: { children: ReactNode }) {
  return <span className="sr-only sm:not-sr-only">{children}</span>;
}

/** A file's action in the touch layout: an icon a finger can hit, named for a screen reader. */
function FileButton({
  icon,
  label,
  accent = false,
  onClick,
}: {
  icon: IconName;
  label: string;
  accent?: boolean;
  onClick: () => void;
}) {
  return (
    <button
      type="button"
      aria-label={label}
      title={label}
      onClick={onClick}
      className={
        accent
          ? "flex size-12 flex-none cursor-pointer items-center justify-center rounded-wv-control text-wv-accent active:bg-wv-row-hover"
          : "flex size-12 flex-none cursor-pointer items-center justify-center rounded-wv-control text-wv-secondary active:bg-wv-row-hover"
      }
    >
      <Icon name={icon} size={22} />
    </button>
  );
}

/**
 * What a job wrote, one row per file with its size. A file can be fetched or
 * its path copied; inside the Android app, on a touch screen, it is opened in
 * another app instead. A file of an archived entry is only a record: it has
 * nothing to fetch, copy or open.
 */
export function JobOutputFiles({
  files,
  fileTotal,
  totalBytes,
  outputDir,
  archived,
  onShare,
  touch,
  more,
  onDownload,
  onReport,
}: {
  files: OutputFile[];
  /** Every file the job wrote, however many `files` holds. */
  fileTotal: number;
  totalBytes: number;
  outputDir: string | null;
  archived: boolean;
  /** The files are on an SMB share: their paths can be copied, and nothing fetched or opened. */
  onShare: boolean;
  touch: boolean;
  /** What loads the next page, when there is one. */
  more: ReactNode;
  onDownload: (file: OutputFile) => void;
  onReport: (report: string) => void;
}) {
  const t = useTranslate();
  const copyPath = (file: OutputFile) => {
    void copyText(file.path).then((taken) =>
      onReport(
        taken
          ? t("next.job.copiedPath", { name: file.name })
          : t("next.system.copyFailed"),
      ),
    );
  };
  const note =
    fileTotal === 0
      ? t("next.job.nothingWritten")
      : `${countLabel(t, "next.job.fileCount", fileTotal)} · ${formatSize(totalBytes)}`;

  if (touch) {
    const inApp = androidApp() !== null;
    const open = (file: OutputFile) => {
      openWithAndroid(file.path).catch((error: unknown) =>
        onReport(error instanceof Error ? error.message : String(error)),
      );
    };
    return (
      <DetailBlock
        id="files"
        title={t("next.job.outputFiles")}
        note={note}
        right={outputDir ?? undefined}
        bodyClassName={
          files.length === 0 ? undefined : "-mx-4 -mb-4 sm:-mx-[22px]"
        }
      >
        {files.map((file) => (
          <div
            key={file.path}
            title={file.path}
            className="flex min-h-16 items-center gap-[14px] border-t border-wv-card-line py-2 pr-2 pl-4"
          >
            <span className="min-w-0 flex-1 font-wv-mono text-[15px] leading-5 [overflow-wrap:anywhere] text-wv-fg">
              <PathText path={pathBelow(outputDir, file)} />
            </span>
            <span className="flex-none font-wv-mono text-[13px] text-wv-muted">
              {formatSize(file.sizeBytes)}
            </span>
            {archived ? (
              <span
                data-testid={jobIds.jobFileArchived}
                className="mr-2 flex-none font-wv-mono text-[11px] whitespace-nowrap text-wv-muted uppercase"
              >
                {t("next.job.fileRemoved")}
              </span>
            ) : inApp && !onShare ? (
              <FileButton
                icon="resume"
                accent
                label={t("next.job.openFileTitle", { name: file.name })}
                onClick={() => open(file)}
              />
            ) : (
              <span className="flex flex-none">
                {onShare ? null : (
                  <FileButton
                    icon="downloadFile"
                    label={t("next.job.downloadFileTitle", { name: file.name })}
                    onClick={() => onDownload(file)}
                  />
                )}
                <FileButton
                  icon="copy"
                  label={t("next.job.copyPathTitle")}
                  onClick={() => copyPath(file)}
                />
              </span>
            )}
          </div>
        ))}
        {more ? <div className="pb-3">{more}</div> : null}
      </DetailBlock>
    );
  }

  return (
    <DetailBlock
      id="files"
      title={t("next.job.outputFiles")}
      note={note}
      right={outputDir ?? undefined}
    >
      {files.length === 0 ? (
        <span className="text-[12.5px] text-wv-muted">
          {t("next.inspector.noFiles")}
        </span>
      ) : (
        <>
          {files.map((file) => (
            <GridRow
              key={file.path}
              columns={FILE_COLUMNS}
              gap={14}
              className="min-h-[38px] border-t py-[6px] border-wv-hairline"
              title={file.path}
            >
              <div className="min-w-0 font-wv-mono text-[12px] text-wv-fg">
                <PathText path={pathBelow(outputDir, file)} />
              </div>
              <div className="text-right font-wv-mono text-[12px] text-wv-muted">
                {formatSize(file.sizeBytes)}
              </div>
              {/* A file of an archived entry is only a record: nothing to fetch. */}
              {archived ? (
                <span
                  data-testid={jobIds.jobFileArchived}
                  className="text-right font-wv-mono text-[11px] whitespace-nowrap text-wv-muted uppercase"
                >
                  {t("next.job.fileRemoved")}
                </span>
              ) : onShare ? (
                <span aria-hidden="true" />
              ) : (
                <SecondaryButton
                  icon="downloadFile"
                  size="compact"
                  title={t("next.job.downloadFileTitle", {
                    name: file.name,
                  })}
                  onClick={() => onDownload(file)}
                  className={FILE_ACTION}
                >
                  <FileActionLabel>{t("next.job.download")}</FileActionLabel>
                </SecondaryButton>
              )}
              {/* Nor a path to copy: nothing is there any more. */}
              {archived ? (
                <span aria-hidden="true" />
              ) : (
                <SecondaryButton
                  icon="copy"
                  size="compact"
                  title={t("next.job.copyPathTitle")}
                  onClick={() => copyPath(file)}
                  className={FILE_ACTION}
                >
                  <FileActionLabel>{t("next.job.copy")}</FileActionLabel>
                </SecondaryButton>
              )}
            </GridRow>
          ))}
          {more}
        </>
      )}
    </DetailBlock>
  );
}
