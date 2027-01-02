// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useMemo, useState } from "react";
import { useMutation, useQuery } from "urql";
import {
  SCAN_WATCH_FOLDER_MUTATION,
  UPDATE_SETTINGS_MUTATION,
  WATCH_FOLDER_SETTINGS_QUERY,
} from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { knownLabel } from "@/next/i18n/labels";
import { settingsIds } from "@/next/testids";
import { KeyValueRow } from "../../../components/chrome";
import { SecondaryButton } from "../../../components/controls";
import {
  choiceControl,
  PanelControls,
  SettingsBlocks,
  useDraft,
  usePanelState,
  type SettingsBlock,
} from "../framework";

/**
 * Watch folder: a directory weaver picks NZBs out of.
 *
 * "Scan now" runs the same sweep the daemon runs on its own schedule, and its
 * report is kept on screen until the next one — a folder that quietly refuses
 * a file is the whole reason this screen exists.
 */

type WatchFolderMode = "OFF" | "POLLING" | "REALTIME";

interface WatchFolder {
  mode: WatchFolderMode;
  path: string | null;
  pollIntervalSecs: number;
  stabilitySecs: number;
  categoryFromSubfolders: boolean;
  scanningPaused: boolean;
}

interface WatchFolderForm extends Omit<WatchFolder, "path"> {
  path: string;
}

/** Why a scan skipped, refused or put off an input. */
type ScanReason =
  | "UNKNOWN_CATEGORY"
  | "MARKED"
  | "AWAITS_FIRST_VOLUME"
  | "UNSUPPORTED"
  | "NOT_UTF8"
  | "NOT_STABLE"
  | "CLAIM_FAILED"
  | "INTAKE_FAILED"
  | "NOT_READABLE"
  | "NO_NZBS"
  | "TOO_MANY_NZBS"
  | "TOO_LARGE"
  | "DAMAGED"
  | "UNSAFE_PATH"
  | "ALL_REFUSED"
  | "ENTRY_REFUSED"
  | "ALL_PUT_OFF"
  | "PUT_OFF_TOO_LONG"
  | "RESTORE_FAILED"
  | "MARK_FAILED"
  | "FOLDER_NOT_READABLE"
  | "CLAIM_RECOVERY_FAILED";

const SCAN_REASON_LABELS: Record<ScanReason, string> = {
  UNKNOWN_CATEGORY: "next.watchFolder.reason.unknown_category",
  MARKED: "next.watchFolder.reason.marked",
  AWAITS_FIRST_VOLUME: "next.watchFolder.reason.awaits_first_volume",
  UNSUPPORTED: "next.watchFolder.reason.unsupported",
  NOT_UTF8: "next.watchFolder.reason.not_utf8",
  NOT_STABLE: "next.watchFolder.reason.not_stable",
  CLAIM_FAILED: "next.watchFolder.reason.claim_failed",
  INTAKE_FAILED: "next.watchFolder.reason.intake_failed",
  NOT_READABLE: "next.watchFolder.reason.not_readable",
  NO_NZBS: "next.watchFolder.reason.no_nzbs",
  TOO_MANY_NZBS: "next.watchFolder.reason.too_many_nzbs",
  TOO_LARGE: "next.watchFolder.reason.too_large",
  DAMAGED: "next.watchFolder.reason.damaged",
  UNSAFE_PATH: "next.watchFolder.reason.unsafe_path",
  ALL_REFUSED: "next.watchFolder.reason.all_refused",
  ENTRY_REFUSED: "next.watchFolder.reason.entry_refused",
  ALL_PUT_OFF: "next.watchFolder.reason.all_put_off",
  PUT_OFF_TOO_LONG: "next.watchFolder.reason.put_off_too_long",
  RESTORE_FAILED: "next.watchFolder.reason.restore_failed",
  MARK_FAILED: "next.watchFolder.reason.mark_failed",
  FOLDER_NOT_READABLE: "next.watchFolder.reason.folder_not_readable",
  CLAIM_RECOVERY_FAILED: "next.watchFolder.reason.claim_recovery_failed",
};

interface PathProblem {
  path: string;
  reason: ScanReason;
  /** The file, size or error it is about, where there is one. */
  detail: string | null;
}

interface ScanReport {
  discoveredFiles: string[];
  queuedNzbs: string[];
  skippedInputs: PathProblem[];
  permanentErrors: PathProblem[];
  transientErrors: PathProblem[];
}

const DEFAULTS: WatchFolder = {
  mode: "OFF",
  path: null,
  pollIntervalSecs: 60,
  stabilitySecs: 3,
  categoryFromSubfolders: true,
  scanningPaused: false,
};

/** Option labels are translation keys, resolved when the panel renders. */
const MODES: { value: WatchFolderMode; label: string }[] = [
  { value: "OFF", label: "next.common.off" },
  { value: "POLLING", label: "next.watchFolder.polling" },
  { value: "REALTIME", label: "next.watchFolder.live" },
];

export function WatchFolderPanel() {
  const t = useTranslate();
  const [{ data, fetching }, reexecute] = useQuery<{
    settings: { watchFolder: WatchFolder };
  }>({
    query: WATCH_FOLDER_SETTINGS_QUERY,
  });
  const [updateState, updateSettings] = useMutation(UPDATE_SETTINGS_MUTATION);
  const [scanState, scanWatchFolder] = useMutation(SCAN_WATCH_FOLDER_MUTATION);
  const [report, setReport] = useState<ScanReport | null>(null);
  const [status, setStatus] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const source = useMemo<WatchFolderForm>(() => {
    const watchFolder = data?.settings?.watchFolder ?? DEFAULTS;
    return { ...watchFolder, path: watchFolder.path ?? "" };
  }, [data?.settings?.watchFolder]);

  const draft = useDraft<WatchFolderForm>(source, () => {
    setStatus(null);
    setError(null);
  });
  const values = draft.value ?? source;

  usePanelState({
    dirty: draft.dirty,
    busy: updateState.fetching,
    status: error ?? status,
    failed: error !== null,
    revert: () => {
      setError(null);
      draft.revert();
    },
    save: () => {
      if (values.mode !== "OFF" && !values.path.trim()) {
        setError(t("next.watchFolder.folderRequired"));
        return;
      }
      setError(null);
      void updateSettings({
        input: {
          watchFolder: {
            mode: values.mode,
            path: values.path.trim() || null,
            pollIntervalSecs: Math.max(
              1,
              Math.round(values.pollIntervalSecs || 60),
            ),
            stabilitySecs: Math.max(0, Math.round(values.stabilitySecs || 0)),
            categoryFromSubfolders: values.categoryFromSubfolders,
            scanningPaused: values.scanningPaused,
          },
        },
      }).then((result) => {
        if (result.error || !result.data?.updateSettings) {
          setError(result.error?.message ?? t("next.watchFolder.saveFailed"));
          return;
        }
        draft.markSaved();
        setStatus(t("next.settings.saved"));
        void reexecute({ requestPolicy: "network-only" });
      });
    },
  });

  const runScan = async () => {
    setError(null);
    const result = await scanWatchFolder({});
    if (result.error) {
      setError(result.error.message);
      return;
    }
    setReport((result.data?.scanWatchFolder as ScanReport) ?? null);
  };

  const problems = report
    ? [
        ...report.permanentErrors.map((entry) => ({
          ...entry,
          tone: "error" as const,
        })),
        ...report.transientErrors.map((entry) => ({
          ...entry,
          tone: "warn" as const,
        })),
        ...report.skippedInputs.map((entry) => ({
          ...entry,
          tone: "muted" as const,
        })),
      ]
    : [];

  const blocks: (SettingsBlock | null)[] = [
    {
      kind: "section",
      id: "folder",
      title: t("next.settings.panel.watchFolder"),
      fields: [
        {
          id: "mode",
          label: t("next.watchFolder.watching"),
          keywords: "off polling realtime inotify",
          control: choiceControl({
            kind: "segmented",
            value: values.mode,
            options: MODES.map((option) => ({
              ...option,
              label: t(option.label),
            })),
            onChange: (next) => draft.set({ mode: next }),
          }),
        },
        {
          id: "path",
          label: t("next.watchFolder.folder"),
          keywords: values.path,
          control: {
            kind: "path",
            value: values.path,
            placeholder: "/downloads/watch",
            onChange: (next) => draft.set({ path: next }),
          },
        },
        ...(values.mode === "POLLING"
          ? [
              {
                id: "pollIntervalSecs",
                label: t("next.watchFolder.pollInterval"),
                control: {
                  kind: "number" as const,
                  value: values.pollIntervalSecs,
                  min: 1,
                  onChange: (next: number) =>
                    draft.set({ pollIntervalSecs: next }),
                  suffix: t("next.general.seconds"),
                },
              },
            ]
          : []),
        {
          id: "stabilitySecs",
          label: t("next.watchFolder.settleTime"),
          control: {
            kind: "number",
            value: values.stabilitySecs,
            min: 0,
            onChange: (next) => draft.set({ stabilitySecs: next }),
            suffix: t("next.general.seconds"),
          },
        },
        {
          id: "categoryFromSubfolders",
          label: t("next.watchFolder.categoryFromSubfolder"),
          control: {
            kind: "toggle",
            value: values.categoryFromSubfolders,
            onChange: (next) => draft.set({ categoryFromSubfolders: next }),
          },
        },
        {
          id: "scanningPaused",
          label: t("next.watchFolder.pauseScanning"),
          control: {
            kind: "toggle",
            value: values.scanningPaused,
            onChange: (next) => draft.set({ scanningPaused: next }),
          },
        },
      ],
    },
    report
      ? {
          kind: "custom",
          id: "report",
          title: t("next.watchFolder.lastScan"),
          note: t("next.watchFolder.lastScanNote", {
            queued: report.queuedNzbs.length,
            found: report.discoveredFiles.length,
          }),
          searchText: "scan report queued discovered errors skipped",
          body: (
            <>
              <KeyValueRow
                label={t("next.watchFolder.filesFound")}
                value={report.discoveredFiles.length}
                testId={settingsIds.watchFound}
              />
              <KeyValueRow
                label={t("next.watchFolder.queued")}
                value={report.queuedNzbs.length}
                testId={settingsIds.watchQueued}
              />
              {problems.length === 0 ? (
                <KeyValueRow
                  label={t("next.watchFolder.problems")}
                  value={t("next.job.none")}
                />
              ) : (
                problems.map((problem) => (
                  <div
                    key={`${problem.tone}:${problem.path}:${problem.reason}`}
                    data-testid={settingsIds.watchProblem(problem.tone)}
                    className="flex flex-wrap items-baseline gap-x-6 gap-y-1 border-b border-wv-hairline px-4 sm:px-6 py-[11px]"
                  >
                    <div className="min-w-0 flex-[1_1_260px] truncate font-wv-mono text-[12px] text-wv-secondary">
                      {problem.path}
                    </div>
                    <div
                      className={`ml-auto max-w-[420px] text-right text-[12.5px] ${
                        problem.tone === "error"
                          ? "text-wv-error-text"
                          : problem.tone === "warn"
                            ? "text-wv-warn"
                            : "text-wv-muted"
                      }`}
                    >
                      {knownLabel(t, SCAN_REASON_LABELS, problem.reason)}
                      {problem.detail ? (
                        <div className="text-[12px] text-wv-muted">
                          {problem.detail}
                        </div>
                      ) : null}
                    </div>
                  </div>
                ))
              )}
            </>
          ),
        }
      : null,
  ];

  return (
    <>
      <PanelControls>
        <SecondaryButton
          icon="refresh"
          onClick={() => void runScan()}
          disabled={scanState.fetching}
          testId={settingsIds.watchScanNow}
        >
          {scanState.fetching
            ? t("next.watchFolder.scanning")
            : t("next.watchFolder.scanNow")}
        </SecondaryButton>
      </PanelControls>
      <SettingsBlocks blocks={blocks} loading={fetching && !data} />
    </>
  );
}
