// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { useMutation } from "urql";
import {
  ANALYZE_NZB_MUTATION,
  ANALYZE_TORRENT_MUTATION,
} from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { cn, toBase64 } from "@/lib/utils";
import { DetailBlock, EmptyState } from "../components/chrome";
import {
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "../components/controls";
import {
  ANALYZER_ACCEPT,
  ANALYZER_ACCEPT_NZB,
  fileKind,
  isMagnet,
  maxBytes,
} from "../data/analyzer";
import { Icon } from "../components/icons";
import { PhonePanel, PhoneRow } from "../components/phone-panel";
import { useTouchLayout } from "../components/use-touch-layout";
import { formatSize } from "../data/format";
import { useTorrentAddsOffered } from "../data/use-torrents-shown";
import { runtimeIds } from "../testids";
import {
  copySupportReport,
  downloadSupportReportJson,
  type AnalyzeNzbResponse,
  type AnalyzeTorrentResponse,
  type SupportReport,
} from "../data/support-report";
import { NextShell } from "../shell/NextShell";

type Outcome = { report: SupportReport } | { error: string };

/** The report, or the message to show in its place. */
function outcomeOf(
  result: {
    error?: { graphQLErrors: { message: string }[] };
    data?: SupportReport;
  },
  failed: string,
): Outcome {
  if (result.error || !result.data) {
    return { error: result.error?.graphQLErrors[0]?.message ?? failed };
  }
  return { report: result.data };
}

/**
 * Tools → Analyzer.
 *
 * Reads an NZB, a .torrent file or a magnet link without adding it and shows
 * the same redacted report a job's "Copy support report" produces, minus the
 * job. Nothing is queued and nothing is stored.
 */
export function AnalyzerPage() {
  const t = useTranslate();
  const touch = useTouchLayout();
  // While torrents are off the analyzer offers NZBs alone, even with torrent jobs left: no magnet
  // link, no .torrent in the picker.
  const torrentsOn = useTorrentAddsOffered();
  const [, analyzeNzb] = useMutation<AnalyzeNzbResponse>(ANALYZE_NZB_MUTATION);
  const [, analyzeTorrent] = useMutation<AnalyzeTorrentResponse>(
    ANALYZE_TORRENT_MUTATION,
  );
  const inputRef = useRef<HTMLInputElement>(null);
  const [dragging, setDragging] = useState(false);
  const [busy, setBusy] = useState(false);
  const [source, setSource] = useState<{ name: string; size: number } | null>(
    null,
  );
  const [magnet, setMagnet] = useState("");
  const [report, setReport] = useState<SupportReport | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const run = async (work: () => Promise<Outcome>, failed: string) => {
    setBusy(true);
    setError(null);
    setNotice(null);
    let outcome: Outcome;
    try {
      outcome = await work();
    } catch {
      outcome = { error: failed };
    }
    if ("report" in outcome) {
      setReport(outcome.report);
    } else {
      setReport(null);
      setError(outcome.error);
    }
    setBusy(false);
  };

  const analyzeFile = async (file: File | undefined) => {
    if (!file) {
      return;
    }
    // The picker's filter is only a hint: while torrent things are hidden a
    // dropped .torrent is ignored, as a dropped magnet is.
    const head = await file
      .slice(0, 2)
      .arrayBuffer()
      .then(
        (bytes) => new Uint8Array(bytes),
        () => null,
      );
    if (!torrentsOn && head !== null && fileKind(head) === "torrent") {
      return;
    }
    setSource({ name: file.name, size: file.size });
    const failed = t("next.analyzer.failed");
    await run(async () => {
      const kind = fileKind(
        head ?? new Uint8Array(await file.slice(0, 2).arrayBuffer()),
      );
      if (file.size > maxBytes(kind)) {
        return {
          error: t("next.analyzer.tooLarge", {
            size: formatSize(maxBytes(kind)),
          }),
        };
      }
      const bytes = new Uint8Array(await file.arrayBuffer());
      if (kind === "torrent") {
        const result = await analyzeTorrent({
          input: { source: { metainfoBase64: toBase64(bytes) } },
        });
        return outcomeOf(
          { error: result.error, data: result.data?.analyzeTorrent },
          failed,
        );
      }
      const result = await analyzeNzb({
        input: { nzbBase64: toBase64(bytes) },
      });
      return outcomeOf(
        { error: result.error, data: result.data?.analyzeNzb },
        failed,
      );
    }, failed);
  };

  const analyzeMagnet = async (link: string) => {
    setSource(null);
    const failed = t("next.analyzer.magnetFailed");
    await run(async () => {
      const result = await analyzeTorrent({
        input: { source: { magnet: link.trim() } },
      });
      return outcomeOf(
        { error: result.error, data: result.data?.analyzeTorrent },
        failed,
      );
    }, failed);
  };

  const copy = (current: SupportReport) =>
    void copySupportReport(current).then((copied) =>
      setNotice(
        copied ? t("next.support.copied") : t("next.support.copyBlocked"),
      ),
    );
  const download = (current: SupportReport) =>
    void downloadSupportReportJson(current).then(
      () => setNotice(t("next.support.saved")),
      () => setNotice(t("next.support.failed")),
    );

  return (
    <NextShell
      title={t("next.nav.analyzer")}
      controlsFlyout={
        report === null
          ? undefined
          : {
              content: (close) => (
                <PhonePanel>
                  <PhoneRow
                    icon="copy"
                    label={t("next.support.copyReport")}
                    onClick={() => {
                      close();
                      copy(report);
                    }}
                  />
                  <PhoneRow
                    icon="downloadFile"
                    label={t("next.support.downloadJson")}
                    onClick={() => {
                      close();
                      download(report);
                    }}
                  />
                </PhonePanel>
              ),
            }
      }
      note={t(torrentsOn ? "next.analyzer.note" : "next.analyzer.noteNzb")}
      controls={
        report === null ? undefined : (
          <>
            <SecondaryButton
              testId={runtimeIds.analyzerCopyReport}
              icon="copy"
              onClick={() => copy(report)}
            >
              {t("next.support.copyReport")}
            </SecondaryButton>
            <SecondaryButton
              testId={runtimeIds.analyzerDownloadJson}
              icon="downloadFile"
              onClick={() => download(report)}
            >
              {t("next.support.downloadJson")}
            </SecondaryButton>
          </>
        )
      }
    >
      <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
        <DetailBlock
          title={t(
            torrentsOn ? "next.analyzer.source" : "next.analyzer.sourceNzb",
          )}
        >
          <button
            type="button"
            data-testid={runtimeIds.analyzerDrop}
            disabled={busy}
            onClick={() => inputRef.current?.click()}
            onDragOver={(event) => {
              event.preventDefault();
              setDragging(true);
            }}
            onDragLeave={() => setDragging(false)}
            onDrop={(event) => {
              event.preventDefault();
              setDragging(false);
              const file = event.dataTransfer.files[0];
              const text = event.dataTransfer.getData("text/plain");
              if (torrentsOn && file === undefined && isMagnet(text)) {
                setMagnet(text.trim());
                void analyzeMagnet(text);
              } else {
                void analyzeFile(file);
              }
            }}
            className={cn(
              "flex h-[104px] cursor-pointer flex-col items-center justify-center gap-2 border border-dashed text-[13px]",
              // A touch screen has nothing to drop: the zone is a button
              // that opens the file chooser.
              "wv-touch:h-auto wv-touch:min-h-11 wv-touch:gap-[2px] wv-touch:rounded-wv-control wv-touch:border-solid wv-touch:bg-transparent wv-touch:py-[10px] wv-touch:text-[15px]",
              dragging
                ? "border-wv-accent bg-wv-selected text-wv-strong"
                : "border-wv-control bg-wv-input text-wv-muted hover:border-wv-control-hover-strong",
            )}
          >
            <input
              ref={inputRef}
              type="file"
              accept={torrentsOn ? ANALYZER_ACCEPT : ANALYZER_ACCEPT_NZB}
              className="hidden"
              onChange={(event) => {
                void analyzeFile(event.target.files?.[0]);
                event.target.value = "";
              }}
            />
            <span className="font-medium text-wv-fg wv-touch:flex wv-touch:items-center wv-touch:gap-2">
              {touch && !busy ? (
                <Icon name="chooseFile" size={16} className="flex-none" />
              ) : null}
              {busy
                ? t("next.analyzer.analyzing")
                : touch
                  ? t("next.files.choose")
                  : t(
                      torrentsOn
                        ? "next.analyzer.dropZone"
                        : "next.analyzer.dropZoneNzb",
                    )}
            </span>
            {source === null ? null : (
              <span className="font-wv-mono text-[11px] text-wv-faint">
                {`${source.name} · ${formatSize(source.size)}`}
              </span>
            )}
          </button>
          {torrentsOn ? (
            <form
              className="mt-3 flex gap-2"
              onSubmit={(event) => {
                event.preventDefault();
                void analyzeMagnet(magnet);
              }}
            >
              <TextField
                value={magnet}
                onChange={setMagnet}
                label={t("next.analyzer.magnet")}
                placeholder="magnet:?xt=urn:btih:"
                className="min-w-0 flex-1"
                autoComplete="off"
                testId={runtimeIds.analyzerMagnet}
              />
              <PrimaryButton
                type="submit"
                disabled={busy || !isMagnet(magnet)}
                testId={runtimeIds.analyzerAnalyze}
              >
                {t("next.analyzer.analyze")}
              </PrimaryButton>
            </form>
          ) : null}
          {error === null ? null : (
            <div className="mt-4 border border-wv-danger-border bg-wv-button px-4 py-3 text-[12.5px] text-wv-error-text">
              {error}
            </div>
          )}
        </DetailBlock>
        {report === null ? (
          <EmptyState
            title={t("next.analyzer.emptyTitle")}
            help
            body={t(
              torrentsOn
                ? "next.analyzer.emptyBody"
                : "next.analyzer.emptyBodyNzb",
            )}
          />
        ) : (
          <DetailBlock
            title={t("next.analyzer.report")}
            right={notice ?? undefined}
          >
            <pre
              data-testid={runtimeIds.analyzerReport}
              className="overflow-x-auto whitespace-pre font-wv-mono text-[12px] leading-[1.55] text-wv-fg"
            >
              {report.text}
            </pre>
          </DetailBlock>
        )}
      </div>
    </NextShell>
  );
}
