// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { firstRunIds } from "@/next/testids";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import type { SavePaths } from "../../data/client-import";
import { failureText, type PathPair } from "../../data/torrent-import";
import { BlockList } from "../../pages/settings/framework";
import { ErrorLine, StepBody } from "../FirstRunStepParts";
import { TorrentImportBody, useTorrentImport } from "../TorrentImport";

/** Brings over qBittorrent's torrents with the settings page's own import. */
export function TorrentImportStep({
  savePaths,
  pathMap,
  onBack,
  onContinue,
  onBusy,
}: {
  /** Of the config picked earlier in the setup, if one was. */
  savePaths: SavePaths | null;
  /** The path mapping of that config, which this step begins with. */
  pathMap?: readonly PathPair[];
  onBack: () => void;
  onContinue: () => void;
  /** Whether a run is on its way: leaving the step would stop it. */
  onBusy: (busy: boolean) => void;
}) {
  const t = useTranslate();
  const { torrents, view } = useTorrentImport(savePaths, pathMap);
  const busy = view.phase !== "IDLE";

  useEffect(() => {
    onBusy(busy);
    return () => onBusy(false);
  }, [busy, onBusy]);

  return (
    <StepBody
      title={t("next.firstRun.torrentImport.title")}
      footer={
        <>
          <SecondaryButton
            onClick={onBack}
            disabled={busy}
            testId={firstRunIds.torrentImportBack}
          >
            {t("next.firstRun.back")}
          </SecondaryButton>
          <SecondaryButton
            onClick={onContinue}
            disabled={busy}
            className="ml-auto"
            testId={firstRunIds.torrentImportSkip}
          >
            {t("next.firstRun.skip")}
          </SecondaryButton>
          <PrimaryButton
            onClick={onContinue}
            disabled={busy}
            testId={firstRunIds.torrentImportContinue}
          >
            {t("next.firstRun.continue")}
          </PrimaryButton>
        </>
      }
    >
      {/* The blocks bring the settings page's own side padding. */}
      <div className="-mx-5 flex min-w-0 flex-col sm:-mx-7">
        <TorrentImportBody
          torrents={torrents}
          view={view}
          initialPathMap={pathMap}
          quietAdd
          renderBlocks={(blocks) => <BlockList blocks={blocks} />}
        />
      </div>
      {view.failure === null ? null : (
        <ErrorLine>{failureText(t, view.failure)}</ErrorLine>
      )}
    </StepBody>
  );
}
