// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { failureText } from "../../../data/torrent-import";
import {
  TorrentImportBody,
  useTorrentImport,
} from "../../../features/TorrentImport";
import { SettingsBlocks, usePanelStatus } from "../framework";

export function TorrentImportPanel() {
  const t = useTranslate();
  const { torrents, view } = useTorrentImport();

  usePanelStatus(
    view.failure === null ? null : failureText(t, view.failure),
    view.failure !== null,
  );

  return (
    <TorrentImportBody
      torrents={torrents}
      view={view}
      renderBlocks={(blocks) => <SettingsBlocks blocks={blocks} />}
    />
  );
}
