// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { useMutation } from "urql";
import { PREVIEW_CLIENT_CONFIG_MUTATION } from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { refusalKey } from "@/lib/refusal";
import { torrentImportIds } from "@/next/testids";
import { SecondaryButton } from "../../../components/controls";
import {
  clientConfigInput,
  configRefusal,
  pickedConfig,
  readConfigFile,
  savePathsOf,
  type ClientConfigErrorCode,
  type ClientConfigInput,
  type ClientConfigPreview,
  type HeldFile,
} from "../../../data/client-import";
import {
  failureText,
  keepPathMap,
  keptPathMap,
  type TorrentImport,
} from "../../../data/torrent-import";
import {
  TorrentImportBody,
  useTorrentImport,
} from "../../../features/TorrentImport";
import { SettingsBlocks, usePanelStatus } from "../framework";

const CONFIG_FILES = "qBittorrent.conf, categories.json";

export function TorrentImportPanel() {
  const t = useTranslate();
  const [kept] = useState(() => keptPathMap());
  const { torrents, view } = useTorrentImport(null, kept);

  usePanelStatus(
    view.failure === null ? null : failureText(t, view.failure),
    view.failure !== null,
  );

  return (
    <TorrentImportBody
      torrents={torrents}
      view={view}
      initialPathMap={kept}
      onPathMap={keepPathMap}
      config={{
        id: "torrent-import-config-files",
        label: CONFIG_FILES,
        control: {
          kind: "custom",
          control: (
            <ConfigFiles torrents={torrents} disabled={view.phase !== "IDLE"} />
          ),
        },
      }}
      renderBlocks={(blocks) => <SettingsBlocks blocks={blocks} />}
    />
  );
}

/** Reads qBittorrent's config for its save paths, and keeps nothing else of it. */
function ConfigFiles({
  torrents,
  disabled,
}: {
  torrents: TorrentImport;
  disabled: boolean;
}) {
  const t = useTranslate();
  const inputRef = useRef<HTMLInputElement>(null);
  const [, previewConfig] = useMutation<
    { previewClientConfig: ClientConfigPreview },
    { input: ClientConfigInput }
  >(PREVIEW_CLIENT_CONFIG_MUTATION);
  const [reading, setReading] = useState(false);
  const [taken, setTaken] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const read = async (file: File): Promise<HeldFile | null> => {
    const result = await readConfigFile(file);
    switch (result.kind) {
      case "read":
        return result.file;
      case "refused":
        setError(t(refusalKey(result.code)));
        return null;
      case "unreadable":
        setError(t("next.proxies.configUnreadable"));
        return null;
    }
  };

  const take = async (files: readonly File[]) => {
    const picked = pickedConfig(files);
    if (picked.config === null) {
      setError(
        t(
          refusalKey(
            "CLIENT_CONFIG_NOT_RECOGNISED" satisfies ClientConfigErrorCode,
          ),
        ),
      );
      return;
    }
    const config = await read(picked.config);
    const categories =
      picked.categories === null ? null : await read(picked.categories);
    if (
      config === null ||
      (picked.categories !== null && categories === null)
    ) {
      return;
    }
    const result = await previewConfig({
      input: clientConfigInput(config, categories, "QBITTORRENT"),
    });
    if (result.error) {
      setError(configRefusal(t, result.error));
      return;
    }
    if (result.data) {
      setTaken(
        [config, categories].flatMap((file) => file?.name ?? []).join(", "),
      );
      void torrents.setSavePaths(savePathsOf(result.data.previewClientConfig));
    }
  };

  const pick = async (files: readonly File[]) => {
    setReading(true);
    setError(null);
    await take(files);
    setReading(false);
  };

  return (
    <div className="flex min-w-0 flex-col items-end gap-1.5">
      <input
        ref={inputRef}
        type="file"
        multiple
        accept=".conf,.json,text/plain,application/json"
        disabled={disabled || reading}
        aria-label={CONFIG_FILES}
        data-testid={torrentImportIds.configInput}
        className="hidden"
        onChange={(event) => {
          const files = [...(event.target.files ?? [])];
          // Cleared so the same files can be chosen again.
          event.target.value = "";
          if (files.length > 0) {
            void pick(files);
          }
        }}
      />
      <div className="flex min-w-0 flex-wrap items-center justify-end gap-3">
        {taken === null ? null : (
          <span className="min-w-0 truncate font-wv-mono text-[12px] text-wv-muted">
            {taken}
          </span>
        )}
        <SecondaryButton
          icon="browse"
          onClick={() => inputRef.current?.click()}
          disabled={disabled || reading}
          testId={torrentImportIds.config}
        >
          {t("next.posting.chooseFile")}
        </SecondaryButton>
      </div>
      {error === null ? null : (
        <span
          role="alert"
          data-testid={torrentImportIds.configError}
          className="text-[12px] text-wv-error-text"
        >
          {error}
        </span>
      )}
    </div>
  );
}
