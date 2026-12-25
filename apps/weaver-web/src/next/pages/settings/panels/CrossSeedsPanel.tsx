// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery } from "urql";
import {
  CROSS_SEED_SETTINGS_QUERY,
  UPDATE_CROSS_SEED_SETTINGS_MUTATION,
} from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { crossSeedMatchOptions, type CrossSeedMatch } from "@/lib/cross-seeds";
import {
  SettingsBlocks,
  usePanelStatus,
  type SettingsBlock,
} from "../framework";
import { useCrossSeedSearchSources } from "./CrossSeedSearchSources";

/** The cross-seed settings kept with the torrents' own. */
interface CrossSeedSettings {
  /** How closely a cross-seed's files must be named as those here. */
  crossSeedMatch: CrossSeedMatch;
  /** Whether the search sources are searched for cross-seeds. */
  crossSeedSearch: boolean;
}

interface Answer {
  torrent: CrossSeedSettings | null;
}

/**
 * Cross-seeds: how a torrent's files are matched to those held, whether the
 * search sources are asked for more, and the sources themselves. Each change
 * saves as it is made.
 */
export function CrossSeedsPanel() {
  const t = useTranslate();
  const [{ data, fetching, error: unread }] = useQuery<{ settings: Answer }>({
    query: CROSS_SEED_SETTINGS_QUERY,
  });
  const [, updateSettings] = useMutation<{ updateSettings: Answer | null }>(
    UPDATE_CROSS_SEED_SETTINGS_MUTATION,
  );
  const sources = useCrossSeedSearchSources(t);
  // What the form shows: the daemon's copy, under what was changed here.
  const [changed, setChanged] = useState<Partial<CrossSeedSettings>>({});
  const [saving, setSaving] = useState(0);
  const [error, setError] = useState<string | null>(null);
  // Saves run one at a time, so a quick run of changes lands in order.
  const queue = useRef<Promise<void>>(Promise.resolve());
  const saved = data?.settings?.torrent ?? null;
  // A fresh copy from the daemon is what the form shows again.
  useEffect(() => setChanged({}), [saved]);

  const failure = unread
    ? (unread.graphQLErrors[0]?.message ?? unread.message)
    : error;
  usePanelStatus(
    failure ?? (saving > 0 ? t("settings.saving") : null),
    failure !== null,
  );

  const change = (patch: Partial<CrossSeedSettings>) => {
    setChanged((before) => ({ ...before, ...patch }));
    setSaving((count) => count + 1);
    queue.current = queue.current.then(async () => {
      const result = await updateSettings({ input: { torrent: patch } });
      setSaving((count) => count - 1);
      if (result.error || !result.data?.updateSettings) {
        setError(result.error?.message ?? t("next.torrents.saveFailed"));
        // The daemon's copy is what holds.
        setChanged({});
        return;
      }
      setError(null);
    });
  };

  const values = saved ? { ...saved, ...changed } : null;
  const blocks: SettingsBlock[] = values
    ? [
        {
          kind: "section",
          id: "crossSeeds",
          title: t("next.nav.crossSeeds"),
          fields: [
            {
              id: "crossSeedMatch",
              label: t("next.crossSeed.matchMode"),
              keywords: "cross seed match strict flexible partial",
              control: {
                kind: "select",
                value: values.crossSeedMatch,
                options: crossSeedMatchOptions(t),
                onChange: (choice) =>
                  change({ crossSeedMatch: choice as CrossSeedMatch }),
              },
            },
            {
              id: "crossSeedSearch",
              label: t("next.crossSeed.search"),
              keywords: "cross seed search source feed",
              control: {
                kind: "toggle",
                value: values.crossSeedSearch,
                onChange: (crossSeedSearch) => change({ crossSeedSearch }),
              },
            },
          ],
        },
        sources.block,
      ]
    : [];

  return (
    <>
      <SettingsBlocks blocks={blocks} loading={fetching && !data} />
      {sources.overlays}
    </>
  );
}
