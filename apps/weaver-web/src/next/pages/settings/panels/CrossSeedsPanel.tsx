// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery } from "urql";
import {
  CROSS_SEED_SETTINGS_QUERY,
  UPDATE_CROSS_SEED_SETTINGS_MUTATION,
} from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import {
  crossSeedMatchOptions,
  crossSeedSearchRouteKey,
  type CrossSeedMatch,
  type CrossSeedSearchRoute,
} from "@/lib/cross-seeds";
import { RecordStatus } from "../../../components/cards";
import { Toggle } from "../../../components/controls";
import { WV } from "../../../data/palette";
import { testIds } from "../../../testids";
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
  /** Whether every piece of one is checked before it seeds. */
  crossSeedFullCheck: boolean;
  crossSeedUsenetJobs: boolean;
  /** Whether the search sources are searched for cross-seeds. */
  crossSeedSearch: boolean;
}

interface Answer {
  torrent:
    | (CrossSeedSettings & {
        crossSeedSearchRoute: CrossSeedSearchRoute;
      })
    | null;
}

const ROUTE_COLORS: Record<CrossSeedSearchRoute, string> = {
  OPEN: WV.ok,
  NOT_SAVED: WV.warn,
  DOWN: WV.error,
};

/**
 * Cross-seeds: how a torrent's files are matched to those held, whether the
 * search sources are asked for more, and the sources themselves. Each change
 * saves as it is made.
 */
export function CrossSeedsPanel() {
  const t = useTranslate();
  const [{ data, fetching, error: unread }] = useQuery<{ settings: Answer }>({
    query: CROSS_SEED_SETTINGS_QUERY,
    // The route is saved on another page.
    requestPolicy: "cache-and-network",
  });
  const [, updateSettings] = useMutation<{
    updateSettings: { torrent: CrossSeedSettings | null } | null;
  }>(UPDATE_CROSS_SEED_SETTINGS_MUTATION);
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
              id: "crossSeedFullCheck",
              label: t("next.crossSeed.fullCheck"),
              keywords: "cross seed check verify pieces hash",
              control: {
                kind: "toggle",
                value: values.crossSeedFullCheck,
                onChange: (crossSeedFullCheck) =>
                  change({ crossSeedFullCheck }),
              },
            },
            {
              id: "crossSeedUsenetJobs",
              label: t("next.crossSeed.usenetJobs"),
              keywords: "cross seed usenet nzb finished jobs history",
              control: {
                kind: "toggle",
                value: values.crossSeedUsenetJobs,
                onChange: (crossSeedUsenetJobs) =>
                  change({ crossSeedUsenetJobs }),
              },
            },
            {
              id: "crossSeedSearch",
              label: t("next.crossSeed.search"),
              keywords: "cross seed search source feed",
              control: {
                kind: "custom",
                control: (
                  <span className="flex items-center gap-4 text-[12.5px] text-wv-secondary">
                    <RecordStatus
                      color={ROUTE_COLORS[values.crossSeedSearchRoute]}
                    >
                      {t(crossSeedSearchRouteKey(values.crossSeedSearchRoute))}
                    </RecordStatus>
                    <Toggle
                      checked={values.crossSeedSearch}
                      onChange={(crossSeedSearch) =>
                        change({ crossSeedSearch })
                      }
                      label={t("next.crossSeed.search")}
                      testId={testIds.field("crossSeedSearch")}
                    />
                  </span>
                ),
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
