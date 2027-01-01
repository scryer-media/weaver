// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery } from "urql";
import {
  CROSS_SEED_SETTINGS_QUERY,
  SET_CROSS_SEED_EXCLUSIONS_MUTATION,
  UPDATE_CROSS_SEED_SETTINGS_MUTATION,
} from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import {
  crossSeedMatchOptions,
  crossSeedSearchRouteKey,
  crossSeedTimingRows,
  type CrossSeedMatch,
  type CrossSeedSearchRoute,
  type CrossSeedSearchTimings,
} from "@/lib/cross-seeds";
import { RecordStatus } from "../../../components/cards";
import { Toggle } from "../../../components/controls";
import { useNextDataSelector } from "../../../data/next-data";
import { WV } from "../../../data/palette";
import { useSearchInBuild } from "../../../data/use-search-in-build";
import { MIB } from "../../../features/networking/presentation";
import { testIds } from "../../../testids";
import {
  SettingsBlocks,
  usePanelStatus,
  type FieldSpec,
  type SettingsBlock,
} from "../framework";
import { useCrossSeedSearchSources } from "./CrossSeedSearchSources";

/** The cross-seed settings kept with the torrents' own. */
interface CrossSeedSettings {
  /** Whether any is made or searched for; off, nothing else here shows. */
  crossSeedEnabled: boolean;
  /** How closely a cross-seed's files must be named as those here. */
  crossSeedMatch: CrossSeedMatch;
  /** The most of a partial match's content that may be missing. */
  crossSeedPartialMaxMissingPercent: number;
  /** The most of it that is downloaded without being resumed. */
  crossSeedPartialMaxMissingBytes: number;
  /** Whether each is only told of, and none is made. */
  crossSeedDryRun: boolean;
  /** Whether every piece of one is checked before it seeds. */
  crossSeedFullCheck: boolean;
  crossSeedUsenetJobs: boolean;
  /** Whether the search sources are searched for cross-seeds. */
  crossSeedSearch: boolean;
}

/** What is no source of a cross-seed and is not searched for. */
interface Exclusions {
  categoryIds: number[];
  tags: string[];
}

interface Answer {
  torrent:
    | (CrossSeedSettings & {
        crossSeedSearchRoute: CrossSeedSearchRoute;
        crossSeedSearchTimings: CrossSeedSearchTimings;
      })
    | null;
}

const ROUTE_COLORS: Record<CrossSeedSearchRoute, string> = {
  OPEN: WV.ok,
  NOT_SAVED: WV.warn,
  DOWN: WV.error,
};

/**
 * Cross-seeds: how a torrent's files are matched to those held, what is left
 * out of it, and, on a server built with them, whether the search sources are
 * asked for more, and the sources themselves. Off, only its switch shows. Each
 * change saves as it is made.
 */
export function CrossSeedsPanel() {
  const t = useTranslate();
  const [{ data, fetching, error: unread }, reread] = useQuery<{
    settings: Answer;
    crossSeedExclusions: Exclusions;
    categories: { id: number; name: string }[];
    jobTags: { name: string }[];
  }>({
    query: CROSS_SEED_SETTINGS_QUERY,
    // The route is saved on another page.
    requestPolicy: "cache-and-network",
  });
  const [, updateSettings] = useMutation<{
    updateSettings: { torrent: CrossSeedSettings | null } | null;
  }>(UPDATE_CROSS_SEED_SETTINGS_MUTATION);
  const [, setExclusions] = useMutation<{
    setCrossSeedExclusions: Exclusions;
  }>(SET_CROSS_SEED_EXCLUSIONS_MUTATION);
  const refreshCrossSeeding = useNextDataSelector(
    (data) => data.refreshCrossSeeding,
  );
  // What the form shows: the daemon's copy, under what was changed here.
  const [changed, setChanged] = useState<Partial<CrossSeedSettings>>({});
  // What was left out here, whole: each save sends all of it, so what is shown
  // is never an older copy while one is under way.
  const [chosen, setChosen] = useState<Exclusions | null>(null);
  const [saving, setSaving] = useState(0);
  const [error, setError] = useState<string | null>(null);
  // Saves run one at a time, so a quick run of changes lands in order.
  const queue = useRef<Promise<void>>(Promise.resolve());
  const saved = data?.settings?.torrent ?? null;
  const values = saved ? { ...saved, ...changed } : null;
  // Turned on, the rest shows once the daemon has said what it is.
  const on = !!saved?.crossSeedEnabled && !!values?.crossSeedEnabled;
  const searches = useSearchInBuild() && on;
  const sources = useCrossSeedSearchSources(t, searches);
  const categories = data?.categories ?? [];
  const tags = data?.jobTags ?? [];
  // A fresh copy from the daemon is what the form shows again.
  useEffect(() => setChanged({}), [saved]);

  const failure = unread
    ? (unread.graphQLErrors[0]?.message ?? unread.message)
    : error;
  usePanelStatus(
    failure ?? (saving > 0 ? t("settings.saving") : null),
    failure !== null,
  );

  /** Runs `save` after those before it; `undo` shows the daemon's copy again. */
  const enqueue = (
    save: () => Promise<{ error?: { message: string }; kept: boolean }>,
    undo: () => void,
  ) => {
    setSaving((count) => count + 1);
    queue.current = queue.current.then(async () => {
      const { error: failed, kept } = await save();
      setSaving((count) => count - 1);
      if (failed || !kept) {
        setError(failed?.message ?? t("next.torrents.saveFailed"));
        undo();
        return;
      }
      setError(null);
    });
  };

  const change = (patch: Partial<CrossSeedSettings>) => {
    setChanged((before) => ({ ...before, ...patch }));
    enqueue(
      async () => {
        const result = await updateSettings({ input: { torrent: patch } });
        const kept = !!result.data?.updateSettings;
        if (kept && patch.crossSeedEnabled !== undefined) {
          // The other settings go by it, and so do the other screens.
          reread({ requestPolicy: "network-only" });
          refreshCrossSeeding();
        }
        return { error: result.error, kept };
      },
      () => setChanged({}),
    );
  };

  const excluded = chosen ?? data?.crossSeedExclusions ?? null;
  const exclude = (patch: Partial<Exclusions>) => {
    if (excluded === null) return;
    const input = {
      categoryIds: patch.categoryIds ?? excluded.categoryIds,
      tags: patch.tags ?? excluded.tags,
    };
    setChosen(input);
    enqueue(
      async () => {
        const result = await setExclusions({ input });
        return {
          error: result.error,
          kept: !!result.data?.setCrossSeedExclusions,
        };
      },
      () => setChosen(null),
    );
  };

  const notPartial = values?.crossSeedMatch !== "PARTIAL";
  const enabled: FieldSpec | null = values && {
    id: "crossSeedEnabled",
    label: t("next.torrents.enabled"),
    keywords: "cross seed enable on off",
    control: {
      kind: "toggle",
      value: values.crossSeedEnabled,
      onChange: (crossSeedEnabled) => change({ crossSeedEnabled }),
    },
  };
  const blocks: SettingsBlock[] =
    values && enabled
      ? [
          {
            kind: "section",
            id: "crossSeeds",
            title: t("next.nav.crossSeeds"),
            fields: !on
              ? [enabled]
              : [
                  enabled,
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
                    id: "crossSeedPartialMaxMissingPercent",
                    label: t("next.crossSeed.partialPercent"),
                    keywords: "cross seed partial missing percent",
                    collapsed: notPartial,
                    control: {
                      kind: "number",
                      value: values.crossSeedPartialMaxMissingPercent,
                      min: 0,
                      max: 10,
                      suffix: "%",
                      onChange: (crossSeedPartialMaxMissingPercent) =>
                        change({ crossSeedPartialMaxMissingPercent }),
                    },
                  },
                  {
                    id: "crossSeedPartialMaxMissingBytes",
                    label: t("next.crossSeed.partialBytes"),
                    keywords: "cross seed partial missing size download",
                    collapsed: notPartial,
                    control: {
                      kind: "number",
                      value:
                        Math.round(
                          (values.crossSeedPartialMaxMissingBytes / MIB) * 10,
                        ) / 10,
                      min: 0,
                      max: 1024,
                      precision: 1,
                      suffix: "MiB",
                      onChange: (mib) =>
                        change({
                          crossSeedPartialMaxMissingBytes: Math.round(
                            mib * MIB,
                          ),
                        }),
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
                    id: "crossSeedDryRun",
                    label: t("next.crossSeed.dryRun"),
                    keywords: "cross seed dry run test",
                    control: {
                      kind: "toggle",
                      value: values.crossSeedDryRun,
                      onChange: (crossSeedDryRun) =>
                        change({ crossSeedDryRun }),
                    },
                  },
                  {
                    id: "crossSeedExcludedCategories",
                    label: t("next.crossSeed.excludedCategories"),
                    keywords: "cross seed exclude skip category",
                    control:
                      categories.length === 0
                        ? {
                            kind: "static",
                            value: t("next.postProcessing.noCategories"),
                          }
                        : {
                            kind: "multiselect",
                            values: excluded?.categoryIds.map(String) ?? [],
                            options: categories.map(({ id, name }) => ({
                              value: String(id),
                              label: name,
                            })),
                            placeholder: t("next.crossSeed.nothingExcluded"),
                            onChange: (ids) =>
                              exclude({ categoryIds: ids.map(Number) }),
                          },
                  },
                  {
                    id: "crossSeedExcludedTags",
                    label: t("next.crossSeed.excludedTags"),
                    keywords: "cross seed exclude skip tag",
                    control:
                      tags.length === 0
                        ? { kind: "static", value: t("next.tags.none") }
                        : {
                            kind: "multiselect",
                            values: excluded?.tags ?? [],
                            options: tags.map(({ name }) => ({
                              value: name,
                              label: name,
                            })),
                            placeholder: t("next.crossSeed.nothingExcluded"),
                            onChange: (names) => exclude({ tags: names }),
                          },
                  },
                  ...(searches
                    ? [
                        {
                          id: "crossSeedSearch",
                          label: t("next.crossSeed.search"),
                          keywords: "cross seed search source feed",
                          control: {
                            kind: "custom" as const,
                            control: (
                              <span className="flex items-center gap-4 text-[12.5px] text-wv-secondary">
                                <RecordStatus
                                  color={
                                    ROUTE_COLORS[values.crossSeedSearchRoute]
                                  }
                                >
                                  {t(
                                    crossSeedSearchRouteKey(
                                      values.crossSeedSearchRoute,
                                    ),
                                  )}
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
                        ...crossSeedTimingRows(
                          t,
                          values.crossSeedSearchTimings,
                        ).map(({ id, label, value }) => ({
                          id,
                          label,
                          keywords:
                            "cross seed search source sweep interval limit",
                          control: { kind: "static" as const, value },
                        })),
                      ]
                    : []),
                ],
          },
          ...(searches ? [sources.block] : []),
        ]
      : [];

  return (
    <>
      <SettingsBlocks blocks={blocks} loading={fetching && !data} />
      {searches ? sources.overlays : null}
    </>
  );
}
