// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useMutation, useQuery } from "urql";
import {
  POSTING_SWITCH_QUERY,
  UPDATE_POSTING_SWITCH_MUTATION,
} from "@/graphql/posting";
import { useTranslate } from "@/lib/context/translate-context";
import { SettingsBlocks, type SettingsBlock } from "../framework";

/**
 * Usenet posting: the one switch that turns it on. Off by default; while
 * off nothing of posting shows or runs, and jobs left over stay listed.
 *
 * The switch saves as it moves, as the torrents switch does: there is no
 * draft to keep.
 */
export function PostingPanel() {
  const t = useTranslate();
  const [{ data, fetching }, reexecute] = useQuery<{
    settings: { posting: { enabled: boolean } | null };
  }>({ query: POSTING_SWITCH_QUERY });
  const [updateState, updateSettings] = useMutation(
    UPDATE_POSTING_SWITCH_MUTATION,
  );
  const [error, setError] = useState<string | null>(null);
  const enabled = data?.settings?.posting?.enabled ?? false;

  const save = (next: boolean) => {
    setError(null);
    void updateSettings({ input: { posting: { enabled: next } } }).then(
      (result) => {
        if (result.error || !result.data?.updateSettings) {
          setError(result.error?.message ?? t("next.posting.saveFailed"));
          return;
        }
        void reexecute({ requestPolicy: "network-only" });
      },
    );
  };

  const blocks: SettingsBlock[] = data
    ? [
        {
          kind: "section",
          id: "enabled",
          title: t("next.settings.panel.posting"),
          note: error ?? undefined,
          fields: [
            {
              id: "enabled",
              label: t("next.posting.enabled"),
              help: t("next.posting.enabledHelp"),
              keywords: "posting upload post usenet",
              control: {
                kind: "toggle",
                value: enabled,
                disabled: updateState.fetching,
                onChange: save,
              },
            },
          ],
        },
      ]
    : [];

  return <SettingsBlocks blocks={blocks} loading={fetching && !data} />;
}
