// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { postingIds } from "@/next/testids";
import { PrimaryButton, SecondaryButton } from "../../../components/controls";
import {
  usePostingOptIn,
  usePostingOptOut,
} from "../../../features/posting/use-posting-opt-in";
import { useUploadPresence } from "../../../data/use-posting-shown";
import { SettingsBlocks, type SettingsBlock } from "../framework";

/**
 * Usenet uploads: off by default, and turned on by accepting the rights
 * notice, which is kept dismissed for the instance once accepted. While off
 * nothing of posting shows or runs, and jobs left over stay listed.
 */
export function PostingPanel() {
  const t = useTranslate();
  const presence = useUploadPresence();
  const optIn = usePostingOptIn();
  const optOut = usePostingOptOut();
  const enabled = optIn.enabled;

  const blocks: SettingsBlock[] = presence
    ? [
        {
          kind: "section",
          id: "enabled",
          title: t("next.settings.panel.posting"),
          fields: [
            {
              id: "enabled",
              label: t("next.posting.optIn.title"),
              keywords: "posting upload post usenet",
              control: {
                kind: "custom",
                summary: enabled
                  ? t("next.posting.optOut.button")
                  : t("next.posting.optIn.confirm"),
                control: enabled ? (
                  <SecondaryButton
                    onClick={optOut.ask}
                    testId={postingIds.optOut}
                  >
                    {t("next.posting.optOut.button")}
                  </SecondaryButton>
                ) : (
                  <PrimaryButton
                    onClick={() => optIn.ask()}
                    testId={postingIds.optInOpen}
                  >
                    {t("next.posting.optIn.confirm")}
                  </PrimaryButton>
                ),
              },
            },
          ],
        },
      ]
    : [];

  return (
    <>
      <SettingsBlocks blocks={blocks} loading={!presence} />
      {optIn.dialog}
      {optOut.dialog}
    </>
  );
}
