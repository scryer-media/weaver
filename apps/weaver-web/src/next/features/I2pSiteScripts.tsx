// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useMutation } from "urql";
import { I2P_SITE_SCRIPTS_MUTATION } from "@/graphql/i2p";
import { useTranslate } from "@/lib/context/translate-context";
import { i2pChangeFailure, i2pHostShort } from "@/lib/i2p";
import type { FailedRequest } from "@/lib/refusal";
import { ConfirmDialog } from "../components/ConfirmDialog";
import { testIds } from "../testids";

/** Asks whether the site at `host`, opened for the first time, runs scripts. */
export function I2pSiteScriptsDialog({
  host,
  onSet,
  onCancel,
}: {
  host: string;
  /** Its scripts were chosen, on or off. */
  onSet: () => void;
  onCancel: () => void;
}) {
  const t = useTranslate();
  const [{ fetching }, setScripts] = useMutation<
    { setI2pSiteScripts: boolean },
    { host: string; scripts: boolean }
  >(I2P_SITE_SCRIPTS_MUTATION);
  const [unset, setUnset] = useState<{
    error: FailedRequest | undefined;
  } | null>(null);
  const choose = async (scripts: boolean) => {
    setUnset(null);
    const { data, error } = await setScripts({ host, scripts });
    if (data && !error) onSet();
    else setUnset({ error });
  };
  return (
    <ConfirmDialog
      open
      title={i2pHostShort(host)}
      fullTitle={host}
      testId={testIds.dialog("i2p-site-scripts")}
      destructive={false}
      confirmLabel={t("next.i2p.browsing.loadScripts")}
      alternative={{
        label: t("next.i2p.browsing.noScripts"),
        plain: true,
        onConfirm: () => void choose(false),
      }}
      busy={fetching}
      onConfirm={() => void choose(true)}
      onDismiss={() => {
        if (!fetching) onCancel();
      }}
      body={
        <div className="flex flex-col gap-2">
          <div>{t("next.i2p.browsing.scriptsAsk")}</div>
          {unset === null ? null : (
            <div role="alert" className="text-wv-error">
              {i2pChangeFailure(t, unset.error, t("next.settings.saveFailed"))}
            </div>
          )}
        </div>
      }
    />
  );
}
