// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { useMutation, useQuery, type OperationResult } from "urql";
import {
  I2P_LIST_SETTINGS_MUTATION,
  I2P_OWN_LIST_MUTATION,
  I2P_REMOVE_OWN_LIST_MUTATION,
  I2P_STARTER_LIST_QUERY,
} from "@/graphql/i2p";
import {
  i2pChangeFailure,
  i2pUpdatedRelease,
  i2pUpdateFailureKey,
  readI2pList,
  type I2pChangeOutcome,
  type I2pStarterListState,
} from "@/lib/i2p";
import { useTranslate } from "@/lib/context/translate-context";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import { Icon } from "@/next/components/icons";
import { onTv } from "@/next/components/tv-frame";
import {
  DangerButton,
  SecondaryButton,
  Toggle,
} from "@/next/components/controls";
import { FormRow } from "@/next/components/rows";
import { testIds } from "@/next/testids";

/** The starter list in effect, and the three choices that make it. */
export function I2pStarterList({
  onChanged,
}: {
  onChanged: () => Promise<I2pChangeOutcome>;
}) {
  const t = useTranslate();
  const fileInput = useRef<HTMLInputElement>(null);
  const [read, refresh] = useQuery<{ i2pStarterList: I2pStarterListState }>({
    query: I2P_STARTER_LIST_QUERY,
    requestPolicy: "network-only",
  });
  const [, saveSettings] = useMutation(I2P_LIST_SETTINGS_MUTATION);
  const [, setOwnList] = useMutation(I2P_OWN_LIST_MUTATION);
  const [, removeOwnList] = useMutation(I2P_REMOVE_OWN_LIST_MUTATION);
  const [confirm, setConfirm] = useState(false);
  const [changing, setChanging] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [saved, setSaved] = useState(false);
  const list = read.data?.i2pStarterList;
  const busy = changing || read.fetching;

  const change = async (mutation: () => Promise<OperationResult>) => {
    if (busy) return;
    setChanging(true);
    setError(null);
    setSaved(false);
    try {
      const result = await mutation();
      if (result.error || !result.data) {
        setError(
          i2pChangeFailure(t, result.error, t("next.settings.saveFailed")),
        );
        return;
      }
    } catch {
      // Only reading the chosen file throws.
      setError(t("next.i2p.invalid"));
      return;
    } finally {
      setConfirm(false);
      setChanging(false);
    }
    refresh({ requestPolicy: "network-only" });
    // Done only once the router has applied the change; a blocked reason
    // shows in the router status instead.
    setSaved((await onChanged()) === "done");
  };

  if (!list) {
    return (
      <div className="px-4 py-4 text-[13px] sm:px-6">
        {read.error ? (
          <SecondaryButton
            testId={testIds.tableAction("i2p-list-retry")}
            onClick={() => refresh({ requestPolicy: "network-only" })}
          >
            {t("next.networking.retry")}
          </SecondaryButton>
        ) : (
          <p role="status">{t("next.common.loading")}</p>
        )}
      </div>
    );
  }
  const updated = i2pUpdatedRelease(list);
  // A read-only value, as the settings pages draw one.
  const value = "font-wv-mono text-[12px] break-all text-wv-muted";
  // What the list says outside its rows, at the rows' own side padding.
  const note = "border-b border-wv-hairline px-4 py-[14px] text-[13px] sm:px-6";
  return (
    <div className="flex min-w-0 flex-col">
      <FormRow label={t("next.i2p.builtInList")}>
        <span
          data-testid={testIds.field("i2p-built-in-release")}
          className={value}
        >
          v{list.builtInRelease}
          {list.builtInDisabled && <> · {t("next.common.off")}</>}
        </span>
        <ListLink release={list.builtInRelease} id="i2p-built-in-view" />
      </FormRow>
      {updated !== null && (
        <FormRow label={t("next.i2p.updatedList")}>
          <span
            data-testid={testIds.field("i2p-updated-release")}
            className={value}
          >
            v{updated}
          </span>
          <ListLink release={updated} id="i2p-updated-view" />
        </FormRow>
      )}
      {list.autoUpdateOffered && (
        <FormRow label={t("next.i2p.autoUpdate")}>
          <Toggle
            testId={testIds.field("i2p-auto-update")}
            label={t("next.i2p.autoUpdate")}
            checked={list.autoUpdate}
            disabled={busy}
            onChange={(autoUpdate) =>
              void change(() => saveSettings({ input: { autoUpdate } }))
            }
          />
        </FormRow>
      )}
      {list.autoUpdateOffered && list.autoUpdate && list.updateFailure && (
        <p
          role="status"
          data-testid={testIds.field("i2p-update-failure")}
          className={`${note} text-wv-error-text`}
        >
          {t(i2pUpdateFailureKey[list.updateFailure])}
        </p>
      )}
      <FormRow label={t("next.i2p.enableBuiltIn")}>
        <Toggle
          testId={testIds.field("i2p-enable-built-in")}
          label={t("next.i2p.enableBuiltIn")}
          checked={!list.builtInDisabled}
          disabled={busy}
          onChange={(enabled) =>
            void change(() =>
              saveSettings({ input: { builtInDisabled: !enabled } }),
            )
          }
        />
      </FormRow>
      <FormRow label={t("next.i2p.ownList")}>
        <div className="flex flex-wrap items-center justify-end gap-3">
          {onTv() ? null : (
            <>
              <input
                data-testid={testIds.field("i2p-own-list")}
                className="hidden"
                ref={fileInput}
                type="file"
                accept=".json,application/json"
                disabled={busy}
                aria-label={t("next.i2p.ownList")}
                onChange={(event) => {
                  const file = event.target.files?.[0];
                  event.target.value = "";
                  if (file)
                    void change(async () =>
                      setOwnList({ json: await readI2pList(file) }),
                    );
                }}
              />
              <SecondaryButton
                testId={testIds.tableAction("i2p-own-list")}
                disabled={busy}
                onClick={() => fileInput.current?.click()}
              >
                {list.ownList
                  ? t("next.i2p.replaceList")
                  : t("next.files.choose")}
              </SecondaryButton>
            </>
          )}
          {list.ownList && (
            <DangerButton
              testId={testIds.tableAction("i2p-own-list-remove")}
              disabled={busy}
              onClick={() => setConfirm(true)}
            >
              {t("next.common.remove")}
            </DangerButton>
          )}
        </div>
      </FormRow>
      {list.release === null && !list.ownList && (
        <p data-testid={testIds.tableEmpty("i2p-sources")} className={note}>
          {t("next.i2p.blocked.needsSources")}
        </p>
      )}
      {changing && (
        <p role="status" className={note}>
          {t("settings.saving")}
        </p>
      )}
      {read.error && (
        <div className={note}>
          <SecondaryButton
            testId={testIds.tableAction("i2p-list-retry")}
            onClick={() => refresh({ requestPolicy: "network-only" })}
          >
            {t("next.networking.retry")}
          </SecondaryButton>
        </div>
      )}
      {error && (
        <p
          role="alert"
          data-testid={testIds.field("i2p-list-error")}
          className={`${note} text-wv-error-text`}
        >
          {error}
        </p>
      )}
      {saved && (
        <p
          role="status"
          data-testid={testIds.field("i2p-list-saved")}
          className={note}
        >
          {t("next.settings.saved")}
        </p>
      )}
      <ConfirmDialog
        testId={testIds.dialog("i2p-own-list-remove")}
        open={confirm}
        title={t("next.i2p.list")}
        body={t("next.i2p.removeOwnList")}
        busy={changing}
        onConfirm={() => void change(() => removeOwnList({}))}
        onDismiss={() => setConfirm(false)}
      />
    </div>
  );
}

/** The published list of one release, opened in a new tab. */
function ListLink({ release, id }: { release: number; id: string }) {
  const t = useTranslate();
  return (
    <a
      href={`https://github.com/scryer-media/i2p-datasets/blob/v${release}/i2p-starter-list.json`}
      target="_blank"
      rel="noopener noreferrer"
      data-testid={testIds.tableAction(id)}
      className="ml-3 inline-flex items-center gap-[5px] text-[12px] whitespace-nowrap text-wv-muted underline-offset-2 hover:text-wv-fg hover:underline"
    >
      {t("next.i2p.viewList")}
      <Icon name="external" size={13} className="flex-none" />
    </a>
  );
}
