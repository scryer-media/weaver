// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { useMutation, useQuery, type OperationResult } from "urql";
import {
  I2P_LIST_SETTINGS_MUTATION,
  I2P_NAMES_QUERY,
  I2P_OWN_LIST_MUTATION,
  I2P_REMOVE_NAME_MUTATION,
  I2P_REMOVE_OWN_LIST_MUTATION,
  I2P_SAVE_NAME_MUTATION,
  I2P_STARTER_LIST_QUERY,
} from "@/graphql/i2p";
import {
  i2pChangeFailure,
  i2pListOriginKey,
  i2pUpdatedRelease,
  i2pUpdateFailureKey,
  readI2pList,
  type I2pChangeOutcome,
  type I2pName,
  type I2pStarterListState,
} from "@/lib/i2p";
import { useTranslate } from "@/lib/context/translate-context";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import { onTv } from "@/next/components/tv-frame";
import {
  DangerButton,
  SecondaryButton,
  TextArea,
  TextField,
  Toggle,
} from "@/next/components/controls";
import { testIds } from "@/next/testids";

// List contents are untrusted. Display inert text and isolate each value
// from surrounding labels, including when the text direction changes.
function Entries({ list }: { list: I2pStarterListState }) {
  const t = useTranslate();
  return (
    <div className="max-h-72 overflow-auto border border-wv-hairline p-3 text-[12px]">
      <h4 className="font-medium">
        {t("next.i2p.sources")} · {list.sources.length}
      </h4>
      <ul>
        {list.sources.map(({ kind, location, operator, origin }, index) => (
          <li
            key={location}
            data-testid={testIds.row("i2p-sources", String(index + 1))}
            className="py-1"
          >
            <span className="font-mono break-all">
              #{index + 1} · {kind === "UPLOAD" && "SU3 · SHA-256 · "}
              <bdi dir="ltr">{location}</bdi>
            </span>
            <div className="text-wv-secondary">
              {t(i2pListOriginKey[origin])}
              {operator && (
                <>
                  {" · "}
                  <bdi>{operator}</bdi>
                </>
              )}
            </div>
          </li>
        ))}
      </ul>
      <h4 className="mt-3 font-medium">
        {t("next.i2p.signers")} · {list.signers.length}
      </h4>
      <ul>
        {list.signers.map(({ name, fingerprintSha256, origin }) => (
          <li
            key={name}
            data-testid={testIds.row("i2p-signers", name)}
            className="py-1"
          >
            <bdi className="font-mono break-all">{name}</bdi>
            <div className="text-wv-secondary">
              {t(i2pListOriginKey[origin])}
            </div>
            <div dir="ltr" className="font-mono break-all text-wv-secondary">
              SHA-256 · {fingerprintSha256}
            </div>
          </li>
        ))}
      </ul>
    </div>
  );
}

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
  const row = "flex flex-wrap items-center justify-between gap-3";
  return (
    <div className="flex min-w-0 flex-col gap-3 px-4 py-4 text-[13px] sm:px-6">
      <dl className="flex flex-col gap-2">
        <div className={row}>
          <dt>{t("next.i2p.builtInList")}</dt>
          <dd data-testid={testIds.field("i2p-built-in-release")}>
            v{list.builtInRelease}
            {list.builtInDisabled && <> · {t("next.common.off")}</>}
          </dd>
        </div>
        {updated !== null && (
          <div className={row}>
            <dt>{t("next.i2p.updatedList")}</dt>
            <dd data-testid={testIds.field("i2p-updated-release")}>
              v{updated}
            </dd>
          </div>
        )}
      </dl>
      {list.autoUpdateOffered && (
        <div className={row}>
          <span>{t("next.i2p.autoUpdate")}</span>
          <Toggle
            testId={testIds.field("i2p-auto-update")}
            label={t("next.i2p.autoUpdate")}
            checked={list.autoUpdate}
            disabled={busy}
            onChange={(autoUpdate) =>
              void change(() => saveSettings({ input: { autoUpdate } }))
            }
          />
        </div>
      )}
      {list.autoUpdateOffered && list.autoUpdate && list.updateFailure && (
        <p
          role="status"
          data-testid={testIds.field("i2p-update-failure")}
          className="text-wv-error-text"
        >
          {t(i2pUpdateFailureKey[list.updateFailure])}
        </p>
      )}
      <div className={row}>
        <span>{t("next.i2p.disableBuiltIn")}</span>
        <Toggle
          testId={testIds.field("i2p-disable-built-in")}
          label={t("next.i2p.disableBuiltIn")}
          checked={list.builtInDisabled}
          disabled={busy}
          onChange={(builtInDisabled) =>
            void change(() => saveSettings({ input: { builtInDisabled } }))
          }
        />
      </div>
      <div className={row}>
        <span>{t("next.i2p.ownList")}</span>
        <div className="flex flex-wrap items-center gap-2">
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
      </div>
      {list.sources.length > 0 || list.signers.length > 0 ? (
        <Entries list={list} />
      ) : (
        <p data-testid={testIds.tableEmpty("i2p-sources")}>
          {t("next.i2p.blocked.needsSources")}
        </p>
      )}
      {changing && <p role="status">{t("settings.saving")}</p>}
      {read.error && (
        <SecondaryButton
          testId={testIds.tableAction("i2p-list-retry")}
          onClick={() => refresh({ requestPolicy: "network-only" })}
        >
          {t("next.networking.retry")}
        </SecondaryButton>
      )}
      {error && (
        <p
          role="alert"
          data-testid={testIds.field("i2p-list-error")}
          className="text-wv-error-text"
        >
          {error}
        </p>
      )}
      {saved && (
        <p role="status" data-testid={testIds.field("i2p-list-saved")}>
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

export function I2pNames({
  onChanged,
}: {
  onChanged: () => Promise<I2pChangeOutcome>;
}) {
  const t = useTranslate();
  const [cursors, setCursors] = useState<string[]>([]);
  const after = cursors.at(-1) ?? null;
  const [read, refresh] = useQuery<{
    i2pNames: { items: I2pName[]; more: boolean };
  }>({
    query: I2P_NAMES_QUERY,
    variables: { after },
    requestPolicy: "network-only",
  });
  const [draft, setDraft] = useState<I2pName>({ name: "", addressBase64: "" });
  const [remove, setRemove] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [{ fetching: saving }, saveName] = useMutation(I2P_SAVE_NAME_MUTATION);
  const [{ fetching: removing }, removeName] = useMutation(
    I2P_REMOVE_NAME_MUTATION,
  );
  const busy = saving || removing || read.fetching;
  const page = read.data?.i2pNames;
  const next = page?.more ? page.items.at(-1)?.name : undefined;
  const commit = async (name: string | null) => {
    const result = name
      ? await removeName({ name })
      : await saveName({ input: draft });
    setRemove(null);
    if (result.error || !result.data) {
      setError(
        i2pChangeFailure(t, result.error, t("next.settings.saveFailed")),
      );
      return;
    }
    setError(null);
    setDraft({ name: "", addressBase64: "" });
    if (after === null) refresh({ requestPolicy: "network-only" });
    else setCursors([]);
    void onChanged();
  };
  return (
    <div className="flex flex-col gap-2 px-4 py-3 text-[13px] sm:px-6">
      <TextField
        label={t("next.files.name")}
        value={draft.name}
        placeholder="….i2p"
        onChange={(name) => setDraft({ ...draft, name })}
      />
      <TextArea
        label={t("next.dns.address")}
        value={draft.addressBase64}
        placeholder="I2P Base64"
        onChange={(addressBase64) => setDraft({ ...draft, addressBase64 })}
      />
      <SecondaryButton
        disabled={
          busy ||
          !draft.name ||
          !draft.addressBase64 ||
          draft.addressBase64.length > 524
        }
        onClick={() => void commit(null)}
      >
        {t("action.save")}
      </SecondaryButton>
      {error && (
        <p role="alert" className="text-wv-error-text">
          {error}
        </p>
      )}
      {read.error ? (
        <SecondaryButton
          onClick={() => refresh({ requestPolicy: "network-only" })}
        >
          {t("next.networking.retry")}
        </SecondaryButton>
      ) : (
        page?.items.map(({ name, addressBase64 }) => (
          <div
            key={name}
            className="flex items-center justify-between gap-2 border-t border-wv-hairline py-1"
          >
            <button
              type="button"
              className="min-w-0 cursor-pointer text-left break-all text-wv-accent"
              onClick={() => setDraft({ name, addressBase64 })}
            >
              {name}
            </button>
            <DangerButton disabled={busy} onClick={() => setRemove(name)}>
              {t("next.common.remove")}
            </DangerButton>
          </div>
        ))
      )}
      <div className="flex justify-between">
        {after && (
          <SecondaryButton
            disabled={busy}
            onClick={() => setCursors(cursors.slice(0, -1))}
          >
            {t("next.vpn.previousPage")}
          </SecondaryButton>
        )}
        {next && !read.error && (
          <SecondaryButton
            disabled={busy}
            onClick={() => setCursors([...cursors, next])}
          >
            {t("next.vpn.nextPage")}
          </SecondaryButton>
        )}
      </div>
      <ConfirmDialog
        open={remove !== null}
        title={t("next.common.remove")}
        body={remove}
        busy={removing}
        onConfirm={() => {
          if (remove) void commit(remove);
        }}
        onDismiss={() => setRemove(null)}
      />
    </div>
  );
}
