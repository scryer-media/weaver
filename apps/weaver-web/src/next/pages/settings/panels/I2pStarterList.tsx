// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { useClient, useMutation, useQuery } from "urql";
import {
  I2P_ACCEPT_MUTATION,
  I2P_BOOTSTRAP_QUERY,
  I2P_NAMES_QUERY,
  I2P_PREVIEW_QUERY,
  I2P_REMOVE_NAME_MUTATION,
  I2P_REVOKE_MUTATION,
  I2P_SAVE_NAME_MUTATION,
} from "@/graphql/i2p";
import {
  listConfirmation,
  readI2pList,
  type I2pBootstrap,
  type I2pName,
  type I2pPreview,
  type ReviewedList,
} from "@/lib/i2p";
import { useTranslate } from "@/lib/context/translate-context";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import {
  CheckBox,
  DangerButton,
  PrimaryButton,
  SecondaryButton,
  TextArea,
  TextField,
} from "@/next/components/controls";
import { testIds } from "@/next/testids";

// List contents are untrusted. Display inert text and isolate each value
// from surrounding labels, including when the text direction changes.
function Sources({ list }: { list: I2pBootstrap | I2pPreview }) {
  const t = useTranslate();
  return (
    <div className="max-h-56 overflow-auto border border-wv-hairline p-3">
      <p className="font-medium">HTTPS · {list.sources.length}</p>
      <ul className="font-mono text-[12px] break-all">
        {list.sources.map((url) => (
          <li key={url}>
            <bdi dir="ltr">{url}</bdi>
          </li>
        ))}
      </ul>
      <p className="mt-3 font-medium">
        {t("next.i2p.signers")} · {list.signers.length}
      </p>
      <ul className="font-mono text-[12px] break-all">
        {list.signers.map((signer) => (
          <li key={signer.name}>
            <bdi>{signer.name}</bdi>
            {"fingerprintSha256" in signer && (
              <div dir="ltr" className="text-wv-secondary">
                SHA-256 · {String(signer.fingerprintSha256)}
              </div>
            )}
          </li>
        ))}
      </ul>
      {"names" in list && (
        <>
          <p className="mt-3 font-medium">
            {t("next.i2p.names")} · {list.names.length}
          </p>
          <ul className="font-mono text-[12px] break-all">
            {list.names.map((name) => (
              <li key={name}>
                <bdi>{name}</bdi>
              </li>
            ))}
          </ul>
        </>
      )}
    </div>
  );
}

export function I2pStarterList({
  dnsProfileId,
  onChanged,
}: {
  dnsProfileId: number | null;
  onChanged: () => void;
}) {
  const t = useTranslate();
  const client = useClient();
  const fileInput = useRef<HTMLInputElement>(null);
  const [read, refresh] = useQuery<{ i2pBootstrap: I2pBootstrap }>({
    query: I2P_BOOTSTRAP_QUERY,
    requestPolicy: "network-only",
  });
  const [{ fetching: accepting }, accept] = useMutation(I2P_ACCEPT_MUTATION);
  const [{ fetching: clearing }, revoke] = useMutation(I2P_REVOKE_MUTATION);
  const [confirm, setConfirm] = useState(false);
  const [reading, setReading] = useState(false);
  const [review, setReview] = useState<ReviewedList | null>(null);
  const [trusted, setTrusted] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [saved, setSaved] = useState(false);
  const current = read.data?.i2pBootstrap;
  const busy = reading || accepting || clearing || read.fetching;
  const input = listConfirmation(review, trusted, dnsProfileId);

  const inspect = async (file: File) => {
    setReading(true);
    setSaved(false);
    setError(null);
    setReview(null);
    setTrusted(null);
    try {
      const json = await readI2pList(file);
      const result = await client
        .query<{ previewI2pList: I2pPreview }>(
          I2P_PREVIEW_QUERY,
          { json },
          { requestPolicy: "network-only", preferGetMethod: false },
        )
        .toPromise();
      if (result.error || !result.data) {
        setError(
          result.error?.graphQLErrors[0]?.message ?? t("next.i2p.invalid"),
        );
      } else {
        setReview({ json, preview: result.data.previewI2pList });
      }
    } catch {
      setError(t("next.i2p.invalid"));
    } finally {
      setReading(false);
    }
  };
  const commit = async (clear: boolean) => {
    if (busy || (!clear && !input)) return;
    setError(null);
    setSaved(false);
    const result = clear ? await revoke({}) : await accept(input!);
    setConfirm(false);
    setTrusted(null);
    if (result.error || !result.data) {
      setError(
        result.error?.graphQLErrors[0]?.message ??
          t("next.settings.saveFailed"),
      );
      return;
    }
    setReview(null);
    setSaved(true);
    refresh({ requestPolicy: "network-only" });
    onChanged();
  };

  return (
    <div className="flex min-w-0 flex-col gap-3 px-4 py-4 text-[13px] sm:px-6">
      {read.error ? (
        <SecondaryButton
          onClick={() => refresh({ requestPolicy: "network-only" })}
        >
          {t("next.networking.retry")}
        </SecondaryButton>
      ) : current && current.sources.length > 0 ? (
        <details>
          <summary
            data-testid={testIds.tableAction("i2p-sources")}
            className="cursor-pointer"
          >
            {t("next.settings.saved")} · HTTPS × {current.sources.length}
          </summary>
          <Sources list={current} />
          <DangerButton
            testId={testIds.tableAction("i2p-revoke")}
            className="mt-2"
            disabled={busy}
            onClick={() => setConfirm(true)}
          >
            {t("next.i2p.revoke")}
          </DangerButton>
        </details>
      ) : current ? (
        <p data-testid={testIds.tableEmpty("i2p-sources")}>
          {t("next.rail.noneConfigured")}
        </p>
      ) : null}
      <div className="flex flex-wrap items-center gap-3">
        <input
          data-testid={testIds.field("i2p-list")}
          className="hidden"
          ref={fileInput}
          type="file"
          accept=".json,application/json"
          disabled={busy}
          aria-label={t("next.i2p.list")}
          onChange={(event) => {
            const file = event.target.files?.[0];
            event.target.value = "";
            if (file) void inspect(file);
          }}
        />
        <SecondaryButton
          disabled={busy}
          onClick={() => fileInput.current?.click()}
        >
          {t("next.files.choose")}
        </SecondaryButton>
        <span className="text-wv-muted">JSON v1 · UTF-8 · ≤ 1 MiB</span>
      </div>
      {reading && <p role="status">{t("next.common.loading")}</p>}
      {review && (
        <>
          <p
            data-testid={testIds.field("i2p-digest")}
            className="font-mono text-[12px] break-all"
            dir="ltr"
          >
            v{review.preview.version} · SHA-256 · {review.preview.sha256}
          </p>
          <Sources list={review.preview} />
          <div className="flex items-start gap-2">
            <CheckBox
              testId={testIds.field("i2p-trust")}
              label={t("next.i2p.trust")}
              checked={trusted === review.preview.sha256}
              disabled={busy}
              onChange={(ok) => setTrusted(ok ? review.preview.sha256 : null)}
            />
            <span>{t("next.i2p.trust")}</span>
          </div>
          {dnsProfileId === null && (
            <p role="status">DNS · HTTPS · {t("next.rail.noneConfigured")}</p>
          )}
          <div className="flex justify-end gap-2">
            <SecondaryButton
              disabled={busy}
              onClick={() => {
                setReview(null);
                setTrusted(null);
              }}
            >
              {t("action.cancel")}
            </SecondaryButton>
            <PrimaryButton
              testId={testIds.tableAction("i2p-accept")}
              disabled={!input || busy || !!read.error}
              onClick={() => void commit(false)}
            >
              {t("next.common.confirm")}
            </PrimaryButton>
          </div>
        </>
      )}
      {error && (
        <p role="alert" className="text-wv-error-text">
          {error}
        </p>
      )}
      {saved && <p role="status">{t("next.settings.saved")}</p>}
      <ConfirmDialog
        testId={testIds.dialog("i2p-revoke")}
        open={confirm}
        title={t("next.i2p.list")}
        body={t("next.i2p.revoke")}
        busy={clearing}
        onConfirm={() => void commit(true)}
        onDismiss={() => setConfirm(false)}
      />
    </div>
  );
}

export function I2pNames({ onChanged }: { onChanged: () => void }) {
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
        result.error?.graphQLErrors[0]?.message ??
          t("next.settings.saveFailed"),
      );
      return;
    }
    setError(null);
    setDraft({ name: "", addressBase64: "" });
    if (after === null) refresh({ requestPolicy: "network-only" });
    else setCursors([]);
    onChanged();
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
