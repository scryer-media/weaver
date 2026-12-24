// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useLayoutEffect, useRef, type Ref } from "react";
import { useBackDismiss } from "@/lib/android-back";
import { useTranslate } from "@/lib/context/translate-context";
import {
  NEW_SMB_SHARE,
  foundHost,
  outcomeKey,
  pickedShare,
  serverName,
  sharePlace,
  signInNeeds,
  type SmbServerFound,
  type SmbShare,
  type SmbShareForm,
} from "@/lib/smb-shares";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import {
  TvAlert,
  TvButton,
  TvCard,
  TvField,
  TvNote,
  TvNumberField,
  TvRow,
  TvScreen,
  TvScroll,
  TvSection,
} from "../../../components/tv";
import { formatSize } from "../../../data/format";
import { usePhoneBack } from "../../../shell/PhoneShell";
import { settingsIds, testIds } from "../../../testids";
import {
  useHostShares,
  useServerSearch,
  useShareEditor,
} from "./share-operations";

/*
 * SMB shares in the TV app: a screen of the shares that are saved and the
 * servers on the network, and one of a server, to sign in to and pick a share
 * from, or to edit a share already saved.
 */

/** The saved shares and the servers that answer on the local network. */
export function TvSharesScreen({
  shares,
  failure,
  focusShare,
  onFocused,
  onOpenShare,
  onOpenServer,
}: {
  shares: readonly SmbShare[];
  failure: string | null;
  /** The share just saved, to put focus on once it is listed. */
  focusShare: number | null;
  onFocused: () => void;
  onOpenShare: (share: SmbShare) => void;
  /** Opens a server found, or with none the screen for typing an address. */
  onOpenServer: (server: SmbServerFound | null) => void;
}) {
  const t = useTranslate();
  const back = usePhoneBack();
  const { search, failure: searchFailure, waiting } = useServerSearch();
  const servers = search?.servers ?? [];
  const outcome = search?.outcome ?? null;

  const saved = useRef<HTMLDivElement>(null);
  const found = useRef<HTMLDivElement>(null);
  // Until a key is pressed focus goes to the first server found, and before
  // there is one to the first saved share.
  const touched = useRef(false);
  const anySaved = shares.length > 0;
  const anyFound = servers.length > 0;
  useLayoutEffect(() => {
    if (touched.current) return;
    const card = anyFound ? found.current : anySaved ? saved.current : null;
    card?.querySelector("button")?.focus();
  }, [anyFound, anySaved]);

  const listed = shares.findIndex((share) => share.id === focusShare);
  useEffect(() => {
    if (listed < 0) return;
    saved.current?.querySelectorAll("button")[listed]?.focus();
    onFocused();
  }, [listed, onFocused]);

  return (
    <TvScreen
      title={t("next.settings.panel.shares")}
      crumb={t("nav.settings")}
      onKeyDown={() => {
        touched.current = true;
      }}
      bar={
        <TvButton onClick={() => onOpenServer(null)}>
          {t("next.shares.enterAddress")}
        </TvButton>
      }
      onBack={back}
    >
      <TvScroll>
        {failure === null ? null : <TvAlert>{failure}</TvAlert>}
        {anySaved ? (
          <TvSection label={t("next.shares.saved")}>
            <TvCard ref={saved}>
              {shares.map((share) => (
                <TvRow
                  key={share.id}
                  testId={testIds.row("shares", String(share.id))}
                  cells={[
                    [share.name, 2],
                    [sharePlace(share), 2.4],
                    ["", 1.2],
                  ]}
                  onClick={() => onOpenShare(share)}
                />
              ))}
            </TvCard>
          </TvSection>
        ) : null}
        <TvSection
          label={t("next.shares.onNetwork")}
          mark={waiting ? t("next.shares.searchingMark") : null}
        >
          {anyFound ? (
            <TvCard ref={found}>
              {servers.map((server) => (
                <TvRow
                  key={server.id}
                  testId={settingsIds.shareServer(server.id)}
                  cells={[
                    [server.name ?? foundHost(server), 2],
                    [server.name === null ? "" : foundHost(server), 2.4],
                    ["", 1.2],
                  ]}
                  onClick={() => onOpenServer(server)}
                />
              ))}
            </TvCard>
          ) : null}
          {searchFailure === null ? null : <TvAlert>{searchFailure}</TvAlert>}
          {outcome !== null && outcome !== "OK" ? (
            <TvAlert>{t(outcomeKey(outcome))}</TvAlert>
          ) : null}
          {outcome === "OK" && !anyFound ? (
            <TvNote>{t("next.shares.noServers")}</TvNote>
          ) : null}
          {search && search.dropped > 0 ? (
            <TvNote>
              {t("next.shares.dropped", { count: search.dropped })}
            </TvNote>
          ) : null}
        </TvSection>
      </TvScroll>
    </TvScreen>
  );
}

function useSharesCrumb(): string {
  const t = useTranslate();
  return `${t("nav.settings")} / ${t("next.settings.panel.shares")}`;
}

/** Username and domain side by side. */
function AccountFields({
  form,
  patch,
  usernameRef,
}: {
  form: SmbShareForm;
  patch: (next: Partial<SmbShareForm>) => void;
  usernameRef?: Ref<HTMLInputElement>;
}) {
  const t = useTranslate();
  return (
    <div className="flex flex-none gap-4">
      <TvField
        ref={usernameRef}
        className="flex-[58_1_0]"
        testId={testIds.field("shareUsername")}
        label={t("next.providers.username")}
        secret
        value={form.username}
        onChange={(username) => patch({ username })}
      />
      <TvField
        className="flex-[42_1_0]"
        testId={testIds.field("shareDomain")}
        label={t("next.shares.domain")}
        value={form.domain}
        onChange={(domain) => patch({ domain })}
      />
    </div>
  );
}

/** One server: its sign-in, and once signed in its shares, of which one picked is saved. */
export function TvServerScreen({
  server,
  onSaved,
  onClose,
}: {
  /** The server as it was found; null to type an address. */
  server: SmbServerFound | null;
  onSaved: (id: number | null) => void;
  onClose: () => void;
}) {
  const t = useTranslate();
  useBackDismiss(true, onClose);
  const editor = useShareEditor({
    saved: null,
    start: server
      ? { ...NEW_SMB_SHARE, host: foundHost(server), port: server.port }
      : NEW_SMB_SHARE,
    onSaved,
  });
  const { form, listing: account } = editor;
  const { answer, failure, listing, list, clear } = useHostShares();
  const name = serverName(form.host, server);

  const host = useRef<HTMLInputElement>(null);
  const username = useRef<HTMLInputElement>(null);
  const password = useRef<HTMLInputElement>(null);
  const card = useRef<HTMLDivElement>(null);

  // The shares are those of the server and account they were asked with, so
  // they go once either is edited.
  const patch = (next: Partial<SmbShareForm>) => {
    clear();
    editor.clearError();
    editor.patch(next);
  };
  const signIn = () => {
    if (listing) return;
    const missing = signInNeeds(form);
    if (missing !== null || account === null) {
      ({ host, username, password })[missing ?? "host"].current?.focus();
      return;
    }
    void list(account);
  };
  useEffect(() => {
    if (answer?.outcome === "OK") {
      card.current?.querySelector("button")?.focus();
    } else if (answer?.outcome === "SIGN_IN_REFUSED") {
      password.current?.focus();
    }
  }, [answer]);

  const signedIn = answer?.outcome === "OK";
  return (
    <TvScreen
      title={name || t("next.shares.enterAddress")}
      crumb={useSharesCrumb()}
      testId={testIds.dialog("share")}
      initialFocus={server ? username : host}
      onBack={onClose}
    >
      <div className="flex min-h-0 flex-1 gap-14">
        <TvScroll>
          <TvField
            ref={host}
            testId={testIds.field("shareHost")}
            label={t("next.providers.host")}
            value={form.host}
            onChange={(next) => patch({ host: next })}
          />
          <AccountFields form={form} patch={patch} usernameRef={username} />
          <TvField
            ref={password}
            testId={testIds.field("sharePassword")}
            label={t("next.providers.password")}
            type="password"
            value={form.password}
            onChange={(next) => patch({ password: next })}
          />
          <TvButton primary={!signedIn} onClick={signIn}>
            {t("next.vpn.signInAction")}
          </TvButton>
        </TvScroll>
        <TvScroll>
          {listing || failure !== null || answer !== null ? (
            <TvSection
              label={t("next.shares.shares")}
              mark={
                listing
                  ? t("next.common.loading")
                  : signedIn
                    ? t("next.shares.signedIn")
                    : null
              }
            >
              {failure === null ? null : <TvAlert>{failure}</TvAlert>}
              {editor.error === null ? null : <TvAlert>{editor.error}</TvAlert>}
              {answer === null ? null : answer.outcome === "SIGN_IN_REFUSED" ? (
                <TvAlert>{t("next.shares.signInRefused")}</TvAlert>
              ) : answer.outcome !== "OK" ? (
                <TvAlert>{t(outcomeKey(answer.outcome))}</TvAlert>
              ) : answer.shares.length === 0 ? (
                <TvNote>{t("next.shares.noShares")}</TvNote>
              ) : (
                <TvCard ref={card}>
                  {answer.shares.map((share) => (
                    <TvRow
                      key={share}
                      testId={settingsIds.shareListed(share)}
                      cells={[[share, 1]]}
                      onClick={() => {
                        if (!editor.busy)
                          void editor.save(pickedShare(name, share));
                      }}
                    />
                  ))}
                </TvCard>
              )}
            </TvSection>
          ) : null}
        </TvScroll>
      </div>
    </TvScreen>
  );
}

/** A test's result follows the fields, which may leave it below the fold. */
const bringIntoView = (element: HTMLElement | null) =>
  element?.scrollIntoView({ block: "nearest" });

/** A saved share, laid out as a server is. */
export function TvShareScreen({
  share,
  onChanged,
  onClose,
}: {
  share: SmbShare;
  onChanged: () => void;
  onClose: () => void;
}) {
  const t = useTranslate();
  useBackDismiss(true, onClose);
  const editor = useShareEditor({
    saved: share,
    onSaved: onChanged,
    onRemoved: onChanged,
  });
  const { form, patch, busy, testing, result } = editor;
  const onOff = (on: boolean) => t(on ? "next.common.on" : "next.common.off");
  return (
    <>
      <TvScreen
        title={share.name}
        crumb={useSharesCrumb()}
        testId={testIds.dialog("share")}
        onBack={onClose}
        bar={
          <>
            <TvButton
              primary
              testId={testIds.editorSave}
              onClick={() => {
                if (!busy) void editor.save();
              }}
            >
              {t("action.save")}
            </TvButton>
            <TvButton
              testId={settingsIds.shareTest}
              disabled={!editor.testable}
              onClick={() => {
                if (!busy && !testing) void editor.test();
              }}
            >
              {t(testing ? "next.providers.testing" : "next.providers.test")}
            </TvButton>
            <TvButton
              testId={testIds.editorDelete}
              onClick={() => editor.setRemoving(true)}
            >
              {t("next.shares.remove")}
            </TvButton>
          </>
        }
      >
        <div className="flex min-h-0 flex-1 gap-14">
          <TvScroll>
            <TvField
              testId={testIds.field("shareHost")}
              label={t("next.providers.host")}
              value={form.host}
              onChange={(host) => patch({ host })}
            />
            <AccountFields form={form} patch={patch} />
            <TvField
              testId={testIds.field("sharePassword")}
              label={t("next.providers.password")}
              type="password"
              placeholder={share.hasPassword ? "••••••••" : ""}
              value={form.password}
              onChange={(password) => patch({ password })}
            />
          </TvScroll>
          <TvScroll>
            {editor.error === null ? null : <TvAlert>{editor.error}</TvAlert>}
            <TvField
              testId={testIds.field("shareName")}
              label={t("next.categories.name")}
              value={form.name}
              onChange={(name) => patch({ name })}
            />
            <div className="flex flex-none gap-4">
              <TvField
                className="flex-[58_1_0]"
                testId={testIds.field("shareShare")}
                label={t("next.shares.share")}
                value={form.share}
                onChange={(next) => patch({ share: next })}
              />
              <TvNumberField
                className="flex-[42_1_0]"
                testId={testIds.field("sharePort")}
                label={t("next.providers.port")}
                value={form.port}
                min={1}
                max={65535}
                onChange={(port) => patch({ port })}
              />
            </div>
            <TvCard>
              <TvRow
                testId={testIds.field("shareRequireEncryption")}
                switched={form.requireEncryption}
                cells={[
                  [t("next.shares.encryption"), 3],
                  [onOff(form.requireEncryption), 1],
                ]}
                onClick={() =>
                  patch({ requireEncryption: !form.requireEncryption })
                }
              />
              <TvRow
                testId={testIds.field("shareVerifyUploads")}
                switched={form.verifyUploads}
                cells={[
                  [t("next.shares.verify"), 3],
                  [onOff(form.verifyUploads), 1],
                ]}
                onClick={() => patch({ verifyUploads: !form.verifyUploads })}
              />
            </TvCard>
            {result === null ? null : (
              <div ref={bringIntoView} className="flex-none">
                {result.outcome === "OK" ? (
                  <TvNote
                    testId={settingsIds.shareTestResult}
                    outcome={result.outcome}
                  >
                    {result.freeBytes === null || result.totalBytes === null
                      ? t(outcomeKey(result.outcome))
                      : t("next.shares.room", {
                          free: formatSize(result.freeBytes),
                          total: formatSize(result.totalBytes),
                        })}
                  </TvNote>
                ) : (
                  <TvAlert>{t(outcomeKey(result.outcome))}</TvAlert>
                )}
              </div>
            )}
          </TvScroll>
        </div>
      </TvScreen>
      <ConfirmDialog
        open={editor.removing}
        testId={testIds.dialog("share-remove")}
        title={t("next.shares.remove")}
        body={t("next.shares.removeBody", { name: share.name })}
        busy={busy}
        confirmLabel={t("next.shares.remove")}
        onConfirm={() => void editor.remove()}
        onDismiss={() => editor.setRemoving(false)}
      />
    </>
  );
}
