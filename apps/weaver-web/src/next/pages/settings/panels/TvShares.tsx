// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useLayoutEffect, useRef, useState, type Ref } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import {
  NEW_SMB_SHARE,
  foundAddress,
  outcomeKey,
  pickedShare,
  serverName,
  sharePlace,
  signInNeeds,
  testResultText,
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
                    [server.name ?? foundAddress(server), 2],
                    [server.name === null ? "" : foundAddress(server), 2.4],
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
  const editor = useShareEditor({
    saved: null,
    // The shares are listed first, which cannot be held to encryption; the one
    // picked requires it.
    start: {
      ...NEW_SMB_SHARE,
      requireEncryption: false,
      address: server ? foundAddress(server) : "",
    },
    onSaved,
  });
  const { form, listing: account } = editor;
  const { answer, failure, listing, list, clear } = useHostShares();
  // A picked share that did not pass its test, on the form it can be changed in.
  const [checking, setChecking] = useState(false);
  const name = serverName(form.address, server);

  const address = useRef<HTMLInputElement>(null);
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
    if (missing !== null || editor.readAddress() === null || !account) {
      ({ address, username, password })[missing ?? "address"].current?.focus();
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

  const pick = async (share: string) => {
    if (editor.busy) return;
    if (await editor.save(pickedShare(name, share))) setChecking(true);
  };

  const signedIn = answer?.outcome === "OK";
  return (
    <>
      <TvScreen
        title={name || t("next.shares.enterAddress")}
        crumb={useSharesCrumb()}
        testId={testIds.dialog("share")}
        initialFocus={server ? username : address}
        onBack={onClose}
        form
      >
        <div className="flex min-h-0 flex-1 gap-14">
          <TvScroll>
            <TvField
              ref={address}
              testId={testIds.field("shareHost")}
              label={t("next.providers.host")}
              value={form.address}
              invalid={editor.addressProblem !== null}
              onChange={(next) => patch({ address: next })}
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
            {/* A refused address, before there are any shares to tell it above. */}
            {editor.error !== null && answer === null ? (
              <TvAlert>{editor.error}</TvAlert>
            ) : null}
            {listing || failure !== null || answer !== null ? (
              <TvSection
                label={t("next.shares.shares")}
                mark={
                  listing
                    ? t("next.common.loading")
                    : editor.testing
                      ? t("next.providers.testing")
                      : signedIn
                        ? t("next.shares.signedIn")
                        : null
                }
              >
                {failure === null ? null : <TvAlert>{failure}</TvAlert>}
                {editor.error === null || answer === null ? null : (
                  <TvAlert>{editor.error}</TvAlert>
                )}
                {answer === null ? null : answer.outcome ===
                  "SIGN_IN_REFUSED" ? (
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
                        onClick={() => void pick(share)}
                      />
                    ))}
                  </TvCard>
                )}
              </TvSection>
            ) : null}
          </TvScroll>
        </div>
      </TvScreen>
      {checking ? (
        <ShareFormScreen
          editor={{
            ...editor,
            // Its server and account are the ones the shares were asked for with.
            patch: (next) =>
              "address" in next ||
              "username" in next ||
              "domain" in next ||
              "password" in next
                ? patch(next)
                : editor.patch(next),
          }}
          title={form.name}
          hasPassword={false}
          onClose={() => setChecking(false)}
        />
      ) : null}
    </>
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
  const editor = useShareEditor({
    saved: share,
    onSaved: onChanged,
    onRemoved: onChanged,
  });
  return (
    <>
      <ShareFormScreen
        editor={editor}
        title={share.name}
        hasPassword={share.hasPassword}
        onRemove={() => editor.setRemoving(true)}
        onClose={onClose}
      />
      <ConfirmDialog
        open={editor.removing}
        testId={testIds.dialog("share-remove")}
        title={t("next.shares.remove")}
        body={t("next.shares.removeBody", { name: share.name })}
        busy={editor.busy}
        confirmLabel={t("next.shares.remove")}
        onConfirm={() => void editor.remove()}
        onDismiss={() => editor.setRemoving(false)}
      />
    </>
  );
}

/** The form of one share, saved or about to be, with what a test of it came to. */
function ShareFormScreen({
  editor,
  title,
  hasPassword,
  onRemove,
  onClose,
}: {
  editor: ReturnType<typeof useShareEditor>;
  title: string;
  hasPassword: boolean;
  /** Missing for a share that is not saved yet. */
  onRemove?: () => void;
  onClose: () => void;
}) {
  const t = useTranslate();
  const { form, patch, busy, testing, result } = editor;
  const onOff = (on: boolean) => t(on ? "next.common.on" : "next.common.off");
  return (
    <TvScreen
      title={title}
      crumb={useSharesCrumb()}
      testId={testIds.dialog("share")}
      onBack={onClose}
      form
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
          {onRemove === undefined ? null : (
            <TvButton removes testId={testIds.editorDelete} onClick={onRemove}>
              {t("next.shares.remove")}
            </TvButton>
          )}
        </>
      }
    >
      <div className="flex min-h-0 flex-1 gap-14">
        <TvScroll>
          <TvField
            testId={testIds.field("shareHost")}
            label={t("next.providers.host")}
            value={form.address}
            invalid={editor.addressProblem !== null}
            onChange={(address) => patch({ address })}
          />
          <AccountFields form={form} patch={patch} />
          <TvField
            testId={testIds.field("sharePassword")}
            label={t("next.providers.password")}
            type="password"
            placeholder={hasPassword ? "••••••••" : ""}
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
          <TvField
            testId={testIds.field("shareShare")}
            label={t("next.shares.share")}
            value={form.share}
            onChange={(next) => patch({ share: next })}
          />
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
                    ? testResultText(t, result)
                    : t("next.shares.room", {
                        free: formatSize(result.freeBytes),
                        total: formatSize(result.totalBytes),
                      })}
                </TvNote>
              ) : (
                <TvAlert>{testResultText(t, result)}</TvAlert>
              )}
            </div>
          )}
        </TvScroll>
      </div>
    </TvScreen>
  );
}
