// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { useClient, useMutation, useQuery, type CombinedError } from "urql";
import {
  FINISH_PASSKEY_REGISTRATION_MUTATION,
  PASSKEYS_QUERY,
  REMOVE_PASSKEY_MUTATION,
  RENAME_PASSKEY_MUTATION,
  START_PASSKEY_REGISTRATION_MUTATION,
} from "@/graphql/queries";
import { androidApp } from "@/lib/android-bridge";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { refusalCodeOf } from "@/lib/refusal";
import {
  createPasskey,
  passkeysSupported,
  type CreationOptions,
} from "@/lib/passkeys";
import { TouchFact } from "../../../components/cards";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import { RecordEditor } from "../../../components/RecordEditor";
import { SecondaryButton } from "../../../components/controls";
import { Cell } from "../../../components/rows";
import { formatDate } from "../../../data/format";
import {
  needsPasswordCheck,
  type CheckedOutcome,
} from "../../../features/PasswordCheckDialog";
import { settingsIds, testIds } from "../../../testids";
import type { SettingsBlock } from "../framework";

/** The passkeys that sign in here, in the security settings. */

interface Passkey {
  id: number;
  name: string;
  host: string;
  addedAt: number;
  lastUsedAt: number | null;
}

type Page = { passkeysAvailable: boolean; passkeys: Passkey[] };

const PAGE = 50;

function refusalText(t: Translate, error: CombinedError): string {
  const refusal = error.graphQLErrors[0];
  return refusalCodeOf(error) === "PASSKEY_ALREADY_ADDED"
    ? t("next.passkeys.duplicate")
    : (refusal?.message ?? error.message);
}

export function usePasskeys(
  runChecked: (attempt: () => Promise<CheckedOutcome>) => Promise<void>,
): {
  block: SettingsBlock | null;
  problem: string | null;
  dialogs: ReactNode;
} {
  const t = useTranslate();
  const client = useClient();
  const inApp = androidApp() !== null;
  const [{ data, error: failure }, refetch] = useQuery<Page>({
    query: PASSKEYS_QUERY,
    variables: { limit: PAGE, offset: 0 },
    requestPolicy: "network-only",
    pause: inApp,
  });
  const [, startRegistration] = useMutation<{
    startPasskeyRegistration: { ceremony: string; options: CreationOptions };
  }>(START_PASSKEY_REGISTRATION_MUTATION);
  const [, finishRegistration] = useMutation(
    FINISH_PASSKEY_REGISTRATION_MUTATION,
  );
  const [, renamePasskey] = useMutation(RENAME_PASSKEY_MUTATION);
  const [, removePasskey] = useMutation(REMOVE_PASSKEY_MUTATION);

  // The pages after the first, as they were asked for.
  const [later, setLater] = useState<Passkey[][]>([]);
  // The passkey the name dialog is for; "new" for one to add.
  const [naming, setNaming] = useState<Passkey | "new" | null>(null);
  const [name, setName] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [removing, setRemoving] = useState<Passkey | null>(null);
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState<string | null>(null);

  const pages = [data?.passkeys ?? [], ...later];
  const passkeys = pages.flat();
  const more = pages.at(-1)?.length === PAGE;
  const canAdd = (data?.passkeysAvailable ?? false) && passkeysSupported();

  const reload = () => {
    setLater([]);
    refetch({ requestPolicy: "network-only" });
  };

  const showMore = async () => {
    if (busy) return;
    setBusy(true);
    const result = await client
      .query<Page>(
        PASSKEYS_QUERY,
        { limit: PAGE, offset: passkeys.length },
        { requestPolicy: "network-only" },
      )
      .toPromise();
    setBusy(false);
    setProblem(result.error?.message ?? null);
    const page = result.data?.passkeys;
    if (page) setLater((current) => [...current, page]);
  };

  const openName = (target: Passkey | "new") => {
    setNaming(target);
    setName(target === "new" ? "" : target.name);
    setError(null);
  };

  const settled = (refusal: CombinedError | undefined): CheckedOutcome => {
    if (needsPasswordCheck(refusal)) return "password";
    if (refusal) {
      setError(refusalText(t, refusal));
      return "done";
    }
    setNaming(null);
    reload();
    return "done";
  };

  const add = async (): Promise<CheckedOutcome> => {
    const started = await startRegistration({});
    const registration = started.data?.startPasskeyRegistration;
    if (started.error || registration === undefined) {
      return settled(started.error);
    }
    const made = await createPasskey(registration.options);
    if (!made.ok) {
      setError(
        t(
          made.failure === "existing"
            ? "next.passkeys.duplicate"
            : "next.passkeys.notUsed",
        ),
      );
      return "done";
    }
    const finished = await finishRegistration({
      ceremony: registration.ceremony,
      credential: made.credential,
      name: name.trim(),
    });
    return settled(finished.error);
  };

  const save = async (): Promise<CheckedOutcome> => {
    if (naming === null) return "done";
    setBusy(true);
    setError(null);
    const outcome =
      naming === "new"
        ? await add()
        : settled(
            (await renamePasskey({ id: naming.id, name: name.trim() })).error,
          );
    setBusy(false);
    return outcome;
  };

  const remove = async (passkey: Passkey): Promise<CheckedOutcome> => {
    setBusy(true);
    const result = await removePasskey({ id: passkey.id });
    setBusy(false);
    if (needsPasswordCheck(result.error)) return "password";
    setRemoving(null);
    setProblem(result.error ? refusalText(t, result.error) : null);
    reload();
    return "done";
  };

  const actions = (passkey: Passkey, className?: string) => (
    <div key="actions" className="flex items-center gap-2">
      <SecondaryButton
        icon="edit"
        className={className}
        onClick={() => openName(passkey)}
        testId={settingsIds.passkeyRename(passkey.id)}
      >
        {t("next.torrent.rename")}
      </SecondaryButton>
      <SecondaryButton
        icon="remove"
        className={className}
        onClick={() => setRemoving(passkey)}
        testId={settingsIds.passkeyRemove(passkey.id)}
      >
        {t("next.common.remove")}
      </SecondaryButton>
    </div>
  );
  const lastUsed = (passkey: Passkey) =>
    passkey.lastUsedAt === null
      ? t("next.security.never")
      : formatDate(passkey.lastUsedAt);

  const block: SettingsBlock | null =
    inApp || (!canAdd && passkeys.length === 0 && !failure)
      ? null
      : {
          kind: "table",
          id: "passkeys",
          title: t("next.passkeys.title"),
          touchCards: true,
          wide: true,
          columns: "minmax(0, 1fr) 150px 150px 210px",
          headers: [
            t("next.security.name"),
            t("next.passkeys.added"),
            t("next.security.lastUsed"),
            "",
          ],
          empty: t("next.passkeys.empty"),
          failure: failure
            ? {
                message: failure.message,
                retry: { label: t("next.errorPage.retry"), onClick: reload },
              }
            : undefined,
          add: canAdd
            ? {
                label: t("next.passkeys.add"),
                onClick: () => openName("new"),
              }
            : undefined,
          action: more
            ? {
                label: t("next.job.showMore"),
                icon: "expand",
                onClick: () => void showMore(),
              }
            : undefined,
          rows: passkeys.map((passkey) => ({
            id: String(passkey.id),
            searchText: `${passkey.name} ${passkey.host} passkey webauthn`,
            touch: {
              name: passkey.name,
              lines: [
                <TouchFact
                  key="host"
                  label={t("next.oauth.host")}
                  value={passkey.host}
                />,
                <TouchFact
                  key="added"
                  label={t("next.passkeys.added")}
                  value={formatDate(passkey.addedAt)}
                />,
                <TouchFact
                  key="used"
                  label={t("next.security.lastUsed")}
                  value={lastUsed(passkey)}
                />,
              ],
              actions: actions(passkey),
            },
            cells: [
              <div key="name" className="flex min-w-0 flex-col gap-1">
                <Cell title={passkey.name}>{passkey.name}</Cell>
                <Cell
                  mono
                  className="break-all whitespace-normal text-wv-secondary"
                >
                  {passkey.host}
                </Cell>
              </div>,
              <Cell key="added" mono className="text-wv-muted">
                {formatDate(passkey.addedAt)}
              </Cell>,
              <Cell key="used" mono className="text-wv-muted">
                {lastUsed(passkey)}
              </Cell>,
              actions(passkey, "h-7 px-2"),
            ],
          })),
        };

  const title = t(
    naming === "new" ? "next.passkeys.add" : "next.passkeys.renameTitle",
  );
  const dialogs = (
    <>
      <RecordEditor
        open={naming !== null}
        testId={testIds.dialog("passkey-name")}
        title={title}
        error={error}
        busy={busy}
        saveLabel={naming === "new" ? title : undefined}
        saveDisabled={name.trim() === ""}
        onSave={() => void runChecked(save)}
        onDismiss={() => setNaming(null)}
        sections={[
          {
            id: "passkey",
            title: t("next.passkeys.title"),
            fields: [
              {
                id: "name",
                label: t("next.security.name"),
                control: {
                  kind: "text",
                  mono: false,
                  value: name,
                  onChange: setName,
                },
              },
            ],
          },
        ]}
      />
      <ConfirmDialog
        open={removing !== null}
        testId={testIds.dialog("passkey-remove")}
        title={t("next.passkeys.removeTitle")}
        note={removing?.name}
        busy={busy}
        confirmLabel={t("next.common.remove")}
        body={t("next.passkeys.removeBody", { name: removing?.name ?? "" })}
        onConfirm={() => {
          if (removing) void runChecked(() => remove(removing));
        }}
        onDismiss={() => setRemoving(null)}
      />
    </>
  );

  return { block, problem, dialogs };
}
