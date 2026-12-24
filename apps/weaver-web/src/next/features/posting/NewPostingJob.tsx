// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useNavigate } from "react-router";
import { useClient, useMutation, useQuery } from "urql";
import {
  CREATE_POSTING_JOB_MUTATION,
  NEW_ARCHIVE_PASSWORD_QUERY,
  POSTING_LAYERS_QUERY,
  POSTING_PLAN_QUERY,
  POSTING_SERVER_CHOICES_QUERY,
  SAVE_POSTING_DEFAULTS_MUTATION,
  SAVE_POSTING_PROFILE_MUTATION,
} from "@/graphql/posting";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import type { FailedRequest } from "@/lib/refusal";
import { postingIds } from "@/next/testids";
import { DetailBlock, EmptyState, KeyValueRow } from "../../components/chrome";
import { Dialog, DismissButton } from "../../components/Dialog";
import {
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "../../components/controls";
import { RowIconButton } from "../../components/rows";
import { formatCount, formatSize } from "../../data/format";
import { FieldRows, type FieldSpec } from "../../pages/settings/framework";
import { DirectoryBrowserDialog } from "../DirectoryBrowserDialog";
import { PasswordInput } from "./ArchivePassword";
import {
  EMPTY_LAYER,
  draftReady,
  inheritedValue,
  jobInput,
  passwordReady,
  layerInput,
  layerOf,
  planEmptyText,
  planFoldersText,
  recoveryShare,
  type PostingJobDraft,
  type PostingServerChoice,
  type PostingServerRoute,
  type PostingSettingsLayer,
  inputsFolder,
  pathName,
  uploadJobPath,
} from "./data";
import { LayerFields } from "./LayerFields";
import { PostingServers } from "./PostingServers";
import {
  LeftOutFiles,
  RenamedFiles,
  type PostingLeftOut,
  type PostingRenames,
} from "./RenamedFiles";
import { postingRefusal } from "./refusal";
import { ServerPicker } from "./ServerPicker";

export interface PostingLayersData {
  postingDefaults: Partial<PostingSettingsLayer> | null;
  postingProfiles: {
    name: string;
    servers: number[];
    settings: Partial<PostingSettingsLayer>;
  }[];
}

export interface PostingServerChoicesData {
  servers: PostingServerChoice[];
}

interface PostingPlan {
  fileCount: number;
  articleCount: number;
  payloadBytes: number;
  recoveryBytes: number;
  stagingBytes: number;
  archiveName: string | null;
  emptyFileCount: number;
  emptyDirCount: number;
  packsEmptyEntries: boolean;
  par3RecordsEmptyEntries: boolean;
  renamedFiles: PostingRenames;
  leftOutFiles: PostingLeftOut;
  filesInFolders: boolean;
  foldersNotCarried: boolean;
  postingServers: PostingServerRoute[];
  settings: { values: Partial<PostingSettingsLayer> };
}

const EMPTY_DRAFT: PostingJobDraft = {
  name: "",
  inputs: [],
  profile: null,
  overrides: EMPTY_LAYER,
  servers: null,
  password: null,
};

/** `over` laid on `under`: each field `over` sets, and the rest from `under`. */
function laid(
  under: PostingSettingsLayer,
  over: PostingSettingsLayer,
): PostingSettingsLayer {
  return layerOf({ ...layerInput(under), ...layerInput(over) });
}

/** What the recovery size is, with its share of the payload when there is one. */
function recoveryNote(
  t: Translate,
  plan: { recoveryBytes: number; payloadBytes: number },
): string {
  const share = recoveryShare(plan.recoveryBytes, plan.payloadBytes);
  return share === null
    ? t("next.posting.planRecoveryNoteBare")
    : t("next.posting.planRecoveryNote", { share });
}

/**
 * A new posting job: what it posts, the settings it takes, a preview, and
 * Start. `admin` offers to save the job's settings as the defaults or a
 * profile, which only an admin key may do.
 */
export function NewPostingJob({ admin }: { admin: boolean }) {
  const t = useTranslate();
  const navigate = useNavigate();
  const client = useClient();
  const [{ data: layers, error: layersError }, reexecuteLayers] =
    useQuery<PostingLayersData>({ query: POSTING_LAYERS_QUERY });
  const [, createJob] = useMutation(CREATE_POSTING_JOB_MUTATION);
  const [, saveDefaults] = useMutation(SAVE_POSTING_DEFAULTS_MUTATION);
  const [, saveProfile] = useMutation(SAVE_POSTING_PROFILE_MUTATION);
  // The servers to choose from: the server list answers only an admin key.
  const [{ data: choices }] = useQuery<PostingServerChoicesData>({
    query: POSTING_SERVER_CHOICES_QUERY,
    pause: !admin,
  });

  const [draft, setDraft] = useState<PostingJobDraft>(EMPTY_DRAFT);
  const [plan, setPlan] = useState<PostingPlan | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [picking, setPicking] = useState<"file" | "folder" | null>(null);
  const [profileName, setProfileName] = useState<string | null>(null);
  const [fieldsValid, setFieldsValid] = useState(true);

  const defaults = layers?.postingDefaults
    ? layerOf(layers.postingDefaults)
    : null;
  const profiles = (layers?.postingProfiles ?? []).map((profile) => ({
    name: profile.name,
    layer: layerOf(profile.settings),
    servers: profile.servers,
  }));
  const chosenProfile = profiles.find((entry) => entry.name === draft.profile);
  const profile = chosenProfile?.layer ?? null;
  const profileServers = chosenProfile?.servers ?? [];

  const change = (next: Partial<PostingJobDraft>) => {
    setDraft({ ...draft, ...next });
    setPlan(null);
    setNotice(null);
  };
  const failed = (failure: FailedRequest) => {
    setError(postingRefusal(t, failure));
    setBusy(false);
  };

  // A password only for a job that packs a 7z archive; Weaver's own
  // default posts files as they are.
  const sevenZ =
    (draft.overrides.packaging ??
      inheritedValue("packaging", profile, defaults) ??
      "DIRECT") === "SEVEN_Z";
  const input = () => jobInput(draft, sevenZ);

  // A password made by the server, in place of the one typed.
  const generate = async () => {
    setError(null);
    const result = await client
      .query<{ newArchivePassword: string }>(
        NEW_ARCHIVE_PASSWORD_QUERY,
        {},
        { requestPolicy: "network-only" },
      )
      .toPromise();
    if (result.error) return failed(result.error);
    const text = result.data?.newArchivePassword;
    if (text === undefined) return;
    setDraft((held) => ({
      ...held,
      password: {
        generate: true,
        text,
        inNzb: held.password?.inNzb ?? true,
      },
    }));
    setPlan(null);
  };

  const preview = async () => {
    setBusy(true);
    setError(null);
    const result = await client
      .query<{ postingPlan: PostingPlan | null }>(
        POSTING_PLAN_QUERY,
        { input: input() },
        { requestPolicy: "network-only" },
      )
      .toPromise();
    if (result.error) return failed(result.error);
    setBusy(false);
    setPlan(result.data?.postingPlan ?? null);
  };

  const start = async () => {
    setBusy(true);
    setError(null);
    const result = await createJob({ input: input() });
    if (result.error) return failed(result.error);
    setBusy(false);
    const id = (result.data as { createPostingJob?: { id: number } })
      ?.createPostingJob?.id;
    if (id !== undefined) void navigate(uploadJobPath(id));
  };

  const saveAsDefaults = async () => {
    setBusy(true);
    setError(null);
    const result = await saveDefaults({
      settings: layerInput(laid(defaults ?? EMPTY_LAYER, draft.overrides)),
    });
    if (result.error) return failed(result.error);
    setBusy(false);
    setNotice(t("next.posting.savedDefaults"));
    void reexecuteLayers({ requestPolicy: "network-only" });
  };

  const saveAsProfile = async (name: string) => {
    setBusy(true);
    setError(null);
    const result = await saveProfile({
      name,
      settings: layerInput(laid(profile ?? EMPTY_LAYER, draft.overrides)),
      servers: draft.servers ?? profileServers,
    });
    if (result.error) return failed(result.error);
    setBusy(false);
    setProfileName(null);
    setNotice(t("next.posting.savedProfile", { name }));
    void reexecuteLayers({ requestPolicy: "network-only" });
  };

  if (layersError && !layers) {
    return (
      <EmptyState
        title={t("next.posting.layersFailed")}
        body={postingRefusal(t, layersError)}
      />
    );
  }
  if (!layers) {
    return <EmptyState loading title={t("next.common.loading")} body="" />;
  }

  const adjusted = Object.keys(layerInput(draft.overrides)).length > 0;
  const canPlan =
    !busy &&
    fieldsValid &&
    draftReady(draft) &&
    (!sevenZ || passwordReady(draft));
  const password = draft.password ?? null;
  // Encrypting packs a 7z archive: turning it on chooses that packaging.
  const encrypted = sevenZ && password !== null;
  const passwordFields: FieldSpec[] = [
    {
      id: "posting-encrypt",
      label: t("next.posting.encrypt"),
      control: {
        kind: "toggle",
        value: encrypted,
        onChange: (on) =>
          change({
            password: on
              ? (password ?? { generate: false, text: "", inNzb: true })
              : null,
            ...(on && !sevenZ
              ? { overrides: { ...draft.overrides, packaging: "SEVEN_Z" } }
              : {}),
          }),
      },
    },
    ...(encrypted && password
      ? ([
          {
            id: "posting-generate-password",
            label: t("next.posting.generatePassword"),
            control: {
              kind: "toggle",
              value: password.generate,
              onChange: (on: boolean) =>
                on
                  ? void generate()
                  : change({
                      password: { ...password, generate: false, text: "" },
                    }),
            },
          },
          {
            id: "posting-password",
            label: t("next.posting.archivePassword"),
            control: {
              kind: "custom",
              control: (
                <PasswordInput
                  value={password.text}
                  onChange={(text) =>
                    change({
                      password: { ...password, generate: false, text },
                    })
                  }
                />
              ),
            },
          },
          {
            id: "posting-password-in-nzb",
            label: t("next.posting.passwordInNzb"),
            control: {
              kind: "toggle",
              value: password.inNzb,
              onChange: (inNzb: boolean) =>
                change({ password: { ...password, inNzb } }),
            },
          },
        ] satisfies FieldSpec[])
      : []),
  ];
  const jobFields: FieldSpec[] = [
    {
      id: "posting-name",
      label: t("next.posting.name"),
      control: {
        kind: "text",
        value: draft.name,
        onChange: (name) => change({ name }),
      },
    },
    {
      id: "posting-inputs",
      label: t("next.posting.inputs"),
      stacked: true,
      control: {
        kind: "custom",
        control: (
          <div className="flex flex-col gap-2">
            {draft.inputs.map((input) => (
              <span
                key={input}
                className="flex min-w-0 items-center gap-2 font-wv-mono text-[12px]"
                data-testid={postingIds.input(input)}
              >
                <span className="min-w-0 flex-1 truncate" title={input}>
                  {input}
                </span>
                <RowIconButton
                  icon="remove"
                  label={t("next.posting.removeInput")}
                  testId={postingIds.inputRemove}
                  onClick={() =>
                    change({
                      inputs: draft.inputs.filter((held) => held !== input),
                    })
                  }
                />
              </span>
            ))}
            <span className="flex gap-2">
              <SecondaryButton
                icon="chooseFile"
                size="compact"
                onClick={() => setPicking("file")}
                testId={postingIds.addFile}
              >
                {t("next.posting.addFile")}
              </SecondaryButton>
              <SecondaryButton
                icon="browse"
                size="compact"
                onClick={() => setPicking("folder")}
                testId={postingIds.addFolder}
              >
                {t("next.posting.addFolder")}
              </SecondaryButton>
            </span>
          </div>
        ),
      },
    },
    {
      id: "posting-profile",
      label: t("next.posting.profile"),
      control: {
        kind: "select",
        value: draft.profile ?? "",
        options: [
          { value: "", label: t("next.posting.noProfile") },
          ...profiles.map((entry) => ({
            value: entry.name,
            label: entry.name,
          })),
        ],
        onChange: (next) => change({ profile: next === "" ? null : next }),
      },
    },
    ...(choices
      ? [
          {
            id: "posting-servers",
            label: t("next.providers.servers"),
            stacked: true,
            control: {
              kind: "custom" as const,
              control: (
                <div className="flex flex-col gap-2">
                  <ServerPicker
                    value={draft.servers ?? profileServers}
                    choices={choices.servers}
                    onChange={(servers) => change({ servers })}
                  />
                  {draft.servers !== null && draft.profile !== null ? (
                    <span>
                      <SecondaryButton
                        size="compact"
                        onClick={() => change({ servers: null })}
                      >
                        {t("next.posting.useProfileServers")}
                      </SecondaryButton>
                    </span>
                  ) : null}
                </div>
              ),
            },
          },
        ]
      : []),
  ];

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
      <DetailBlock title={t("next.posting.newJob")}>
        <FieldRows fields={jobFields} />
      </DetailBlock>
      <DetailBlock title={t("next.posting.overrides")}>
        <LayerFields
          value={draft.overrides}
          onChange={(overrides) => change({ overrides })}
          profile={profile}
          defaults={defaults}
          resolved={plan ? layerOf(plan.settings.values) : null}
          onValidChange={setFieldsValid}
          archiveFields={passwordFields}
        />
      </DetailBlock>
      {plan ? (
        <DetailBlock title={t("next.posting.plan")}>
          <KeyValueRow
            label={t("next.posting.planFiles")}
            value={formatCount(plan.fileCount)}
            testId={postingIds.planField("files")}
          />
          {plan.archiveName ? (
            <KeyValueRow
              label={t("next.posting.planArchive")}
              value={plan.archiveName}
              testId={postingIds.planField("archive")}
            />
          ) : null}
          {planFoldersText(t, plan) !== null ? (
            <KeyValueRow
              label={t("next.posting.planFolders")}
              value={planFoldersText(t, plan)}
              testId={postingIds.planField("folders")}
            />
          ) : null}
          {plan.emptyFileCount + plan.emptyDirCount > 0 ? (
            <KeyValueRow
              label={t("next.posting.planEmpty")}
              value={planEmptyText(t, plan)}
              testId={postingIds.planField("empty")}
            />
          ) : null}
          <KeyValueRow
            label={t("next.posting.planArticles")}
            value={formatCount(plan.articleCount)}
            testId={postingIds.planField("articles")}
          />
          <KeyValueRow
            label={t("next.posting.planPayload")}
            value={formatSize(plan.payloadBytes)}
            testId={postingIds.planField("payload")}
          />
          <KeyValueRow
            label={
              <span className="flex flex-col gap-[3px]">
                <span>{t("next.posting.planRecovery")}</span>
                <span className="text-[12px] text-wv-faint">
                  {recoveryNote(t, plan)}
                </span>
              </span>
            }
            value={formatSize(plan.recoveryBytes)}
            testId={postingIds.planField("recovery")}
          />
          <KeyValueRow
            label={t("next.posting.planStaging")}
            value={formatSize(plan.stagingBytes)}
            testId={postingIds.planField("staging")}
          />
        </DetailBlock>
      ) : null}
      {plan && plan.renamedFiles.count > 0 ? (
        <RenamedFiles renames={plan.renamedFiles} />
      ) : null}
      {plan && plan.leftOutFiles.count > 0 ? (
        <LeftOutFiles leftOut={plan.leftOutFiles} />
      ) : null}
      {plan ? <PostingServers servers={plan.postingServers} /> : null}
      {error ? (
        <p
          role="alert"
          className="border-b border-wv-hairline px-4 py-3 text-[12.5px] text-wv-error-text sm:px-[22px]"
        >
          {error}
        </p>
      ) : null}
      {notice ? (
        <p
          role="status"
          className="border-b border-wv-hairline px-4 py-3 text-[12.5px] text-wv-muted sm:px-[22px]"
        >
          {notice}
        </p>
      ) : null}
      <div className="flex flex-wrap justify-end gap-2 px-4 py-4 sm:px-[22px]">
        {admin && adjusted ? (
          <>
            <SecondaryButton
              icon="save"
              disabled={busy || !fieldsValid}
              onClick={() => void saveAsDefaults()}
              testId={postingIds.saveDefaults}
            >
              {t("next.posting.saveAsDefaults")}
            </SecondaryButton>
            <SecondaryButton
              icon="save"
              disabled={busy || !fieldsValid}
              onClick={() => setProfileName(draft.profile ?? "")}
              testId={postingIds.saveProfile}
            >
              {t("next.posting.saveAsProfile")}
            </SecondaryButton>
          </>
        ) : null}
        <SecondaryButton
          icon="inspectFile"
          disabled={!canPlan}
          onClick={() => void preview()}
          testId={postingIds.preview}
        >
          {t("next.posting.preview")}
        </SecondaryButton>
        <PrimaryButton
          icon="go"
          disabled={!canPlan}
          onClick={() => void start()}
          testId={postingIds.start}
        >
          {t("next.posting.start")}
        </PrimaryButton>
      </div>

      <DirectoryBrowserDialog
        open={picking !== null}
        initialPath={
          draft.inputs.length > 0 ? inputsFolder(draft.inputs) : null
        }
        pick={picking === "file" ? "file" : "folder"}
        title={
          picking === "file"
            ? t("next.posting.addFile")
            : t("next.posting.addFolder")
        }
        onClose={() => setPicking(null)}
        onChoose={(path) => {
          setPicking(null);
          if (!draft.inputs.includes(path)) {
            change({
              inputs: [...draft.inputs, path],
              // Named after the first thing added, until a name is typed.
              ...(draft.name.trim() === ""
                ? {
                    name:
                      picking === "file"
                        ? pathName(path).replace(/\.[^.]+$/, "")
                        : pathName(path),
                  }
                : {}),
            });
          }
        }}
      />

      <Dialog
        open={profileName !== null}
        title={t("next.posting.saveAsProfile")}
        onDismiss={() => setProfileName(null)}
        footer={
          <>
            <DismissButton onClick={() => setProfileName(null)}>
              {t("action.cancel")}
            </DismissButton>
            <PrimaryButton
              icon="save"
              disabled={busy || (profileName ?? "").trim() === ""}
              onClick={() => void saveAsProfile((profileName ?? "").trim())}
            >
              {t("action.save")}
            </PrimaryButton>
          </>
        }
      >
        <div className="px-4 py-5 sm:px-6">
          <TextField
            value={profileName ?? ""}
            onChange={setProfileName}
            label={t("next.posting.profileName")}
            className="w-full"
          />
        </div>
      </Dialog>
    </div>
  );
}
