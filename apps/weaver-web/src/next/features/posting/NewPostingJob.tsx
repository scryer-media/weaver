// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useNavigate } from "react-router";
import { useClient, useMutation, useQuery } from "urql";
import {
  CREATE_POSTING_JOB_MUTATION,
  POSTING_LAYERS_QUERY,
  POSTING_PLAN_QUERY,
  SAVE_POSTING_DEFAULTS_MUTATION,
  SAVE_POSTING_PROFILE_MUTATION,
} from "@/graphql/posting";
import { useTranslate } from "@/lib/context/translate-context";
import type { FailedRequest } from "@/lib/refusal";
import { DetailBlock, EmptyState, KeyValueRow } from "../../components/chrome";
import { Dialog } from "../../components/Dialog";
import {
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "../../components/controls";
import { RowIconButton } from "../../components/rows";
import { formatCount, formatSize } from "../../data/format";
import { FieldRows, type FieldSpec } from "../../pages/settings/framework";
import { DirectoryBrowserDialog } from "../DirectoryBrowserDialog";
import {
  EMPTY_LAYER,
  draftReady,
  jobInput,
  layerInput,
  layerOf,
  needsFirstRun,
  parseGroups,
  type PostingJobDraft,
  type PostingSettingsLayer,
} from "./data";
import { LayerFields } from "./LayerFields";
import { postingRefusal } from "./refusal";

export interface PostingLayersData {
  postingDefaults: Partial<PostingSettingsLayer> | null;
  postingProfiles: {
    name: string;
    settings: Partial<PostingSettingsLayer>;
  }[];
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
  settings: { values: Partial<PostingSettingsLayer> };
}

const EMPTY_DRAFT: PostingJobDraft = {
  name: "",
  baseDir: "",
  inputs: [],
  profile: null,
  overrides: EMPTY_LAYER,
};

/** `over` laid on `under`: each field `over` sets, and the rest from `under`. */
function laid(
  under: PostingSettingsLayer,
  over: PostingSettingsLayer,
): PostingSettingsLayer {
  return layerOf({ ...layerInput(under), ...layerInput(over) });
}

/**
 * Asked before anything else while no layer names newsgroups and a From: a
 * job would be refused without them. They are saved as the defaults.
 */
function FirstRun({
  defaults,
  onSaved,
}: {
  defaults: PostingSettingsLayer | null;
  onSaved: () => void;
}) {
  const t = useTranslate();
  const [groups, setGroups] = useState("");
  const [from, setFrom] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [{ fetching }, saveDefaults] = useMutation(
    SAVE_POSTING_DEFAULTS_MUTATION,
  );
  const ready = parseGroups(groups).length > 0 && from.trim() !== "";
  const fields: FieldSpec[] = [
    {
      id: "posting-first-groups",
      label: t("next.posting.field.groups"),
      help: t("next.posting.help.groups"),
      control: { kind: "text", value: groups, onChange: setGroups },
    },
    {
      id: "posting-first-from",
      label: t("next.posting.field.from"),
      help: t("next.posting.help.from"),
      control: { kind: "text", value: from, onChange: setFrom },
    },
  ];
  const save = async () => {
    setError(null);
    const result = await saveDefaults({
      settings: {
        ...layerInput(defaults ?? EMPTY_LAYER),
        groups: parseGroups(groups),
        from: from.trim(),
      },
    });
    if (result.error) {
      setError(postingRefusal(t, result.error));
      return;
    }
    onSaved();
  };
  return (
    <DetailBlock
      title={t("next.posting.firstRunTitle")}
      note={t("next.posting.firstRunNote")}
    >
      <FieldRows fields={fields} />
      {error ? (
        <p role="alert" className="pt-3 text-[12.5px] text-wv-error-text">
          {error}
        </p>
      ) : null}
      <div className="flex justify-end pt-3">
        <PrimaryButton
          icon="save"
          disabled={!ready || fetching}
          onClick={() => void save()}
        >
          {t("next.posting.saveAsDefaults")}
        </PrimaryButton>
      </div>
    </DetailBlock>
  );
}

/** A new posting job: what it posts, the settings it takes, a preview, and Start. */
export function NewPostingJob() {
  const t = useTranslate();
  const navigate = useNavigate();
  const client = useClient();
  const [{ data: layers, error: layersError }, reexecuteLayers] =
    useQuery<PostingLayersData>({ query: POSTING_LAYERS_QUERY });
  const [, createJob] = useMutation(CREATE_POSTING_JOB_MUTATION);
  const [, saveDefaults] = useMutation(SAVE_POSTING_DEFAULTS_MUTATION);
  const [, saveProfile] = useMutation(SAVE_POSTING_PROFILE_MUTATION);

  const [draft, setDraft] = useState<PostingJobDraft>(EMPTY_DRAFT);
  const [plan, setPlan] = useState<PostingPlan | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [picking, setPicking] = useState<"file" | "folder" | null>(null);
  const [profileName, setProfileName] = useState<string | null>(null);

  const defaults = layers?.postingDefaults
    ? layerOf(layers.postingDefaults)
    : null;
  const profiles = (layers?.postingProfiles ?? []).map((profile) => ({
    name: profile.name,
    layer: layerOf(profile.settings),
  }));
  const profile =
    profiles.find((entry) => entry.name === draft.profile)?.layer ?? null;

  const change = (next: Partial<PostingJobDraft>) => {
    setDraft({ ...draft, ...next });
    setPlan(null);
    setNotice(null);
  };
  const failed = (failure: FailedRequest) => {
    setError(postingRefusal(t, failure));
    setBusy(false);
  };

  const preview = async () => {
    setBusy(true);
    setError(null);
    const result = await client
      .query<{ postingPlan: PostingPlan | null }>(
        POSTING_PLAN_QUERY,
        { input: jobInput(draft) },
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
    const result = await createJob({ input: jobInput(draft) });
    if (result.error) return failed(result.error);
    setBusy(false);
    const id = (result.data as { createPostingJob?: { id: number } })
      ?.createPostingJob?.id;
    if (id !== undefined) void navigate(`/upload/${id}`);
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
  const jobFields: FieldSpec[] = [
    {
      id: "posting-name",
      label: t("next.posting.name"),
      help: t("next.posting.help.name"),
      control: {
        kind: "text",
        value: draft.name,
        onChange: (name) => change({ name }),
      },
    },
    {
      id: "posting-base",
      label: t("next.posting.baseDir"),
      help: t("next.posting.help.baseDir"),
      control: {
        kind: "path",
        value: draft.baseDir,
        pick: "folder",
        onChange: (baseDir) => change({ baseDir }),
      },
    },
    {
      id: "posting-inputs",
      label: t("next.posting.inputs"),
      help: t("next.posting.help.inputs"),
      stacked: true,
      control: {
        kind: "custom",
        control: (
          <div className="flex flex-col gap-2">
            {draft.inputs.map((input) => (
              <span
                key={input}
                className="flex min-w-0 items-center gap-2 font-wv-mono text-[12px]"
              >
                <span className="min-w-0 flex-1 truncate" title={input}>
                  {input}
                </span>
                <RowIconButton
                  icon="remove"
                  label={t("next.posting.removeInput")}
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
              >
                {t("next.posting.addFile")}
              </SecondaryButton>
              <SecondaryButton
                icon="browse"
                size="compact"
                onClick={() => setPicking("folder")}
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
      help: t("next.posting.help.profile"),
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
  ];

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
      {needsFirstRun(
        defaults,
        profiles.map((entry) => entry.layer),
      ) ? (
        <FirstRun
          defaults={defaults}
          onSaved={() =>
            void reexecuteLayers({ requestPolicy: "network-only" })
          }
        />
      ) : null}
      <DetailBlock title={t("next.posting.newJob")}>
        <FieldRows fields={jobFields} />
      </DetailBlock>
      <DetailBlock
        title={t("next.posting.overrides")}
        note={t("next.posting.overridesNote")}
      >
        <LayerFields
          value={draft.overrides}
          onChange={(overrides) => change({ overrides })}
          profile={profile}
          defaults={defaults}
          resolved={plan ? layerOf(plan.settings.values) : null}
        />
      </DetailBlock>
      {plan ? (
        <DetailBlock title={t("next.posting.plan")}>
          <KeyValueRow
            label={t("next.posting.planFiles")}
            value={formatCount(plan.fileCount)}
          />
          {plan.archiveName ? (
            <KeyValueRow
              label={t("next.posting.planArchive")}
              value={plan.archiveName}
            />
          ) : null}
          {plan.emptyFileCount + plan.emptyDirCount > 0 ? (
            <KeyValueRow
              label={t("next.posting.planEmpty")}
              value={t(
                plan.packsEmptyEntries
                  ? "next.posting.planEmptyPacked"
                  : plan.par3RecordsEmptyEntries
                    ? "next.posting.planEmptyRecorded"
                    : "next.posting.planEmptyLeftOut",
                {
                  files: formatCount(plan.emptyFileCount),
                  folders: formatCount(plan.emptyDirCount),
                },
              )}
            />
          ) : null}
          <KeyValueRow
            label={t("next.posting.planArticles")}
            value={formatCount(plan.articleCount)}
          />
          <KeyValueRow
            label={t("next.posting.planPayload")}
            value={formatSize(plan.payloadBytes)}
          />
          <KeyValueRow
            label={t("next.posting.planRecovery")}
            value={formatSize(plan.recoveryBytes)}
          />
          <KeyValueRow
            label={t("next.posting.planStaging")}
            value={formatSize(plan.stagingBytes)}
          />
        </DetailBlock>
      ) : null}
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
        {adjusted ? (
          <>
            <SecondaryButton
              icon="save"
              disabled={busy}
              onClick={() => void saveAsDefaults()}
            >
              {t("next.posting.saveAsDefaults")}
            </SecondaryButton>
            <SecondaryButton
              icon="save"
              disabled={busy}
              onClick={() => setProfileName(draft.profile ?? "")}
            >
              {t("next.posting.saveAsProfile")}
            </SecondaryButton>
          </>
        ) : null}
        <SecondaryButton
          icon="inspectFile"
          disabled={busy || !draftReady(draft)}
          onClick={() => void preview()}
        >
          {t("next.posting.preview")}
        </SecondaryButton>
        <PrimaryButton
          icon="go"
          disabled={busy || !draftReady(draft)}
          onClick={() => void start()}
        >
          {t("next.posting.start")}
        </PrimaryButton>
      </div>

      <DirectoryBrowserDialog
        open={picking !== null}
        initialPath={draft.baseDir.trim() || null}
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
            change({ inputs: [...draft.inputs, path] });
          }
        }}
      />

      <Dialog
        open={profileName !== null}
        title={t("next.posting.saveAsProfile")}
        onDismiss={() => setProfileName(null)}
        footer={
          <>
            <SecondaryButton onClick={() => setProfileName(null)}>
              {t("action.cancel")}
            </SecondaryButton>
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
