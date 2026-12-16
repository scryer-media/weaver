// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useMutation, useQuery } from "urql";
import {
  DELETE_POSTING_PROFILE_MUTATION,
  POSTING_LAYERS_QUERY,
  POSTING_SERVER_CHOICES_QUERY,
  SAVE_POSTING_DEFAULTS_MUTATION,
  SAVE_POSTING_PROFILE_MUTATION,
} from "@/graphql/posting";
import { useTranslate } from "@/lib/context/translate-context";
import { DetailBlock, EmptyState } from "../../components/chrome";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { useTouchLayout } from "../../components/use-touch-layout";
import { postingRefusal } from "./refusal";
import {
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "../../components/controls";
import { Cell, GridRow, RowIconButton } from "../../components/rows";
import {
  EMPTY_LAYER,
  layerInput,
  layerOf,
  type PostingSettingsLayer,
} from "./data";
import { LayerFields } from "./LayerFields";
import type {
  PostingLayersData,
  PostingServerChoicesData,
} from "./NewPostingJob";
import { ServerPicker } from "./ServerPicker";

/** What is being edited: the saved defaults, a saved profile, or a new one. */
type Editing =
  | { kind: "defaults"; layer: PostingSettingsLayer }
  | {
      kind: "profile";
      name: string;
      layer: PostingSettingsLayer;
      servers: number[];
      isNew: boolean;
    };

/** The saved posting defaults and profiles: listed, edited and deleted. */
export function PostingLayers() {
  const t = useTranslate();
  const touch = useTouchLayout();
  const [{ data, error }, reexecute] = useQuery<PostingLayersData>({
    query: POSTING_LAYERS_QUERY,
  });
  const [editing, setEditing] = useState<Editing | null>(null);
  const [, saveDefaults] = useMutation(SAVE_POSTING_DEFAULTS_MUTATION);
  const [, saveProfile] = useMutation(SAVE_POSTING_PROFILE_MUTATION);
  const [, deleteProfile] = useMutation(DELETE_POSTING_PROFILE_MUTATION);
  // The servers a profile may choose, read only while a profile is edited.
  const [{ data: choices }] = useQuery<PostingServerChoicesData>({
    query: POSTING_SERVER_CHOICES_QUERY,
    pause: editing?.kind !== "profile",
  });
  const [deleting, setDeleting] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<string | null>(null);
  const [fieldsValid, setFieldsValid] = useState(true);

  if (error && !data) {
    return (
      <EmptyState
        title={t("next.posting.layersFailed")}
        body={postingRefusal(t, error)}
      />
    );
  }
  if (!data) {
    return <EmptyState loading title={t("next.common.loading")} body="" />;
  }

  const defaults = data.postingDefaults ? layerOf(data.postingDefaults) : null;
  const refresh = () => void reexecute({ requestPolicy: "network-only" });

  const save = async () => {
    if (!editing) return;
    setBusy(true);
    setFailure(null);
    const result =
      editing.kind === "defaults"
        ? await saveDefaults({ settings: layerInput(editing.layer) })
        : await saveProfile({
            name: editing.name.trim(),
            settings: layerInput(editing.layer),
            servers: editing.servers,
          });
    setBusy(false);
    if (result.error) {
      setFailure(postingRefusal(t, result.error));
      return;
    }
    setEditing(null);
    refresh();
  };

  const confirmDelete = async () => {
    if (deleting === null) return;
    setBusy(true);
    setFailure(null);
    const result = await deleteProfile({ name: deleting });
    setBusy(false);
    setDeleting(null);
    if (result.error) {
      setFailure(postingRefusal(t, result.error));
      return;
    }
    refresh();
  };

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
      <DetailBlock
        title={t("next.posting.defaults")}
        note={touch ? undefined : t("next.posting.defaultsNote")}
        right={
          editing?.kind === "defaults" ? undefined : (
            <SecondaryButton
              size="compact"
              icon="edit"
              onClick={() =>
                setEditing({
                  kind: "defaults",
                  layer: defaults ?? EMPTY_LAYER,
                })
              }
            >
              {t("next.common.edit")}
            </SecondaryButton>
          )
        }
      >
        {editing?.kind === "defaults" ? (
          <LayerFields
            value={editing.layer}
            onChange={(layer) => setEditing({ ...editing, layer })}
            profile={null}
            defaults={null}
            resolved={null}
            onValidChange={setFieldsValid}
          />
        ) : null}
      </DetailBlock>
      <DetailBlock
        title={t("next.posting.profiles")}
        right={
          <SecondaryButton
            size="compact"
            icon="add"
            onClick={() =>
              setEditing({
                kind: "profile",
                name: "",
                layer: EMPTY_LAYER,
                servers: [],
                isNew: true,
              })
            }
          >
            {t("next.posting.addProfile")}
          </SecondaryButton>
        }
      >
        {data.postingProfiles.length === 0 ? (
          <p className="text-[13px] text-wv-muted">
            {t("next.posting.noProfiles")}
          </p>
        ) : (
          data.postingProfiles.map((profile) => (
            <GridRow
              key={profile.name}
              columns="minmax(0, 1fr) auto auto"
              className="h-10 border-b border-wv-hairline wv-touch:h-12"
            >
              <Cell mono>{profile.name}</Cell>
              <RowIconButton
                icon="edit"
                label={t("next.common.edit")}
                onClick={() =>
                  setEditing({
                    kind: "profile",
                    name: profile.name,
                    layer: layerOf(profile.settings),
                    servers: profile.servers,
                    isNew: false,
                  })
                }
              />
              <RowIconButton
                icon="remove"
                danger
                label={t("next.posting.deleteProfile")}
                onClick={() => setDeleting(profile.name)}
              />
            </GridRow>
          ))
        )}
        {editing?.kind === "profile" ? (
          <div className="flex flex-col gap-3 pt-3">
            {editing.isNew ? (
              <TextField
                value={editing.name}
                onChange={(name) => setEditing({ ...editing, name })}
                label={t("next.posting.profileName")}
                placeholder={t("next.posting.profileName")}
              />
            ) : (
              <span className="font-wv-mono text-[12.5px]">{editing.name}</span>
            )}
            <LayerFields
              key={editing.name}
              value={editing.layer}
              onChange={(layer) => setEditing({ ...editing, layer })}
              profile={null}
              defaults={defaults}
              resolved={null}
              onValidChange={setFieldsValid}
            />
            {choices ? (
              <div className="flex flex-col gap-1">
                <span className="text-[12.5px] font-medium">
                  {t("next.providers.servers")}
                </span>
                <span className="text-[12px] text-wv-faint">
                  {t("next.posting.help.profileServers")}
                </span>
                <ServerPicker
                  value={editing.servers}
                  choices={choices.servers}
                  onChange={(servers) => setEditing({ ...editing, servers })}
                />
              </div>
            ) : null}
          </div>
        ) : null}
      </DetailBlock>
      {failure ? (
        <p
          role="alert"
          className="border-b border-wv-hairline px-4 py-3 text-[12.5px] text-wv-error-text sm:px-[22px]"
        >
          {failure}
        </p>
      ) : null}
      {editing ? (
        <div className="flex justify-end gap-2 px-4 py-4 sm:px-[22px]">
          <SecondaryButton onClick={() => setEditing(null)}>
            {t("action.cancel")}
          </SecondaryButton>
          <PrimaryButton
            icon="save"
            disabled={
              busy ||
              !fieldsValid ||
              (editing.kind === "profile" && editing.name.trim() === "")
            }
            onClick={() => void save()}
          >
            {t("action.save")}
          </PrimaryButton>
        </div>
      ) : null}

      <ConfirmDialog
        open={deleting !== null}
        title={t("next.posting.deleteProfile")}
        note={deleting ?? undefined}
        busy={busy}
        confirmLabel={t("next.posting.deleteProfile")}
        body={t("next.posting.deleteProfileBody", { name: deleting ?? "" })}
        onConfirm={() => void confirmDelete()}
        onDismiss={() => setDeleting(null)}
      />
    </div>
  );
}
