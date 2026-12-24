// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useMemo, useState } from "react";
import { Link } from "react-router";
import { useMutation, useQuery } from "urql";
import {
  ADD_CATEGORY_MUTATION,
  CATEGORY_EDITOR_QUERY,
  REMOVE_CATEGORY_MUTATION,
  SETTINGS_QUERY,
  UPDATE_CATEGORY_MUTATION,
} from "@/graphql/queries";
import { SMB_SHARES_QUERY, SMB_SHARE_NAMES_QUERY } from "@/graphql/shares";
import { useTranslate } from "@/lib/context/translate-context";
import { refusalMessage } from "@/lib/refusal";
import {
  shareDestInput,
  shareDestText,
  type ShareDestination,
  type SmbShare,
} from "@/lib/smb-shares";
import {
  UNPACK_CHOICES,
  contentLayoutOptions,
  layoutChoice,
  layoutOf,
  type TorrentContentLayout,
  unpackChoice,
  unpackOf,
} from "@/lib/torrents";
import { Square } from "../../../components/chrome";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import { Toggle } from "../../../components/controls";
import { PathText } from "../../../components/PathText";
import {
  RecordEditor,
  type EditorSection,
} from "../../../components/RecordEditor";
import { Cell } from "../../../components/rows";
import { onTv } from "../../../components/tv-frame";
import { focusLine } from "../../../components/tv-page";
import { testIds } from "../../../testids";
import { useNextData } from "../../../data/next-data";
import { useTorrentsShown } from "../../../data/use-torrents-shown";
import { categoryColor } from "../../../data/palette";
import {
  SettingsBlocks,
  type FieldSpec,
  type SettingsBlock,
} from "../framework";
import {
  INHERIT,
  leafFrom,
  leafInput,
  seedingFields,
  seedingFrom,
  seedingInherits,
  seedingInput,
  uploadCapField,
  type Leaf,
  type SeedingPolicy,
} from "../seeding";
import { TvCategoryScreen } from "./TvCategory";

/**
 * Categories: where a release lands, and the names an indexer may call it.
 *
 * Destinations are shown as the daemon stores them — blank means "the
 * completed folder, under the category's own name" — so the table's note
 * carries that rule rather than every row repeating it.
 */

interface Category {
  id: number;
  name: string;
  destDir: string | null;
  aliases: string;
  /** The category's own seeding terms; each that inherits takes the global one. */
  seeding?: SeedingPolicy | null;
  /** The upload cap its torrents take in place of the global one. */
  uploadCap?: Leaf<number> | null;
  /** Whether the category's torrents take their own route rather than the default torrent one. */
  torrentRoute?: boolean;
  /** Whether the category's torrents have their archives extracted; null inherits. */
  unpack?: boolean | null;
  /** How its torrents' files are laid out; null inherits. */
  contentLayout?: TorrentContentLayout | null;
  /** Where its torrents download before they move; null when it has none of its own. */
  incompleteDir?: string | null;
  /** Whether its torrents download in no incomplete folder; wins over a folder. */
  incompleteOff?: boolean;
  /** Where on an SMB share its finished jobs are sent; null keeps them on this machine. */
  shareDest?: ShareDestination | null;
}

/**
 * A category's incomplete folder: the global one, none, or its own; its own
 * left empty is a folder named for it under the global one.
 */
type IncompleteChoice = "inherit" | "off" | "folder";

interface CategoryForm {
  name: string;
  destDir: string;
  aliases: string;
  seeding: SeedingPolicy;
  torrentRoute: boolean;
  unpack: boolean | null;
  uploadCap: Leaf<number>;
  contentLayout: TorrentContentLayout | null;
  incompleteChoice: IncompleteChoice;
  incompleteDir: string;
  /** The share's id as the select holds it; empty for this machine. */
  shareId: string;
  shareFolder: string;
}

const NEW_CATEGORY: CategoryForm = {
  name: "",
  destDir: "",
  aliases: "",
  seeding: seedingFrom(null),
  torrentRoute: false,
  unpack: null,
  uploadCap: INHERIT,
  contentLayout: null,
  incompleteChoice: "inherit",
  incompleteDir: "",
  shareId: "",
  shareFolder: "",
};

const formOf = (category: Category): CategoryForm => ({
  name: category.name,
  destDir: category.destDir ?? "",
  aliases: category.aliases ?? "",
  seeding: seedingFrom(category.seeding),
  torrentRoute: category.torrentRoute ?? false,
  unpack: category.unpack ?? null,
  uploadCap: leafFrom(category.uploadCap),
  contentLayout: category.contentLayout ?? null,
  incompleteChoice: category.incompleteOff
    ? "off"
    : category.incompleteDir != null
      ? "folder"
      : "inherit",
  incompleteDir: category.incompleteDir ?? "",
  shareId: String(category.shareDest?.shareId ?? ""),
  shareFolder: category.shareDest?.folder ?? "",
});

/** The terms as the input takes them, comparable with others; terms that all inherit are none. */
const seedingValue = (policy: SeedingPolicy) =>
  seedingInherits(policy) ? null : seedingInput(policy);

export function CategoriesPanel() {
  const t = useTranslate();
  const [{ data, fetching }, reexecute] = useQuery<{ categories: Category[] }>({
    query: CATEGORY_EDITOR_QUERY,
  });
  // The rails and pickers elsewhere read the shared copy, which this panel's own query does not reach.
  const { refreshCategories } = useNextData("refreshCategories");
  // A category's Torrents section shows only while torrents are on; a save
  // sends its fields only when they were edited, so hiding it keeps them.
  const torrentsOn = useTorrentsShown();
  const [{ data: settingsData }] = useQuery<{
    settings: { completeDir: string; dataDir: string };
  }>({
    query: SETTINGS_QUERY,
  });
  // The TV app's screen lists the shares with where they are.
  const tv = onTv();
  const [{ data: shareData }] = useQuery<{
    smbShares: (Pick<SmbShare, "id" | "name"> &
      Partial<Pick<SmbShare, "host" | "port" | "share">>)[];
  }>({
    query: tv ? SMB_SHARES_QUERY : SMB_SHARE_NAMES_QUERY,
    requestPolicy: "cache-and-network",
  });
  const shares = shareData?.smbShares ?? [];
  const [, addCategory] = useMutation<{ addCategory: Category }>(
    ADD_CATEGORY_MUTATION,
  );
  const [, updateCategory] = useMutation(UPDATE_CATEGORY_MUTATION);
  const [, removeCategory] = useMutation(REMOVE_CATEGORY_MUTATION);

  const [editingId, setEditingId] = useState<number | "new" | null>(null);
  const [form, setForm] = useState<CategoryForm>(NEW_CATEGORY);
  // What the editor opened with, so a save sends the torrent fields only when they were edited.
  const [opened, setOpened] = useState<CategoryForm>(NEW_CATEGORY);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  // The category just made, which the TV's remote goes to once it is listed.
  const [made, setMade] = useState<number | null>(null);
  const [confirmRemove, setConfirmRemove] = useState<Category | null>(null);

  const categories = useMemo(
    () =>
      [...(data?.categories ?? [])].sort((left, right) =>
        left.name.localeCompare(right.name),
      ),
    [data?.categories],
  );

  const listed = categories.some((category) => category.id === made);
  useEffect(() => {
    if (!listed || made === null) return;
    focusLine(testIds.row("categories", String(made)));
    setMade(null);
  }, [listed, made]);

  const completeDir =
    settingsData?.settings?.completeDir ||
    (settingsData?.settings?.dataDir
      ? `${settingsData.settings.dataDir}/complete`
      : "");
  const editing =
    typeof editingId === "number"
      ? categories.find((c) => c.id === editingId)
      : null;

  /** Where its jobs end: on its share, else in its folder on this machine. */
  const destination = (category: Category) =>
    category.shareDest
      ? shareDestText(category.shareDest, shares)
      : category.destDir || `${completeDir}/${category.name}`;

  const open = (category: Category | null) => {
    setError(null);
    const start = category ? formOf(category) : NEW_CATEGORY;
    setForm(start);
    setOpened(start);
    setEditingId(category ? category.id : "new");
  };

  const save = async () => {
    const name = form.name.trim();
    if (!name) {
      setError(t("next.categories.nameRequired"));
      return;
    }
    setBusy(true);
    const seeding = seedingValue(form.seeding);
    const shareDest = shareDestInput(form.shareId, form.shareFolder);
    const input = {
      name,
      destDir: form.destDir.trim() || null,
      aliases: form.aliases.trim(),
      ...(JSON.stringify(seeding) !==
      JSON.stringify(seedingValue(opened.seeding))
        ? { seeding }
        : {}),
      ...(form.torrentRoute !== opened.torrentRoute
        ? { torrentRoute: form.torrentRoute }
        : {}),
      ...(form.unpack !== opened.unpack ? { unpack: form.unpack } : {}),
      ...(form.contentLayout !== opened.contentLayout
        ? { contentLayout: form.contentLayout }
        : {}),
      ...(form.incompleteChoice !== opened.incompleteChoice ||
      form.incompleteDir.trim() !== opened.incompleteDir.trim()
        ? {
            incompleteOff: form.incompleteChoice === "off",
            incompleteDir:
              form.incompleteChoice === "folder"
                ? form.incompleteDir.trim()
                : null,
          }
        : {}),
      ...(JSON.stringify(form.uploadCap) !== JSON.stringify(opened.uploadCap)
        ? { uploadCap: leafInput(form.uploadCap) }
        : {}),
      ...(JSON.stringify(shareDest) !==
      JSON.stringify(shareDestInput(opened.shareId, opened.shareFolder))
        ? { shareDest }
        : {}),
    };
    const added = editingId === "new" ? await addCategory({ input }) : null;
    const result = added ?? (await updateCategory({ id: editingId, input }));
    setBusy(false);
    if (result.error) {
      setError(refusalMessage(t, result.error));
      return;
    }
    setEditingId(null);
    if (tv) setMade(added?.data?.addCategory.id ?? null);
    void reexecute({ requestPolicy: "network-only" });
    refreshCategories();
  };

  const remove = async () => {
    if (!confirmRemove) {
      return;
    }
    setBusy(true);
    await removeCategory({ id: confirmRemove.id });
    setBusy(false);
    setConfirmRemove(null);
    setEditingId(null);
    void reexecute({ requestPolicy: "network-only" });
    refreshCategories();
  };

  const blocks: SettingsBlock[] = [
    {
      kind: "table",
      id: "categories",
      title: t("next.settings.panel.categories"),
      noteIsHelp: true,
      note: t("next.categories.note"),
      columns: "minmax(0, 1fr) minmax(0, 1.4fr) minmax(0, 1fr)",
      headers: [
        t("next.categories.name"),
        t("next.categories.destination"),
        t("next.categories.aliases"),
      ],
      empty: t("next.categories.empty"),
      add: { label: t("next.categories.add"), onClick: () => open(null) },
      onRowClick: (id) => {
        const category = categories.find((entry) => String(entry.id) === id);
        if (category) {
          open(category);
        }
      },
      rows: categories.map((category) => ({
        id: String(category.id),
        searchText: `${category.name} ${destination(category)} ${category.aliases ?? ""}`,
        touch: {
          name: category.name,
          title: (
            <span className="flex min-w-0 items-center gap-[10px]">
              <Square color={categoryColor(category.name)} />
              <span className="min-w-0 truncate">{category.name}</span>
            </span>
          ),
          lines: [
            <PathText key="destination" path={destination(category)} />,
            ...(category.aliases ? [category.aliases] : []),
          ],
        },
        cells: [
          <span key="name" className="flex min-w-0 items-center gap-[10px]">
            <Square color={categoryColor(category.name)} />
            <span className="min-w-0 truncate">{category.name}</span>
          </span>,
          <Cell
            key="dest"
            mono
            className="text-wv-secondary"
            title={destination(category)}
          >
            {destination(category)}
          </Cell>,
          <Cell key="aliases" mono className="text-wv-muted">
            {category.aliases || "—"}
          </Cell>,
        ],
      })),
    },
  ];

  const nameField: FieldSpec = {
    id: "name",
    label: t("next.categories.name"),
    help: t("next.categories.nameHelp"),
    control: {
      kind: "text",
      mono: false,
      value: form.name,
      onChange: (next) => setForm((current) => ({ ...current, name: next })),
    },
  };
  const defaultDestination = `${completeDir || t("next.categories.completedFolder")}/${form.name || t("next.categories.namePlaceholder")}`;
  const localFields: FieldSpec[] = [
    {
      id: "destDir",
      label: t("next.categories.destination"),
      help: t("next.categories.destinationHelp", {
        path: defaultDestination,
      }),
      helpPath: defaultDestination,
      control: {
        kind: "path",
        value: form.destDir,
        placeholder: completeDir ? `${completeDir}/${form.name || "name"}` : "",
        onChange: (next) =>
          setForm((current) => ({ ...current, destDir: next })),
      },
    },
    {
      id: "aliases",
      label: t("next.categories.aliases"),
      help: t("next.categories.aliasesHelp"),
      control: {
        kind: "text",
        value: form.aliases,
        placeholder: tv ? "" : "tv, series",
        onChange: (next) =>
          setForm((current) => ({ ...current, aliases: next })),
      },
    },
  ];
  const torrentSections: EditorSection[] = torrentsOn
    ? [
        {
          id: "torrents",
          title: t("next.categories.torrents"),
          fields: [
            {
              id: "torrentRoute",
              label: t("next.categories.torrentRoute"),
              keywords: "torrent route networking",
              control: {
                kind: "custom",
                // Off, the category's torrents ride the default torrent route; on,
                // the category owns a route, edited under Networking's routes.
                control: (
                  <div className="flex items-center gap-[10px]">
                    <Toggle
                      checked={form.torrentRoute}
                      label={t("next.categories.torrentRoute")}
                      onChange={(torrentRoute) =>
                        setForm((current) => ({
                          ...current,
                          torrentRoute,
                        }))
                      }
                      testId={testIds.field("torrentRoute")}
                    />
                    {form.torrentRoute && typeof editingId === "number" ? (
                      <Link
                        to={`/settings/networking/routes?consumer=torrent:category:${editingId}`}
                        className="font-wv-mono text-[11.5px] text-wv-accent hover:text-wv-accent-hover"
                      >
                        {t("next.categories.routeOwn")}
                      </Link>
                    ) : form.torrentRoute ? (
                      <span className="font-wv-mono text-[11.5px] text-wv-muted">
                        {t("next.categories.routeOwn")}
                      </span>
                    ) : (
                      <span className="font-wv-mono text-[11.5px] text-wv-muted">
                        {t("next.networking.defaultTorrent")}
                      </span>
                    )}
                  </div>
                ),
              },
            },
            {
              id: "unpack",
              label: t("next.torrents.unpack"),
              keywords: "unpack extract archive",
              control: {
                kind: "segmented",
                value: unpackChoice(form.unpack),
                options: UNPACK_CHOICES.map((option) => ({
                  ...option,
                  label: t(option.label),
                })),
                onChange: (choice) =>
                  setForm((current) => ({
                    ...current,
                    unpack: unpackOf(choice),
                  })),
              },
            },
            {
              id: "contentLayout",
              label: t("next.torrents.contentLayout"),
              keywords: "content layout subfolder folder original",
              control: {
                kind: "select",
                value: layoutChoice(form.contentLayout),
                options: contentLayoutOptions(t, "next.torrents.unpackInherit"),
                onChange: (choice) =>
                  setForm((current) => ({
                    ...current,
                    contentLayout: layoutOf(choice),
                  })),
              },
            },
            {
              id: "incompleteChoice",
              label: t("next.torrents.incompleteDir"),
              keywords: "incomplete temp download path folder",
              control: {
                kind: "select",
                value: form.incompleteChoice,
                options: [
                  {
                    value: "inherit",
                    label: t("next.torrents.unpackInherit"),
                  },
                  { value: "off", label: t("next.common.off") },
                  { value: "folder", label: t("next.folders.folder") },
                ],
                onChange: (choice) =>
                  setForm((current) => ({
                    ...current,
                    incompleteChoice: choice as IncompleteChoice,
                  })),
              },
            },
            ...(form.incompleteChoice === "folder"
              ? [
                  {
                    id: "incompleteDir",
                    label: t("next.folders.folder"),
                    keywords: "incomplete temp download path folder",
                    control: {
                      kind: "path" as const,
                      value: form.incompleteDir,
                      onChange: (next: string) =>
                        setForm((current) => ({
                          ...current,
                          incompleteDir: next,
                        })),
                    },
                  },
                ]
              : []),
            ...seedingFields(
              t,
              form.seeding,
              (seeding) => setForm((current) => ({ ...current, seeding })),
              {
                inherits: true,
                idPrefix: "categorySeeding",
              },
            ),
            uploadCapField(
              t,
              form.uploadCap,
              (uploadCap) => setForm((current) => ({ ...current, uploadCap })),
              "categorySeeding",
            ),
          ],
        } satisfies EditorSection,
      ]
    : [];
  const sections: EditorSection[] = [
    {
      id: "category",
      title: t("next.categories.category"),
      fields: [
        nameField,
        ...localFields,
        {
          id: "shareDest",
          label: t("next.shares.smbShare"),
          control: {
            kind: "select",
            value: form.shareId,
            options: [
              { value: "", label: t("next.common.off") },
              ...shares.map((share) => ({
                value: String(share.id),
                label: share.name,
              })),
            ],
            onChange: (shareId) =>
              setForm((current) => ({ ...current, shareId })),
          },
        },
        ...(form.shareId === ""
          ? []
          : [
              {
                id: "shareFolder",
                label: t("next.folders.folder"),
                control: {
                  kind: "text" as const,
                  value: form.shareFolder,
                  onChange: (shareFolder: string) =>
                    setForm((current) => ({ ...current, shareFolder })),
                },
              },
            ]),
      ],
    },
    ...torrentSections,
  ];

  return (
    <>
      <SettingsBlocks blocks={blocks} loading={fetching && !data} />

      {tv && editingId !== null ? (
        <TvCategoryScreen
          title={editing?.name ?? t("next.categories.add")}
          name={form.name}
          shareId={form.shareId}
          folder={form.shareFolder}
          onChange={(next) => setForm((current) => ({ ...current, ...next }))}
          shares={shares}
          sections={[
            {
              id: "category",
              title: t("next.categories.category"),
              fields: localFields,
            },
            ...torrentSections,
          ]}
          error={error}
          onSave={() => {
            if (!busy) void save();
          }}
          onRemove={editing ? () => setConfirmRemove(editing) : undefined}
          onClose={() => setEditingId(null)}
        />
      ) : null}
      <RecordEditor
        open={!tv && editingId !== null}
        testId={testIds.dialog("category")}
        title={
          editingId === "new"
            ? t("next.categories.add")
            : (editing?.name ?? t("next.categories.category"))
        }
        note={editingId === "new" ? undefined : `#${editing?.id ?? ""}`}
        error={error}
        busy={busy}
        onSave={() => void save()}
        onDismiss={() => setEditingId(null)}
        onDelete={editing ? () => setConfirmRemove(editing) : undefined}
        deleteLabel={t("next.categories.remove")}
        sections={sections}
      />

      <ConfirmDialog
        open={confirmRemove !== null}
        testId={testIds.dialog("category-remove")}
        title={t("next.categories.remove")}
        note={confirmRemove?.name}
        busy={busy}
        confirmLabel={t("next.categories.remove")}
        body={t("next.categories.removeBody", {
          name: confirmRemove?.name ?? "",
        })}
        onConfirm={() => void remove()}
        onDismiss={() => setConfirmRemove(null)}
      />
    </>
  );
}
