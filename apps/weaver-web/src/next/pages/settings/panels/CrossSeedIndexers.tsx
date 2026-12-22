// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { useMutation, useQuery } from "urql";
import {
  ADD_CROSS_SEED_INDEXER_MUTATION,
  CROSS_SEED_INDEXERS_QUERY,
  DELETE_CROSS_SEED_INDEXER_MUTATION,
  TEST_CROSS_SEED_INDEXER_MUTATION,
  UPDATE_CROSS_SEED_INDEXER_MUTATION,
} from "@/graphql/queries";
import type { Translate } from "@/lib/context/translate-context";
import {
  categoryNumbers,
  indexerTestText,
  type CrossSeedIndexer,
  type CrossSeedIndexerTest,
} from "@/lib/cross-seeds";
import { normalizeGraphqlTimestamp } from "@/lib/job-types";
import { refusalMessage } from "@/lib/refusal";
import { RecordStatus, TouchFact } from "../../../components/cards";
import { Square } from "../../../components/chrome";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import { SecondaryButton } from "../../../components/controls";
import { RecordEditor } from "../../../components/RecordEditor";
import { Cell } from "../../../components/rows";
import { EM_DASH, formatDate } from "../../../data/format";
import { WV } from "../../../data/palette";
import type { FieldSpec, SettingsBlock } from "../framework";

interface IndexerForm {
  name: string;
  url: string;
  apiKey: string;
  clearKey: boolean;
  enabled: boolean;
  categories: string;
}

const NEW_INDEXER: IndexerForm = {
  name: "",
  url: "",
  apiKey: "",
  clearKey: false,
  enabled: true,
  categories: "",
};

const localTime = (at: string) => formatDate(normalizeGraphqlTimestamp(at));

/** What the last test of each indexer said; null while one runs. */
type Tests = Record<number, { ok: boolean; text: string } | null>;

/** The indexers searched for cross-seeds, and the editor and confirmation their table opens. */
export function useCrossSeedIndexers(t: Translate): {
  block: SettingsBlock;
  overlays: ReactNode;
} {
  const [{ data }, reexecute] = useQuery<{
    crossSeedIndexers: CrossSeedIndexer[];
  }>({
    query: CROSS_SEED_INDEXERS_QUERY,
    requestPolicy: "cache-and-network",
  });
  const [, addIndexer] = useMutation(ADD_CROSS_SEED_INDEXER_MUTATION);
  const [, updateIndexer] = useMutation(UPDATE_CROSS_SEED_INDEXER_MUTATION);
  const [, deleteIndexer] = useMutation(DELETE_CROSS_SEED_INDEXER_MUTATION);
  const [, testIndexer] = useMutation<{
    testCrossSeedIndexer: CrossSeedIndexerTest;
  }>(TEST_CROSS_SEED_INDEXER_MUTATION);
  const [editingId, setEditingId] = useState<number | "new" | null>(null);
  const [form, setForm] = useState<IndexerForm>(NEW_INDEXER);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [confirming, setConfirming] = useState<CrossSeedIndexer | null>(null);
  const [tests, setTests] = useState<Tests>({});

  const indexers = data?.crossSeedIndexers ?? [];
  const editing = indexers.find((indexer) => indexer.id === editingId);
  const patch = (next: Partial<IndexerForm>) =>
    setForm((current) => ({ ...current, ...next }));
  const refresh = () => reexecute({ requestPolicy: "network-only" });

  const open = (indexer: CrossSeedIndexer | null) => {
    setError(null);
    setForm(
      indexer === null
        ? NEW_INDEXER
        : {
            name: indexer.name,
            url: indexer.url,
            apiKey: "",
            clearKey: false,
            enabled: indexer.enabled,
            categories: indexer.categories.join(", "),
          },
    );
    setEditingId(indexer === null ? "new" : indexer.id);
  };

  const categories = categoryNumbers(form.categories);
  const save = async () => {
    if (editingId === null || categories === null) {
      return;
    }
    const apiKey = form.apiKey.trim();
    const input = {
      name: form.name.trim(),
      url: form.url.trim(),
      enabled: form.enabled,
      categories,
      // Left out, the stored key is kept.
      ...(form.clearKey ? { apiKey: null } : apiKey === "" ? {} : { apiKey }),
    };
    setBusy(true);
    const result =
      editingId === "new"
        ? await addIndexer({ input })
        : await updateIndexer({ id: editingId, input });
    setBusy(false);
    if (result.error) {
      setError(refusalMessage(t, result.error));
      return;
    }
    // What a test said was said of the indexer as it was.
    if (editingId !== "new") {
      setTests(({ [editingId]: _said, ...others }) => others);
    }
    setEditingId(null);
    refresh();
  };

  const remove = async (id: number) => {
    setBusy(true);
    const result = await deleteIndexer({ id });
    setBusy(false);
    setConfirming(null);
    if (result.error) {
      setError(refusalMessage(t, result.error));
      return;
    }
    setEditingId(null);
    refresh();
  };

  const runTest = async (id: number) => {
    setTests((current) => ({ ...current, [id]: null }));
    const result = await testIndexer({ id });
    const said = result.data?.testCrossSeedIndexer;
    setTests((current) => ({
      ...current,
      [id]: said
        ? {
            ok: said.status === "OK",
            text: indexerTestText(t, localTime, said),
          }
        : {
            ok: false,
            text: result.error
              ? refusalMessage(t, result.error)
              : t("next.crossSeed.status.CONNECTION_FAILED"),
          },
    }));
    refresh();
  };

  const stateOf = (indexer: CrossSeedIndexer) => {
    const said = tests[indexer.id];
    if (said === null) {
      return { color: WV.inert, text: t("next.providers.testing") };
    }
    if (said !== undefined) {
      return { color: said.ok ? WV.ok : WV.error, text: said.text };
    }
    if (indexer.snoozedUntil !== null) {
      return {
        color: WV.warn,
        text: t("next.crossSeed.snoozedUntil", {
          time: localTime(indexer.snoozedUntil),
        }),
      };
    }
    return indexer.enabled
      ? { color: WV.ok, text: t("next.common.on") }
      : { color: WV.inert, text: t("next.common.off") };
  };

  const testButton = (indexer: CrossSeedIndexer, className?: string) => (
    <SecondaryButton
      icon="test"
      className={className}
      disabled={tests[indexer.id] === null}
      onClick={() => void runTest(indexer.id)}
    >
      {t("next.postProcessing.test")}
    </SecondaryButton>
  );

  const block: SettingsBlock = {
    kind: "table",
    id: "crossSeedIndexers",
    title: t("next.crossSeed.indexers"),
    columns:
      "minmax(0, 1fr) minmax(0, 1.4fr) minmax(0, 0.8fr) minmax(0, 1.2fr) 84px",
    headers: [
      t("next.rss.name"),
      t("next.rss.url"),
      t("next.crossSeed.lastSweep"),
      t("next.networking.pools.state"),
      "",
    ],
    empty: t("next.crossSeed.indexersEmpty"),
    touchCards: true,
    add: {
      label: t("next.crossSeed.addIndexer"),
      onClick: () => open(null),
    },
    onRowClick: (id) => {
      const indexer = indexers.find((entry) => String(entry.id) === id);
      if (indexer) {
        open(indexer);
      }
    },
    rows: indexers.map((indexer) => {
      const state = stateOf(indexer);
      const swept =
        indexer.lastSweepAt === null ? EM_DASH : localTime(indexer.lastSweepAt);
      return {
        id: String(indexer.id),
        searchText: `${indexer.name} ${indexer.url}`,
        touch: {
          name: indexer.name,
          status: <RecordStatus color={state.color}>{state.text}</RecordStatus>,
          lines: [
            <TouchFact
              key="swept"
              label={t("next.crossSeed.lastSweep")}
              value={swept}
            />,
            <span key="url" className="block truncate">
              {indexer.url}
            </span>,
          ],
          actions: testButton(indexer),
        },
        cells: [
          <span key="name" className="flex min-w-0 items-center gap-[10px]">
            <Square color={state.color} />
            <span className="min-w-0 truncate">{indexer.name}</span>
          </span>,
          <Cell key="url" mono className="text-wv-muted" title={indexer.url}>
            {indexer.url}
          </Cell>,
          <Cell key="swept" mono className="text-wv-muted">
            {swept}
          </Cell>,
          <Cell key="state" className="text-wv-secondary" title={state.text}>
            {state.text}
          </Cell>,
          <span key="test" onClick={(event) => event.stopPropagation()}>
            {testButton(indexer, "h-7 px-2")}
          </span>,
        ],
      };
    }),
  };

  const clearKey: FieldSpec = {
    id: "clearKey",
    label: t("next.crossSeed.clearKey"),
    control: {
      kind: "toggle",
      value: form.clearKey,
      onChange: (next) => patch({ clearKey: next, apiKey: "" }),
    },
  };

  const overlays = (
    <>
      <RecordEditor
        open={editingId !== null}
        title={
          editingId === "new"
            ? t("next.crossSeed.addIndexer")
            : (editing?.name ?? t("next.crossSeed.indexer"))
        }
        error={error}
        busy={busy}
        saveDisabled={
          form.name.trim() === "" ||
          form.url.trim() === "" ||
          categories === null
        }
        onSave={() => void save()}
        onDismiss={() => setEditingId(null)}
        onDelete={editing ? () => setConfirming(editing) : undefined}
        deleteLabel={t("next.crossSeed.removeIndexer")}
        sections={[
          {
            id: "indexer",
            title: t("next.crossSeed.indexer"),
            fields: [
              {
                id: "name",
                label: t("next.rss.name"),
                control: {
                  kind: "text",
                  mono: false,
                  value: form.name,
                  onChange: (name) => patch({ name }),
                },
              },
              {
                id: "url",
                label: t("next.rss.url"),
                control: {
                  kind: "text",
                  type: "url",
                  value: form.url,
                  onChange: (url) => patch({ url }),
                },
              },
              {
                id: "apiKey",
                label: t("next.security.apiKey"),
                control: {
                  kind: "text",
                  type: "password",
                  value: form.apiKey,
                  placeholder: editing?.hasApiKey ? "••••••••" : "",
                  onChange: (apiKey) => patch({ apiKey, clearKey: false }),
                },
              },
              ...(editing?.hasApiKey ? [clearKey] : []),
              {
                id: "categories",
                label: t("next.settings.panel.categories"),
                control: {
                  kind: "text",
                  value: form.categories,
                  placeholder: "2000, 5000",
                  onChange: (next) => patch({ categories: next }),
                },
              },
              {
                id: "enabled",
                label: t("next.rss.enabled"),
                control: {
                  kind: "toggle",
                  value: form.enabled,
                  onChange: (enabled) => patch({ enabled }),
                },
              },
            ],
          },
        ]}
      />
      <ConfirmDialog
        open={confirming !== null}
        title={t("next.crossSeed.removeIndexer")}
        note={confirming?.name}
        busy={busy}
        confirmLabel={t("next.crossSeed.removeIndexer")}
        body={t("next.crossSeed.removeIndexerBody")}
        onConfirm={() => confirming && void remove(confirming.id)}
        onDismiss={() => setConfirming(null)}
      />
    </>
  );

  return { block, overlays };
}
