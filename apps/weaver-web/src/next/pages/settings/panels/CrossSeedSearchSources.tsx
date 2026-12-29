// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState, type ReactNode } from "react";
import { useClient, useMutation, useQuery } from "urql";
import {
  ADD_CROSS_SEED_SEARCH_SOURCE_MUTATION,
  CROSS_SEED_SEARCH_PARTS_QUERY,
  CROSS_SEED_SEARCH_SOURCES_QUERY,
  DELETE_CROSS_SEED_SEARCH_SOURCE_MUTATION,
  TEST_CROSS_SEED_SEARCH_SOURCE_MUTATION,
  UPDATE_CROSS_SEED_SEARCH_SOURCE_MUTATION,
} from "@/graphql/queries";
import type { Translate } from "@/lib/context/translate-context";
import {
  CROSS_SEED_SEARCH_METHODS,
  searchSourceFaultText,
  searchSourceRefusalText,
  searchSourceTestText,
  type CrossSeedSearchMethod,
  type CrossSeedSearchParts,
  type CrossSeedSearchSource,
  type CrossSeedSearchSourceTest,
} from "@/lib/cross-seeds";
import { normalizeGraphqlTimestamp } from "@/lib/job-types";
import { RecordStatus, TouchFact } from "../../../components/cards";
import { Square } from "../../../components/chrome";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import { SecondaryButton, TextField } from "../../../components/controls";
import { Icon } from "../../../components/icons";
import { RecordEditor } from "../../../components/RecordEditor";
import { Cell } from "../../../components/rows";
import { WorkingOverlay } from "../../../components/WorkingOverlay";
import { EM_DASH, formatDate } from "../../../data/format";
import { WV } from "../../../data/palette";
import type { SecretRef } from "../../../data/secrets";
import {
  usePasswordCheck,
  type CheckedOutcome,
} from "../../../features/PasswordCheckDialog";
import { SecretTextInput } from "../../../features/secrets/SecretInserts";
import { useSecretChoices } from "../../../features/secrets/useSecretChoices";
import { settingsIds, testIds } from "../../../testids";
import type { FieldSpec, SettingsBlock } from "../framework";

interface HeaderRow {
  key: number;
  name: string;
  value: string;
}

interface SourceForm {
  name: string;
  enabled: boolean;
  method: CrossSeedSearchMethod;
  url: string;
  headers: HeaderRow[];
  body: string;
  secret: string;
  clearSecret: boolean;
}

const NEW_SOURCE: SourceForm = {
  name: "",
  enabled: true,
  method: "GET",
  url: "",
  headers: [],
  body: "",
  secret: "",
  clearSecret: false,
};

const localTime = (at: string) => formatDate(normalizeGraphqlTimestamp(at));

/** The headers a search is sent with, a name and a value to a row. */
function HeaderRows({
  t,
  rows,
  secrets,
  onChange,
}: {
  t: Translate;
  rows: readonly HeaderRow[];
  secrets: readonly SecretRef[];
  onChange: (next: HeaderRow[]) => void;
}) {
  const change = (key: number, next: Partial<HeaderRow>) =>
    onChange(rows.map((row) => (row.key === key ? { ...row, ...next } : row)));
  return (
    <div className="flex flex-none flex-col gap-3 border-b border-wv-hairline px-4 py-[14px] sm:px-6">
      {rows.map((row, index) => (
        <div
          key={row.key}
          className="grid grid-cols-[minmax(0,1fr)_auto] items-start gap-2 sm:grid-cols-[minmax(0,0.9fr)_minmax(0,1.2fr)_auto]"
        >
          <TextField
            label={t("next.webhooks.headerName")}
            placeholder={t("next.webhooks.headerName")}
            value={row.name}
            className="w-full"
            onChange={(name) => change(row.key, { name })}
            testId={settingsIds.searchSourceHeaderName(index)}
          />
          <div className="flex min-w-0 max-sm:order-last max-sm:col-span-2">
            <SecretTextInput
              label={t("next.webhooks.headerValue")}
              placeholder={t("next.webhooks.headerValue")}
              value={row.value}
              secrets={secrets}
              onChange={(value) => change(row.key, { value })}
              testId={settingsIds.searchSourceHeaderValue(index)}
            />
          </div>
          <SecondaryButton
            className="px-[10px]"
            title={t("next.postProcessing.removeInput", { name: row.name })}
            onClick={() =>
              onChange(rows.filter((other) => other.key !== row.key))
            }
            testId={settingsIds.searchSourceHeaderRemove(index)}
          >
            <Icon name="remove" size={13} />
          </SecondaryButton>
        </div>
      ))}
      <div className="flex">
        <SecondaryButton
          icon="add"
          onClick={() =>
            onChange([
              ...rows,
              {
                key: Math.max(-1, ...rows.map((row) => row.key)) + 1,
                name: "",
                value: "",
              },
            ])
          }
          testId={settingsIds.searchSourceHeaderAdd}
        >
          {t("next.webhooks.addHeader")}
        </SecondaryButton>
      </div>
    </div>
  );
}

/** What the last test of each source said; null while one runs. */
type Tests = Record<number, { ok: boolean; text: string } | null>;

/** The sources searched for cross-seeds, and the editor and confirmation their table opens. */
export function useCrossSeedSearchSources(
  t: Translate,
  /** Whether the server's build has them; without, nothing is read. */
  inBuild: boolean,
): {
  block: SettingsBlock;
  overlays: ReactNode;
} {
  const [{ data }, reexecute] = useQuery<{
    crossSeedSearchSources: CrossSeedSearchSource[];
  }>({
    query: CROSS_SEED_SEARCH_SOURCES_QUERY,
    requestPolicy: "cache-and-network",
    pause: !inBuild,
  });
  const client = useClient();
  const [, addSource] = useMutation(ADD_CROSS_SEED_SEARCH_SOURCE_MUTATION);
  const [, updateSource] = useMutation(
    UPDATE_CROSS_SEED_SEARCH_SOURCE_MUTATION,
  );
  const [, deleteSource] = useMutation(
    DELETE_CROSS_SEED_SEARCH_SOURCE_MUTATION,
  );
  const [, testSource] = useMutation<{
    testCrossSeedSearchSource: CrossSeedSearchSourceTest;
  }>(TEST_CROSS_SEED_SEARCH_SOURCE_MUTATION);
  const [editingId, setEditingId] = useState<number | "new" | null>(null);
  const [form, setForm] = useState<SourceForm>(NEW_SOURCE);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  /** Whether the form holds the whole source, so that saving it loses nothing. */
  const [whole, setWhole] = useState(false);
  /** The opening whose read may still fill the form. */
  const opening = useRef(0);
  const [confirming, setConfirming] = useState<CrossSeedSearchSource | null>(
    null,
  );
  const [tests, setTests] = useState<Tests>({});
  const { secrets, failure: secretsFailure } = useSecretChoices(
    editingId === null,
  );
  const passwordCheck = usePasswordCheck();

  const sources = data?.crossSeedSearchSources ?? [];
  const editing = sources.find((source) => source.id === editingId);
  const patch = (next: Partial<SourceForm>) =>
    setForm((current) => ({ ...current, ...next }));
  const refresh = () => reexecute({ requestPolicy: "network-only" });

  const close = () => {
    opening.current += 1;
    setEditingId(null);
  };

  const open = async (source: CrossSeedSearchSource | null) => {
    const mine = ++opening.current;
    setError(null);
    setWhole(source === null);
    setForm(
      source === null
        ? NEW_SOURCE
        : {
            ...NEW_SOURCE,
            name: source.name,
            enabled: source.enabled,
            method: source.method,
            url: source.url,
          },
    );
    setEditingId(source === null ? "new" : source.id);
    if (source === null) {
      return;
    }
    const result = await client
      .query<{ crossSeedSearchSource: CrossSeedSearchParts | null }>(
        CROSS_SEED_SEARCH_PARTS_QUERY,
        { id: source.id },
        { requestPolicy: "network-only" },
      )
      .toPromise();
    if (opening.current !== mine) {
      return;
    }
    if (result.error) {
      setError(searchSourceRefusalText(t, result.error));
      return;
    }
    const parts = result.data?.crossSeedSearchSource;
    if (!parts) {
      // Removed since the list was read.
      close();
      refresh();
      return;
    }
    patch({
      headers: parts.headers.map((header, key) => ({
        key,
        name: header.name,
        value: header.value,
      })),
      body: parts.body ?? "",
    });
    setWhole(true);
  };

  const save = async (): Promise<CheckedOutcome> => {
    if (editingId === null || !whole) {
      return "done";
    }
    const secret = form.secret.trim();
    const input = {
      name: form.name.trim(),
      enabled: form.enabled,
      method: form.method,
      url: form.url.trim(),
      headers: form.headers.map(({ name, value }) => ({ name, value })),
      body: form.method === "POST" && form.body !== "" ? form.body : null,
      // Left out, the stored secret is kept.
      ...(form.clearSecret
        ? { secret: null }
        : secret === ""
          ? {}
          : { secret }),
    };
    setBusy(true);
    const result =
      editingId === "new"
        ? await addSource({ input })
        : await updateSource({ id: editingId, input });
    setBusy(false);
    if (passwordCheck.needed(result.error)) {
      return "password";
    }
    if (result.error) {
      setError(searchSourceRefusalText(t, result.error));
      return "done";
    }
    // What a test said was said of the source as it was.
    if (editingId !== "new") {
      setTests(({ [editingId]: _said, ...others }) => others);
    }
    close();
    refresh();
    return "done";
  };

  const remove = async (id: number) => {
    setBusy(true);
    const result = await deleteSource({ id });
    setBusy(false);
    setConfirming(null);
    if (result.error) {
      setError(searchSourceRefusalText(t, result.error));
      return;
    }
    close();
    refresh();
  };

  const runTest = async (id: number) => {
    setTests((current) => ({ ...current, [id]: null }));
    const result = await testSource({ id });
    const said = result.data?.testCrossSeedSearchSource;
    setTests((current) => ({
      ...current,
      [id]: said
        ? {
            ok: said.status === "OK",
            text: searchSourceTestText(t, localTime, said),
          }
        : {
            ok: false,
            text: result.error
              ? searchSourceRefusalText(t, result.error)
              : t("next.crossSeed.status.CONNECTION_FAILED"),
          },
    }));
    refresh();
  };

  const stateOf = (source: CrossSeedSearchSource) => {
    const said = tests[source.id];
    if (said === null) {
      return { color: WV.inert, text: t("next.providers.testing") };
    }
    if (said !== undefined) {
      return {
        color: said.ok ? WV.ok : WV.error,
        // A failed test is also this source's last fault, which says the rest.
        text:
          said.ok || source.lastFault === null
            ? said.text
            : t("next.networking.testVia.failed"),
      };
    }
    if (source.snoozedUntil !== null) {
      return {
        color: WV.warn,
        text: t("next.crossSeed.snoozedUntil", {
          time: localTime(source.snoozedUntil),
        }),
      };
    }
    return source.enabled
      ? { color: WV.ok, text: t("next.common.on") }
      : { color: WV.inert, text: t("next.common.off") };
  };

  const testButton = (source: CrossSeedSearchSource, className?: string) => (
    <SecondaryButton
      icon="test"
      className={className}
      disabled={tests[source.id] === null}
      onClick={() => void runTest(source.id)}
    >
      {t("next.postProcessing.test")}
    </SecondaryButton>
  );

  const block: SettingsBlock = {
    kind: "table",
    id: "crossSeedSearchSources",
    title: t("next.crossSeed.searchSources"),
    wide: true,
    columns:
      "minmax(0, 1fr) minmax(0, 1.3fr) minmax(0, 0.8fr) minmax(0, 1.2fr) minmax(0, 1fr) 84px",
    headers: [
      t("next.rss.name"),
      t("next.rss.url"),
      t("next.crossSeed.lastSweep"),
      t("next.crossSeed.lastFault"),
      t("next.networking.pools.state"),
      "",
    ],
    empty: t("next.crossSeed.searchSourcesEmpty"),
    touchCards: true,
    add: {
      label: t("next.crossSeed.addSearchSource"),
      onClick: () => void open(null),
    },
    onRowClick: (id) => {
      const source = sources.find((entry) => String(entry.id) === id);
      if (source) {
        void open(source);
      }
    },
    rows: sources.map((source) => {
      const state = stateOf(source);
      const swept =
        source.lastSweepAt === null ? EM_DASH : localTime(source.lastSweepAt);
      const fault =
        source.lastFault === null
          ? EM_DASH
          : searchSourceFaultText(t, localTime, source.lastFault);
      return {
        id: String(source.id),
        searchText: `${source.name} ${source.url}`,
        touch: {
          name: source.name,
          status: <RecordStatus color={state.color}>{state.text}</RecordStatus>,
          lines: [
            <TouchFact
              key="swept"
              label={t("next.crossSeed.lastSweep")}
              value={swept}
            />,
            <TouchFact
              key="fault"
              label={t("next.crossSeed.lastFault")}
              value={fault}
            />,
            <span key="url" className="block truncate">
              {source.url}
            </span>,
          ],
          actions: testButton(source),
        },
        cells: [
          <span key="name" className="flex min-w-0 items-center gap-[10px]">
            <Square color={state.color} />
            <span className="min-w-0 truncate">{source.name}</span>
          </span>,
          <Cell key="url" mono className="text-wv-muted" title={source.url}>
            {source.url}
          </Cell>,
          <Cell key="swept" mono className="text-wv-muted">
            {swept}
          </Cell>,
          <Cell key="fault" className="text-wv-muted" title={fault}>
            {fault}
          </Cell>,
          <Cell key="state" className="text-wv-secondary" title={state.text}>
            {state.text}
          </Cell>,
          <span key="test" onClick={(event) => event.stopPropagation()}>
            {testButton(source, "h-7 px-2")}
          </span>,
        ],
      };
    }),
  };

  const clearSecret: FieldSpec = {
    id: "clearSecret",
    label: t("next.crossSeed.clearSecret"),
    control: {
      kind: "toggle",
      value: form.clearSecret,
      onChange: (next) => patch({ clearSecret: next, secret: "" }),
    },
  };

  const bodyField: FieldSpec = {
    id: "body",
    label: t("next.webhooks.body"),
    stacked: true,
    control: {
      kind: "custom",
      control: (
        <SecretTextInput
          label={t("next.webhooks.body")}
          rows={6}
          value={form.body}
          secrets={secrets}
          onChange={(body) => patch({ body })}
          testId={testIds.field("body")}
        />
      ),
    },
  };

  const overlays = (
    <>
      <RecordEditor
        open={editingId !== null}
        title={
          editingId === "new"
            ? t("next.crossSeed.addSearchSource")
            : (editing?.name ?? t("next.crossSeed.searchSource"))
        }
        error={error ?? secretsFailure}
        busy={busy}
        overlay={
          editing && !whole && error === null ? (
            <WorkingOverlay label={t("next.common.loading")} />
          ) : undefined
        }
        saveDisabled={
          !whole || form.name.trim() === "" || form.url.trim() === ""
        }
        onSave={() => void passwordCheck.run(save)}
        onDismiss={close}
        onDelete={editing ? () => setConfirming(editing) : undefined}
        deleteLabel={t("next.crossSeed.removeSearchSource")}
        sections={[
          {
            id: "crossSeedSearchSource",
            title: t("next.crossSeed.searchSource"),
            fields: [
              {
                id: "name",
                label: t("next.rss.name"),
                control: {
                  kind: "text",
                  value: form.name,
                  onChange: (name) => patch({ name }),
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
              {
                id: "method",
                label: t("next.webhooks.method"),
                control: {
                  kind: "select",
                  value: form.method,
                  options: CROSS_SEED_SEARCH_METHODS.map((value) => ({
                    value,
                    label: value,
                  })),
                  onChange: (next) => {
                    const method = CROSS_SEED_SEARCH_METHODS.find(
                      (known) => known === next,
                    );
                    if (method) {
                      patch({ method });
                    }
                  },
                },
              },
              {
                id: "url",
                label: t("next.rss.url"),
                stacked: true,
                control: {
                  kind: "custom",
                  control: (
                    <SecretTextInput
                      label={t("next.rss.url")}
                      type="url"
                      value={form.url}
                      placeholder="https://host/path?q={query}&apikey={key}"
                      secrets={secrets}
                      onChange={(url) => patch({ url })}
                      testId={testIds.field("url")}
                    />
                  ),
                },
              },
              ...(form.method === "POST" ? [bodyField] : []),
              {
                id: "secret",
                label: t("next.postProcessing.secret"),
                control: {
                  kind: "text",
                  type: "password",
                  value: form.secret,
                  placeholder: editing?.hasSecret ? "••••••••" : "",
                  onChange: (secret) => patch({ secret, clearSecret: false }),
                },
              },
              ...(editing?.hasSecret ? [clearSecret] : []),
            ],
          },
          {
            id: "crossSeedSearchSourceHeaders",
            title: t("next.webhooks.headers"),
            fields: [],
            body: (
              <HeaderRows
                t={t}
                rows={form.headers}
                secrets={secrets}
                onChange={(headers) => patch({ headers })}
              />
            ),
          },
        ]}
      />
      <ConfirmDialog
        open={confirming !== null}
        title={t("next.crossSeed.removeSearchSource")}
        note={confirming?.name}
        busy={busy}
        confirmLabel={t("next.crossSeed.removeSearchSource")}
        body={t("next.crossSeed.removeSearchSourceBody")}
        onConfirm={() => confirming && void remove(confirming.id)}
        onDismiss={() => setConfirming(null)}
      />
      {/* Last, so it opens over the editor it interrupts. */}
      {passwordCheck.dialog}
    </>
  );

  return { block, overlays };
}
