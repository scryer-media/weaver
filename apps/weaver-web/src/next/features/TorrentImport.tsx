// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { operatingSystemFrom } from "@/lib/deployment";
import {
  useEffect,
  useRef,
  useState,
  useSyncExternalStore,
  type ReactNode,
} from "react";
import { useQuery } from "urql";
import { authHeaders } from "@/graphql/client";
import { SERVER_PLATFORM_QUERY } from "@/graphql/queries";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { torrentImportIds } from "@/next/testids";
import { Eyebrow, StateChip, Tag } from "../components/chrome";
import {
  CheckBox,
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "../components/controls";
import { Pagination } from "../components/Pagination";
import { Cell, RowIconButton } from "../components/rows";
import { EM_DASH, formatCount, formatSize } from "../data/format";
import type { SavePaths } from "../data/client-import";
import { documentVisibility } from "../data/timers";
import {
  createImportSender,
  createTorrentImport,
  failureText,
  finalPathLine,
  goalActionLabelKey,
  IMPORT_PAGE_SIZE,
  importRefusalText,
  isSelectable,
  isSelected,
  pairProblem,
  pairProblemKey,
  PATH_MAP_MAX,
  pathStateLabelKey,
  type ImportRow,
  type ImportView,
  type PairSide,
  type PathPair,
  type PathStyle,
  type TorrentAnswer,
  type TorrentImport,
} from "../data/torrent-import";
import type { FieldSpec, SettingsBlock } from "../pages/settings/framework";

/** Imports qBittorrent's torrents from the folder it keeps their state in. */

const TABLE_ID = "torrent-import";

const PAGE_SIZES = [IMPORT_PAGE_SIZE];

const sender = createImportSender((path, form, signal) =>
  fetch(new URL(path, document.baseURI).href, {
    method: "POST",
    headers: authHeaders(),
    body: form,
    signal,
  }),
);

export interface MapRow extends PathPair {
  key: number;
}

export function usePathStyle(): PathStyle {
  const [{ data }] = useQuery<{
    platformNetworking: { operatingSystem: string };
  }>({
    query: SERVER_PLATFORM_QUERY,
  });
  if (!data) {
    return null;
  }
  return operatingSystemFrom(data.platformNetworking.operatingSystem) ===
    "windows"
    ? "WINDOWS"
    : "POSIX";
}

const NO_PAIRS: readonly PathPair[] = [];

/** One import, stopped when the screen that shows it goes. It begins with `savePaths` and `pathMap`. */
export function useTorrentImport(
  savePaths: SavePaths | null = null,
  pathMap: readonly PathPair[] = NO_PAIRS,
): {
  torrents: TorrentImport;
  view: ImportView;
} {
  const [torrents] = useState(() =>
    createTorrentImport({
      sender,
      visibility: documentVisibility,
      savePaths,
      pathMap,
    }),
  );
  const view = useSyncExternalStore(torrents.subscribe, torrents.view);

  useEffect(() => () => torrents.stop(), [torrents]);

  return { torrents, view };
}

/** The folder, the path mapping and the torrents found; `renderBlocks` draws the blocks where the screen wants them. */
export function TorrentImportBody({
  torrents,
  view,
  initialPathMap = NO_PAIRS,
  onPathMap,
  quietAdd = false,
  config,
  renderBlocks,
}: {
  /** Told the pairs each time they change. */
  onPathMap?: (pairs: readonly PathPair[]) => void;
  /** On a screen whose own way onward is the one filled button. */
  quietAdd?: boolean;
  torrents: TorrentImport;
  view: ImportView;
  /** The pairs `torrents` began with. */
  initialPathMap?: readonly PathPair[];
  /** Takes qBittorrent's config, on a screen that has none yet. */
  config?: FieldSpec;
  renderBlocks: (blocks: readonly SettingsBlock[]) => ReactNode;
}) {
  const t = useTranslate();
  const [pathMap, setPathMap] = useState<readonly MapRow[]>(() =>
    initialPathMap.map((pair, key) => ({ ...pair, key })),
  );
  const pathStyle = usePathStyle();

  const blocks: SettingsBlock[] = [
    {
      kind: "section",
      id: "torrent-import-folder",
      title: "qBittorrent",
      fields: [
        {
          id: "torrent-import-backup",
          label: "BT_backup",
          keywords: "qBittorrent fastresume",
          control: {
            kind: "custom",
            control: <FolderPick torrents={torrents} view={view} />,
          },
        },
        ...(config === undefined ? [] : [config]),
      ],
    },
    {
      kind: "custom",
      id: "torrent-import-path-map",
      title: t("next.torrentImport.pathMap"),
      searchText: `${t("next.torrentImport.pathMap")} ${pathMap
        .map(({ from, to }) => `${from} ${to}`)
        .join(" ")}`,
      body: (
        <PathMap
          settings
          rows={pathMap}
          pathStyle={pathStyle}
          disabled={view.phase === "IMPORT"}
          onChange={(rows) => {
            setPathMap(rows);
            onPathMap?.(rows);
          }}
          quietAdd={quietAdd}
          onCommit={(rows) => void torrents.setPathMap(rows, pathStyle)}
        />
      ),
    },
  ];
  blocks.push({
    kind: "custom",
    id: "torrent-import-run",
    title: t("next.torrentImport.title"),
    searchText: t("next.torrentImport.title"),
    body: <ImportControls torrents={torrents} view={view} />,
  });
  if (view.picked) {
    blocks.push({
      kind: "table",
      id: TABLE_ID,
      title: t("next.settings.panel.torrents"),
      wide: true,
      columns:
        "24px minmax(128px, 1.4fr) 76px minmax(128px, 1.4fr) 64px minmax(116px, 0.6fr) minmax(100px, 0.8fr)",
      columnsSm:
        "24px minmax(0, 1.4fr) 72px minmax(0, 1.4fr) 64px minmax(0, 0.7fr) minmax(0, 0.8fr)",
      headers: [
        "",
        t("table.name"),
        t("table.size"),
        t("next.torrent.path"),
        t("next.common.files"),
        t("table.category"),
        t("table.status"),
      ],
      empty: t("next.torrentImport.none"),
      rows: view.rows.map((row) => torrentRow(t, row, torrents)),
      footer:
        view.total === 0 ? undefined : (
          <SelectionControls torrents={torrents} view={view} />
        ),
    });
  }

  return (
    <>
      {renderBlocks(blocks)}
      {view.total === 0 ? null : (
        <Pagination
          pageIndex={view.pageIndex}
          pageCount={view.pageCount}
          onPage={torrents.showPage}
          pageSize={IMPORT_PAGE_SIZE}
          pageSizes={PAGE_SIZES}
          onPageSize={() => undefined}
          total={view.total}
        />
      )}
    </>
  );
}

/** Picks the folder the other client keeps its torrents in. */
function FolderPick({
  torrents,
  view,
}: {
  torrents: TorrentImport;
  view: ImportView;
}) {
  const t = useTranslate();
  const inputRef = useRef<HTMLInputElement>(null);
  const idle = view.phase === "IDLE";

  return (
    <>
      <input
        ref={(input) => {
          inputRef.current = input;
          // React types no `webkitdirectory`, which makes the input take a folder.
          input?.setAttribute("webkitdirectory", "");
        }}
        type="file"
        multiple
        disabled={!idle}
        aria-label={t("next.posting.chooseFolder")}
        data-testid={torrentImportIds.pickerInput}
        className="hidden"
        onChange={(event) => {
          const files = [...(event.target.files ?? [])];
          // Cleared so the same folder can be chosen again.
          event.target.value = "";
          if (files.length > 0) {
            void torrents.load(files);
          }
        }}
      />
      <SecondaryButton
        icon="browse"
        onClick={() => inputRef.current?.click()}
        disabled={!idle}
        testId={torrentImportIds.picker}
      >
        {t("next.posting.chooseFolder")}
      </SecondaryButton>
    </>
  );
}

/** What the folder holds, and the run over it: its actions at the right, the one that imports last. */
function ImportControls({
  torrents,
  view,
}: {
  torrents: TorrentImport;
  view: ImportView;
}) {
  const t = useTranslate();
  const { totals, progress } = view;
  const idle = view.phase === "IDLE";

  return (
    <div className="flex flex-col">
      {view.total === 0 ? null : (
        <div className="flex flex-wrap gap-x-5 gap-y-2 border-b border-wv-hairline px-4 py-[14px] sm:px-6">
          <Total
            id="torrents"
            label={t("next.settings.panel.torrents")}
            count={view.total}
          />
          {(["USABLE", "MISSING", "NOT_A_FOLDER", "NOT_MAPPED"] as const).map(
            (state) => (
              <Total
                key={state}
                id={state}
                label={t(pathStateLabelKey(state))}
                count={totals.states[state]}
              />
            ),
          )}
          <Total
            id="alreadyHere"
            label={t("next.crossSeed.decision.ALREADY_HELD")}
            count={totals.alreadyHere}
          />
          <Total
            id="selected"
            label={t("next.torrentImport.selected")}
            count={totals.selected}
          />
          <Total
            id="added"
            label={t("next.firstRun.import.added")}
            count={totals.added}
          />
          <Total
            id="refused"
            label={t("next.torrent.unpackRefused")}
            count={totals.refused}
          />
          <Total
            id="failed"
            label={t("next.download.failed")}
            count={totals.failed}
          />
        </div>
      )}
      <div className="flex flex-wrap items-center justify-end gap-3 border-b border-wv-hairline px-4 py-3 sm:px-6">
        {progress === null ? null : (
          <span
            role="status"
            data-testid={torrentImportIds.progress}
            className="font-wv-mono text-[12px] text-wv-muted"
          >
            {t("next.torrentImport.progress", {
              done: formatCount(progress.done),
              total: formatCount(progress.of),
            })}
          </span>
        )}
        <SecondaryButton
          icon="inspectFile"
          onClick={() => void torrents.preview()}
          disabled={!idle || view.total === 0}
          testId={torrentImportIds.preview}
        >
          {t("next.torrents.trackerFilePreview")}
        </SecondaryButton>
        <SecondaryButton
          icon="stopScripts"
          onClick={torrents.stop}
          disabled={idle}
          testId={torrentImportIds.stop}
        >
          {t("next.networking.speed.stopComparing")}
        </SecondaryButton>
        <PrimaryButton
          onClick={() => void torrents.importSelected()}
          disabled={!idle || totals.selected === 0}
          testId={torrentImportIds.import}
        >
          {t("next.torrentImport.title")}
        </PrimaryButton>
      </div>
    </div>
  );
}

function Total({
  id,
  label,
  count,
}: {
  id: Parameters<typeof torrentImportIds.total>[0];
  label: string;
  count: number;
}) {
  return (
    <span className="flex items-baseline gap-2">
      <Eyebrow tone="rail">{label}</Eyebrow>
      <span
        data-testid={torrentImportIds.total(id)}
        className="font-wv-mono text-[12px] text-wv-fg"
      >
        {formatCount(count)}
      </span>
    </span>
  );
}

/** Where the other client's paths are on this server. An edit counts once its row is left. */
export function PathMap({
  rows,
  pathStyle,
  problemKey = pairProblemKey,
  disabled,
  settings = false,
  quietAdd = false,
  onChange,
  onCommit,
}: {
  /** The settings list's add as an outlined button. */
  quietAdd?: boolean;
  /** As a settings list: a ruled row for each pair, and the add centred under them. */
  settings?: boolean;
  rows: readonly MapRow[];
  pathStyle: PathStyle;
  /** What is said of a pair the daemon would refuse. */
  problemKey?: (side: PairSide) => string;
  disabled: boolean;
  onChange: (rows: readonly MapRow[]) => void;
  onCommit: (rows: readonly MapRow[]) => void;
}) {
  const t = useTranslate();
  const AddButton = quietAdd ? SecondaryButton : PrimaryButton;
  /** The row being written, which is not judged until it is left. */
  const [editing, setEditing] = useState<number | null>(null);
  const patch = (key: number, next: Partial<PathPair>) => {
    setEditing(key);
    onChange(rows.map((row) => (row.key === key ? { ...row, ...next } : row)));
  };

  const add = () =>
    onChange([...rows, { key: (rows.at(-1)?.key ?? 0) + 1, from: "", to: "" }]);
  const addDisabled = disabled || rows.length >= PATH_MAP_MAX;

  return (
    <fieldset
      disabled={disabled}
      className={cn(
        "flex min-w-0 flex-col",
        !settings && "gap-2 px-4 py-3 sm:px-6",
      )}
    >
      {rows.map((row, index) => {
        const problem =
          editing === row.key ? null : pairProblem(row, pathStyle);
        return (
          <div
            key={row.key}
            data-testid={torrentImportIds.mapRow(index)}
            className={cn(
              "flex flex-col gap-1.5",
              settings && "border-b border-wv-hairline px-4 py-[14px] sm:px-6",
            )}
            onBlur={(event) => {
              if (!event.currentTarget.contains(event.relatedTarget)) {
                setEditing(null);
                onCommit(rows);
              }
            }}
          >
            <div
              className={cn("flex items-center", settings ? "gap-3" : "gap-2")}
            >
              <TextField
                label={t("next.usage.from")}
                placeholder={t("next.usage.from")}
                value={row.from}
                onChange={(from) => patch(row.key, { from })}
                className="min-w-0 flex-1"
                testId={torrentImportIds.mapFrom(index)}
              />
              <TextField
                label={t("next.usage.to")}
                placeholder={t("next.usage.to")}
                value={row.to}
                onChange={(to) => patch(row.key, { to })}
                className="min-w-0 flex-1"
                testId={torrentImportIds.mapTo(index)}
              />
              <RowIconButton
                icon="remove"
                label={t("next.common.remove")}
                danger
                disabled={disabled}
                onClick={() => {
                  const rest = rows.filter(({ key }) => key !== row.key);
                  onChange(rest);
                  onCommit(rest);
                }}
                testId={torrentImportIds.mapRemove(index)}
              />
            </div>
            {problem === null ? null : (
              <span
                role="alert"
                data-testid={torrentImportIds.mapProblem(index)}
                className="text-[12px] text-wv-error-text"
              >
                {t(problemKey(problem))}
              </span>
            )}
          </div>
        );
      })}
      {settings ? (
        <div className="flex justify-center border-b border-wv-hairline px-4 py-3 sm:px-6">
          <AddButton
            icon="add"
            onClick={add}
            disabled={addDisabled}
            testId={torrentImportIds.mapAdd}
          >
            {t("next.tags.add")}
          </AddButton>
        </div>
      ) : (
        <SecondaryButton
          icon="add"
          size="compact"
          onClick={add}
          disabled={addDisabled}
          className="self-start"
          testId={torrentImportIds.mapAdd}
        >
          {t("next.tags.add")}
        </SecondaryButton>
      )}
    </fieldset>
  );
}

function SelectionControls({
  torrents,
  view,
}: {
  torrents: TorrentImport;
  view: ImportView;
}) {
  const t = useTranslate();
  const open = view.rows.filter(isSelectable);
  const pageSelected = open.length > 0 && open.every(isSelected);
  const busy = view.phase !== "IDLE";

  return (
    <div className="flex w-full flex-wrap items-center gap-3">
      <CheckBox
        checked={pageSelected}
        onChange={torrents.selectPage}
        label={t("next.completed.selectPage")}
        disabled={busy || open.length === 0}
        testId={torrentImportIds.selectPage}
      />
      <SecondaryButton
        size="compact"
        onClick={() => torrents.selectAll(true)}
        disabled={busy || view.totals.selectable === 0}
        testId={torrentImportIds.selectAll}
      >
        {t("next.downloads.selectAllMatching", {
          count: formatCount(view.totals.selectable),
        })}
      </SecondaryButton>
      <SecondaryButton
        size="compact"
        onClick={() => torrents.selectAll(false)}
        disabled={busy || view.totals.selected === 0}
        testId={torrentImportIds.selectNone}
      >
        {t("next.torrentImport.selectNone")}
      </SecondaryButton>
    </div>
  );
}

/* -------------------------------------------------------------------- rows */

function torrentRow(t: Translate, row: ImportRow, torrents: TorrentImport) {
  const { answer } = row;
  const name = answer?.name || row.id;
  const select = (
    <CheckBox
      checked={isSelected(row)}
      onChange={(selected) => torrents.select(row.id, selected)}
      label={t("next.common.selectItem", { name })}
      disabled={!isSelectable(row)}
      testId={torrentImportIds.select(row.id)}
    />
  );
  const size =
    answer === null || answer.sizeBytes === null
      ? EM_DASH
      : formatSize(answer.sizeBytes);
  const files =
    answer === null
      ? EM_DASH
      : `${formatCount(answer.filesFound)}/${formatCount(answer.filesTotal)}`;
  const path = answer === null ? EM_DASH : <PathCell row={row} />;
  const status = <RowStatus row={row} />;
  const marks = answer === null ? [] : marksOf(t, answer);
  const tags =
    marks.length === 0 ? null : (
      <span className="flex flex-wrap gap-1.5">
        {marks.map((mark) => (
          <Tag key={mark}>{mark}</Tag>
        ))}
      </span>
    );

  return {
    id: row.id,
    searchText: `${name} ${answer?.mappedPath ?? ""} ${answer?.finalMappedPath ?? ""} ${answer?.category ?? ""}`,
    touch: {
      name,
      status,
      lines: [
        <span key="size">
          {size} · {files}
        </span>,
        <span key="path">{path}</span>,
        ...(answer?.category
          ? [<CategoryCell key="category" answer={answer} />]
          : []),
        ...(tags === null ? [] : [<span key="marks">{tags}</span>]),
      ],
      end: select,
    },
    cells: [
      select,
      <div key="name" className="flex min-w-0 flex-col gap-1.5">
        <Cell title={name}>{name}</Cell>
        {tags}
      </div>,
      <Cell key="size" mono className="text-wv-muted">
        {size}
      </Cell>,
      path,
      <Cell key="files" mono className="text-wv-muted">
        {files}
      </Cell>,
      answer === null ? (
        EM_DASH
      ) : (
        <CategoryCell key="category" answer={answer} />
      ),
      status,
    ] satisfies ReactNode[],
  };
}

function marksOf(t: Translate, answer: TorrentAnswer): string[] {
  return [
    ...(answer.private ? [t("next.torrent.private")] : []),
    ...(answer.hasMetadata ? [] : [t("next.torrentImport.noMetadata")]),
    ...(answer.unfinishedNames > 0
      ? [
          t("next.torrentImport.unfinishedNames", {
            count: formatCount(answer.unfinishedNames),
          }),
        ]
      : []),
    ...(answer.goal?.met
      ? [
          t("next.torrentImport.goalMet", {
            action: t(goalActionLabelKey(answer.goal.action)),
          }),
        ]
      : []),
  ];
}

function PathCell({ row: { id, answer } }: { row: ImportRow }) {
  const t = useTranslate();
  if (answer === null) {
    return null;
  }
  const path = answer.mappedPath ?? answer.sourcePath ?? EM_DASH;
  const finalPath = finalPathLine(t, answer);
  return (
    <div className="flex min-w-0 flex-col items-start gap-1.5">
      <Cell mono className="max-w-full text-wv-muted" title={path}>
        {path}
      </Cell>
      {finalPath === null ? null : (
        <Cell mono className="max-w-full text-wv-muted" title={finalPath}>
          {finalPath}
        </Cell>
      )}
      <StateChip
        label={t(pathStateLabelKey(answer.pathState))}
        tone={answer.pathState === "USABLE" ? "ok" : "bad"}
        testId={torrentImportIds.pathState(id)}
      />
    </div>
  );
}

function CategoryCell({ answer }: { answer: TorrentAnswer }) {
  const t = useTranslate();
  if (!answer.category) {
    return EM_DASH;
  }
  return (
    <div className="flex min-w-0 flex-col items-start gap-1.5">
      <Cell className="max-w-full" title={answer.category}>
        {answer.category}
      </Cell>
      {answer.categoryKnown ? null : (
        <Tag>{t("next.torrentImport.categoryUnknown")}</Tag>
      )}
    </div>
  );
}

function RowStatus({ row }: { row: ImportRow }) {
  const t = useTranslate();
  const testId = torrentImportIds.outcome(row.id);
  if (row.failure !== null) {
    return <Refusal testId={testId}>{failureText(t, row.failure)}</Refusal>;
  }
  if (row.state === "SENDING") {
    return (
      <span role="status" data-testid={testId} className="text-wv-muted">
        {t("next.common.loading")}
      </span>
    );
  }
  if (row.answer === null) {
    return EM_DASH;
  }
  const here = (
    <StateChip
      label={t("next.crossSeed.decision.ALREADY_HELD")}
      tone="ok"
      testId={testId}
    />
  );
  switch (row.answer.outcome) {
    case "ADDED":
      return (
        <StateChip
          label={t("next.firstRun.import.added")}
          tone="ok"
          testId={testId}
        />
      );
    case "ALREADY_HERE":
      return here;
    case "REFUSED":
      return (
        <Refusal testId={testId}>
          {row.answer.refusal === null
            ? t("next.torrent.unpackRefused")
            : importRefusalText(t, row.answer.refusal)}
        </Refusal>
      );
    case null:
      if (row.answer.refusal !== null) {
        return (
          <Refusal testId={testId}>
            {importRefusalText(t, row.answer.refusal)}
          </Refusal>
        );
      }
      return row.answer.alreadyHere ? here : EM_DASH;
  }
}

function Refusal({
  testId,
  children,
}: {
  testId: string;
  children: ReactNode;
}) {
  return (
    <span
      data-testid={testId}
      className="min-w-0 break-words text-[12px] text-wv-error-text"
    >
      {children}
    </span>
  );
}
