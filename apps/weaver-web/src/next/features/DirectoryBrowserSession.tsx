// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  memo,
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type RefObject,
} from "react";
import { useVirtualizer } from "@tanstack/react-virtual";
import { useClient } from "urql";
import {
  BROWSE_DIRECTORIES_QUERY,
  BROWSE_FILES_QUERY,
  CREATE_DIRECTORY_MUTATION,
} from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { LoadingMark } from "@/lib/loading-mark";
import { cn } from "@/lib/utils";
import { Dialog, DismissButton } from "@/next/components/Dialog";
import { useTouchLayout } from "@/next/components/use-touch-layout";
import { Cell, GridHeader, GridRow } from "@/next/components/rows";
import {
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "@/next/components/controls";
import { testIds } from "@/next/testids";
import {
  describeEntryCount,
  filterEntries,
  parentPath as parentOf,
  pathCrumbs,
  type DirectoryEntry,
} from "@/next/data/directory-browser";
import type { DirectoryBrowserProps } from "./DirectoryBrowserDialog";

interface DirectoryListing {
  currentPath: string;
  parentPath: string | null;
  entries: DirectoryEntry[];
  /** The folder's files, listed only for a picker that picks one. */
  files?: DirectoryEntry[];
}

/** A folder to try next when one cannot be read, and the file to pick in it. */
type Stop = { path: string | null; select?: string };

const ROW_HEIGHT = 34;
/** A row is a finger tall on a touch screen. */
const TOUCH_ROW_HEIGHT = 44;
const COLUMNS = "minmax(0,1fr) auto";

function failureMessage(error: {
  graphQLErrors: { message: string }[];
  message: string;
}): string {
  return error.graphQLErrors[0]?.message ?? error.message;
}

/** One opening of the picker; `DirectoryBrowserDialog` says what it does. */
export function DirectoryBrowserSession({
  open,
  initialPath,
  title,
  pick,
  onClose,
  onChoose,
}: DirectoryBrowserProps) {
  const files = pick === "file";
  const t = useTranslate();
  const client = useClient();
  const [listing, setListing] = useState<DirectoryListing | null>(null);
  const [typedPath, setTypedPath] = useState("");
  const [filter, setFilter] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const [newFolder, setNewFolder] = useState("");
  const [creating, setCreating] = useState(false);
  const [createError, setCreateError] = useState<string | null>(null);
  // Only the newest request may land: a slow listing of a huge folder must
  // not replace the one the user has already moved on to.
  const requestRef = useRef(0);
  const scrollRef = useRef<HTMLDivElement | null>(null);
  const crumbsRef = useRef<HTMLDivElement | null>(null);
  const pathInputRef = useRef<HTMLInputElement | null>(null);

  const show = useCallback((next: DirectoryListing, select?: string) => {
    setListing(next);
    setTypedPath(next.currentPath);
    setFilter("");
    setError(null);
    setSelected(
      select !== undefined && next.files?.some((file) => file.path === select)
        ? select
        : null,
    );
  }, []);

  const browse = useCallback(
    async (path: string | null, otherwise: Stop[] = [], select?: string) => {
      // Each stop is a request of its own, tried in turn until one reads.
      let stop: Stop = { path, select };
      let rest = otherwise;
      while (true) {
        const request = ++requestRef.current;
        setLoading(true);
        setError(null);
        setCreateError(null);
        const result = await client
          .query<{ browseDirectories: DirectoryListing }>(
            files ? BROWSE_FILES_QUERY : BROWSE_DIRECTORIES_QUERY,
            { path: stop.path },
            { requestPolicy: "network-only" },
          )
          .toPromise();
        if (request !== requestRef.current) {
          return;
        }
        if (result.error || !result.data?.browseDirectories) {
          const [next, ...others] = rest;
          if (next) {
            stop = next;
            rest = others;
            continue;
          }
          setLoading(false);
          setError(
            result.error
              ? failureMessage(result.error)
              : t("next.folders.readFailed"),
          );
          return;
        }
        setLoading(false);
        show(result.data.browseDirectories, stop.select);
        return;
      }
    },
    [client, files, show, t],
  );

  // A path that names a file opens the folder it is in, with the file picked.
  const fileStops = useCallback(
    (path: string): Stop[] => {
      const above = files ? parentOf(path) : null;
      return above === null ? [] : [{ path: above, select: path }];
    },
    [files],
  );

  useEffect(() => {
    if (!open) {
      requestRef.current += 1;
      setListing(null);
      setLoading(false);
      setError(null);
      setNewFolder("");
      setCreateError(null);
      return;
    }
    const start = initialPath?.trim() || null;
    // A saved path that no longer exists still opens somewhere useful.
    void browse(
      start,
      start === null
        ? [{ path: "/" }]
        : [...fileStops(start), { path: null }, { path: "/" }],
    );
  }, [browse, fileStops, initialPath, open]);

  // Keys go to the picker once it is up, not to the field under the overlay.
  useEffect(() => {
    if (open) {
      pathInputRef.current?.focus();
    }
  }, [open]);

  const createFolder = async () => {
    const name = newFolder.trim();
    if (!listing || name === "") {
      return;
    }
    setCreating(true);
    setCreateError(null);
    const result = await client
      .mutation<{ createDirectory: DirectoryListing }>(
        CREATE_DIRECTORY_MUTATION,
        {
          path: listing.currentPath,
          name,
        },
      )
      .toPromise();
    setCreating(false);
    if (result.error || !result.data?.createDirectory) {
      setCreateError(
        result.error
          ? failureMessage(result.error)
          : t("next.folders.createFailed"),
      );
      return;
    }
    requestRef.current += 1;
    setNewFolder("");
    show(result.data.createDirectory);
  };

  const entries = useMemo(
    () => [
      ...(listing?.entries ?? []).map((entry) => ({ ...entry, file: false })),
      ...(listing?.files ?? []).map((entry) => ({ ...entry, file: true })),
    ],
    [listing],
  );
  const shown = filterEntries(entries, filter);
  // A folder's row opens it; a file's row picks it.
  const activate = (entry: ListedEntry) => {
    if (entry.file) {
      setSelected(entry.path);
    } else {
      void browse(entry.path);
    }
  };
  const currentPath = listing?.currentPath ?? "";
  const parent = listing
    ? (listing.parentPath ?? parentOf(listing.currentPath))
    : null;
  const busy = loading || creating;

  // A new folder or a new filter starts from the top of the list, and the
  // breadcrumb keeps its deepest folder in view.
  useLayoutEffect(() => {
    scrollRef.current?.scrollTo({ top: 0 });
    const crumbs = crumbsRef.current;
    if (crumbs) {
      crumbs.scrollLeft = crumbs.scrollWidth;
    }
  }, [currentPath, filter]);

  const crumbs = pathCrumbs(currentPath);

  return (
    <Dialog
      open={open}
      title={title ?? t(files ? "next.files.choose" : "next.folders.choose")}
      onDismiss={onClose}
      width={720}
      testId={testIds.dialog("picker")}
      footer={
        <>
          {/* A failed create reports here, on the path's one line, rather than
              adding a line of its own that would grow the dialog. */}
          <span
            aria-live="polite"
            data-testid={testIds.pickerPath}
            title={createError ?? selected ?? currentPath}
            className={cn(
              "mr-auto min-w-0 flex-[1_1_200px] truncate text-[11.5px]",
              createError === null
                ? "font-wv-mono text-wv-muted"
                : "text-wv-error-text",
            )}
          >
            {createError ?? selected ?? currentPath}
          </span>
          <DismissButton onClick={onClose} testId={testIds.pickerCancel}>
            {t("action.cancel")}
          </DismissButton>
          {files ? (
            <PrimaryButton
              disabled={busy || selected === null}
              onClick={() => selected !== null && onChoose(selected)}
              testId={testIds.pickerUse}
            >
              {t("next.files.use")}
            </PrimaryButton>
          ) : (
            <PrimaryButton
              disabled={busy || !listing}
              onClick={() => listing && onChoose(listing.currentPath)}
              testId={testIds.pickerUse}
            >
              {t("next.folders.use")}
            </PrimaryButton>
          )}
        </>
      }
    >
      <div className="flex min-h-0 flex-1 flex-col">
        <div
          ref={crumbsRef}
          className="flex h-10 flex-none items-center gap-[6px] overflow-x-auto border-b border-wv-hairline px-4 whitespace-nowrap sm:px-6"
        >
          {crumbs.map((crumb, index) => {
            const last = index === crumbs.length - 1;
            return (
              <span
                key={crumb.path}
                className="flex flex-none items-center gap-[6px]"
              >
                {index === 0 ? null : (
                  <span className="font-wv-mono text-[11px] text-wv-faint">
                    ›
                  </span>
                )}
                <button
                  type="button"
                  title={crumb.path}
                  disabled={busy || last}
                  onClick={() => void browse(crumb.path)}
                  className={cn(
                    "max-w-[220px] truncate font-wv-mono text-[12px]",
                    last
                      ? "cursor-default text-wv-fg"
                      : "cursor-pointer text-wv-muted hover:text-wv-fg",
                  )}
                >
                  {crumb.label}
                </button>
              </span>
            );
          })}
        </div>

        <div className="flex flex-none flex-wrap items-center gap-2 border-b border-wv-hairline px-4 py-3 sm:px-6">
          <div className="flex min-w-0 flex-[1_1_320px] gap-2">
            <TextField
              ref={pathInputRef}
              testId={testIds.pickerPathInput}
              label={t("next.folders.path")}
              value={typedPath}
              onChange={setTypedPath}
              onKeyDown={(event) => {
                if (event.key === "Enter" && !busy && typedPath.trim() !== "") {
                  event.preventDefault();
                  void browse(typedPath.trim(), fileStops(typedPath.trim()));
                }
              }}
              className="min-w-0 flex-1"
            />
            <SecondaryButton
              icon="go"
              testId={testIds.pickerGo}
              disabled={busy || typedPath.trim() === ""}
              onClick={() =>
                void browse(typedPath.trim(), fileStops(typedPath.trim()))
              }
            >
              {t("next.folders.go")}
            </SecondaryButton>
          </div>
          <TextField
            label={t(files ? "next.files.filter" : "next.folders.filter")}
            placeholder={t("next.folders.filterPlaceholder")}
            value={filter}
            onChange={setFilter}
            onKeyDown={(event) => {
              // With the list narrowed to one entry, Enter opens the folder or picks the file.
              if (event.key === "Enter" && shown.length === 1 && !busy) {
                event.preventDefault();
                activate(shown[0]!);
              }
            }}
            className="w-[200px] max-w-full flex-[1_1_160px]"
          />
        </div>

        <GridHeader
          columns={COLUMNS}
          cells={[
            files ? t("next.files.name") : t("next.folders.folder"),
            !files && listing && !loading && error === null
              ? describeEntryCount(t, shown.length, entries.length)
              : "",
          ]}
          cellClassNames={[undefined, "text-right"]}
        />
        {/* Always drawn, so the dialog keeps its height at a root or mid-load. */}
        <GridRow
          columns={COLUMNS}
          title={parent ?? undefined}
          onClick={
            parent === null || busy ? undefined : () => void browse(parent)
          }
          className="h-[34px] flex-none border-b border-wv-hairline px-4 sm:px-[22px] wv-touch:h-11"
        >
          <Cell
            mono
            className={parent === null ? "text-wv-faint" : "text-wv-muted"}
          >
            ..
          </Cell>
          <Cell mono className="text-right text-[11px] text-wv-faint">
            {listing !== null && parent === null
              ? t("next.folders.topLevel")
              : t("next.folders.upOne")}
          </Cell>
        </GridRow>

        <EntryList
          scrollRef={scrollRef}
          loading={loading}
          error={error}
          empty={entries.length === 0}
          shown={shown}
          files={files}
          selected={selected}
          busy={busy}
          onActivate={activate}
        />

        {files ? null : (
          <div className="flex flex-none flex-wrap items-center gap-2 border-t border-wv-line-strong px-4 py-3 sm:px-6">
            <TextField
              label={t("next.folders.newName")}
              placeholder={t("next.folders.newNamePlaceholder")}
              value={newFolder}
              mono={false}
              onChange={(next) => {
                setNewFolder(next);
                setCreateError(null);
              }}
              onKeyDown={(event) => {
                if (event.key === "Enter" && !busy && newFolder.trim() !== "") {
                  event.preventDefault();
                  void createFolder();
                }
              }}
              className="min-w-0 flex-[1_1_240px]"
            />
            <SecondaryButton
              icon="createFolder"
              disabled={busy || !listing || newFolder.trim() === ""}
              onClick={() => void createFolder()}
            >
              {t("next.folders.create")}
            </SecondaryButton>
          </div>
        )}
      </div>
    </Dialog>
  );
}

/** A folder's entry as the picker lists it: a file only when picking a file. */
type ListedEntry = DirectoryEntry & { file: boolean };

/**
 * The listing itself, of which only the rows in view are in the document. The
 * virtualizer lives here, so scrolling draws the rows again and not the picker
 * around them.
 */
const EntryList = memo(function EntryList({
  scrollRef,
  loading,
  error,
  empty,
  shown,
  files,
  selected,
  busy,
  onActivate,
}: {
  scrollRef: RefObject<HTMLDivElement | null>;
  loading: boolean;
  error: string | null;
  /** Whether the folder holds nothing at all, before the filter. */
  empty: boolean;
  shown: readonly ListedEntry[];
  files: boolean;
  selected: string | null;
  busy: boolean;
  onActivate: (entry: ListedEntry) => void;
}) {
  const t = useTranslate();
  const rowHeight = useTouchLayout() ? TOUCH_ROW_HEIGHT : ROW_HEIGHT;
  const virtualizer = useVirtualizer({
    count: loading || error !== null ? 0 : shown.length,
    getScrollElement: () => scrollRef.current,
    getItemKey: (index) => shown[index]?.path ?? index,
    estimateSize: () => rowHeight,
    overscan: 12,
    useFlushSync: false,
  });

  return (
    <div
      ref={scrollRef}
      className="relative h-[420px] min-h-[136px] flex-[0_1_420px] overflow-y-auto bg-wv-list"
    >
      {loading ? (
        <div
          role="status"
          className="flex items-center gap-3 px-4 py-4 text-[12.5px] text-wv-muted sm:px-6"
        >
          <LoadingMark reveal />
          {t("next.folders.reading")}
        </div>
      ) : error !== null ? (
        <div className="px-4 py-4 text-[12.5px] text-wv-error-text sm:px-6">
          {error}
        </div>
      ) : shown.length === 0 ? (
        <div className="px-4 py-4 text-[12.5px] text-wv-muted sm:px-6">
          {empty
            ? t(files ? "next.files.empty" : "next.folders.empty")
            : t(files ? "next.files.noMatch" : "next.folders.noMatch")}
        </div>
      ) : (
        <div
          style={{ height: virtualizer.getTotalSize() }}
          className="relative w-full"
        >
          {virtualizer.getVirtualItems().map((item) => {
            const entry = shown[item.index]!;
            return (
              <div
                key={item.key}
                className="absolute top-0 left-0 w-full"
                style={{
                  height: rowHeight,
                  transform: `translateY(${item.start}px)`,
                }}
              >
                <GridRow
                  columns={COLUMNS}
                  title={entry.path}
                  testId={testIds.pickerEntry(entry.name)}
                  selected={entry.path === selected}
                  onClick={busy ? undefined : () => onActivate(entry)}
                  className="h-full border-b border-wv-hairline px-4 sm:px-[22px]"
                >
                  <Cell className="text-wv-fg">{entry.name}</Cell>
                  {/* Among files, a folder is the row that opens. */}
                  {files && !entry.file ? (
                    <span
                      aria-hidden
                      className="text-right font-wv-mono text-[11px] text-wv-faint"
                    >
                      ›
                    </span>
                  ) : (
                    <span />
                  )}
                </GridRow>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
});
