// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { JobPriority } from "@/lib/job-types";
import { useEffect, useRef, useState } from "react";
import { useQuery } from "urql";
import { CROSS_SEED_MATCH_QUERY } from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { crossSeedMatchOptions, type CrossSeedMatch } from "@/lib/cross-seeds";
import { submissionStatusCanForceRetry } from "@/next/features/duplicates/duplicate-presentation";
import {
  entryName,
  useUploadNzb,
  type UploadNzbEntry,
} from "@/next/features/upload/use-upload-nzb";
import { cn } from "@/lib/utils";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import { Dialog, DismissButton } from "@/next/components/Dialog";
import { PathField } from "@/next/features/DirectoryBrowserDialog";
import { Eyebrow } from "@/next/components/chrome";
import { FormRow } from "@/next/components/rows";
import { Card, SheetRow } from "@/next/components/cards";
import { Icon } from "@/next/components/icons";
import { usePhone } from "@/next/components/use-phone";
import { useTouchLayout } from "@/next/components/use-touch-layout";
import {
  PrimaryButton,
  Segmented,
  Select,
  TextField,
  Toggle,
} from "@/next/components/controls";
import { formatSize } from "@/next/data/format";
import { useCrossSeedingOn } from "@/next/data/use-cross-seeding";
import { WV } from "@/next/data/palette";
import { countLabel } from "@/next/i18n/labels";
import { UNPACK_CHOICES, unpackChoice, unpackOf } from "@/lib/torrents";
import { testIds, torrentIds } from "@/next/testids";
import {
  useTorrentAddsOffered,
  useTorrentsState,
} from "@/next/data/use-torrents-shown";

const NO_CATEGORY_VALUE = "__none__";
const OFFERED_COMPRESSION_EXTENSIONS = [".gz", ".xz", ".zst"];

function uploadExtensions(extension: string): string[] {
  return [
    extension,
    ...OFFERED_COMPRESSION_EXTENSIONS.map(
      (compression) => extension + compression,
    ),
  ];
}

// Archives the daemon opens to stage each NZB inside on its own.
const NZB_ARCHIVE_EXTENSIONS = [
  ".zip",
  ".tar",
  ".tar.gz",
  ".tgz",
  ".tar.bz2",
  ".tbz2",
  ".tar.xz",
  ".txz",
  ".7z",
];
const NZB_FILE_EXTENSIONS = [
  ...uploadExtensions(".nzb"),
  ...NZB_ARCHIVE_EXTENSIONS,
];
const ADD_FILE_EXTENSIONS = [
  ...NZB_FILE_EXTENSIONS,
  ...uploadExtensions(".torrent"),
  ...uploadExtensions(".magnet"),
];

/** Staged, but the duplicate policy turned its submission away; only a forced submit takes it. */
function isBlocked(entry: UploadNzbEntry): boolean {
  return (
    entry.status === "staged" &&
    submissionStatusCanForceRetry(entry.submissionStatus)
  );
}

function entryTone(entry: UploadNzbEntry): string {
  if (entry.status === "failed") return WV.error;
  if (isBlocked(entry)) return WV.warn;
  if (entry.status === "staged" || entry.status === "submitted")
    return WV.accent;
  return WV.idle;
}

/**
 * "Add": one drop zone and one text box for NZBs and torrents alike.
 *
 * The daemon reads the contents of supported files and pasted links to
 * classify them. Files picked or dropped are added to the list
 * rather than replacing it, so a second trip through the file browser keeps
 * the first.
 */
export function AddNzbDialog({
  open,
  onClose,
  initialFiles = null,
  initialLink = null,
}: {
  open: boolean;
  onClose: () => void;
  /** Files dropped somewhere else that opened the dialog, staged as it opens. */
  initialFiles?: readonly File[] | null;
  /** A link handed over from elsewhere, put in the link field as it opens. */
  initialLink?: string | null;
}) {
  const t = useTranslate();
  const phone = usePhone();
  const touch = useTouchLayout();
  // A phone shows the link field once Paste link is tapped, or once it holds a link.
  const [linkShown, setLinkShown] = useState(false);
  if (!open && linkShown) setLinkShown(false);
  // While torrents are off the dialog takes NZB files only, even with torrent jobs left.
  const torrentsOn = useTorrentAddsOffered();
  const fileExtensions = torrentsOn ? ADD_FILE_EXTENSIONS : NZB_FILE_EXTENSIONS;
  const fileTypesKnown = useTorrentsState() !== "unknown";
  const upload = useUploadNzb({
    open,
    resetOnOpen: true,
    onSubmitted: onClose,
    fileExtensions,
    fileTypesKnown,
  });
  const { addFiles, fileInputRef } = upload;
  const blocked = upload.entries.filter(isBlocked);
  // Unpack is a torrent's choice: the row stands once a file read as a torrent is in the list, or
  // the link is a magnet or an infohash. Only a file is added as a cross-seed, which never unpacks.
  const torrentFile =
    torrentsOn && upload.entries.some((entry) => entry.kind === "TORRENT");
  const torrentLink =
    torrentsOn &&
    /^(magnet:|[0-9a-f]{40}$|[0-9a-f]{64}$|[a-z2-7]{32}$)/i.test(
      upload.text.trim(),
    );
  const torrent = torrentFile || torrentLink;
  const unpackShown = torrentLink || (torrentFile && !upload.crossSeed);
  const crossSeedShown = useCrossSeedingOn() && torrentFile;
  const matchShown = crossSeedShown && upload.crossSeed;
  const [{ data: matchData }] = useQuery<{
    settings: { torrent: { crossSeedMatch: CrossSeedMatch } };
  }>({
    query: CROSS_SEED_MATCH_QUERY,
    requestPolicy: "cache-and-network",
    pause: !open || !matchShown,
  });
  // The setting's, until one is chosen here.
  const match =
    upload.crossSeedMatch ?? matchData?.settings.torrent.crossSeedMatch ?? null;
  // Set once a submit has answered, so its verdict is read from the entries it updated.
  const [awaitingVerdict, setAwaitingVerdict] = useState(false);
  const [confirmForce, setConfirmForce] = useState(false);
  if (awaitingVerdict && !upload.fetching) {
    setAwaitingVerdict(false);
    if (blocked.length > 0) {
      setConfirmForce(true);
    }
  }
  if (!open && confirmForce) {
    setConfirmForce(false);
  }

  // Duplicates are not a per-file decision made before submitting: everything
  // goes in, and only what the duplicate policy turned away comes back as one
  // question about adding those anyway.
  const submit = async () => {
    await upload.submit();
    setAwaitingVerdict(true);
  };
  const readyCount = upload.readyCount;

  // The hook clears the list as the dialog opens; this runs after that, and
  // only once for a given drop.
  const stagedDrop = useRef<readonly File[] | null>(null);
  useEffect(() => {
    if (!open) {
      stagedDrop.current = null;
      return;
    }
    if (
      initialFiles &&
      initialFiles.length > 0 &&
      stagedDrop.current !== initialFiles
    ) {
      stagedDrop.current = initialFiles;
      addFiles([...initialFiles]);
    }
  }, [addFiles, initialFiles, open]);

  const placedLink = useRef<string | null>(null);
  const { setText } = upload;
  useEffect(() => {
    if (!open) {
      placedLink.current = null;
      return;
    }
    if (initialLink && placedLink.current !== initialLink) {
      placedLink.current = initialLink;
      setText(initialLink);
    }
  }, [initialLink, open, setText]);

  const priorities: { value: JobPriority; label: string }[] = [
    { value: "HIGH", label: t("upload.priorityHigh") },
    { value: "NORMAL", label: t("upload.priorityNormal") },
    { value: "LOW", label: t("upload.priorityLow") },
  ];

  const categoryOptions = [
    { value: NO_CATEGORY_VALUE, label: t("upload.noCategory") },
    ...(upload.categories as { id: number; name: string }[]).map((entry) => ({
      value: entry.name,
      label: entry.name,
    })),
  ];

  return (
    <Dialog
      open={open}
      title={t(touch ? "next.addNzb.submitOne" : "next.addNzb.title")}
      onDismiss={onClose}
      width={620}
      testId={testIds.dialog("add")}
      footer={
        <>
          {/* A phone closes the sheet by its handle, Back or the backdrop. */}
          {phone ? null : (
            <DismissButton onClick={onClose}>
              {t("action.cancel")}
            </DismissButton>
          )}
          <PrimaryButton
            disabled={readyCount === 0 || upload.staging || upload.fetching}
            onClick={() => void submit()}
            testId={torrentIds.addSubmit}
          >
            {readyCount > 1
              ? t("next.addNzb.submitMany", { count: readyCount })
              : t("next.addNzb.submitOne")}
          </PrimaryButton>
        </>
      }
    >
      {touch ? (
        <PhoneAddBody
          upload={upload}
          torrentsOn={torrentsOn}
          torrent={torrent}
          crossSeedShown={crossSeedShown}
          unpackShown={unpackShown}
          match={match}
          linkShown={linkShown || upload.text !== ""}
          showLink={() => setLinkShown(true)}
          fileExtensions={fileExtensions}
          categoryOptions={categoryOptions}
          priorities={priorities}
        />
      ) : (
        <div className="flex flex-col">
          <button
            type="button"
            data-testid={torrentIds.addDrop}
            onClick={upload.openPicker}
            onDragOver={(event) => {
              event.preventDefault();
              upload.setDragging(true);
            }}
            onDragLeave={() => upload.setDragging(false)}
            onDrop={(event) => {
              event.preventDefault();
              upload.setDragging(false);
              addFiles(Array.from(event.dataTransfer.files));
            }}
            className={cn(
              "flex h-[104px] flex-none cursor-pointer flex-col items-center justify-center gap-2 border border-dashed text-[13px]",
              "mx-6 mt-5 wv-touch:mx-4 wv-touch:mt-1 wv-touch:h-[88px] wv-touch:rounded-wv-card wv-touch:px-4 wv-touch:text-center",
              upload.dragging
                ? "border-wv-accent bg-wv-selected text-wv-strong"
                : "border-wv-control bg-wv-input text-wv-muted hover:border-wv-control-hover-strong",
            )}
          >
            <input
              ref={fileInputRef}
              type="file"
              accept={fileExtensions.join(",")}
              multiple
              className="hidden"
              onChange={(event) => {
                addFiles(Array.from(event.target.files ?? []));
                event.target.value = "";
              }}
            />
            <span className="font-medium text-wv-fg">
              {t(
                torrentsOn ? "next.addNzb.dropZone" : "next.addNzb.dropZoneNzb",
              )}
            </span>
            {upload.entries.length === 0 ? null : (
              <span className="font-wv-mono text-[11px] text-wv-faint">
                {`${t("bulk.selected", { count: upload.entries.length })} · ${formatSize(upload.totalBytes)}`}
              </span>
            )}
          </button>

          {upload.error === null ? null : (
            <div className="mx-6 mt-4 border border-wv-danger-border bg-wv-button px-4 py-3 text-[12.5px] text-wv-error-text wv-touch:mx-4 wv-touch:rounded-wv-control">
              {upload.error}
            </div>
          )}

          {upload.entries.length === 0 ? null : (
            <div className="mt-5 flex flex-col">
              <div className="flex h-[30px] flex-none items-center border-y border-wv-hairline bg-wv-section px-4 sm:px-6">
                <Eyebrow>{t("next.common.files")}</Eyebrow>
              </div>
              {upload.entries.map((entry) => (
                <div
                  key={entry.localId}
                  data-testid={torrentIds.addEntry(entryName(entry))}
                  data-state={entry.status}
                  className="flex flex-wrap items-center gap-x-4 gap-y-2 border-b border-wv-hairline px-4 sm:px-6 py-3"
                >
                  <div className="flex min-w-0 flex-[1_1_260px] flex-col gap-1">
                    <span
                      title={entryName(entry)}
                      className="truncate text-[13px] text-wv-fg"
                    >
                      {entry.displayName ?? entryName(entry)}
                    </span>
                    {entry.error === undefined ? null : (
                      <span className="text-[11.5px] text-wv-error-text">
                        {entry.error}
                      </span>
                    )}
                    {entry.outcome === undefined ? null : (
                      <span className="text-[11.5px] text-wv-secondary">
                        {entry.outcome}
                      </span>
                    )}
                  </div>
                  <span
                    style={{ color: entryTone(entry) }}
                    className="flex-none font-wv-mono text-[10.5px] tracking-[0.1em] uppercase"
                  >
                    {t(
                      `next.addNzb.status.${isBlocked(entry) ? "blocked" : entry.status}`,
                    )}
                  </span>
                  <span className="w-[72px] flex-none text-right font-wv-mono text-[11.5px] text-wv-muted">
                    {entry.archiveId === undefined
                      ? formatSize(entry.file.size)
                      : null}
                  </span>
                  <button
                    type="button"
                    onClick={() => upload.removeFile(entry.localId)}
                    aria-label={t("upload.removeFile")}
                    className="flex-none text-[12px] text-wv-error-text hover:text-wv-error"
                  >
                    {t("next.common.remove")}
                  </button>
                </div>
              ))}
            </div>
          )}

          <div className="mt-2 flex flex-col">
            <FormRow label={t("next.addNzb.link")}>
              <div className="flex w-[268px] max-w-full min-w-0 flex-col gap-1">
                <TextField
                  label={t("next.addNzb.link")}
                  value={upload.text}
                  onChange={upload.setText}
                  placeholder={torrentsOn ? "https:// · magnet:?" : "https://"}
                  className="w-full"
                  testId={torrentIds.addLink}
                />
                {upload.textError === null ? null : (
                  <span className="text-[11.5px] text-wv-error-text">
                    {upload.textError}
                  </span>
                )}
              </div>
            </FormRow>
            <FormRow label={t("table.category")}>
              <Select
                label={t("table.category")}
                value={upload.category}
                options={categoryOptions}
                onChange={upload.setCategory}
              />
            </FormRow>
            <FormRow label={t("next.tags.title")}>
              <TextField
                label={t("next.tags.title")}
                value={upload.tags}
                onChange={upload.setTags}
                placeholder={t("next.tags.placeholder")}
                className="w-[268px] max-w-full"
              />
            </FormRow>
            <FormRow label={t("table.priority")}>
              <Select
                label={t("table.priority")}
                value={upload.priority}
                options={priorities}
                onChange={upload.setPriority}
              />
            </FormRow>
            <FormRow label={t("next.addNzb.paused")}>
              <Toggle
                label={t("next.addNzb.paused")}
                checked={upload.paused}
                onChange={upload.setPaused}
                testId={torrentIds.addPaused}
              />
            </FormRow>
            {crossSeedShown ? (
              <FormRow label={t("next.crossSeed.addAs")}>
                <Toggle
                  label={t("next.crossSeed.addAs")}
                  checked={upload.crossSeed}
                  onChange={upload.setCrossSeed}
                />
              </FormRow>
            ) : null}
            {matchShown && match !== null ? (
              <FormRow label={t("next.crossSeed.matchMode")}>
                <Select
                  label={t("next.crossSeed.matchMode")}
                  value={match}
                  options={crossSeedMatchOptions(t)}
                  onChange={(choice) =>
                    upload.setCrossSeedMatch(choice as CrossSeedMatch)
                  }
                />
              </FormRow>
            ) : null}
            {unpackShown ? (
              <FormRow label={t("next.torrents.unpack")}>
                <Select
                  label={t("next.torrents.unpack")}
                  value={unpackChoice(upload.unpack)}
                  options={UNPACK_CHOICES.map((option) => ({
                    ...option,
                    label: t(option.label),
                  }))}
                  onChange={(choice) => upload.setUnpack(unpackOf(choice))}
                />
              </FormRow>
            ) : null}
            <FormRow label={t("servers.password")}>
              <TextField
                label={t("servers.password")}
                type="password"
                value={upload.password}
                onChange={upload.setPassword}
                placeholder={t("next.common.optional")}
                className="w-[268px] max-w-full"
              />
            </FormRow>
            {!torrent ? (
              <FormRow label={t("next.addNzb.existingDir")}>
                <PathField
                  label={t("next.addNzb.existingDir")}
                  value={upload.existingDir}
                  onChange={upload.setExistingDir}
                  placeholder={t("next.common.optional")}
                  className="w-[268px] max-w-full"
                />
              </FormRow>
            ) : null}
          </div>
        </div>
      )}
      <ConfirmDialog
        open={confirmForce}
        title={t("next.addNzb.forceTitle")}
        note={t("next.addNzb.forceNote", { count: blocked.length })}
        destructive={false}
        busy={upload.fetching}
        body={
          <>
            <span className="block">
              {countLabel(t, "next.addNzb.forceBody", blocked.length)}
            </span>
            <span className="mt-3 flex flex-col gap-1 font-wv-mono text-[11.5px] text-wv-fg">
              {blocked.slice(0, 6).map((entry) => (
                <span
                  key={entry.localId}
                  className="truncate"
                  title={entryName(entry)}
                >
                  {entry.displayName ?? entryName(entry)}
                </span>
              ))}
              {blocked.length > 6 ? (
                <span className="text-wv-muted">
                  {t("next.addNzb.andMore", { count: blocked.length - 6 })}
                </span>
              ) : null}
            </span>
            <span className="mt-3 block">{t("upload.forceDesc")}</span>
          </>
        }
        confirmLabel={countLabel(t, "next.addNzb.forceConfirm", blocked.length)}
        dismissLabel={countLabel(t, "next.addNzb.forceDismiss", blocked.length)}
        onConfirm={() => {
          const ids = blocked.map((entry) => entry.localId);
          setConfirmForce(false);
          void upload.submit({ force: true, localIds: ids });
        }}
        onDismiss={() => setConfirmForce(false)}
      />
    </Dialog>
  );
}

type Upload = ReturnType<typeof useUploadNzb>;

/**
 * The Add sheet at phone width: the chosen files as rows, two buttons to
 * choose a file or paste a link, and the job's settings as rows and cards.
 */
function PhoneAddBody({
  upload,
  torrentsOn,
  torrent,
  crossSeedShown,
  unpackShown,
  match,
  linkShown,
  showLink,
  fileExtensions,
  categoryOptions,
  priorities,
}: {
  upload: Upload;
  torrentsOn: boolean;
  torrent: boolean;
  /** Whether a torrent file is among the entries, to be added as a cross-seed. */
  crossSeedShown: boolean;
  unpackShown: boolean;
  /** How closely a cross-seed is matched; null until the setting is read. */
  match: CrossSeedMatch | null;
  linkShown: boolean;
  showLink: () => void;
  fileExtensions: readonly string[];
  categoryOptions: { value: string; label: string }[];
  priorities: { value: JobPriority; label: string }[];
}) {
  const t = useTranslate();
  const { addFiles, fileInputRef, setText } = upload;
  const linkField = useRef<HTMLDivElement>(null);
  const pasteLink = async () => {
    showLink();
    // The clipboard is read only where the browser allows it on this tap.
    let pasted = "";
    try {
      pasted = (await navigator.clipboard?.readText?.()) ?? "";
    } catch {
      pasted = "";
    }
    if (pasted.trim() !== "" && upload.text.trim() === "") {
      setText(pasted.trim());
    }
    linkField.current?.querySelector("input")?.focus();
  };
  const category =
    categoryOptions.find((option) => option.value === upload.category)?.label ??
    upload.category;
  const unpackLabel = UNPACK_CHOICES.find(
    (option) => option.value === unpackChoice(upload.unpack),
  )?.label;
  return (
    <div className="flex flex-col gap-3 pb-1">
      <input
        ref={fileInputRef}
        type="file"
        accept={fileExtensions.join(",")}
        multiple
        className="hidden"
        onChange={(event) => {
          addFiles(Array.from(event.target.files ?? []));
          event.target.value = "";
        }}
      />
      {upload.error === null ? null : (
        <div className="mx-3 rounded-wv-control border border-wv-danger-border bg-wv-button px-4 py-3 text-[13px] text-wv-error-text">
          {upload.error}
        </div>
      )}
      {upload.entries.length === 0 ? null : (
        <Card className="divide-y divide-wv-card-line">
          {upload.entries.map((entry) => {
            const blocked = isBlocked(entry);
            return (
              <div
                key={entry.localId}
                data-testid={torrentIds.addEntry(entryName(entry))}
                data-state={entry.status}
                className="flex min-h-[64px] items-center gap-3 py-2 pr-1 pl-4"
              >
                <Icon
                  name="chooseFile"
                  size={20}
                  className="flex-none text-wv-accent"
                />
                <div className="flex min-w-0 flex-1 flex-col gap-[2px]">
                  <span
                    title={entryName(entry)}
                    className="font-wv-mono text-[14px] leading-5 font-medium text-wv-fg [overflow-wrap:anywhere]"
                  >
                    {entry.displayName ?? entryName(entry)}
                  </span>
                  <span className="font-wv-mono text-[12.5px] leading-[18px] text-wv-muted">
                    {[
                      entry.kind ?? null,
                      entry.archiveId === undefined
                        ? formatSize(entry.file.size)
                        : null,
                    ]
                      .filter((part) => part !== null)
                      .join(" · ")}
                    {entry.status === "staged" && !blocked ? null : (
                      <span style={{ color: entryTone(entry) }}>
                        {` · ${t(`next.addNzb.status.${blocked ? "blocked" : entry.status}`)}`}
                      </span>
                    )}
                  </span>
                  {entry.error === undefined ? null : (
                    <span className="text-[12.5px] text-wv-error-text">
                      {entry.error}
                    </span>
                  )}
                  {entry.outcome === undefined ? null : (
                    <span className="text-[12.5px] text-wv-secondary">
                      {entry.outcome}
                    </span>
                  )}
                </div>
                <button
                  type="button"
                  onClick={() => upload.removeFile(entry.localId)}
                  aria-label={t("upload.removeFile")}
                  className="flex size-12 flex-none cursor-pointer items-center justify-center rounded-wv-control text-wv-muted active:bg-wv-row-hover"
                >
                  <Icon name="close" size={20} />
                </button>
              </div>
            );
          })}
        </Card>
      )}
      <div className="mx-3 grid grid-cols-2 gap-2">
        <button
          type="button"
          data-testid={torrentIds.addDrop}
          onClick={upload.openPicker}
          onDragOver={(event) => {
            event.preventDefault();
            upload.setDragging(true);
          }}
          onDragLeave={() => upload.setDragging(false)}
          onDrop={(event) => {
            event.preventDefault();
            upload.setDragging(false);
            addFiles(Array.from(event.dataTransfer.files));
          }}
          className="flex h-12 min-w-0 cursor-pointer items-center justify-center gap-2 rounded-wv-button border border-wv-control px-3 text-[14px] font-medium text-wv-fg active:bg-wv-row-hover"
        >
          <Icon name="browse" size={18} className="flex-none" />
          <span className="truncate">{t("next.addNzb.chooseFile")}</span>
        </button>
        <button
          type="button"
          aria-expanded={linkShown}
          onClick={() => void pasteLink()}
          className="flex h-12 min-w-0 cursor-pointer items-center justify-center gap-2 rounded-wv-button border border-wv-control px-3 text-[14px] font-medium text-wv-fg active:bg-wv-row-hover"
        >
          <Icon name="pasteLink" size={18} className="flex-none" />
          <span className="truncate">{t("next.addNzb.pasteLink")}</span>
        </button>
      </div>
      {linkShown ? (
        <div ref={linkField} className="mx-3 flex flex-col gap-1">
          <TextField
            label={t("next.addNzb.link")}
            value={upload.text}
            onChange={upload.setText}
            placeholder={torrentsOn ? "https:// · magnet:?" : "https://"}
            className="w-full"
            testId={torrentIds.addLink}
          />
          {upload.textError === null ? null : (
            <span className="px-1 text-[12.5px] text-wv-error-text">
              {upload.textError}
            </span>
          )}
        </div>
      ) : null}
      <Card className="divide-y divide-wv-card-line">
        <SheetRow
          inline
          icon="categories"
          label={t("table.category")}
          value={category}
        >
          <Select
            label={t("table.category")}
            value={upload.category}
            options={categoryOptions}
            onChange={upload.setCategory}
          />
        </SheetRow>
        <SheetRow
          inline
          icon="tags"
          label={t("next.tags.title")}
          value={upload.tags}
        >
          <TextField
            label={t("next.tags.title")}
            value={upload.tags}
            onChange={upload.setTags}
            placeholder={t("next.tags.placeholder")}
          />
        </SheetRow>
      </Card>
      <Card className="flex flex-col gap-3 px-4 pt-3 pb-4">
        <span className="text-[15px] leading-5 text-wv-fg">
          {t("table.priority")}
        </span>
        <Segmented
          label={t("table.priority")}
          value={upload.priority}
          options={[...priorities].reverse()}
          onChange={upload.setPriority}
        />
      </Card>
      <Card className="divide-y divide-wv-card-line">
        <div className="flex min-h-[60px] items-center gap-3 px-4">
          <Icon name="pause" size={20} className="flex-none text-wv-muted" />
          <span className="min-w-0 flex-1 text-[15px] leading-5 text-wv-fg">
            {t("next.addNzb.paused")}
          </span>
          <Toggle
            label={t("next.addNzb.paused")}
            checked={upload.paused}
            onChange={upload.setPaused}
            testId={torrentIds.addPaused}
          />
        </div>
        {crossSeedShown ? (
          <div className="flex min-h-[60px] items-center gap-3 px-4">
            <span className="min-w-0 flex-1 text-[15px] leading-5 text-wv-fg">
              {t("next.crossSeed.addAs")}
            </span>
            <Toggle
              label={t("next.crossSeed.addAs")}
              checked={upload.crossSeed}
              onChange={upload.setCrossSeed}
            />
          </div>
        ) : null}
        {match !== null && crossSeedShown && upload.crossSeed ? (
          <SheetRow
            inline
            label={t("next.crossSeed.matchMode")}
            value={t(`next.crossSeed.match.${match}`)}
          >
            <Select
              label={t("next.crossSeed.matchMode")}
              value={match}
              options={crossSeedMatchOptions(t)}
              onChange={(choice) =>
                upload.setCrossSeedMatch(choice as CrossSeedMatch)
              }
            />
          </SheetRow>
        ) : null}
        {unpackShown ? (
          <SheetRow
            inline
            label={t("next.torrents.unpack")}
            value={unpackLabel === undefined ? "" : t(unpackLabel)}
          >
            <Select
              label={t("next.torrents.unpack")}
              value={unpackChoice(upload.unpack)}
              options={UNPACK_CHOICES.map((option) => ({
                ...option,
                label: t(option.label),
              }))}
              onChange={(choice) => upload.setUnpack(unpackOf(choice))}
            />
          </SheetRow>
        ) : null}
        <SheetRow
          inline
          icon="password"
          label={t("servers.password")}
          value={upload.password === "" ? "" : "••••••"}
        >
          <TextField
            label={t("servers.password")}
            type="password"
            value={upload.password}
            onChange={upload.setPassword}
            placeholder={t("next.common.optional")}
          />
        </SheetRow>
        {!torrent ? (
          <SheetRow
            inline
            icon="browse"
            label={t("next.addNzb.existingDir")}
            value={upload.existingDir}
          >
            <PathField
              label={t("next.addNzb.existingDir")}
              value={upload.existingDir}
              onChange={upload.setExistingDir}
              placeholder={t("next.common.optional")}
            />
          </SheetRow>
        ) : null}
      </Card>
    </div>
  );
}
