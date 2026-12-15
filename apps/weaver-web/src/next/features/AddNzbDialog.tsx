// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { submissionStatusCanForceRetry } from "@/next/features/duplicates/duplicate-presentation";
import {
  useUploadNzb,
  type UploadNzbEntry,
} from "@/next/features/upload/use-upload-nzb";
import { cn } from "@/lib/utils";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import { Dialog } from "@/next/components/Dialog";
import { PathField } from "@/next/features/DirectoryBrowserDialog";
import { Eyebrow } from "@/next/components/chrome";
import { FormRow } from "@/next/components/rows";
import {
  PrimaryButton,
  SecondaryButton,
  Select,
  TextField,
  Toggle,
} from "@/next/components/controls";
import { formatSize } from "@/next/data/format";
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

const NZB_FILE_EXTENSIONS = uploadExtensions(".nzb");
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
  // the link is a magnet or an infohash.
  const torrent =
    torrentsOn &&
    (upload.entries.some((entry) => entry.kind === "TORRENT") ||
      /^(magnet:|[0-9a-f]{40}$|[0-9a-f]{64}$|[a-z2-7]{32}$)/i.test(
        upload.text.trim(),
      ));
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

  const priorities = [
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
      title={t("next.addNzb.title")}
      onDismiss={onClose}
      width={620}
      testId={testIds.dialog("add")}
      footer={
        <>
          <SecondaryButton onClick={onClose}>
            {t("action.cancel")}
          </SecondaryButton>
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
            "mx-6 mt-5 max-sm:mx-4 max-sm:mt-1 max-sm:h-[88px] max-sm:rounded-wv-card max-sm:px-4 max-sm:text-center",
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
            {t(torrentsOn ? "next.addNzb.dropZone" : "next.addNzb.dropZoneNzb")}
          </span>
          {upload.entries.length === 0 ? null : (
            <span className="font-wv-mono text-[11px] text-wv-faint">
              {`${t("bulk.selected", { count: upload.entries.length })} · ${formatSize(upload.totalBytes)}`}
            </span>
          )}
        </button>

        {upload.error === null ? null : (
          <div className="mx-6 mt-4 border border-wv-danger-border bg-wv-button px-4 py-3 text-[12.5px] text-wv-error-text max-sm:mx-4 max-sm:rounded-wv-control">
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
                className="flex flex-wrap items-center gap-x-4 gap-y-2 border-b border-wv-hairline px-4 sm:px-6 py-3"
              >
                <div className="flex min-w-0 flex-[1_1_260px] flex-col gap-1">
                  <span
                    title={entry.file.name}
                    className="truncate text-[13px] text-wv-fg"
                  >
                    {entry.displayName ?? entry.file.name}
                  </span>
                  {entry.error === undefined ? null : (
                    <span className="text-[11.5px] text-wv-error-text">
                      {entry.error}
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
                  {formatSize(entry.file.size)}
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
          {torrent ? (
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
                  title={entry.file.name}
                >
                  {entry.displayName ?? entry.file.name}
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
