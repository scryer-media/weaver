// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { shareFolderLabel, sharePlace, type SmbShare } from "@/lib/smb-shares";
import { cn } from "@/lib/utils";
import {
  EditorSections,
  type EditorSection,
} from "../../../components/RecordEditor";
import {
  TvAlert,
  TvButton,
  TvCard,
  TvField,
  TvRow,
  TvScreen,
  TvScroll,
  TvSection,
} from "../../../components/tv";
import { STRIP, TvFormRows } from "../../../components/tv-frame";
import { testIds } from "../../../testids";

/** What the screen itself edits of a category. */
interface CategoryDestination {
  name: string;
  /** The share's id as the form holds it; empty for this device. */
  shareId: string;
  shareFolder: string;
}

/**
 * A category in the TV app: its name and where its finished jobs are sent,
 * then the rest of its settings as the editor draws them.
 */
export function TvCategoryScreen({
  title,
  name,
  shareId,
  folder,
  onChange,
  shares,
  sections,
  error,
  onSave,
  onRemove,
  onClose,
}: {
  title: string;
  name: string;
  shareId: string;
  folder: string;
  onChange: (next: Partial<CategoryDestination>) => void;
  shares: readonly (Pick<SmbShare, "id" | "name"> &
    Partial<Pick<SmbShare, "host" | "port" | "share">>)[];
  /** The rest of the category's settings. */
  sections: readonly EditorSection[];
  error: string | null;
  onSave: () => void;
  onRemove?: () => void;
  onClose: () => void;
}) {
  const t = useTranslate();
  // A new category starts at its name, one there is at where it is sent.
  const start = useRef<HTMLElement>(null);
  const existing = onRemove !== undefined;
  const startsHere = (id: string) =>
    existing && id === shareId
      ? (row: HTMLButtonElement | null) => {
          start.current ??= row;
        }
      : undefined;
  return (
    <TvScreen
      title={title}
      crumb={`${t("nav.settings")} / ${t("next.settings.panel.categories")}`}
      testId={testIds.dialog("category")}
      initialFocus={start}
      onBack={onClose}
      form
      bar={
        <>
          <TvButton primary testId={testIds.editorSave} onClick={onSave}>
            {t("action.save")}
          </TvButton>
          {onRemove === undefined ? null : (
            <TvButton removes testId={testIds.editorDelete} onClick={onRemove}>
              {t("next.categories.remove")}
            </TvButton>
          )}
        </>
      }
    >
      {/* Its sections run to the edge of the screen; its fields keep the inset. */}
      <TvScroll className="-mx-[var(--wv-safe-x)]">
        <div className={cn("flex flex-none flex-col gap-6", STRIP)}>
          <TvField
            testId={testIds.field("name")}
            label={t("next.categories.name")}
            value={name}
            onChange={(next) => onChange({ name: next })}
          />
          <TvSection label={t("next.shares.sendTo")}>
            <TvCard role="radiogroup" label={t("next.shares.sendTo")}>
              <TvRow
                ref={startsHere("")}
                testId={testIds.row("shareDest", "device")}
                chosen={shareId === ""}
                cells={[
                  [t("next.nav.thisDevice"), 3],
                  ["", 2],
                ]}
                onClick={() => onChange({ shareId: "" })}
              />
              {shares.map((share) => (
                <TvRow
                  key={share.id}
                  ref={startsHere(String(share.id))}
                  testId={testIds.row("shareDest", String(share.id))}
                  chosen={shareId === String(share.id)}
                  cells={[
                    [share.name, 3],
                    [
                      share.host === undefined ||
                      share.port === undefined ||
                      share.share === undefined
                        ? ""
                        : sharePlace({
                            host: share.host,
                            port: share.port,
                            share: share.share,
                          }),
                      2,
                    ],
                  ]}
                  onClick={() => onChange({ shareId: String(share.id) })}
                />
              ))}
            </TvCard>
          </TvSection>
          {shareId === "" ? null : (
            <TvField
              testId={testIds.field("shareFolder")}
              label={shareFolderLabel(
                t("next.folders.folder"),
                shareId,
                shares,
              )}
              value={folder}
              onChange={(shareFolder) => onChange({ shareFolder })}
            />
          )}
        </div>
        <TvFormRows>
          <EditorSections
            sections={sections.map((section) => ({
              ...section,
              fields: section.fields.map((field) => ({
                ...field,
                help: undefined,
              })),
            }))}
          />
        </TvFormRows>
      </TvScroll>
      {error === null ? null : <TvAlert>{error}</TvAlert>}
    </TvScreen>
  );
}
