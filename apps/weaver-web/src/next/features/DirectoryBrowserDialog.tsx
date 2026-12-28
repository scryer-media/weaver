// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { lazy, Suspense, useEffect, useRef, useState } from "react";
import { androidApp } from "@/lib/android-bridge";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { SecondaryButton, TextField } from "@/next/components/controls";
import { testIds } from "@/next/testids";

const DirectoryBrowserSession = lazy(() =>
  import("./DirectoryBrowserSession").then((m) => ({
    default: m.DirectoryBrowserSession,
  })),
);

/**
 * Pick a folder on the daemon's filesystem, or a file with `pick="file"`.
 *
 * A library folder can hold thousands of entries, so the listing is a
 * virtualized table: only the rows in view exist in the DOM, however long the
 * directory is. Clicking a folder's row opens it; "Use this folder" takes the
 * folder being shown. Picking a file lists a folder's files under its folders:
 * clicking one picks it, and "Use this file" takes it. Browsing with no
 * starting path opens the completed folder, the daemon's own default.
 */
export type DirectoryBrowserProps = {
  open: boolean;
  initialPath: string | null;
  title?: string;
  pick?: "folder" | "file";
  onClose: () => void;
  onChoose: (path: string) => void;
};

export function DirectoryBrowserDialog(props: DirectoryBrowserProps) {
  // A reopened picker must not inherit a previous folder's pending creation.
  return props.open ? (
    <Suspense fallback={null}>
      <DirectoryBrowserSession key={props.initialPath} {...props} />
    </Suspense>
  ) : null;
}

/**
 * A path text field with a Browse button beside it. Focusing the field opens
 * the picker too; closing it hands focus back to the field without reopening,
 * so a path can still be typed, pasted or cleared there. The path is a folder
 * unless `pick` says it is a file.
 */
export function PathField({
  value,
  onChange,
  onCommit,
  label,
  placeholder,
  pick,
  browseFrom,
  compact = false,
  className,
  testId,
}: {
  value: string;
  onChange: (next: string) => void;
  /** The path, when the field is left, Enter is pressed in it, or the picker chooses one. */
  onCommit?: (value: string) => void;
  label: string;
  placeholder?: string;
  pick?: "folder" | "file";
  /** The folder the picker opens in while the field is empty. */
  browseFrom?: string;
  /** Table-cell height, for a path edited inside a row. */
  compact?: boolean;
  className?: string;
  testId?: string;
}) {
  const t = useTranslate();
  const [browsing, setBrowsing] = useState(false);
  const [startPath, setStartPath] = useState<string | null>(null);
  const fieldRef = useRef<HTMLInputElement | null>(null);
  // Set when focus is about to come back to the field on its own — the picker
  // closing, or the window regaining focus — so that focus doesn't reopen it.
  const quietFocus = useRef(false);

  useEffect(() => {
    const onWindowBlur = () => {
      if (document.activeElement === fieldRef.current) {
        quietFocus.current = true;
      }
    };
    window.addEventListener("blur", onWindowBlur);
    return () => window.removeEventListener("blur", onWindowBlur);
  }, []);

  const openPicker = () => {
    setStartPath(value.trim() || browseFrom?.trim() || null);
    setBrowsing(true);
  };
  const closePicker = () => {
    setBrowsing(false);
    // On a TV focus goes back to Browse, which opened the picker. Passing
    // through the field would commit the value it had before the choice.
    if (androidApp() === "tv") return;
    const field = fieldRef.current;
    if (field && document.activeElement !== field) {
      quietFocus.current = true;
      field.focus();
    }
  };

  return (
    <div
      className={cn(
        "flex min-w-0 items-center gap-2",
        className ?? "w-[340px] max-w-full",
      )}
    >
      <TextField
        ref={fieldRef}
        testId={testId}
        label={label}
        value={value}
        placeholder={placeholder}
        onChange={onChange}
        onBlur={onCommit ? () => onCommit(value) : undefined}
        onKeyDown={
          onCommit
            ? (event) => {
                if (event.key === "Enter") {
                  onCommit(event.currentTarget.value);
                }
              }
            : undefined
        }
        onFocus={() => {
          if (quietFocus.current) {
            quietFocus.current = false;
            return;
          }
          // A remote's arrows pass over the field on the way elsewhere; on a
          // TV the picker opens from Browse beside it instead.
          if (androidApp() === "tv") return;
          openPicker();
        }}
        className={cn("min-w-0 flex-1", compact && "h-7")}
      />
      <SecondaryButton
        icon="browse"
        testId={testId === undefined ? undefined : testIds.browse(testId)}
        size={compact ? "compact" : "default"}
        className={compact ? "h-7" : undefined}
        onClick={openPicker}
      >
        {t("next.folders.browse")}
      </SecondaryButton>
      <DirectoryBrowserDialog
        open={browsing}
        initialPath={startPath}
        title={label}
        pick={pick}
        onClose={closePicker}
        onChoose={(path) => {
          onChange(path);
          onCommit?.(path);
          closePicker();
        }}
      />
    </div>
  );
}
