// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState, type RefObject } from "react";
import type { ReactNode } from "react";
import type { BackAnswer } from "@/lib/android-back";
import { androidApp } from "@/lib/android-bridge";
import { useTranslate } from "@/lib/context/translate-context";
import { watchEdits } from "@/lib/form-edits";
import { ConfirmDialog } from "./ConfirmDialog";

/**
 * Whether a surface is a form with something to save: `"watched"` compares its
 * own fields with what they held, and a form that shows one record of several
 * at a time says itself whether any was edited.
 */
export type FormEdits = "watched" | { edited: boolean };

/**
 * In the TV app Back is one press on a remote, so on a form that was edited it
 * asks before the edits go. `leave` is that way out; everywhere else, and on
 * an unedited form, it only calls `onLeave`.
 */
export function useUnsavedQuestion({
  form,
  open,
  root,
  name,
  onLeave,
}: {
  form: FormEdits | undefined;
  open: boolean;
  root: RefObject<HTMLElement | null>;
  /** What the form edits. */
  name: string;
  onLeave: () => void;
}): { leave: () => BackAnswer; question: ReactNode } {
  const t = useTranslate();
  const asks = form !== undefined && androidApp() === "tv";
  const watched = asks && open && form === "watched";
  const watch = useRef<ReturnType<typeof watchEdits> | null>(null);
  useEffect(() => {
    if (!watched || root.current === null) return;
    const watching = watchEdits(root.current);
    watch.current = watching;
    return () => {
      watching.stop();
      watch.current = null;
    };
  }, [root, watched]);
  const [asking, setAsking] = useState(false);
  if (asking && !open) setAsking(false);
  return {
    leave: () => {
      const edited =
        asks &&
        (form === "watched" ? (watch.current?.edited() ?? false) : form.edited);
      if (!edited) {
        onLeave();
        return "closed";
      }
      setAsking(true);
      return "stays";
    },
    question:
      asks && open ? (
        <ConfirmDialog
          open={asking}
          title={t("next.settings.unsaved")}
          body={name}
          confirmLabel={t("next.settings.discard")}
          dismissLabel={t("next.settings.keepEditing")}
          onConfirm={() => {
            setAsking(false);
            onLeave();
          }}
          onDismiss={() => setAsking(false)}
        />
      ) : null,
  };
}
