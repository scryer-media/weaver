// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { Link } from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { PAGE_SCALE } from "../../components/tv";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import { settingsIds } from "../../testids";
import type { PanelFlags } from "./framework";
import {
  PANEL_GROUPS,
  TV_PANELS,
  type PanelEntry,
  type PanelSlug,
} from "./panel-list";

/** The TV app's Settings: the panels in a column beside the rail, the open one to its right. */
export function TvSettings({
  panels,
  open,
  setControlsHost,
  flags,
  saveLabel,
  saveTestId,
  onSave,
  onRevert,
  children,
}: {
  panels: readonly PanelEntry[];
  /** The panel shown. */
  open: string | undefined;
  /** Where the panel puts its own buttons. */
  setControlsHost: (host: HTMLElement | null) => void;
  flags: PanelFlags;
  saveLabel: string;
  saveTestId: string;
  onSave: () => void;
  onRevert: () => void;
  children: ReactNode;
}) {
  const t = useTranslate();
  const listed = TV_PANELS.flatMap((slug: PanelSlug) =>
    panels.filter((entry) => entry.slug === slug),
  );
  return (
    <>
      <nav
        data-testid={settingsIds.nav}
        aria-label={t("nav.settings")}
        className="flex w-70.5 flex-none flex-col gap-1 overflow-y-auto border-r border-wv-line-strong bg-wv-chrome py-3 pr-3 pl-8"
        style={{ scrollbarWidth: "none" }}
      >
        {listed.map((entry) => (
          <Link
            key={entry.slug}
            to={`/settings/${entry.slug}`}
            // One step back from any panel leaves Settings.
            replace
            aria-current={entry.slug === open ? "page" : undefined}
            className={cn(
              "flex h-12.5 flex-none items-center truncate rounded-[calc(var(--spacing)*3)] px-4 text-[length:calc(var(--spacing)*4.5)]",
              entry.slug === open
                ? "bg-wv-button-hover font-semibold text-wv-strong"
                : "text-wv-muted",
            )}
          >
            {t(entry.group ? PANEL_GROUPS[entry.group].label : entry.label)}
          </Link>
        ))}
      </nav>
      <div className="flex min-h-0 min-w-0 flex-1 flex-col" style={PAGE_SCALE}>
        <div
          data-tv-settings-bar=""
          className="flex flex-none flex-wrap items-center justify-end gap-2.5 border-b border-wv-line-strong bg-wv-chrome py-2.5 pr-[var(--wv-safe-x)] pl-6"
        >
          {flags.status === null ? null : (
            <span
              role="status"
              className={cn(
                "mr-auto text-[13px]",
                flags.failed ? "text-wv-error-text" : "text-wv-muted",
              )}
            >
              {flags.status}
            </span>
          )}
          <div
            ref={setControlsHost}
            className="flex flex-wrap items-center gap-2.5 empty:hidden"
          />
          <SecondaryButton
            icon="revert"
            testId={settingsIds.revert}
            disabled={!flags.dirty || flags.busy}
            onClick={onRevert}
          >
            {t("next.settings.revert")}
          </SecondaryButton>
          <PrimaryButton
            icon="save"
            testId={saveTestId}
            disabled={!flags.dirty || flags.busy}
            onClick={onSave}
          >
            {saveLabel}
          </PrimaryButton>
        </div>
        <div className="flex min-h-0 flex-1 flex-col overflow-y-auto bg-wv-list pb-[var(--wv-safe-y)]">
          {children}
        </div>
      </div>
    </>
  );
}
