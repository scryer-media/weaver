import type { ReactNode } from "react";

import {
  useLanguageSettings,
  useTranslate,
} from "@/lib/context/translate-context";
import { usePageVisible } from "@/lib/page-visible";
import { cn } from "@/lib/utils";
import { PrimaryButton, TextField } from "../components/controls";
import { Icon } from "../components/icons";
import { useNow } from "../data/clock";
import { formatRate } from "../data/format";
import { useSpeedLimitDialog, useSpeedLimitInForce } from "./SpeedLimitDialog";

/** The timed pauses the queue offers, shortest first. */
export const PAUSE_FOR_OPTIONS: { seconds: number; label: string }[] = [
  { seconds: 30 * 60, label: "next.downloads.pauseFor30m" },
  { seconds: 60 * 60, label: "next.downloads.pauseFor1h" },
  { seconds: 2 * 60 * 60, label: "next.downloads.pauseFor2h" },
  { seconds: 8 * 60 * 60, label: "next.downloads.pauseFor8h" },
];

/** One hold the panel offers: Weaver's, or every torrent's. */
export type PhonePause = {
  key: string;
  pauseLabel: string;
  resumeLabel: string;
  /** The countdown while a timed pause runs, with `{{time}}`. */
  resumingInKey: string;
  paused: boolean;
  resumeAt: number | null;
  onPause: (resumeAfterSecs?: number) => void;
  onResume: () => void;
};

/**
 * The Downloads controls as a phone lays them out: full-width rows with
 * thumb-sized targets, the timed pauses as a segmented row instead of a
 * dropdown, and Add pinned to the bottom edge where a thumb rests. An action
 * that is done once tapped closes the panel; the speed limit opens its dialog
 * over it.
 */
export function QueuePhoneControls({
  query,
  onQuery,
  pauses,
  note,
  onAdd,
  close,
  signOut,
}: {
  query: string;
  onQuery: (next: string) => void;
  pauses: readonly PhonePause[];
  /** A line under the holds: the seeding a schedule is holding up. */
  note?: ReactNode;
  onAdd: () => void;
  close: () => void;
  /** The shell's sign out row, set apart below the rest. */
  signOut?: ReactNode;
}) {
  const t = useTranslate();
  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <div className="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto px-5 py-5">
        <TextField
          label={t("next.downloads.search")}
          placeholder={t("next.downloads.search")}
          mono={false}
          value={query}
          onChange={onQuery}
          onKeyDown={(event) => {
            if (event.key === "Enter") {
              close();
            }
          }}
          // 16px keeps iOS from zooming the page when the field takes focus.
          className="h-12 w-full px-4 text-[16px]"
        />
        {pauses.map((pause) => (
          <PauseCard key={pause.key} pause={pause} close={close} />
        ))}
        {note}
        <SpeedLimitRow />
        {signOut ? <div className="mt-6">{signOut}</div> : null}
      </div>
      <div className="flex-none border-t border-wv-line-strong px-5 pt-4 pb-[max(1rem,env(safe-area-inset-bottom))]">
        <PrimaryButton
          icon="add"
          onClick={() => {
            close();
            onAdd();
          }}
          className="h-12 w-full justify-center text-[15px]"
        >
          {t("next.addNzb.title")}
        </PrimaryButton>
      </div>
    </div>
  );
}

/** A hold: pause now, or for a while, or the resume once it holds. */
function PauseCard({ pause, close }: { pause: PhonePause; close: () => void }) {
  const t = useTranslate();
  const { uiLanguage } = useLanguageSettings();
  if (pause.paused) {
    return (
      <button
        type="button"
        onClick={() => {
          pause.onResume();
          close();
        }}
        className="flex min-h-14 w-full cursor-pointer items-center gap-3 bg-wv-warn px-4 py-2 text-left text-wv-on-warn hover:bg-wv-warn-hover"
      >
        <Icon name="resume" size={18} className="flex-none" />
        <span className="flex min-w-0 flex-col">
          <span className="text-[15px] font-medium">{pause.resumeLabel}</span>
          {pause.resumeAt === null ? null : (
            <Countdown
              resumeAt={pause.resumeAt}
              resumingInKey={pause.resumingInKey}
            />
          )}
        </span>
      </button>
    );
  }
  return (
    <div className="flex flex-col border border-wv-control bg-wv-button">
      <button
        type="button"
        onClick={() => {
          pause.onPause();
          close();
        }}
        className="flex h-12 w-full cursor-pointer items-center gap-3 px-4 text-left text-[15px] font-medium text-wv-fg hover:bg-wv-button-hover"
      >
        <Icon name="pause" size={18} className="flex-none" />
        {pause.pauseLabel}
      </button>
      <div
        role="group"
        aria-label={`${pause.pauseLabel}: ${t("next.downloads.pauseForMenu")}`}
        className="grid grid-cols-4 border-t border-wv-control"
      >
        {PAUSE_FOR_OPTIONS.map((option) => (
          <button
            key={option.seconds}
            type="button"
            aria-label={t(option.label)}
            onClick={() => {
              pause.onPause(option.seconds);
              close();
            }}
            className="h-11 cursor-pointer border-l border-wv-control font-wv-mono text-[12.5px] text-wv-muted first:border-l-0 hover:bg-wv-button-hover hover:text-wv-fg"
          >
            {shortDuration(option.seconds, uiLanguage)}
          </button>
        ))}
      </div>
    </div>
  );
}

/** The time left on a timed pause, as the header's button reads it. */
function Countdown({
  resumeAt,
  resumingInKey,
}: {
  resumeAt: number;
  resumingInKey: string;
}) {
  const t = useTranslate();
  // The countdown stops ticking while the tab is hidden.
  const now = useNow(1000, usePageVisible());
  const minutes = Math.max(0, Math.ceil((resumeAt - now) / 60_000));
  const time = `${String(Math.floor(minutes / 60)).padStart(2, "0")}:${String(minutes % 60).padStart(2, "0")}`;
  return (
    <span className="font-wv-mono text-[12px] tabular-nums opacity-80">
      {t(resumingInKey, { time })}
    </span>
  );
}

/** The speed limit as a settings row: what is in force, opening the dialog. */
function SpeedLimitRow() {
  const t = useTranslate();
  const { inForce, bySchedule } = useSpeedLimitInForce();
  const { openDialog, dialog } = useSpeedLimitDialog();
  return (
    <>
      <button
        type="button"
        onClick={openDialog}
        className="flex min-h-14 w-full cursor-pointer items-center gap-3 border border-wv-control bg-wv-button px-4 py-2 text-left text-wv-fg hover:bg-wv-button-hover"
      >
        <Icon name="bandwidth" size={18} className="flex-none" />
        <span className="flex min-w-0 flex-1 flex-col">
          <span className="truncate text-[15px]">
            {bySchedule
              ? t("next.speedLimit.bySchedule")
              : t("next.speedLimit.buttonTitle")}
          </span>
          <span
            className={cn(
              "font-wv-mono text-[12.5px]",
              inForce !== null ? "text-wv-warn" : "text-wv-muted",
            )}
          >
            {inForce !== null ? formatRate(inForce) : t("settings.unlimited")}
          </span>
        </span>
        <Icon name="open" size={16} className="flex-none text-wv-faint" />
      </button>
      {dialog}
    </>
  );
}

/** "30 min", "1 hr": a timed pause's length in the reader's own language. */
function shortDuration(seconds: number, language: string): string {
  const minutes = seconds / 60;
  const [value, unit] =
    minutes < 60 ? [minutes, "minute"] : [minutes / 60, "hour"];
  return new Intl.NumberFormat(language, {
    style: "unit",
    unit,
    unitDisplay: "short",
  }).format(value);
}
