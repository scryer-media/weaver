// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { CSSProperties, ReactNode, RefObject } from "react";
import { createPortal } from "react-dom";
import { androidApp } from "@/lib/android-bridge";
import { remoteBar } from "@/lib/android-focus";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";

/**
 * The one whole screen of the TV app: every form, question, choice and list of
 * actions over a page is drawn in it. No other browser draws it.
 *
 * It is drawn for a width of 1280. `--spacing`, the step every spacing utility
 * counts in, is a share of the width here, so `h-15` is 60 of those 1280 on
 * every TV; type and corners count in the same step.
 */
export const TV_SCALE = { "--spacing": "calc(100vw / 320)" } as CSSProperties;

/** For ordinary controls inside a TV screen, which are drawn at their own size. */
export const PAGE_SCALE = { "--spacing": "0.25rem" } as CSSProperties;

/** Whether this is the TV app, where screens of their own take the place of some panels. */
export const onTv = (): boolean => androidApp() === "tv";

/** Pads what a strip that runs the width of its screen or column holds by the safe area. */
export const STRIP = "px-[var(--wv-safe-x)]";

/** What a button of a screen's bar is drawn as. */
const BAR_BUTTON =
  "[&_button]:h-15 [&_button]:rounded-[calc(var(--spacing)*4)] [&_button]:px-7 [&_button]:text-[length:calc(var(--spacing)*5)] [&_button]:font-semibold [&_a]:h-15 [&_a]:rounded-[calc(var(--spacing)*4)] [&_a]:px-7 [&_a]:text-[length:calc(var(--spacing)*5)] [&_a]:font-semibold [&_svg]:mr-2.5 [&_svg]:size-5.5";

/**
 * A title with what it belongs to across from it, the content, and a bar of
 * buttons. The content runs to the edges of the screen; the title and the bar
 * keep the safe area.
 */
export function TvFrame({
  ref,
  title,
  crumb,
  testId,
  role = "dialog",
  bar,
  over,
  onKeyDown,
  children,
}: {
  ref: RefObject<HTMLDivElement | null>;
  title: string;
  crumb?: ReactNode;
  testId?: string;
  role?: "dialog" | "menu";
  /** The buttons, from the screen's own action at the left to the way out at the right. */
  bar: ReactNode;
  /** Laid over the whole screen. */
  over?: ReactNode;
  onKeyDown?: () => void;
  children: ReactNode;
}) {
  return createPortal(
    <div
      ref={ref}
      role={role}
      aria-modal={role === "dialog" ? true : undefined}
      aria-label={title}
      data-testid={testId}
      onKeyDownCapture={onKeyDown}
      style={TV_SCALE}
      className="fixed inset-0 z-50 flex flex-col gap-6 bg-wv-app py-[var(--wv-safe-y)] font-wv-ui text-[length:calc(var(--spacing)*5)] leading-[1.3] text-wv-fg"
    >
      <div
        className={cn(
          "flex flex-none items-baseline justify-between gap-6",
          STRIP,
        )}
      >
        <h1 className="line-clamp-2 min-w-0 font-wv-title text-[length:calc(var(--spacing)*10)] font-semibold [overflow-wrap:anywhere] text-wv-strong">
          {title}
        </h1>
        {crumb === undefined ? null : (
          <div className="max-w-1/2 flex-none truncate text-[length:calc(var(--spacing)*4.5)] text-wv-muted">
            {crumb}
          </div>
        )}
      </div>
      {children}
      <div
        {...remoteBar}
        className={cn(
          "mt-auto flex flex-none items-center gap-4",
          STRIP,
          BAR_BUTTON,
        )}
      >
        {bar}
      </div>
      {over}
    </div>,
    document.body,
  );
}

/** The way back out of a screen, at the right end of its bar. */
export function TvBack({ onClick }: { onClick: () => void }) {
  const t = useTranslate();
  return (
    <button
      type="button"
      onClick={onClick}
      className="ml-auto flex-none cursor-pointer bg-wv-button-hover whitespace-nowrap text-wv-fg"
    >
      {t("next.firstRun.back")}
    </button>
  );
}

/**
 * How much larger than in a browser a screen draws the ordinary rows of a
 * form, which are read there from a desk. A WebView from before `zoom` was
 * standard measures a zoomed element in its own pixels, so it draws the rows
 * at their own size.
 */
const FORM_ZOOM = "currentCSSZoom" in Element.prototype ? 4 / 3 : 1;
const FORM_SCALE = {
  ...PAGE_SCALE,
  zoom: FORM_ZOOM,
  "--wv-form-zoom": FORM_ZOOM,
} as CSSProperties;

/** The ordinary rows, fields and text of a form, drawn to be read across a room. */
export function TvFormRows({
  scrolls = false,
  children,
}: {
  /** Whether they scroll by themselves, or stand among what does. */
  scrolls?: boolean;
  children: ReactNode;
}) {
  return (
    <div
      style={FORM_SCALE}
      className={cn(
        "wv-tv-form flex flex-col leading-normal",
        scrolls ? "min-h-0 flex-1 overflow-y-auto" : "flex-none",
      )}
    >
      {children}
    </div>
  );
}

/** A list of actions given as buttons to a form, drawn as the lines of a menu. */
export const TV_FORM_ACTIONS =
  "gap-1 px-[calc(var(--wv-safe-x)/var(--wv-form-zoom))] [&_button]:h-[42px] [&_button]:gap-2.5 [&_button]:rounded-[9px] [&_button]:!border-transparent [&_button]:bg-transparent [&_button]:px-[13.5px] [&_button]:text-[14.25px]";

/** One line of a list of actions or choices. */
export const TV_ITEM =
  "flex h-14 flex-none cursor-pointer items-center gap-3.5 rounded-[calc(var(--spacing)*3)] px-4.5 text-left text-[length:calc(var(--spacing)*4.75)]";
