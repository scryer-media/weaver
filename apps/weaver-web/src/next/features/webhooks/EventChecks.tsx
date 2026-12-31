// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useId } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { settingsIds } from "@/next/testids";
import { CheckBox } from "../../components/controls";
import { Eyebrow } from "../../components/chrome";
import { groupedEvents, toggledEvents } from "./form";
import { eventLabel } from "./words";
import type { WebhookEvent, WebhookEventFacts } from "./types";

/** The events a webhook is sent for: each of those offered with its box, under its heading. */
export function EventChecks({
  offered,
  chosen,
  onChange,
}: {
  offered: readonly WebhookEventFacts[];
  chosen: readonly WebhookEvent[];
  onChange: (next: WebhookEvent[]) => void;
}) {
  const t = useTranslate();
  const id = useId();
  return (
    <div
      role="group"
      aria-label={t("next.webhooks.events")}
      className="flex flex-none flex-col gap-4 border-b border-wv-hairline px-4 py-[14px] sm:px-6"
    >
      {groupedEvents(offered).map(({ group, events }) => (
        <div
          key={group}
          role="group"
          aria-labelledby={`${id}-${group}`}
          className="flex flex-col gap-1"
        >
          <div id={`${id}-${group}`}>
            <Eyebrow tone="rail">
              {t(
                group === "unknown"
                  ? "next.networking.state.unknown"
                  : `next.webhooks.eventGroup.${group}`,
              )}
            </Eyebrow>
          </div>
          {/* Two columns, read down the first and then down the second. */}
          <div className="gap-x-6 sm:columns-2">
            {events.map(({ event }) => (
              <label
                key={event}
                className="flex min-h-8 min-w-0 cursor-pointer break-inside-avoid items-center gap-[10px] text-[12.5px] text-wv-secondary wv-touch:min-h-11 wv-touch:gap-3 wv-touch:text-[14px]"
              >
                <CheckBox
                  checked={chosen.includes(event)}
                  label={eventLabel(t, event)}
                  testId={settingsIds.webhookEvent(event)}
                  onChange={(on) =>
                    onChange(toggledEvents(chosen, event, on, offered))
                  }
                />
                <span className="min-w-0 [overflow-wrap:anywhere]">
                  {eventLabel(t, event)}
                </span>
              </label>
            ))}
          </div>
        </div>
      ))}
    </div>
  );
}
