// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { settingsIds } from "@/next/testids";
import { CheckBox } from "../../components/controls";
import { toggledEvents } from "./form";
import type { WebhookEvent, WebhookEventFacts } from "./types";

/** The events a webhook is sent for: every one the server offers, each with its box. */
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
  return (
    <div
      role="group"
      aria-label={t("next.webhooks.events")}
      className="grid flex-none grid-cols-1 gap-x-6 border-b border-wv-hairline px-4 py-2 sm:grid-cols-2 sm:px-6"
    >
      {offered.map(({ event }) => (
        <label
          key={event}
          className="flex min-h-8 min-w-0 cursor-pointer items-center gap-[10px] font-wv-mono text-[12px] text-wv-secondary wv-touch:min-h-11 wv-touch:gap-3 wv-touch:text-[14px]"
        >
          <CheckBox
            checked={chosen.includes(event)}
            label={event}
            testId={settingsIds.webhookEvent(event)}
            onChange={(on) =>
              onChange(toggledEvents(chosen, event, on, offered))
            }
          />
          <span className="min-w-0 truncate">{event}</span>
        </label>
      ))}
    </div>
  );
}
