// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LiveConnectionState } from "@/lib/context/live-data-context";

/** What the shells say about the connection to the server. */
export type ShellConnectionState =
  "connected" | "reconnecting" | "polling" | "limited";

export const CONNECTION_LABEL: Record<ShellConnectionState, string> = {
  connected: "next.shell.connected",
  reconnecting: "next.shell.reconnecting",
  polling: "next.shell.reconnectingPolling",
  limited: "next.shell.tooManyTabs",
};

export function shellConnectionState({
  status,
  isPolling,
}: LiveConnectionState): ShellConnectionState {
  switch (status) {
    case "limited":
      return "limited";
    case "disconnected":
      return isPolling ? "polling" : "reconnecting";
    case "connecting":
    case "connected":
      return "connected";
  }
}
