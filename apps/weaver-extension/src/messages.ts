// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { api } from "./api.ts";
import type { QueueGlance } from "./operations.ts";
import type { Batch, SendOptions } from "./send.ts";
import type { Answer } from "./weaver.ts";

/** What the pages ask of the background, which makes every call to Weaver. */
export interface Calls {
  /** Bring the proxy in line; the state is read from storage. */
  refresh: { ask: { retryLogin: boolean }; answer: null };
  /** True when Weaver was told as well. */
  unlink: { ask: null; answer: boolean };
  newPassword: { ask: null; answer: Answer<null> };
  queue: { ask: null; answer: Answer<QueueGlance> };
  setPaused: { ask: { paused: boolean }; answer: Answer<null> };
  categories: { ask: null; answer: string[] | null };
  /** Keep a batch while the browser asks to allow its sites. */
  hold: { ask: { batch: Batch }; answer: null };
  release: { ask: { allowed: boolean }; answer: null };
  sendAsked: {
    ask: { id: string; options: SendOptions; allowed: boolean };
    answer: null;
  };
  dropAsked: { ask: { id: string }; answer: null };
}

export type CallName = keyof Calls;

export type Handlers = {
  [K in CallName]: (ask: Calls[K]["ask"]) => Promise<Calls[K]["answer"]>;
};

export function call<K extends CallName>(
  name: K,
  ask: Calls[K]["ask"],
): Promise<Calls[K]["answer"]> {
  return api.runtime.sendMessage({ name, ask });
}

/** Only this extension's own pages can send these. */
export function serve(handlers: Handlers): void {
  api.runtime.onMessage.addListener(
    (message: { name: CallName; ask: never }, _sender, respond) => {
      handlers[message.name](message.ask).then(respond, () => respond(null));
      return true;
    },
  );
}
