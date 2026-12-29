// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { classifyLink } from "./links.ts";
import {
  refused,
  type SendItem,
  type SendOutcome,
  type SendRefusal,
  type SendResult,
} from "./send.ts";
import type { SessionItems, Store } from "./store.ts";

/** The sends that are under way, and the last ones that ended. */

/** The address is held no longer than the send: it can carry a key. */
export type SendLife =
  /** The extension is getting the file. */
  | { kind: "fetching"; url: string }
  /** It is being handed to Weaver. */
  | { kind: "sending"; url: string }
  | { kind: "done"; outcome: SendOutcome };

export interface HeldSend {
  id: string;
  name: string;
  life: SendLife;
}

/** The most sends held, newest first. Only those under way go past it. */
export const MAX_SENDS = 20;

/** The most sends under way at once; one more is refused. */
export const MAX_UNDER_WAY = 200;

/** What makes two sends the same one. The part after `#` never leaves here. */
export function addressOf(url: string): string {
  return classifyLink(url) === "magnet" ? url : url.replace(/#.*$/s, "");
}

function urlOf(life: SendLife): string | null {
  switch (life.kind) {
    case "fetching":
    case "sending":
      return life.url;
    case "done":
      return null;
  }
}

/** The ids of the sends under way, by the address of each. */
export function underWay(held: readonly HeldSend[]): Map<string, string> {
  const found = new Map<string, string>();
  for (const { id, life } of held) {
    const url = urlOf(life);
    if (url !== null) found.set(addressOf(url), id);
  }
  return found;
}

export type SendDecision =
  | { kind: "begin" }
  /** The same address is under way: that send is this one too. */
  | { kind: "join"; id: string }
  | { kind: "tooMany" };

export function decideSend(
  going: ReadonlyMap<string, string>,
  url: string,
): SendDecision {
  const id = going.get(addressOf(url));
  if (id !== undefined) return { kind: "join", id };
  return going.size >= MAX_UNDER_WAY ? { kind: "tooMany" } : { kind: "begin" };
}

/** Those under way all stay, and the newest others while there is room. */
function trimmed(held: HeldSend[]): HeldSend[] {
  let room = MAX_SENDS - underWay(held).size;
  return held.filter(({ life }) => {
    if (urlOf(life) !== null) return true;
    room -= 1;
    return room >= 0;
  });
}

export interface Begun {
  held: HeldSend[];
  /** The sends to make now. */
  going: { id: string; item: SendItem }[];
  /** The sends that ended as they began. */
  ended: SendResult[];
}

/** Take up `items`, or refuse them all when there is a reason `why`. */
export function beginSends(
  held: readonly HeldSend[],
  items: readonly SendItem[],
  why: SendRefusal | null,
  newId: () => string,
): Begun {
  const at = underWay(held);
  const taken: HeldSend[] = [];
  const going: Begun["going"] = [];
  const ended: SendResult[] = [];
  const end = ({ name }: SendItem, reason: SendRefusal) => {
    const outcome = refused(reason);
    taken.push({ id: newId(), name, life: { kind: "done", outcome } });
    ended.push({ name, outcome });
  };
  for (const item of items) {
    if (why !== null) {
      end(item, why);
      continue;
    }
    const decision = decideSend(at, item.url);
    switch (decision.kind) {
      case "join":
        break;
      case "tooMany":
        end(item, { reason: "tooMany" });
        break;
      case "begin": {
        const id = newId();
        const { name, url } = item;
        // A magnet is all there is to it: nothing is fetched.
        const kind = classifyLink(url) === "magnet" ? "sending" : "fetching";
        taken.push({ id, name, life: { kind, url } });
        going.push({ id, item });
        at.set(addressOf(url), id);
      }
    }
  }
  return { held: trimmed([...taken, ...held]), going, ended };
}

export function changeSend(
  held: readonly HeldSend[],
  id: string,
  change: (send: HeldSend) => HeldSend,
): HeldSend[] {
  return trimmed(held.map((send) => (send.id === id ? change(send) : send)));
}

/** What a background that was stopped left under way: nothing makes it now. */
export function interruptSends(held: readonly HeldSend[]): HeldSend[] {
  return trimmed(
    held.map((send) =>
      urlOf(send.life) === null
        ? send
        : {
            ...send,
            life: {
              kind: "done",
              outcome: refused({ reason: "interrupted" }),
            },
          },
    ),
  );
}

export type Badge =
  | { kind: "none" }
  | { kind: "count"; count: number }
  /** A send was refused, and the popup has not been open since. */
  | { kind: "refused" };

export function badgeOf(
  held: readonly HeldSend[] | null,
  refusedUnseen: boolean | null,
): Badge {
  const count = underWay(held ?? []).size;
  if (count > 0) return { kind: "count", count };
  return refusedUnseen === true ? { kind: "refused" } : { kind: "none" };
}

/** The one writer of the sends held, one change at a time. */
export class SendBook {
  readonly #session: Store<SessionItems>;
  readonly #newId: () => string;
  #last: Promise<unknown>;

  /** Made as the background starts: what is under way then has no maker. */
  constructor(session: Store<SessionItems>, newId: () => string) {
    this.#session = session;
    this.#newId = newId;
    this.#last = this.#interrupt().catch(() => undefined);
  }

  /** Every send begins here, whatever asked for it. */
  begin(
    items: readonly SendItem[],
    why: SendRefusal | null,
  ): Promise<Pick<Begun, "going" | "ended">> {
    return this.#next(async (held) => {
      const { going, ended, ...begun } = beginSends(
        held,
        items,
        why,
        this.#newId,
      );
      await this.#keep(begun.held, ended.length > 0);
      return { going, ended };
    });
  }

  /** The file is here, and is being handed to Weaver. */
  handOver(id: string, name: string): Promise<void> {
    return this.#next((held) =>
      this.#keep(
        changeSend(held, id, (send) => {
          const url = urlOf(send.life);
          return url === null
            ? send
            : { ...send, name, life: { kind: "sending", url } };
        }),
        false,
      ),
    );
  }

  end(id: string, { name, outcome }: SendResult): Promise<void> {
    return this.#next((held) =>
      this.#keep(
        changeSend(held, id, () => ({
          id,
          name,
          life: { kind: "done", outcome },
        })),
        outcome.kind === "refused",
      ),
    );
  }

  async #interrupt(): Promise<void> {
    const held = (await this.#session.get("sends")) ?? [];
    if (underWay(held).size > 0) await this.#keep(interruptSends(held), true);
  }

  #keep(sends: HeldSend[], anyRefused: boolean): Promise<void> {
    return this.#session.set(
      anyRefused ? { sends, refusedUnseen: true } : { sends },
    );
  }

  #next<T>(work: (held: HeldSend[]) => Promise<T>): Promise<T> {
    const turn = this.#last.then(async () =>
      work((await this.#session.get("sends")) ?? []),
    );
    this.#last = turn.catch(() => undefined);
    return turn;
  }
}
