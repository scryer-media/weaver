// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** The most requests remembered. Past it, the oldest is forgotten. */
export const MAX_ANSWERED = 256;

/**
 * The requests under way that a login was given for. Each is forgotten as it
 * ends. The browser does not tell of the end of every one: for those there is
 * the bound, and a request forgotten early is only given the login once more.
 */
export class AnsweredRequests {
  readonly #ids = new Set<string>();

  get size(): number {
    return this.#ids.size;
  }

  has(id: string): boolean {
    return this.#ids.has(id);
  }

  add(id: string): void {
    this.#ids.delete(id);
    this.#ids.add(id);
    if (this.#ids.size <= MAX_ANSWERED) return;
    const [oldest] = this.#ids;
    if (oldest !== undefined) this.#ids.delete(oldest);
  }

  forget(id: string): void {
    this.#ids.delete(id);
  }
}
