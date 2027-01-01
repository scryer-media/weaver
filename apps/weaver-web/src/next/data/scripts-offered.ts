// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** Whether the server offers scripts, as it says itself. */
export type ScriptOffer = "OFFERED" | "NOT_OFFERED_ON_PLATFORM";

/**
 * Whether script things show: the Scripts settings, a job's runs, the actions
 * that run or stop them. They show unless the server says it offers none, so
 * an answer not here yet, or a read that failed, takes nothing away.
 */
export function scriptsOffered(offer: ScriptOffer | null | undefined): boolean {
  return offer !== "NOT_OFFERED_ON_PLATFORM";
}
