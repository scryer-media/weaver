// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { api } from "./browser.ts";
import { Store, type LocalItems, type SessionItems } from "./store.ts";

/** The browser's extension API, and the storage kept in it. */

export { api };

export type Target = "chrome" | "firefox";

declare const __TARGET__: Target;

/** The browser this build is for. */
export const TARGET: Target = __TARGET__;

export const local = new Store<LocalItems>(api.storage.local);
export const session = new Store<SessionItems>(api.storage.session);
