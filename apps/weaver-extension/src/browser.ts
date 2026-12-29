// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** The browser's extension API. */

// Firefox has the same API under its own name, always with promises.
const scope: { browser?: typeof chrome } = globalThis as object;
export const api: typeof chrome = scope.browser ?? chrome;
