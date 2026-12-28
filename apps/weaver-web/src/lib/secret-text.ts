// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** What a text names a secret with, up to the next `}` and with no brace between, as the daemon reads one. */
const PLACEHOLDER = /\{secret:[^{}]+\}/g;

/**
 * `text` with `filler` where it names a secret. A name can hold characters the
 * text around it cannot, so what checks the text checks this.
 */
export const fillSecrets = (text: string, filler: string): string =>
  text.replace(PLACEHOLDER, () => filler);
