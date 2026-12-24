// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** A ref for an answer added at the end of a form: it is scrolled to as it appears. */
export function intoView(element: Element | null) {
  element?.scrollIntoView({ block: "nearest" });
}
