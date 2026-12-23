// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback, useState } from "react";

/**
 * A screen's last report, with a number that grows on every report, so the
 * same words reported twice are two reports. The number goes to the shell
 * as `statusNoteId`. `first` is a report the screen opens with.
 */
export function useReport(
  first: string | null = null,
): [string | null, (report: string | null) => void, number] {
  const [state, setState] = useState<{ text: string | null; id: number }>({
    text: first,
    id: 0,
  });
  const setReport = useCallback(
    (text: string | null) =>
      setState((previous) => ({ text, id: previous.id + 1 })),
    [],
  );
  return [state.text, setReport, state.id];
}
