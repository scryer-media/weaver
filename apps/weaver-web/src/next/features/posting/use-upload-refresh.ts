// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef } from "react";
import { useNextDataSelector } from "../../data/next-data";
import { createUploadRefresh, type UploadRefresh } from "./upload-refresh";

/**
 * Reads an Upload view again as `createUploadRefresh` says, from the upload
 * presence the shell already holds. `polling` undefined polls while a run is
 * under way.
 */
export function useUploadRefresh(
  run: () => void,
  periodMs: number,
  polling?: boolean,
) {
  const presence = useNextDataSelector((data) => data.uploadPresence);
  const jobs = presence?.jobs;
  const running = presence?.running;
  const known =
    jobs === undefined || running === undefined ? null : { jobs, running };
  const polls = polling ?? running === true;

  const latestRun = useRef(run);
  latestRun.current = run;
  const latest = useRef({ known, polls });
  latest.current = { known, polls };
  const refresh = useRef<UploadRefresh | null>(null);

  useEffect(() => {
    const created = createUploadRefresh(() => latestRun.current(), periodMs);
    created.update(latest.current.known, latest.current.polls);
    refresh.current = created;
    return () => {
      created.stop();
      refresh.current = null;
    };
  }, [periodMs]);
  useEffect(() => {
    refresh.current?.update(latest.current.known, latest.current.polls);
  }, [jobs, running, polls]);
}
