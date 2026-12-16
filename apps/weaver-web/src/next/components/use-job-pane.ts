// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback, useEffect, useRef } from "react";
import { useNavigate, useSearchParams } from "react-router";
import { useJobPanes, useTablet } from "./use-panes";
import { usePhone } from "./use-phone";

/**
 * The job a list has open on a tablet, named in the address as `?job=`.
 *
 * Beside the list, the first job opens on arrival, and when the open job
 * leaves the list the one that took its place opens. Without room for both,
 * the open job takes the screen with Back, and the list stays mounted behind
 * it. On a phone an open job becomes the job's own screen.
 */
export function useJobPane(listed: readonly number[], loaded: boolean) {
  const tablet = useTablet();
  const panes = useJobPanes();
  const phone = usePhone();
  const navigate = useNavigate();
  const [params, setParams] = useSearchParams();
  const raw = params.get("job");
  const named = raw !== null && /^\d+$/.test(raw) ? Number(raw) : null;
  const openId = tablet ? named : null;
  const lastIndex = useRef(0);

  const setOpen = useCallback(
    (id: number | null, replace: boolean) =>
      setParams(
        (current) => {
          const next = new URLSearchParams(current);
          if (id === null) next.delete("job");
          else next.set("job", String(id));
          return next;
        },
        { replace },
      ),
    [setParams],
  );

  useEffect(() => {
    if (!phone || named === null) return;
    setOpen(null, true);
    void navigate(`/jobs/${named}`);
  }, [phone, named, navigate, setOpen]);

  useEffect(() => {
    if (!panes || !loaded) return;
    if (listed.length === 0) {
      if (named !== null) setOpen(null, true);
      return;
    }
    const index = named === null ? -1 : listed.indexOf(named);
    if (index >= 0) {
      lastIndex.current = index;
      return;
    }
    setOpen(listed[Math.min(lastIndex.current, listed.length - 1)]!, true);
  }, [panes, loaded, listed, named, setOpen]);

  const open = useCallback(
    (id: number) => {
      if (tablet) setOpen(id, panes);
      else void navigate(`/jobs/${id}`);
    },
    [tablet, panes, setOpen, navigate],
  );
  const close = useCallback(() => setOpen(null, true), [setOpen]);
  return { openId, panes, open, close };
}
