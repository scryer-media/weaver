// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback, useEffect, useRef } from "react";
import { useLocation, useNavigate, useSearchParams } from "react-router";
import { useJobPanes, useTablet } from "./use-panes";
import { usePhone } from "./use-phone";

/** The history entry a card pushed to cover its list with a job. */
interface PaneState {
  fromList?: boolean;
}

/**
 * The job a list has open on a tablet, named in the address as `?job=`.
 *
 * Beside the list, the first job opens on arrival, and when the open job
 * leaves the list the one that took its place opens. Without room for both,
 * the open job takes the screen with Back, and the list stays mounted behind
 * it: closing a job a card opened goes back to the list's own entry, and
 * closing one reached by a link or a reload replaces it. On a phone an open
 * job becomes the job's own screen, in the same entry.
 *
 * `listed` matters only beside the list, and `loaded` only once rows came.
 */
export function useJobPane(listed: readonly number[], loaded: boolean) {
  const tablet = useTablet();
  const panes = useJobPanes();
  const phone = usePhone();
  const navigate = useNavigate();
  const location = useLocation();
  const [params, setParams] = useSearchParams();
  const raw = params.get("job");
  const named = raw !== null && /^\d+$/.test(raw) ? Number(raw) : null;
  const openId = tablet ? named : null;
  const fromList = (location.state as PaneState | null)?.fromList === true;
  const lastIndex = useRef(0);
  // Jobs deleted from their own pane, so none of them opens again.
  const gone = useRef(new Set<number>());
  // The card a job was opened from, for focus once the job closes.
  const returnTo = useRef<HTMLElement | null>(null);

  const setOpen = useCallback(
    (id: number | null, replace: boolean) =>
      setParams(
        (current) => {
          const next = new URLSearchParams(current);
          if (id === null) next.delete("job");
          else next.set("job", String(id));
          return next;
        },
        { replace, state: replace ? undefined : { fromList: true } },
      ),
    [setParams],
  );

  useEffect(() => {
    if (!phone || named === null) return;
    void navigate(`/jobs/${named}`, { replace: true });
  }, [phone, named, navigate]);

  useEffect(() => {
    if (!panes || !loaded) return;
    const shown = listed.filter((id) => !gone.current.has(id));
    if (shown.length === 0) {
      if (named !== null) setOpen(null, true);
      return;
    }
    const index = named === null ? -1 : shown.indexOf(named);
    if (index >= 0) {
      lastIndex.current = index;
      return;
    }
    setOpen(shown[Math.min(lastIndex.current, shown.length - 1)]!, true);
  }, [panes, loaded, listed, named, setOpen]);

  // A job over the list takes focus at its header; the list gives it back
  // to the card it came from.
  const covering = tablet && !panes && openId !== null;
  useEffect(() => {
    if (covering) {
      document
        .querySelector<HTMLElement>("[data-pane-head]")
        ?.focus({ preventScroll: true });
      return;
    }
    const card = returnTo.current;
    returnTo.current = null;
    if (card?.isConnected) card.focus({ preventScroll: true });
  }, [covering]);

  const open = useCallback(
    (id: number) => {
      if (!tablet) {
        void navigate(`/jobs/${id}`);
        return;
      }
      if (!panes && document.activeElement instanceof HTMLElement) {
        returnTo.current = document.activeElement;
      }
      setOpen(id, panes);
    },
    [tablet, panes, setOpen, navigate],
  );
  const close = useCallback(() => {
    if (fromList) void navigate(-1);
    else setOpen(null, true);
  }, [fromList, navigate, setOpen]);
  // A job deleted in its pane: beside the list the next one opens, over it
  // the list comes back.
  const goneId = openId;
  const onGone = useCallback(() => {
    if (goneId !== null) gone.current.add(goneId);
    if (panes) setOpen(null, true);
    else close();
  }, [goneId, panes, setOpen, close]);
  return { openId, panes, open, close, onGone };
}
