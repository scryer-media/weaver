// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef } from "react";
import { useGraphqlConnectionState } from "@/graphql/client";

/**
 * Calls `run` after a subscription the server ended was opened again: a
 * stream that sends only what happens has missed what happened meanwhile, so
 * its page reads its state again.
 */
export function useOnResubscribe(run: () => void): void {
  const { resubscriptions } = useGraphqlConnectionState();
  const seen = useRef(resubscriptions);
  const latest = useRef(run);
  useEffect(() => {
    latest.current = run;
  });
  useEffect(() => {
    if (seen.current === resubscriptions) return;
    seen.current = resubscriptions;
    latest.current();
  }, [resubscriptions]);
}
