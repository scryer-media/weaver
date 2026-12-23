// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useClient } from "urql";
import type { Translate } from "@/lib/context/translate-context";
import { refusalMessage } from "@/lib/refusal";
import {
  countsMoved,
  withNextPage,
  type Answer,
  type CountedMatches,
  type Page,
  type RequestFailure,
} from "@/next/data/rules";
import {
  createRulesClient,
  type RuleModeRequests,
  type RulesClient,
} from "@/next/data/rules-client";
import { useVisibleInterval } from "@/next/data/timers";
import type { RuleMode } from "./rules-model";

/** How often a page of rules is read again while it shows. */
export const RULES_POLL_MS = 15_000;

export function useRulesClient(): RulesClient {
  const client = useClient();
  return useMemo(() => createRulesClient(client), [client]);
}

export function failureText(t: Translate, failure: RequestFailure): string {
  switch (failure.kind) {
    case "ERROR":
      return refusalMessage(t, failure.error);
    case "GONE":
      return t("next.rules.gone");
    case "UNREADABLE":
      return t("next.rules.outOfDate");
    default: {
      const unhandled: never = failure;
      return unhandled;
    }
  }
}

/** A rule about to be enabled: the dialog is open while there is one. */
export type Enabling = {
  ruleId: number;
  counts: CountedMatches;
  /** Why the last confirmation did not go through. */
  problem: RequestFailure | null;
};

/** Changes the mode of a rule, asking first when that enables it. */
export function useRuleMode<Rule>({
  api,
  requests,
  onRule,
  onFailure,
}: {
  api: RulesClient;
  requests: RuleModeRequests<Rule>;
  onRule: (rule: Rule) => void;
  onFailure: (failure: RequestFailure) => void;
}) {
  const [enabling, setEnabling] = useState<Enabling | null>(null);
  const [busy, setBusy] = useState(false);

  const choose = async (ruleId: number, mode: RuleMode) => {
    setBusy(true);
    switch (mode) {
      case "ENABLED": {
        const counts = await api.enableCounts(ruleId);
        if (counts.ok) {
          setEnabling({ ruleId, counts: counts.value, problem: null });
        } else {
          onFailure(counts.failure);
        }
        break;
      }
      case "DISABLED":
      case "DRY_RUN": {
        const changed = await requests.set(ruleId, mode);
        if (changed.ok) {
          onRule(changed.value);
        } else {
          onFailure(changed.failure);
        }
        break;
      }
      default: {
        const unhandled: never = mode;
        return unhandled;
      }
    }
    setBusy(false);
  };

  const confirm = async () => {
    if (enabling === null) {
      return;
    }
    const { ruleId } = enabling;
    setBusy(true);
    const enabled = await requests.confirm(ruleId, enabling.counts);
    if (enabled.ok) {
      setEnabling(null);
      onRule(enabled.value);
    } else {
      const problem = enabled.failure;
      const counts = countsMoved(problem)
        ? await api.enableCounts(ruleId)
        : null;
      // The dialog may have been dismissed meanwhile.
      setEnabling((open) =>
        open === null
          ? null
          : {
              ruleId,
              counts: counts?.ok ? counts.value : open.counts,
              problem: counts?.ok === false ? counts.failure : problem,
            },
      );
    }
    setBusy(false);
  };

  return { enabling, busy, choose, confirm, cancel: () => setEnabling(null) };
}

/** Most jobs named by one request. */
const NAMES_AT_ONCE = 100;

export type JobNames = {
  /** Null while it is not known, or when no job has the id. */
  of: (jobId: string) => string | null;
  want: (jobIds: readonly string[]) => void;
};

/** The names of the jobs asked for; each is asked for once. */
export function useJobNames(api: RulesClient): JobNames {
  const [names, setNames] = useState<ReadonlyMap<string, string>>(new Map());
  const asked = useRef(new Set<string>());
  const want = useCallback(
    async (jobIds: readonly string[]) => {
      const missing = [...new Set(jobIds)].filter(
        (id) => !asked.current.has(id),
      );
      missing.forEach((id) => asked.current.add(id));
      for (let at = 0; at < missing.length; at += NAMES_AT_ONCE) {
        const ids = missing.slice(at, at + NAMES_AT_ONCE);
        const answer = await api.jobNames(ids);
        if (answer.ok) {
          setNames((current) => new Map([...current, ...answer.value]));
        } else {
          ids.forEach((id) => asked.current.delete(id));
        }
      }
    },
    [api],
  );
  return useMemo(
    () => ({
      of: (jobId) => names.get(jobId) ?? null,
      want: (jobIds) => void want(jobIds),
    }),
    [names, want],
  );
}

type Read<Row, Cursor> = (
  cursor: Cursor | null,
) => Promise<Answer<Page<Row, Cursor>>>;

/**
 * The rows of a list read page by page, and read again while the page shows.
 * `again` says how what is held and a fresh read come together.
 */
export function useRows<Row, Cursor>(
  read: Read<Row, Cursor>,
  again: (
    held: Page<Row, Cursor>,
    read: Read<Row, Cursor>,
  ) => Promise<Answer<Page<Row, Cursor>>>,
) {
  const [page, setPage] = useState<Page<Row, Cursor> | null>(null);
  const [loading, setLoading] = useState(true);
  const [failure, setFailure] = useState<RequestFailure | null>(null);
  // Only the newest request may land.
  const request = useRef(0);

  const land = async (asked: Promise<Answer<Page<Row, Cursor>>>) => {
    const mine = ++request.current;
    const answer = await asked;
    if (mine !== request.current) {
      return;
    }
    setLoading(false);
    if (answer.ok) {
      setPage(answer.value);
      setFailure(null);
    } else {
      setFailure(answer.failure);
    }
  };

  const refresh = () => {
    if (page === null || !loading) {
      void land(page === null ? read(null) : again(page, read));
    }
  };
  const more = () => {
    if (page === null || page.next === null) {
      return;
    }
    setLoading(true);
    void land(
      read(page.next).then((answer) =>
        answer.ok
          ? { ok: true, value: withNextPage(page, answer.value) }
          : answer,
      ),
    );
  };

  const first = useRef(refresh);
  useEffect(() => {
    first.current();
    return () => {
      request.current += 1;
    };
  }, []);
  useVisibleInterval(refresh, RULES_POLL_MS);

  return {
    rows: page?.rows ?? [],
    hasMore: page?.next != null,
    loading,
    failure,
    more,
  };
}
