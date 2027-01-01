// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useMemo, useRef, useState } from "react";
import { useClient } from "urql";
import type { Translate } from "@/lib/context/translate-context";
import { refusalMessage } from "@/lib/refusal";
import {
  createRowsReader,
  NO_ROWS,
  type ReadRows,
  type ReadRowsAgain,
  type RowsShown,
} from "@/next/data/rows-reader";
import {
  countsMoved,
  type CountedMatches,
  type RequestFailure,
} from "@/next/data/rules";
import {
  createRulesClient,
  type RuleModeRequests,
  type RulesClient,
} from "@/next/data/rules-client";
import { useVisibleInterval } from "@/next/data/timers";
import { createJobNames } from "./job-names";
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

export type JobNames = {
  /** Null while it is not known, or when no job has the id. */
  of: (jobId: string) => string | null;
  want: (jobIds: readonly string[]) => void;
};

/** The names of the jobs the page asks for. */
export function useJobNames(api: RulesClient): JobNames {
  const [names, setNames] = useState<ReadonlyMap<string, string>>(new Map());
  const want = useMemo(() => createJobNames(api.jobNames, setNames), [api]);
  return useMemo(
    () => ({
      of: (jobId) => names.get(jobId) ?? null,
      want: (jobIds) => void want(jobIds),
    }),
    [names, want],
  );
}

/** The rows of a list read page by page, and read again while the page shows. */
export function useRows<Row, Cursor>(
  read: ReadRows<Row, Cursor>,
  again: ReadRowsAgain<Row, Cursor>,
) {
  const [{ held, loading, failure }, setShown] =
    useState<RowsShown<Row, Cursor>>(NO_ROWS);
  const [reader] = useState(() => createRowsReader<Row, Cursor>(setShown));
  const refresh = () => reader.refresh(read, again);

  const first = useRef(refresh);
  useEffect(() => {
    first.current();
    return () => reader.stop();
  }, [reader]);
  useVisibleInterval(refresh, RULES_POLL_MS);

  return {
    rows: held?.rows ?? [],
    hasMore: held?.next != null,
    loading,
    failure,
    more: () => reader.more(read),
  };
}
