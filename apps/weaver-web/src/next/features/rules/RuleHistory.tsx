// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect } from "react";
import { useNavigate } from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { leaveFromFocus, useReturnToRow } from "@/next/components/tv-page";
import { readAgain, withNewest, type RequestFailure } from "@/next/data/rules";
import type { RulesClient } from "@/next/data/rules-client";
import type { ScriptJob } from "./builder-model";
import { FailureLine } from "./list-parts";
import { RuleActionsLog } from "./RuleActionsLog";
import { RuleCandidatesTable } from "./RuleCandidatesTable";
import { failureText, useRows, type JobNames } from "./use-rules";

/** Names the jobs of the rows shown. */
function useNamesOf(names: JobNames, jobIds: readonly string[]) {
  const { want } = names;
  const key = jobIds.join(" ");
  useEffect(() => {
    if (key !== "") {
      want(key.split(" "));
    }
  }, [key, want]);
}

function Failure({ failure }: { failure: RequestFailure | null }) {
  const t = useTranslate();
  return failure === null ? null : (
    <FailureLine text={failureText(t, failure)} />
  );
}

/** The jobs a rule matches now. */
export function RuleMatches({
  api,
  ruleId,
  names,
}: {
  api: RulesClient;
  ruleId: number;
  names: JobNames;
}) {
  const navigate = useNavigate();
  const { rows, hasMore, loading, failure, more } = useRows(
    (after: number | null) => api.candidates(ruleId, after),
    // A match changes state where it stands, so every row held is read again.
    (held, read) => readAgain(held.rows.length, read),
  );
  useNamesOf(
    names,
    rows.map((row) => row.jobId),
  );
  useReturnToRow(rows.length > 0);
  return (
    <>
      <Failure failure={failure} />
      {failure !== null && rows.length === 0 ? null : (
        <RuleCandidatesTable
          candidates={rows.map((row) => ({
            ...row,
            jobName: names.of(row.jobId),
          }))}
          hasMore={hasMore}
          onMore={more}
          onOpenJob={(jobId) => {
            leaveFromFocus();
            void navigate(`/jobs/${jobId}`);
          }}
          loading={loading}
        />
      )}
    </>
  );
}

/** What one rule did, or what every rule did when `ruleId` is null. */
export function RuleActivity({
  api,
  ruleId,
  names,
  scriptJobs,
  ruleName,
  onOpenRule,
}: {
  api: RulesClient;
  ruleId: number | null;
  names: JobNames;
  scriptJobs: readonly ScriptJob[];
  /** Null for a rule that is gone. */
  ruleName: (id: number) => string | null;
  onOpenRule: (id: number) => void;
}) {
  const navigate = useNavigate();
  const { rows, hasMore, loading, failure, more } = useRows(
    (before: string | null) => api.actions(ruleId, before),
    // An action never changes, so only the newest are read again.
    async (held, read) => {
      const answer = await read(null);
      return answer.ok
        ? { ok: true, value: withNewest(held, answer.value) }
        : answer;
    },
  );
  useNamesOf(
    names,
    rows.map((row) => row.jobId),
  );
  useReturnToRow(rows.length > 0);
  return (
    <>
      <Failure failure={failure} />
      {failure !== null && rows.length === 0 ? null : (
        <RuleActionsLog
          actions={rows.map((row) => ({
            ...row,
            ruleName: ruleName(row.ruleId) ?? String(row.ruleId),
            jobName: names.of(row.jobId),
          }))}
          scriptJobs={scriptJobs}
          showRule={ruleId === null}
          hasMore={hasMore}
          onMore={more}
          onOpenJob={(jobId) => {
            leaveFromFocus();
            void navigate(`/jobs/${jobId}`);
          }}
          onOpenRule={onOpenRule}
          loading={loading}
        />
      )}
    </>
  );
}
