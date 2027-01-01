// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { Cell, GridHeader, GridRow } from "@/next/components/rows";
import { formatDate } from "@/next/data/format";
import { testIds } from "@/next/testids";
import { ListPlaceholder, MoreButton } from "./list-parts";
import type { RuleCandidate } from "./rules-model";

export type RuleCandidatesTableProps = {
  candidates: readonly RuleCandidate[];
  hasMore: boolean;
  onMore: () => void;
  onOpenJob: (jobId: string) => void;
  loading?: boolean;
};

const ID = "rule-candidates";
/** A phone puts the times under the name, each on a line of its own. */
const COLUMNS = {
  base: "minmax(0, 1fr) auto",
  sm: "minmax(0, 1fr) 110px 160px 160px",
};
const TIME = "col-span-2 text-wv-muted sm:col-span-1";

/** The downloads a rule matches, and when it acts on each. */
export function RuleCandidatesTable({
  candidates,
  hasMore,
  onMore,
  onOpenJob,
  loading = false,
}: RuleCandidatesTableProps) {
  const t = useTranslate();
  if (candidates.length === 0) {
    return (
      <ListPlaceholder
        id={ID}
        empty={t("next.rules.candidates.none")}
        loading={loading}
      />
    );
  }
  const firstMatch = t("next.rules.column.firstMatch");
  const due = t("next.rules.column.due");
  return (
    <div className="flex min-w-0 flex-col" aria-busy={loading}>
      <GridHeader
        columns={COLUMNS}
        className="max-sm:hidden sm:px-6"
        cells={[
          t("next.rules.column.download"),
          t("next.rules.column.state"),
          firstMatch,
          due,
        ]}
      />
      {candidates.map((candidate) => {
        const name = candidate.jobName ?? candidate.jobId;
        return (
          <GridRow
            key={candidate.jobId}
            columns={COLUMNS}
            onClick={() => onOpenJob(candidate.jobId)}
            testId={testIds.row(ID, candidate.jobId)}
            className="min-h-10 border-b border-wv-hairline px-4 py-[10px] max-sm:!gap-y-1 sm:px-6"
          >
            <Cell title={name}>{name}</Cell>
            <Cell className="text-wv-secondary">
              {t(`next.rules.candidate.${candidate.state}`)}
            </Cell>
            <Cell mono className={TIME}>
              <span className="sm:hidden">{firstMatch} </span>
              {formatDate(candidate.firstMatchAt)}
            </Cell>
            {candidate.state === "WAITING" && candidate.dueAt !== null ? (
              <Cell mono className={TIME}>
                <span className="sm:hidden">{due} </span>
                {formatDate(candidate.dueAt)}
              </Cell>
            ) : null}
          </GridRow>
        );
      })}
      {hasMore ? (
        <MoreButton id={ID} loading={loading} onMore={onMore} />
      ) : null}
    </div>
  );
}
