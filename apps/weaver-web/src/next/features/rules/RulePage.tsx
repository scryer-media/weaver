// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { EmptyState } from "@/next/components/chrome";
import { SecondaryButton } from "@/next/components/controls";
import { PanelTabs } from "@/next/components/panel-tabs";
import type {
  RequestFailure,
  RuleDetail,
  RuleFormParts,
  RuleTab,
} from "@/next/data/rules";
import type { RulesClient } from "@/next/data/rules-client";
import { useVisibleInterval } from "@/next/data/timers";
import { draftOf } from "./rule-draft";
import { noFormLabel } from "./rule-labels";
import { RuleEditing } from "./RuleEditing";
import { RuleActivity, RuleMatches } from "./RuleHistory";
import { RuleRevisions } from "./RuleRevisions";
import type { RuleStanding } from "./rules-model";
import { failureText, RULES_POLL_MS, type JobNames } from "./use-rules";

/** A page that is being read, or why it could not be. */
export function RulesPending({
  failure,
  onRetry,
}: {
  failure: RequestFailure | null;
  onRetry: () => void;
}) {
  const t = useTranslate();
  return failure === null ? (
    <EmptyState
      loading
      title={t("next.common.loading")}
      body={t("next.settings.loadingBody")}
    />
  ) : (
    <EmptyState
      title={t("next.settings.panel.rules")}
      body={failureText(t, failure)}
      action={
        <SecondaryButton icon="refresh" onClick={onRetry}>
          {t("next.networking.retry")}
        </SecondaryButton>
      }
    />
  );
}

/** One stored rule: what it says, what it matches, what it did and what it said before. */
export function RulePage({
  api,
  id,
  tab,
  parts,
  names,
  justCreated,
  onTab,
}: {
  api: RulesClient;
  id: number;
  tab: RuleTab;
  parts: RuleFormParts;
  names: JobNames;
  /** Whether the rule was saved for the first time just before. */
  justCreated: boolean;
  onTab: (tab: RuleTab) => void;
}) {
  const t = useTranslate();
  // Each read of the rule starts the editor over.
  const [detail, setDetail] = useState<{
    read: number;
    rule: RuleDetail;
  } | null>(null);
  const [standing, setStanding] = useState<RuleStanding | null>(null);
  const [failure, setFailure] = useState<RequestFailure | null>(null);
  // Only the newest answer about how the rule stands may land.
  const asked = useRef(0);

  const stand = (next: RuleStanding) => {
    asked.current += 1;
    setStanding(next);
  };
  const load = async () => {
    const mine = ++asked.current;
    setFailure(null);
    const answer = await api.rule(id);
    if (mine !== asked.current) {
      return;
    }
    if (answer.ok) {
      setDetail({ read: mine, rule: answer.value });
      setStanding(answer.value.rule);
    } else {
      setDetail(null);
      setFailure(answer.failure);
    }
  };
  const refresh = async () => {
    const mine = ++asked.current;
    const answer = await api.standing(id);
    if (mine !== asked.current) {
      return;
    }
    if (answer.ok) {
      setStanding(answer.value);
    } else if (answer.failure.kind === "GONE") {
      setDetail(null);
      setFailure(answer.failure);
    }
  };

  const first = useRef(load);
  useEffect(() => {
    void first.current();
    return () => {
      asked.current += 1;
    };
  }, []);
  useVisibleInterval(
    () => void refresh(),
    detail === null ? null : RULES_POLL_MS,
  );

  if (detail === null || standing === null) {
    return <RulesPending failure={failure} onRetry={() => void load()} />;
  }
  const { rule } = detail;
  const base = draftOf(rule);
  const aside = () => {
    switch (tab) {
      case "rule":
        return null;
      case "matches":
        return <RuleMatches api={api} ruleId={id} names={names} />;
      case "actions":
        return (
          <RuleActivity
            api={api}
            ruleId={id}
            names={names}
            scriptJobs={parts.scriptJobs}
            ruleName={() => standing.name}
            onOpenRule={() => onTab("rule")}
          />
        );
      case "revisions":
        return (
          <RuleRevisions
            key={standing.revision}
            api={api}
            ruleId={id}
            current={standing.revision}
            parts={parts}
          />
        );
      default: {
        const unhandled: never = tab;
        return unhandled;
      }
    }
  };
  return (
    <>
      <PanelTabs
        tabs={[
          { id: "rule", label: t("next.rules.column.rule") },
          {
            id: "matches",
            label: t("next.rules.list.matches"),
            count: standing.matchCount,
          },
          { id: "actions", label: t("next.rules.tab.actions") },
          { id: "revisions", label: t("next.rules.tab.revisions") },
        ]}
        active={tab}
        onSelect={onTab}
        testId="rule"
      />
      {/* The edits outlast a look at another tab. */}
      <div className={tab === "rule" ? "contents" : "hidden"}>
        <RuleEditing
          key={detail.read}
          api={api}
          parts={parts}
          stored={{ base, revision: rule.rule.revision }}
          start={base}
          noForm={
            "missing" in rule.form ? noFormLabel(t, rule.form.missing) : null
          }
          standing={standing}
          shown={tab === "rule"}
          onStanding={stand}
          onCreated={stand}
          onRefresh={() => void refresh()}
          onReload={() => void load()}
          justCreated={justCreated}
        />
      </div>
      {aside()}
    </>
  );
}
