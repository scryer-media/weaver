// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { DocumentNode } from "graphql";
import type { Client } from "urql";
import {
  CHECK_RULE_MUTATION,
  CREATE_RULE_MUTATION,
  DELETE_RULE_MUTATION,
  JOB_NAMES_QUERY,
  MOVE_RULE_MUTATION,
  RENAME_RULE_MUTATION,
  RULE_ACTIONS_QUERY,
  RULE_CANDIDATES_QUERY,
  RULE_ENABLE_COUNTS_QUERY,
  RULE_FORM_QUERY,
  RULE_QUERY,
  RULE_REVISION_QUERY,
  RULE_ROW_MODE,
  RULE_STANDING_MODE,
  RULE_STANDING_QUERY,
  RULES_QUERY,
  SAVE_RULE_MUTATION,
  SET_RULE_LIMITS_MUTATION,
  TRY_RULE_MUTATION,
  type RuleModeDocuments,
} from "../../graphql/rules.ts";
import type {
  RuleMode,
  RuleStanding,
  RuleSummary,
} from "../features/rules/rules-model.ts";
import {
  errorFailure,
  PAGE_ROWS,
  readAnswer,
  toAction,
  toCandidate,
  toCheck,
  toDetail,
  toEnableCounts,
  toFormParts,
  toRevision,
  toSaved,
  toStanding,
  toSummary,
  toTried,
  type ActionRow,
  type Answer,
  type ApiAction,
  type ApiCandidate,
  type ApiCheck,
  type ApiEnableCounts,
  type ApiRevision,
  type ApiRuleDetail,
  type ApiRuleForm,
  type ApiRuleRow,
  type ApiRuleStanding,
  type ApiSaveResult,
  type ApiTryResult,
  type CandidateRow,
  type CountedMatches,
  type Page,
  type RuleCheck,
  type RuleDetail,
  type RuleFormParts,
  type RuleRevision,
  type RuleSaved,
  type RuleSourceInput,
  type RuleTried,
} from "./rules.ts";

export type SettableMode = Exclude<RuleMode, "ENABLED">;

/** The mode changes, answering a rule as the page that makes them shows it. */
export type RuleModeRequests<Rule> = {
  set: (id: number, mode: SettableMode) => Promise<Answer<Rule>>;
  confirm: (id: number, counts: CountedMatches) => Promise<Answer<Rule>>;
};

export type NewRule = {
  name: string;
  source: RuleSourceInput;
  maxActionsPerRun: number;
  graceSeconds: number;
};

export type RulesClient = {
  rules: () => Promise<Answer<RuleSummary[]>>;
  formParts: () => Promise<Answer<RuleFormParts>>;
  rule: (id: number) => Promise<Answer<RuleDetail>>;
  standing: (id: number) => Promise<Answer<RuleStanding>>;
  /** Null for a revision that is no longer kept. */
  revision: (
    id: number,
    revision: number,
  ) => Promise<Answer<RuleRevision | null>>;
  candidates: (
    ruleId: number,
    after: number | null,
  ) => Promise<Answer<Page<CandidateRow, number>>>;
  /** What one rule did, or what all of them did. */
  actions: (
    ruleId: number | null,
    before: string | null,
  ) => Promise<Answer<Page<ActionRow, string>>>;
  enableCounts: (id: number) => Promise<Answer<CountedMatches>>;
  jobNames: (
    ids: readonly string[],
  ) => Promise<Answer<ReadonlyMap<string, string>>>;
  check: (source: RuleSourceInput) => Promise<Answer<RuleCheck>>;
  tryOn: (source: RuleSourceInput, jobId: number) => Promise<Answer<RuleTried>>;
  create: (rule: NewRule) => Promise<Answer<RuleSaved>>;
  save: (
    id: number,
    expectedRevision: number,
    source: RuleSourceInput,
  ) => Promise<Answer<RuleSaved>>;
  rename: (id: number, name: string) => Promise<Answer<RuleStanding>>;
  setLimits: (
    id: number,
    maxActionsPerRun: number,
    graceSeconds: number,
  ) => Promise<Answer<RuleStanding>>;
  move: (id: number, position: number) => Promise<Answer<RuleSummary[]>>;
  remove: (id: number) => Promise<Answer<boolean>>;
  rowMode: RuleModeRequests<RuleSummary>;
  standingMode: RuleModeRequests<RuleStanding>;
};

const GONE = { ok: false, failure: { kind: "GONE" } } as const;

/** Every request the rules pages make. Nothing is kept here. */
export function createRulesClient(
  client: Pick<Client, "query" | "mutation">,
): RulesClient {
  const query = async <Data, T>(
    document: DocumentNode,
    variables: Record<string, unknown>,
    read: (data: Data) => T,
  ): Promise<Answer<T>> => {
    const { data, error } = await client
      .query<Data>(document, variables, { requestPolicy: "network-only" })
      .toPromise();
    return error || !data
      ? {
          ok: false,
          failure: errorFailure(error ?? { message: "", graphQLErrors: [] }),
        }
      : readAnswer(() => read(data));
  };
  const mutate = async <Data, T>(
    document: DocumentNode,
    variables: Record<string, unknown>,
    read: (data: Data) => T,
  ): Promise<Answer<T>> => {
    const { data, error } = await client
      .mutation<Data>(document, variables)
      .toPromise();
    return error || !data
      ? {
          ok: false,
          failure: errorFailure(error ?? { message: "", graphQLErrors: [] }),
        }
      : readAnswer(() => read(data));
  };
  /** A read of one rule, which is gone when the answer has none. */
  const one = async <Data, T>(
    document: DocumentNode,
    variables: Record<string, unknown>,
    read: (rule: Data) => T,
  ): Promise<Answer<T>> => {
    const answer = await query<{ rule: Data | null }, { found: T } | null>(
      document,
      variables,
      ({ rule }) => (rule === null ? null : { found: read(rule) }),
    );
    if (!answer.ok) {
      return answer;
    }
    return answer.value === null
      ? GONE
      : { ok: true, value: answer.value.found };
  };
  const mode = <Api, Rule>(
    documents: RuleModeDocuments,
    read: (rule: Api) => Rule,
  ): RuleModeRequests<Rule> => ({
    set: (id, wanted) =>
      mutate<{ setRuleMode: Api }, Rule>(
        documents.set,
        { id, mode: wanted },
        (data) => read(data.setRuleMode),
      ),
    confirm: (id, { revision, matches }) =>
      mutate<{ confirmEnableRule: Api }, Rule>(
        documents.confirm,
        { id, revision, matches },
        (data) => read(data.confirmEnableRule),
      ),
  });

  return {
    rules: () =>
      query<{ rules: ApiRuleRow[] }, RuleSummary[]>(RULES_QUERY, {}, (data) =>
        data.rules.map(toSummary),
      ),
    formParts: () =>
      query<ApiRuleForm, RuleFormParts>(RULE_FORM_QUERY, {}, toFormParts),
    rule: (id) => one<ApiRuleDetail, RuleDetail>(RULE_QUERY, { id }, toDetail),
    standing: (id) =>
      one<{ rule: ApiRuleStanding }, RuleStanding>(
        RULE_STANDING_QUERY,
        { id },
        ({ rule }) => toStanding(rule),
      ),
    revision: async (id, number) => {
      const answer = await one<
        { revision: ApiRevision | null },
        { revision: RuleRevision | null }
      >(RULE_REVISION_QUERY, { id, number }, ({ revision }) => ({
        revision: revision === null ? null : toRevision(revision),
      }));
      return answer.ok ? { ok: true, value: answer.value.revision } : answer;
    },
    candidates: (ruleId, after) =>
      query<
        { ruleCandidates: { items: ApiCandidate[]; nextAfter: number | null } },
        Page<CandidateRow, number>
      >(
        RULE_CANDIDATES_QUERY,
        { ruleId, after, limit: PAGE_ROWS },
        ({ ruleCandidates }) => ({
          rows: ruleCandidates.items.map(toCandidate),
          next: ruleCandidates.nextAfter,
        }),
      ),
    actions: (ruleId, before) =>
      query<
        { ruleActions: { items: ApiAction[]; nextBefore: string | null } },
        Page<ActionRow, string>
      >(
        RULE_ACTIONS_QUERY,
        { ruleId, before, limit: PAGE_ROWS },
        ({ ruleActions }) => ({
          rows: ruleActions.items.map(toAction),
          next: ruleActions.nextBefore,
        }),
      ),
    enableCounts: (id) =>
      query<{ ruleEnableCounts: ApiEnableCounts }, CountedMatches>(
        RULE_ENABLE_COUNTS_QUERY,
        { id },
        (data) => toEnableCounts(data.ruleEnableCounts),
      ),
    jobNames: (ids) => {
      type Named = { id: number; displayTitle: string };
      return query<
        { queueItems: Named[]; historyItems: Named[] },
        ReadonlyMap<string, string>
      >(
        JOB_NAMES_QUERY,
        { ids: ids.map(Number), first: ids.length },
        ({ queueItems, historyItems }) =>
          new Map(
            [...historyItems, ...queueItems].map(({ id, displayTitle }) => [
              String(id),
              displayTitle,
            ]),
          ),
      );
    },
    check: (source) =>
      mutate<{ checkRule: ApiCheck }, RuleCheck>(
        CHECK_RULE_MUTATION,
        { source },
        (data) => toCheck(data.checkRule),
      ),
    tryOn: (source, jobId) =>
      mutate<{ tryRule: ApiTryResult }, RuleTried>(
        TRY_RULE_MUTATION,
        { source, jobId },
        (data) => toTried(data.tryRule),
      ),
    create: (input) =>
      mutate<{ createRule: ApiSaveResult }, RuleSaved>(
        CREATE_RULE_MUTATION,
        { input },
        (data) => toSaved(data.createRule),
      ),
    save: (id, expectedRevision, source) =>
      mutate<{ saveRule: ApiSaveResult }, RuleSaved>(
        SAVE_RULE_MUTATION,
        { id, expectedRevision, source },
        (data) => toSaved(data.saveRule),
      ),
    rename: (id, name) =>
      mutate<{ renameRule: ApiRuleStanding }, RuleStanding>(
        RENAME_RULE_MUTATION,
        { id, name },
        (data) => toStanding(data.renameRule),
      ),
    setLimits: (id, maxActionsPerRun, graceSeconds) =>
      mutate<{ setRuleLimits: ApiRuleStanding }, RuleStanding>(
        SET_RULE_LIMITS_MUTATION,
        { id, maxActionsPerRun, graceSeconds },
        (data) => toStanding(data.setRuleLimits),
      ),
    move: (id, position) =>
      mutate<{ moveRule: ApiRuleRow[] }, RuleSummary[]>(
        MOVE_RULE_MUTATION,
        { id, position },
        (data) => data.moveRule.map(toSummary),
      ),
    remove: (id) =>
      mutate<{ deleteRule: boolean }, boolean>(
        DELETE_RULE_MUTATION,
        { id },
        (data) => data.deleteRule,
      ),
    rowMode: mode<ApiRuleRow, RuleSummary>(RULE_ROW_MODE, toSummary),
    standingMode: mode<ApiRuleStanding, RuleStanding>(
      RULE_STANDING_MODE,
      toStanding,
    ),
  };
}
