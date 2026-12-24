// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { DocumentNode } from "graphql";
import { gql } from "urql";

/** What a rule's row in the list shows. */
const ROW_FIELDS = `
  id
  name
  mode
  dryRunReason
  matches
  lastActionAt
  health { state failures }
  held { count }
`;

const DIAGNOSTIC_FIELDS = "code line column text";
const FAILURE_FIELDS = "kind output outputProblem sizeBytes limitBytes";
const REFUSAL_FIELDS = `
  diagnostics { ${DIAGNOSTIC_FIELDS} }
  form {
    conditions { row problem }
    outputs { row problem }
    whole
  }
`;
const MODEL_FIELDS = `
  join
  conditions { section name comparison value values }
  outputs { name value values }
`;

/** What a rule's own page shows beside its text. */
const STANDING_FIELDS = `
  id
  name
  mode
  dryRunReason
  revision
  maxActionsPerRun
  graceSeconds
  matches
  lastActionAt
  health {
    state
    failures
    diagnostics { ${DIAGNOSTIC_FIELDS} }
    failure { ${FAILURE_FIELDS} }
  }
  held { reason count }
`;

export const RULES_QUERY = gql`
  query Rules {
    rules { ${ROW_FIELDS} }
  }
`;

/** What the form is made from, read once: none of it changes while the server runs but the script jobs. */
export const RULE_FORM_QUERY = gql`
  query RuleForm {
    ruleSchema {
      fields {
        section
        name
        kind
        choices
        comparisons { comparison operand }
      }
      outputs { name kind destructive max maxItems maxBytes }
      maxConditions
      maxSetItems
      maxOperandBytes
      keptRevisions
    }
    ruleTemplates {
      id
      model { ${MODEL_FIELDS} }
    }
    scriptInstances { id name enabled trigger }
  }
`;

export const RULE_QUERY = gql`
  query Rule($id: Int!) {
    rule(id: $id) {
      rule { ${STANDING_FIELDS} }
      rego
      form {
        missing
        model { ${MODEL_FIELDS} }
      }
    }
  }
`;

/** How a rule stands, without its text. */
export const RULE_STANDING_QUERY = gql`
  query RuleStanding($id: Int!) {
    rule(id: $id) {
      rule { ${STANDING_FIELDS} }
    }
  }
`;

export const RULE_REVISION_QUERY = gql`
  query RuleRevision($id: Int!, $number: Int!) {
    rule(id: $id) {
      revision(number: $number) {
        revision
        rego
        createdAt
        form {
          missing
          model { ${MODEL_FIELDS} }
        }
      }
    }
  }
`;

export const RULE_CANDIDATES_QUERY = gql`
  query RuleCandidates($ruleId: Int!, $after: Int, $limit: Int!) {
    ruleCandidates(ruleId: $ruleId, after: $after, limit: $limit) {
      items {
        jobId
        state
        firstMatchAt
        dueAt
      }
      nextAfter
    }
  }
`;

export const RULE_ACTIONS_QUERY = gql`
  query RuleActions($ruleId: Int, $before: String, $limit: Int!) {
    ruleActions(ruleId: $ruleId, before: $before, limit: $limit) {
      items {
        id
        ruleId
        jobId
        kind
        text
        bytesPerSecond
        result
        at
      }
      nextBefore
    }
  }
`;

export const RULE_ENABLE_COUNTS_QUERY = gql`
  query RuleEnableCounts($id: Int!) {
    ruleEnableCounts(id: $id) {
      revision
      matches
      private
      shortOfGoal
    }
  }
`;

/** The names of jobs, whether they are in the queue or in history. */
export const JOB_NAMES_QUERY = gql`
  query JobNames($ids: [Int!]!, $first: Int!) {
    queueItems(filter: { itemIds: $ids }, first: $first) {
      id
      displayTitle
    }
    historyItems(filter: { itemIds: $ids }, first: $first) {
      id
      displayTitle
    }
  }
`;

export const CHECK_RULE_MUTATION = gql`
  mutation CheckRule($source: RuleSourceInput!) {
    checkRule(source: $source) {
      passed
      rego
      refusal { ${REFUSAL_FIELDS} }
    }
  }
`;

export const TRY_RULE_MUTATION = gql`
  mutation TryRule($source: RuleSourceInput!, $jobId: Int!) {
    tryRule(source: $source, jobId: $jobId) {
      outcome
      actions { kind text bytesPerSecond }
      unknownFacts { name reason }
      failure { ${FAILURE_FIELDS} }
      refusal { ${REFUSAL_FIELDS} }
    }
  }
`;

export const CREATE_RULE_MUTATION = gql`
  mutation CreateRule($input: CreateRuleInput!) {
    createRule(input: $input) {
      rule { ${STANDING_FIELDS} }
      refusal { ${REFUSAL_FIELDS} }
    }
  }
`;

export const SAVE_RULE_MUTATION = gql`
  mutation SaveRule(
    $id: Int!
    $expectedRevision: Int!
    $source: RuleSourceInput!
  ) {
    saveRule(id: $id, expectedRevision: $expectedRevision, source: $source) {
      rule { ${STANDING_FIELDS} }
      refusal { ${REFUSAL_FIELDS} }
    }
  }
`;

export const RENAME_RULE_MUTATION = gql`
  mutation RenameRule($id: Int!, $name: String!) {
    renameRule(id: $id, name: $name) { ${STANDING_FIELDS} }
  }
`;

export const SET_RULE_LIMITS_MUTATION = gql`
  mutation SetRuleLimits(
    $id: Int!
    $maxActionsPerRun: Int!
    $graceSeconds: Int!
  ) {
    setRuleLimits(
      id: $id
      maxActionsPerRun: $maxActionsPerRun
      graceSeconds: $graceSeconds
    ) { ${STANDING_FIELDS} }
  }
`;

export const MOVE_RULE_MUTATION = gql`
  mutation MoveRule($id: Int!, $position: Int!) {
    moveRule(id: $id, position: $position) { ${ROW_FIELDS} }
  }
`;

export const DELETE_RULE_MUTATION = gql`
  mutation DeleteRule($id: Int!) {
    deleteRule(id: $id)
  }
`;

/** The two mutations of a rule's mode, answering what the page that sends them shows. */
export type RuleModeDocuments = { set: DocumentNode; confirm: DocumentNode };

function modeDocuments(fields: string): RuleModeDocuments {
  return {
    set: gql`
      mutation SetRuleMode($id: Int!, $mode: RuleSettableMode!) {
        setRuleMode(id: $id, mode: $mode) { ${fields} }
      }
    `,
    confirm: gql`
      mutation ConfirmEnableRule($id: Int!, $revision: Int!, $matches: Int!) {
        confirmEnableRule(id: $id, revision: $revision, matches: $matches) {
          ${fields}
        }
      }
    `,
  };
}

export const RULE_ROW_MODE = modeDocuments(ROW_FIELDS);
export const RULE_STANDING_MODE = modeDocuments(STANDING_FIELDS);
