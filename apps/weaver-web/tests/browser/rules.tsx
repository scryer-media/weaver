// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter, useLocation } from "react-router";
import { Client, Provider, fetchExchange } from "urql";
import { TranslateContext } from "@/lib/context/translate-context";
import en from "@/lib/i18n/locales/en";
import { interpolate } from "@/lib/i18n/types";
import { PasswordManagersKeptOut } from "@/lib/password-manager";
import { nextEn } from "@/next/i18n/en";
import type {
  ApiAction,
  ApiCandidate,
  ApiForm,
  ApiModel,
  ApiRefusal,
  ApiRuleStanding,
  ApiSchema,
} from "@/next/data/rules";
import { NextDataContext, type NextData } from "@/next/data/next-data";
import { RulesPanel } from "@/next/pages/settings/panels/RulesPanel";
import {
  SettingsShellProvider,
  type PanelFlags,
} from "@/next/pages/settings/framework";
import { SearchRegistry } from "@/next/pages/settings/search";
import "@/next/fonts.css";
import "@/next/theme.css";

/* ----------------------------------------------------------------- schema */

const NUMBER = [
  { comparison: "GREATER_THAN", operand: "NUMBER" },
  { comparison: "LESS_THAN", operand: "NUMBER" },
];
const schema: ApiSchema = {
  fields: [
    {
      field: "PRIVATE",
      fact: null,
      kind: "BOOL",
      choices: [],
      comparisons: [
        { comparison: "IS_TRUE", operand: "NONE" },
        { comparison: "IS_FALSE", operand: "NONE" },
      ],
    },
    {
      field: "STATE",
      fact: null,
      kind: "TEXT",
      choices: ["queued", "stalled", "seeding"],
      comparisons: [{ comparison: "IS_ONE_OF", operand: "TEXT_SET" }],
    },
    {
      field: null,
      fact: "RATIO",
      kind: "FLOAT",
      choices: [],
      comparisons: NUMBER,
    },
  ],
  outputs: [
    {
      name: "ADD_TAGS",
      kind: "TEXT_LIST",
      destructive: false,
      max: null,
      maxItems: 16,
      maxBytes: 64,
    },
    {
      name: "PAUSE",
      kind: "FLAG",
      destructive: false,
      max: null,
      maxItems: null,
      maxBytes: null,
    },
    {
      name: "SET_UPLOAD_LIMIT",
      kind: "UINT",
      destructive: false,
      max: 1_099_511_627_776,
      maxItems: null,
      maxBytes: null,
    },
  ],
  maxConditions: 32,
  maxSetItems: 64,
  maxOperandBytes: 256,
  keptRevisions: 20,
};
const tagPrivate: ApiModel = {
  join: "ALL",
  conditions: [
    {
      field: "PRIVATE",
      fact: null,
      comparison: "IS_TRUE",
      value: "",
      values: [],
    },
  ],
  outputs: [{ name: "ADD_TAGS", value: "", values: ["private"] }],
};
const pauseStalled: ApiModel = {
  join: "ALL",
  conditions: [
    {
      field: "STATE",
      fact: null,
      comparison: "IS_ONE_OF",
      value: "",
      values: ["stalled"],
    },
  ],
  outputs: [{ name: "PAUSE", value: "", values: [] }],
};
const written = (model: ApiModel) =>
  [
    "package rule",
    "",
    ...model.outputs.map(({ name }) => `${name.toLowerCase()} if {`),
    ...model.conditions.map(({ field, fact }) =>
      field === null
        ? `  input.facts.${fact?.toLowerCase()}`
        : `  input.job.${field.toLowerCase()}`,
    ),
    "}",
  ].join("\n");

/* ------------------------------------------------------------------ rules */

type Revision = { revision: number; rego: string; form: ApiForm };
type Stored = {
  row: ApiRuleStanding;
  revisions: Revision[];
  candidates: ApiCandidate[];
  counts: { matches: number; private: number; shortOfGoal: number };
};
const AT = "2026-01-02T03:04:05Z";

function row(id: number, name: string): ApiRuleStanding {
  return {
    id,
    name,
    mode: "DRY_RUN",
    dryRunReason: null,
    revision: 1,
    maxActionsPerRun: 50,
    graceSeconds: 0,
    matches: 0,
    lastActionAt: null,
    health: { state: "HEALTHY", failures: 0, diagnostics: [], failure: null },
    held: [],
  };
}
const formOf = (model: ApiModel): Revision => ({
  revision: 1,
  rego: written(model),
  form: { model, missing: null },
});
const candidates = (count: number): ApiCandidate[] =>
  Array.from({ length: count }, (_, index) => ({
    jobId: index + 1,
    state: "MATCHED",
    firstMatchAt: AT,
    dueAt: null,
  }));

const rules: Stored[] = [
  {
    row: { ...row(1, "Pause stalled downloads"), matches: 60 },
    revisions: [formOf(pauseStalled)],
    candidates: candidates(60),
    counts: { matches: 60, private: 0, shortOfGoal: 0 },
  },
  {
    row: {
      ...row(2, "By hand"),
      mode: "ENABLED",
      revision: 2,
      matches: 3,
      lastActionAt: AT,
      health: {
        state: "FAILING",
        failures: 2,
        diagnostics: [],
        failure: {
          kind: "OUTPUT",
          output: "SET_UPLOAD_LIMIT",
          outputProblem: "TOO_LARGE",
          sizeBytes: null,
          limitBytes: null,
        },
      },
      held: [{ reason: "NO_TRACKER_ANSWER", count: 4 }],
    },
    revisions: [
      formOf(pauseStalled),
      {
        revision: 2,
        rego: "package rule\n\npause if input.subject.private\n",
        form: { model: null, missing: "WRITTEN_AS_TEXT" },
      },
    ],
    candidates: candidates(3),
    counts: { matches: 3, private: 1, shortOfGoal: 0 },
  },
];
let lastId = 2;
const actions: ApiAction[] = Array.from({ length: 55 }, (_, index) => ({
  id: 55 - index,
  ruleId: 2,
  jobId: 1 + (index % 3),
  kind: index === 0 ? "RUN_SCRIPT" : "SET_UPLOAD_LIMIT",
  text: index === 0 ? "31" : null,
  bytesPerSecond: index === 0 ? null : index === 1 ? 0 : 1_048_576,
  result: "APPLIED",
  at: AT,
}));

/* --------------------------------------------------------------- requests */

type Source = { model?: ApiModel; rego?: string };
type Variables = {
  id: number;
  name: string;
  mode: string;
  revision: number;
  expectedRevision: number;
  matches: number;
  number: number;
  position: number;
  ruleId: number | null;
  after: number | null;
  before: string | null;
  limit: number;
  ids: number[];
  jobId: number;
  maxActionsPerRun: number;
  graceSeconds: number;
  source: Source;
  input: {
    name: string;
    source: Source;
    maxActionsPerRun: number;
    graceSeconds: number;
  };
};
const requests: { name: string; variables: Variables }[] = [];

const refused = (code: string, params: Record<string, unknown> = {}) => ({
  data: null,
  errors: [{ message: "server words", extensions: { code, params } }],
});
const moved = (code: string, given: number, found: number) =>
  refused(code, { given, found });

/** What this server finds wrong: a line that says `broken`, or a pause as a second action. */
function refusalOf({ model, rego }: Source): ApiRefusal | null {
  if (rego !== undefined) {
    const line = rego.split("\n").findIndex((text) => text.includes("broken"));
    return line === -1
      ? null
      : {
          diagnostics: [
            {
              code: "SYNTAX",
              line: line + 1,
              column: 1,
              text: "unexpected word",
            },
          ],
          form: null,
        };
  }
  const second = model?.outputs.findIndex(
    ({ name }, index) => index > 0 && name === "PAUSE",
  );
  return second === undefined || second === -1
    ? null
    : {
        diagnostics: [],
        form: {
          conditions: [],
          outputs: [{ row: second, problem: "DUPLICATE" }],
          whole: null,
        },
      };
}
function store(rule: Stored, { model, rego }: Source, revision: number) {
  rule.revisions.push({
    revision,
    rego: model ? written(model) : (rego ?? ""),
    form: model
      ? { model, missing: null }
      : { model: null, missing: "WRITTEN_AS_TEXT" },
  });
}
const paged = <Row,>(
  rows: Row[],
  limit: number,
  cursor: (row: Row) => unknown,
) => {
  const items = rows.slice(0, limit);
  const last = items.at(-1);
  // A full page has a cursor even with nothing behind it.
  return {
    items,
    next: items.length === limit && last !== undefined ? cursor(last) : null,
  };
};

function graphql(name: string, variables: Variables) {
  requests.push(structuredClone({ name, variables }));
  const rule = rules.find((entry) => entry.row.id === variables.id);
  switch (name) {
    case "Rules":
      return { data: { rules: rules.map((entry) => entry.row) } };
    case "RuleForm":
      return {
        data: {
          ruleSchema: schema,
          ruleTemplates: [
            { id: "TAG_PRIVATE", model: tagPrivate },
            { id: "PAUSE_STALLED", model: pauseStalled },
          ],
          scriptInstances: [
            { id: "31", name: "Notify", enabled: true, trigger: "RULE" },
            { id: "32", name: "Unpack", enabled: true, trigger: "QUEUE" },
          ],
        },
      };
    case "Rule":
    case "RuleStanding":
      return {
        data: {
          rule: rule ? { rule: rule.row, ...rule.revisions.at(-1) } : null,
        },
      };
    case "RuleRevision": {
      const revision = rule?.revisions.find(
        (entry) => entry.revision === variables.number,
      );
      return {
        data: {
          rule: rule
            ? { revision: revision ? { ...revision, createdAt: AT } : null }
            : null,
        },
      };
    }
    case "RuleCandidates": {
      const from = rules.find((entry) => entry.row.id === variables.ruleId);
      const { items, next } = paged(
        (from?.candidates ?? []).filter(
          (entry) => entry.jobId > (variables.after ?? 0),
        ),
        variables.limit,
        (entry) => entry.jobId,
      );
      return { data: { ruleCandidates: { items, nextAfter: next } } };
    }
    case "RuleActions": {
      const { items, next } = paged(
        actions.filter(
          (entry) =>
            (variables.ruleId ?? entry.ruleId) === entry.ruleId &&
            entry.id < Number(variables.before ?? Infinity),
        ),
        variables.limit,
        (entry) => String(entry.id),
      );
      return { data: { ruleActions: { items, nextBefore: next } } };
    }
    case "JobNames":
      return {
        data: {
          queueItems: variables.ids
            .filter((id) => id === 1)
            .map((id) => ({ id, displayTitle: "First download" })),
          historyItems: variables.ids
            .filter((id) => id === 2)
            .map((id) => ({ id, displayTitle: "Second download" })),
        },
      };
    case "RuleEnableCounts":
      return rule
        ? {
            data: {
              ruleEnableCounts: { revision: rule.row.revision, ...rule.counts },
            },
          }
        : refused("NOT_FOUND");
    case "CheckRule": {
      const { source } = variables;
      const refusal = refusalOf(source);
      return {
        data: {
          checkRule: {
            passed: refusal === null,
            rego:
              source.rego ?? (refusal === null ? written(source.model!) : null),
            refusal,
          },
        },
      };
    }
    case "TryRule": {
      const refusal = refusalOf(variables.source);
      const outcome =
        refusal !== null
          ? "REFUSED"
          : variables.jobId === 1
            ? "DECIDED"
            : "NO_SUCH_JOB";
      return {
        data: {
          tryRule: {
            outcome,
            actions:
              outcome === "DECIDED"
                ? [{ kind: "ADD_TAG", text: "private", bytesPerSecond: null }]
                : [],
            unknownFacts: [],
            failure: null,
            refusal,
          },
        },
      };
    }
    case "CreateRule": {
      const { input } = variables;
      if (rules.some((entry) => entry.row.name === input.name)) {
        return refused("RULE_NAME_TAKEN");
      }
      const refusal = refusalOf(input.source);
      if (refusal !== null) {
        return { data: { createRule: { rule: null, refusal } } };
      }
      const created: Stored = {
        row: {
          ...row(++lastId, input.name),
          maxActionsPerRun: input.maxActionsPerRun,
          graceSeconds: input.graceSeconds,
          matches: 5,
        },
        revisions: [],
        candidates: candidates(5),
        counts: { matches: 5, private: 5, shortOfGoal: 2 },
      };
      store(created, input.source, 1);
      rules.push(created);
      return { data: { createRule: { rule: created.row, refusal: null } } };
    }
    case "MoveRule": {
      if (!rule) return refused("NOT_FOUND");
      rules.splice(rules.indexOf(rule), 1);
      rules.splice(variables.position, 0, rule);
      return { data: { moveRule: rules.map((entry) => entry.row) } };
    }
    case "DeleteRule": {
      if (!rule) return refused("NOT_FOUND");
      rules.splice(rules.indexOf(rule), 1);
      return { data: { deleteRule: true } };
    }
  }
  if (!rule) return refused("NOT_FOUND");
  switch (name) {
    case "SaveRule": {
      const { expectedRevision, source } = variables;
      if (expectedRevision !== rule.row.revision) {
        return moved(
          "RULE_REVISION_MOVED",
          expectedRevision,
          rule.row.revision,
        );
      }
      const refusal = refusalOf(source);
      if (refusal !== null) {
        return { data: { saveRule: { rule: null, refusal } } };
      }
      rule.row.revision += 1;
      if (rule.row.mode === "ENABLED") {
        rule.row.mode = "DRY_RUN";
        rule.row.dryRunReason = "EDITED";
      }
      store(rule, source, rule.row.revision);
      return { data: { saveRule: { rule: rule.row, refusal: null } } };
    }
    case "RenameRule":
      rule.row.name = variables.name;
      return { data: { renameRule: rule.row } };
    case "SetRuleLimits":
      rule.row.maxActionsPerRun = variables.maxActionsPerRun;
      return { data: { setRuleLimits: rule.row } };
    case "SetRuleMode":
      rule.row.mode = variables.mode;
      rule.row.dryRunReason = null;
      return { data: { setRuleMode: rule.row } };
    case "ConfirmEnableRule":
      if (variables.revision !== rule.row.revision) {
        return moved(
          "RULE_REVISION_MOVED",
          variables.revision,
          rule.row.revision,
        );
      }
      if (variables.matches !== rule.counts.matches) {
        return moved(
          "RULE_MATCHES_MOVED",
          variables.matches,
          rule.counts.matches,
        );
      }
      rule.row.mode = "ENABLED";
      rule.row.dryRunReason = null;
      return { data: { confirmEnableRule: rule.row } };
  }
  throw new Error(`no answer for ${name}`);
}

const fixture = {
  requests,
  /** Another page changes what a rule matches. */
  setMatches(id: number, matches: number) {
    const rule = rules.find((entry) => entry.row.id === id)!;
    rule.counts.matches = matches;
    rule.row.matches = matches;
  },
  /** Another page saves the rule. */
  saveElsewhere(id: number) {
    const rule = rules.find((entry) => entry.row.id === id)!;
    rule.row.revision += 1;
    store(rule, { model: tagPrivate }, rule.row.revision);
  },
  address: "",
};
Object.assign(window, { rulesFixture: fixture });

const client = new Client({
  url: "/graphql",
  exchanges: [fetchExchange],
  preferGetMethod: false,
});
const originalFetch = window.fetch.bind(window);
window.fetch = async (request, init) => {
  const url = new URL(String(request), document.baseURI);
  if (url.pathname !== "/graphql") return originalFetch(request, init);
  const body = JSON.parse(String(init?.body));
  return Response.json(
    structuredClone(graphql(body.operationName, body.variables)),
  );
};

/* ------------------------------------------------------------------ shell */

function Address() {
  const { pathname, search } = useLocation();
  fixture.address = `${pathname}${search}`;
  return null;
}
const dictionary: Record<string, string> = { ...en, ...nextEn };
const status = document.getElementById("status")!;
const shellActions = {
  current: null as { save: () => void; revert: () => void } | null,
};
const save = document.getElementById("save") as HTMLButtonElement;
save.addEventListener("click", () => shellActions.current?.save());
const shell = {
  search: "",
  actionsRef: shellActions,
  setFlags: (flags: PanelFlags) => {
    status.textContent = typeof flags.status === "string" ? flags.status : "";
    save.disabled = !flags.dirty || flags.busy;
  },
  controlsHost: document.getElementById("controls"),
  registry: new SearchRegistry(),
};
createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <Provider value={client}>
      <TranslateContext.Provider
        value={{
          t: (key, values) => interpolate(dictionary[key] ?? key, values),
          uiLanguage: "eng",
          selectedLanguage: { code: "eng", label: "English" },
          setLanguagePreference: () => {},
        }}
      >
        <MemoryRouter initialEntries={[`/settings/rules${location.search}`]}>
          <Address />
          <SettingsShellProvider {...shell}>
            <main className="mx-auto flex max-w-[1400px] flex-col p-8">
              <NextDataContext.Provider value={{ torrents: "on" } as NextData}>
                <PasswordManagersKeptOut value>
                  <RulesPanel />
                </PasswordManagersKeptOut>
              </NextDataContext.Provider>
            </main>
          </SettingsShellProvider>
        </MemoryRouter>
      </TranslateContext.Provider>
    </Provider>
  </StrictMode>,
);
