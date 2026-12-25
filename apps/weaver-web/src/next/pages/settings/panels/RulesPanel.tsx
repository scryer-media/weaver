// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { useLocation, useNavigate, useSearchParams } from "react-router";
import { leaveLayers } from "@/lib/android-back";
import { useTranslate } from "@/lib/context/translate-context";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import { SecondaryButton } from "@/next/components/controls";
import { PanelTabs } from "@/next/components/panel-tabs";
import { onTv } from "@/next/components/tv-frame";
import { leaveFromFocus, useReturnToRow } from "@/next/components/tv-page";
import {
  rulesPlace,
  rulesQuery,
  type RequestFailure,
  type RuleFormParts,
  type RulesPlace,
} from "@/next/data/rules";
import type { RulesClient } from "@/next/data/rules-client";
import { useVisibleInterval } from "@/next/data/timers";
import { newDraft } from "@/next/features/rules/rule-draft";
import { templateLabel } from "@/next/features/rules/rule-names";
import { RuleEditing } from "@/next/features/rules/RuleEditing";
import { RuleActivity } from "@/next/features/rules/RuleHistory";
import { RuleEnableDialog } from "@/next/features/rules/RuleModeControl";
import { RulePage, RulesPending } from "@/next/features/rules/RulePage";
import { RulesList } from "@/next/features/rules/RulesList";
import { RuleTemplateGallery } from "@/next/features/rules/RuleTemplateGallery";
import type { RuleSummary } from "@/next/features/rules/rules-model";
import {
  failureText,
  RULES_POLL_MS,
  useJobNames,
  useRuleMode,
  useRulesClient,
  type JobNames,
} from "@/next/features/rules/use-rules";
import { testIds } from "@/next/testids";
import {
  PanelControls,
  SettingsBlocks,
  usePanelStatus,
  useSettingsPanelActive,
} from "../framework";

/** Every rule, in the order they run, and what all of them did. */
function RulesHome({
  api,
  names,
  parts,
  actions,
  created,
  go,
}: {
  api: RulesClient;
  names: JobNames;
  /** Names the script jobs of the log; null while they are read. */
  parts: RuleFormParts | null;
  /** Whether the log shows, rather than the list. */
  actions: boolean;
  /** The rule come back from, when it was created since the list showed. */
  created: number | null;
  go: (place: RulesPlace) => void;
}) {
  const t = useTranslate();
  const [rules, setRules] = useState<RuleSummary[] | null>(null);
  const [unread, setUnread] = useState<RequestFailure | null>(null);
  const [failure, setFailure] = useState<RequestFailure | null>(null);
  const [deleting, setDeleting] = useState<RuleSummary | null>(null);
  const [busy, setBusy] = useState(false);
  // A read sent before a change was answered must not undo it on screen.
  const asked = useRef(0);

  const refresh = async () => {
    const mine = ++asked.current;
    const answer = await api.rules();
    if (mine !== asked.current) {
      return;
    }
    if (answer.ok) {
      setRules(answer.value);
      setUnread(null);
    } else {
      setUnread(answer.failure);
    }
  };
  const change = (next: (held: RuleSummary[]) => RuleSummary[]) => {
    asked.current += 1;
    setRules((held) => (held === null ? null : next(held)));
    setFailure(null);
  };
  const first = useRef(refresh);
  useEffect(() => {
    void first.current();
    return () => {
      asked.current += 1;
    };
  }, []);
  // A panel mounted to answer the search is read once.
  const active = useSettingsPanelActive();
  useVisibleInterval(() => void refresh(), active ? RULES_POLL_MS : null);

  const ruleMode = useRuleMode({
    api,
    requests: api.rowMode,
    onRule: (rule) =>
      change((held) =>
        held.map((entry) => (entry.id === rule.id ? rule : entry)),
      ),
    onFailure: setFailure,
  });
  const move = async (id: number, position: number) => {
    setBusy(true);
    const answer = await api.move(id, position);
    setBusy(false);
    if (answer.ok) {
      change(() => answer.value);
    } else {
      setFailure(answer.failure);
    }
  };
  const remove = async (rule: RuleSummary) => {
    setBusy(true);
    const answer = await api.remove(rule.id);
    setBusy(false);
    setDeleting(null);
    // One that is gone already is gone all the same.
    if (answer.ok || answer.failure.kind === "GONE") {
      change((held) => held.filter((entry) => entry.id !== rule.id));
    } else {
      setFailure(answer.failure);
    }
  };

  // Back on the TV returns to what the list was left by, or to the rule made.
  useReturnToRow(
    rules !== null && !actions,
    created === null ? null : testIds.row("rules", String(created)),
  );

  const shown = failure ?? unread;
  usePanelStatus(shown === null ? null : failureText(t, shown), shown !== null);

  if (rules === null && unread !== null) {
    return <RulesPending failure={unread} onRetry={() => void refresh()} />;
  }
  return (
    <>
      <PanelTabs
        tabs={[
          { id: "list", label: t("next.settings.panel.rules") },
          { id: "actions", label: t("next.rules.tab.actions") },
        ]}
        active={actions ? "actions" : "list"}
        onSelect={(tab) => go({ kind: tab === "actions" ? "actions" : "list" })}
        testId="rules"
      />
      {actions && parts !== null && rules !== null ? (
        <RuleActivity
          api={api}
          ruleId={null}
          names={names}
          scriptJobs={parts.scriptJobs}
          ruleName={(id) => rules.find((rule) => rule.id === id)?.name ?? null}
          onOpenRule={(id) => go({ kind: "rule", id, tab: "rule" })}
        />
      ) : (
        <SettingsBlocks
          loading={actions || rules === null}
          blocks={[
            {
              kind: "custom",
              id: "rules",
              title: t("next.settings.panel.rules"),
              searchText: (rules ?? []).map((rule) => rule.name).join(" "),
              body: (
                <RulesList
                  rules={rules ?? []}
                  onOpen={(id) => go({ kind: "rule", id, tab: "rule" })}
                  onCreate={() => go({ kind: "start" })}
                  onMove={(id, position) => void move(id, position)}
                  onMode={(id, mode) => void ruleMode.choose(id, mode)}
                  onDelete={setDeleting}
                  disabled={busy || ruleMode.busy}
                />
              ),
            },
          ]}
        />
      )}
      <RuleEnableDialog
        counts={ruleMode.enabling?.counts ?? null}
        problem={
          ruleMode.enabling?.problem == null
            ? null
            : failureText(t, ruleMode.enabling.problem)
        }
        busy={ruleMode.busy}
        onConfirm={() => void ruleMode.confirm()}
        onCancel={ruleMode.cancel}
      />
      <ConfirmDialog
        testId={testIds.dialog("rule-delete")}
        open={deleting !== null}
        title={t("next.rules.delete")}
        body={deleting?.name ?? ""}
        confirmLabel={t("action.delete")}
        busy={busy}
        onConfirm={() => {
          if (deleting !== null) {
            void remove(deleting);
          }
        }}
        onDismiss={() => setDeleting(null)}
      />
    </>
  );
}

function BackToRules({ onClick }: { onClick: () => void }) {
  const t = useTranslate();
  return (
    <PanelControls>
      <SecondaryButton
        icon="back"
        onClick={onClick}
        testId={testIds.field("rules-back")}
      >
        {t("next.settings.panel.rules")}
      </SecondaryButton>
    </PanelControls>
  );
}

/** What the address names. */
function RulesView({
  place,
  created,
  go,
  onCreated,
}: {
  place: RulesPlace;
  created: number | null;
  go: (place: RulesPlace) => void;
  onCreated: (id: number) => void;
}) {
  const t = useTranslate();
  const api = useRulesClient();
  const names = useJobNames(api);
  const [parts, setParts] = useState<RuleFormParts | null>(null);
  const [failure, setFailure] = useState<RequestFailure | null>(null);
  const [attempt, setAttempt] = useState(0);

  const wanted = place.kind !== "list" && parts === null;
  useEffect(() => {
    if (!wanted) {
      return;
    }
    let stands = true;
    void api.formParts().then((answer) => {
      if (!stands) {
        return;
      }
      if (answer.ok) {
        setParts(answer.value);
      } else {
        setFailure(answer.failure);
      }
    });
    return () => {
      stands = false;
    };
  }, [api, attempt, wanted]);

  if (place.kind === "list" || (place.kind === "actions" && failure === null)) {
    return (
      <RulesHome
        api={api}
        names={names}
        parts={parts}
        actions={place.kind === "actions"}
        created={created}
        go={go}
      />
    );
  }
  if (parts === null) {
    return (
      <RulesPending
        failure={failure}
        onRetry={() => {
          setFailure(null);
          setAttempt((count) => count + 1);
        }}
      />
    );
  }
  switch (place.kind) {
    case "actions":
      return null;
    case "start":
      return (
        <SettingsBlocks
          blocks={[
            {
              kind: "custom",
              id: "rule-start",
              title: t("next.rules.list.add"),
              searchText: "",
              touchCards: true,
              body: (
                <RuleTemplateGallery
                  templates={parts.templates}
                  onPick={(template) => go({ kind: "new", template })}
                  onBlank={() => go({ kind: "new", template: null })}
                />
              ),
            },
          ]}
        />
      );
    case "new": {
      const template =
        parts.templates.find(({ id }) => id === place.template) ?? null;
      const start = newDraft(
        template === null ? "" : templateLabel(t, template.id),
        template?.model ?? null,
      );
      return (
        <RuleEditing
          key={place.template ?? ""}
          api={api}
          parts={parts}
          stored={null}
          start={start}
          noForm={null}
          standing={null}
          shown
          onStanding={() => {}}
          onCreated={({ id }) => onCreated(id)}
          onRefresh={() => {}}
          onReload={() => {}}
        />
      );
    }
    case "rule":
      return (
        <RulePage
          key={place.id}
          api={api}
          id={place.id}
          tab={place.tab}
          parts={parts}
          names={names}
          justCreated={created === place.id}
          onTab={(tab) => go({ kind: "rule", id: place.id, tab })}
        />
      );
    default: {
      const unhandled: never = place;
      return unhandled;
    }
  }
}

/** Whether `to` is another tab of the page `from` is on. */
function isTabBeside(from: RulesPlace, to: RulesPlace): boolean {
  switch (to.kind) {
    case "list":
      return from.kind === "actions";
    case "actions":
      return from.kind === "list";
    case "rule":
      return from.kind === "rule" && from.id === to.id;
    case "start":
    case "new":
      return false;
    default: {
      const unhandled: never = to;
      return unhandled;
    }
  }
}

/** Marks the entry of a new rule in the history that has its templates below it. */
const OVER_TEMPLATES = "overTemplates";

/** Rules: what they do to downloads, and when. The address says what is open. */
export function RulesPanel() {
  const active = useSettingsPanelActive();
  const [query, setQuery] = useSearchParams();
  const { state } = useLocation();
  const navigate = useNavigate();
  // A rule just saved, until another page is opened. It shows while its page
  // takes the place of the templates and of its form in the history, so that
  // BACK goes to the list, and to its line there.
  const [created, setCreated] = useState<number | null>(null);
  // A panel mounted to answer the search has no say over the address.
  const address: RulesPlace = active ? rulesPlace(query) : { kind: "list" };
  const place: RulesPlace =
    created !== null && (address.kind === "new" || address.kind === "start")
      ? { kind: "rule", id: created, tab: "rule" }
      : address;
  const go = (next: RulesPlace) => {
    // BACK on a TV leaves the page the tabs are on, whichever of them is open.
    const replace = onTv() && isTabBeside(place, next);
    if (!replace) {
      leaveFromFocus();
      setCreated(null);
    }
    setQuery(rulesQuery(next), {
      replace,
      state: address.kind === "start" ? OVER_TEMPLATES : null,
    });
  };
  const showCreated = (id: number) => {
    setCreated(id);
    if (state !== OVER_TEMPLATES) {
      setQuery(rulesQuery({ kind: "rule", id, tab: "rule" }), {
        replace: true,
      });
      return;
    }
    leaveLayers(() => void navigate(-1));
  };
  const landed = created !== null && address.kind === "start";
  useEffect(() => {
    if (landed)
      setQuery(rulesQuery({ kind: "rule", id: created, tab: "rule" }), {
        replace: true,
      });
  }, [created, landed, setQuery]);
  return (
    <>
      {place.kind === "list" || place.kind === "actions" || onTv() ? null : (
        <BackToRules onClick={() => go({ kind: "list" })} />
      )}
      <RulesView
        place={place}
        created={created}
        go={go}
        onCreated={showCreated}
      />
    </>
  );
}
