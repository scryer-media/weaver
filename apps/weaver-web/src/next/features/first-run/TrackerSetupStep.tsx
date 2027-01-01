// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useQuery } from "urql";
import { FIRST_RUN_TRACKERS_QUERY } from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { patternsOf } from "@/lib/tracker-hosts";
import { firstRunIds } from "@/next/testids";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import {
  routeThrough,
  type ChosenConnection,
  type ConnectionChoice,
} from "../../data/first-run-routes";
import { FieldRows } from "../../pages/settings/framework";
import { seedingFields } from "../../pages/settings/seeding";
import { saveRoute, useNetworkingAction } from "../networking/save-route";
import {
  HostPicker,
  NEW_TRACKER_RULE,
  hostsSummary,
  useSaveTrackerRule,
  withHosts,
  type SavedTrackerRule,
  type TrackerRuleForm,
} from "../torrents/tracker-rules";
import { ErrorLine, FormField, StepBody } from "../FirstRunStepParts";
import { ConnectionSelect } from "./ConnectionSelect";
import { SavedList, SavedRow } from "./SavedList";

/** A private tracker finds peers through its own announces alone. */
const PRIVATE_TRACKER: TrackerRuleForm = {
  ...NEW_TRACKER_RULE,
  dht: false,
  pex: false,
  lsd: false,
};

const SEEDING_PREFIX = "first-run-tracker";
const DIRECT: ChosenConnection = { kind: "DIRECT" };

/** Adds private trackers one at a time, each saved as a tracker rule. */
export function TrackerSetupStep({
  onBack,
  onContinue,
}: {
  onBack: () => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  const action = useNetworkingAction();
  const saveRule = useSaveTrackerRule();
  const [{ data, error: readError }] = useQuery<{
    trackerRules: SavedTrackerRule[];
    trackerHosts: string[];
    proxyProfiles: ConnectionChoice[];
  }>({ query: FIRST_RUN_TRACKERS_QUERY, requestPolicy: "network-only" });
  // Every save answers with all the rules, which replace the ones first read.
  const [saved, setSaved] = useState<SavedTrackerRule[] | null>(null);
  const [form, setForm] = useState(PRIVATE_TRACKER);
  const [connection, setConnection] = useState<ChosenConnection>(DIRECT);
  // The rule a save made before its route was refused, so trying again keeps to it.
  const [ruleId, setRuleId] = useState<number | null>(null);
  const [adding, setAdding] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const rules = saved ?? data?.trackerRules ?? [];
  const proxies = data?.proxyProfiles ?? [];
  const loaded = data !== undefined;
  const editing = loaded && (rules.length === 0 || adding);

  const reset = () => {
    setForm(PRIVATE_TRACKER);
    setConnection(DIRECT);
    setRuleId(null);
    setAdding(false);
    setError(null);
  };

  /**
   * The route is saved before the rule is told to use it, so the tracker's
   * torrents never leave on a route of the rule's that nobody chose.
   */
  const store = async (): Promise<string | null> => {
    const made = await saveRule(ruleId, { ...form, torrentRoute: false });
    if (made.kind === "refused") {
      return made.message;
    }
    const before = new Set(rules.map(({ id }) => id));
    const id = ruleId ?? made.rules.find((rule) => !before.has(rule.id))?.id;
    setSaved(made.rules);
    if (connection.kind === "DIRECT") {
      return null;
    }
    if (id === undefined) {
      return t("next.torrents.saveFailed");
    }
    setRuleId(id);
    const refused = await saveRoute(
      action,
      { kind: "TORRENT_TRACKER", id },
      routeThrough(connection, null),
    );
    if (refused !== null) {
      return refused;
    }
    const routed = await saveRule(id, { ...form, torrentRoute: true });
    if (routed.kind === "refused") {
      return routed.message;
    }
    setSaved(routed.rules);
    return null;
  };

  const add = async () => {
    setBusy(true);
    setError(null);
    // Held open while it saves: the rule is listed before its route is.
    setAdding(true);
    const failure = await store();
    setBusy(false);
    if (failure === null) {
      reset();
    } else {
      setError(failure);
    }
  };

  const goals = seedingFields(
    t,
    form.seeding,
    (seeding) => setForm((current) => ({ ...current, seeding })),
    { inherits: true, idPrefix: SEEDING_PREFIX },
  ).filter(
    ({ id }) =>
      id === `${SEEDING_PREFIX}-ratioGoal` ||
      id === `${SEEDING_PREFIX}-seedTimeGoalMinutes`,
  );

  return (
    <StepBody
      title={t("next.firstRun.trackers.title")}
      footer={
        <>
          {editing && rules.length > 0 ? (
            <SecondaryButton
              onClick={reset}
              disabled={busy}
              testId={firstRunIds.trackerCancel}
            >
              {t("action.cancel")}
            </SecondaryButton>
          ) : (
            <SecondaryButton
              onClick={onBack}
              disabled={busy}
              testId={firstRunIds.trackerBack}
            >
              {t("next.firstRun.back")}
            </SecondaryButton>
          )}
          {editing ? (
            <>
              {rules.length > 0 ? null : (
                <SecondaryButton
                  onClick={onContinue}
                  disabled={busy}
                  className="ml-auto"
                  testId={firstRunIds.trackerSkip}
                >
                  {t("next.firstRun.skip")}
                </SecondaryButton>
              )}
              <PrimaryButton
                icon="add"
                onClick={() => void add()}
                disabled={busy || form.hostPatterns.length === 0}
                // Beside Skip at the right, as on every step that has one.
                className={rules.length > 0 ? "ml-auto" : undefined}
                testId={firstRunIds.trackerSave}
              >
                {busy
                  ? t("next.firstRun.saving")
                  : t("next.torrents.trackerRuleAdd")}
              </PrimaryButton>
            </>
          ) : (
            <>
              <SecondaryButton
                icon="add"
                onClick={() => setAdding(true)}
                disabled={!loaded}
                testId={firstRunIds.trackerAddAnother}
              >
                {t("next.firstRun.addAnother")}
              </SecondaryButton>
              <PrimaryButton
                onClick={onContinue}
                className="ml-auto"
                testId={firstRunIds.trackerContinue}
              >
                {t("next.firstRun.continue")}
              </PrimaryButton>
            </>
          )}
        </>
      }
    >
      {rules.length > 0 ? (
        <SavedList>
          {rules.map((rule) => (
            <SavedRow
              key={rule.id}
              name={rule.name}
              detail={hostsSummary(t, rule.hostPatterns)}
              testId={firstRunIds.tracker(rule.id)}
            />
          ))}
        </SavedList>
      ) : null}
      {editing ? (
        <fieldset disabled={busy} className="flex min-w-0 flex-col gap-5">
          <FormField label={t("next.torrentDash.tracker")}>
            <HostPicker
              t={t}
              value={form.hostPatterns}
              known={patternsOf(data.trackerHosts)}
              locked={[]}
              lockedBy={null}
              onChange={(hostPatterns) =>
                setForm((current) => withHosts(current, hostPatterns))
              }
            />
          </FormField>
          {/* The rows bring the settings page's own side padding. */}
          <div className="-mx-4 flex flex-col border-t border-wv-hairline sm:-mx-6">
            <FieldRows
              fields={[
                ...goals,
                {
                  id: `${SEEDING_PREFIX}-neverPause`,
                  label: t("next.torrents.trackerRuleNeverPause"),
                  control: {
                    kind: "toggle",
                    value: form.neverPause,
                    onChange: (neverPause) =>
                      setForm((current) => ({ ...current, neverPause })),
                  },
                },
              ]}
            />
          </div>
          {proxies.some(({ enabled }) => enabled) ? (
            <FormField label={t("next.torrent.route")}>
              <ConnectionSelect
                label={t("next.torrent.route")}
                none={t("next.networking.defaultTorrent")}
                value={connection}
                proxies={proxies}
                kind="TORRENT_TRACKER"
                disabled={busy}
                onChange={setConnection}
                testId={firstRunIds.trackerRoute}
              />
            </FormField>
          ) : null}
        </fieldset>
      ) : null}
      {readError ? <ErrorLine>{readError.message}</ErrorLine> : null}
      {error ? <ErrorLine>{error}</ErrorLine> : null}
    </StepBody>
  );
}
