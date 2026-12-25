// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useQuery } from "urql";
import { FIRST_RUN_ROUTES_QUERY } from "@/graphql/networking";
import { useTranslate } from "@/lib/context/translate-context";
import { firstRunIds } from "@/next/testids";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import {
  connectionOf,
  routeThrough,
  type ChosenConnection,
  type ConnectionChoice,
} from "../../data/first-run-routes";
import { routeRows, type Interests } from "../../data/first-run-steps";
import { consumerName, type Consumer } from "../networking/data";
import { saveRoute, useNetworkingAction } from "../networking/save-route";
import { ErrorLine, FormField, StepBody } from "../FirstRunStepParts";
import { ConnectionSelect } from "./ConnectionSelect";

/** Chooses the saved connection each kind of traffic leaves on. */
export function NetworkRoutesStep({
  interests,
  onBack,
  onContinue,
}: {
  interests: Interests;
  onBack: () => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  const action = useNetworkingAction();
  const [{ data, error }] = useQuery<{
    networkFlow: { consumers: Consumer[] };
    proxyProfiles: ConnectionChoice[];
  }>({ query: FIRST_RUN_ROUTES_QUERY, requestPolicy: "network-only" });
  // Only what was changed here, by the consumer's key; the rest stays as saved.
  const [chosen, setChosen] = useState<
    Readonly<Record<string, ChosenConnection>>
  >({});
  const [saving, setSaving] = useState(false);
  const [failures, setFailures] = useState<string[]>([]);

  const proxies = data?.proxyProfiles ?? [];
  const rows = routeRows(
    { proxies, consumers: data?.networkFlow.consumers ?? [] },
    interests,
  );

  const save = async () => {
    setSaving(true);
    setFailures([]);
    const failed: string[] = [];
    for (const row of rows) {
      const connection = chosen[row.key];
      if (connection === undefined) {
        continue;
      }
      const failure = await saveRoute(
        action,
        row,
        routeThrough(connection, row.route),
      );
      if (failure !== null) {
        failed.push(`${consumerName(t, row.key, row.name)}: ${failure}`);
      }
    }
    setSaving(false);
    if (failed.length > 0) {
      setFailures(failed);
      return;
    }
    onContinue();
  };

  return (
    <StepBody
      title={t("next.torrents.routes")}
      footer={
        <>
          <SecondaryButton
            onClick={onBack}
            disabled={saving}
            testId={firstRunIds.routesBack}
          >
            {t("next.firstRun.back")}
          </SecondaryButton>
          <PrimaryButton
            onClick={() => void save()}
            disabled={saving || (data === undefined && error === undefined)}
            className="ml-auto"
            testId={firstRunIds.routesContinue}
          >
            {saving ? t("next.firstRun.saving") : t("next.firstRun.continue")}
          </PrimaryButton>
        </>
      }
    >
      {rows.map((row) => {
        const name = consumerName(t, row.key, row.name);
        return (
          <FormField key={row.key} label={name}>
            <ConnectionSelect
              label={name}
              none={t("next.networking.route.direct")}
              value={chosen[row.key] ?? connectionOf(row.route)}
              proxies={proxies}
              torrent={row.kind === "TORRENT_DEFAULT"}
              disabled={saving}
              onChange={(connection) =>
                setChosen((current) => ({ ...current, [row.key]: connection }))
              }
              testId={firstRunIds.route(row.key)}
            />
          </FormField>
        );
      })}
      {error ? <ErrorLine>{error.message}</ErrorLine> : null}
      {failures.map((failure) => (
        <ErrorLine key={failure}>{failure}</ErrorLine>
      ))}
    </StepBody>
  );
}
