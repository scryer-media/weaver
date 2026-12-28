// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useQuery } from "urql";
import { FIRST_RUN_ROUTES_QUERY } from "@/graphql/networking";
import { useTranslate } from "@/lib/context/translate-context";
import { isTorrentConsumer, type ProxyPool } from "@/lib/networking";
import type { ProxyProfile } from "@/lib/proxies";
import { refusalMessage } from "@/lib/refusal";
import { firstRunIds } from "@/next/testids";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import {
  changedRoute,
  connectionOf,
  type ConnectionChoice,
  type RouteChoice,
} from "../../data/first-run-routes";
import { routeRows, type Interests } from "../../data/first-run-steps";
import { consumerName, type Consumer } from "../networking/data";
import { useRouteDnsProfiles } from "../networking/dns-choices";
import {
  RouteDnsProblem,
  RouteDnsSelect,
  routeDnsProblem,
  routeDnsProfileId,
  type RouteDnsKnown,
} from "../networking/RouteDns";
import { saveRoute, useNetworkingAction } from "../networking/save-route";
import { ErrorLine, FormField, StepBody } from "../FirstRunStepParts";
import { ConnectionSelect } from "./ConnectionSelect";
import { DnsProfiles } from "./DnsProfiles";

interface RoutesStepProps {
  interests: Interests;
  onBack: () => void;
  onContinue: () => void;
}

/** Chooses the saved connection each kind of traffic leaves on, and what it resolves names with. */
export function NetworkRoutesStep(props: RoutesStepProps) {
  return (
    <DnsProfiles>
      <RoutesForm {...props} />
    </DnsProfiles>
  );
}

function RoutesForm({ interests, onBack, onContinue }: RoutesStepProps) {
  const t = useTranslate();
  const action = useNetworkingAction();
  const [{ data, error }] = useQuery<{
    networkFlow: { consumers: Consumer[] };
    proxyProfiles: (ConnectionChoice & Pick<ProxyProfile, "dnsServers">)[];
    proxyPools: Pick<ProxyPool, "id" | "kind" | "memberIds">[];
  }>({ query: FIRST_RUN_ROUTES_QUERY, requestPolicy: "network-only" });
  // Only what was changed here, by the consumer's key; the rest stays as saved.
  const [chosen, setChosen] = useState<Readonly<Record<string, RouteChoice>>>(
    {},
  );
  const dnsProfiles = useRouteDnsProfiles();
  const [saving, setSaving] = useState(false);
  const [failures, setFailures] = useState<string[]>([]);

  const proxies = data?.proxyProfiles ?? [];
  const rows = routeRows(
    { proxies, consumers: data?.networkFlow.consumers ?? [] },
    interests,
  ).map((row) => {
    const choice = chosen[row.key] ?? {};
    const known: RouteDnsKnown = {
      profiles: proxies,
      pools: data?.proxyPools ?? [],
      torrent: isTorrentConsumer(row.kind),
    };
    // Null where nothing was changed: it is neither checked nor saved.
    const route = changedRoute(row.route, choice);
    return {
      row,
      choice,
      known,
      route,
      dnsProblem:
        route === null ? null : routeDnsProblem(route, dnsProfiles, known),
    };
  });
  const choose = (key: string, choice: RouteChoice) =>
    setChosen((current) => ({
      ...current,
      [key]: { ...current[key], ...choice },
    }));

  const save = async () => {
    setSaving(true);
    setFailures([]);
    const failed: string[] = [];
    for (const { row, route } of rows) {
      if (route === null) {
        continue;
      }
      const failure = await saveRoute(action, row, route);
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
            disabled={
              saving ||
              (data === undefined && error === undefined) ||
              rows.some(({ dnsProblem }) => dnsProblem !== null)
            }
            className="ml-auto"
            testId={firstRunIds.routesContinue}
          >
            {saving ? t("next.firstRun.saving") : t("next.firstRun.continue")}
          </PrimaryButton>
        </>
      }
    >
      {rows.map(({ row, choice, known, route, dnsProblem }) => {
        const name = consumerName(t, row.key, row.name);
        const dnsLabel = t("next.dns.routeProfile");
        return (
          <div key={row.key} className="flex min-w-0 flex-col gap-2">
            <div className="flex min-w-0 flex-wrap items-end gap-3">
              <FormField label={name} className="flex-[2_1_240px]">
                <ConnectionSelect
                  label={name}
                  none={t("next.networking.route.direct")}
                  value={choice.connection ?? connectionOf(row.route)}
                  proxies={proxies}
                  torrent={row.kind === "TORRENT_DEFAULT"}
                  disabled={saving}
                  onChange={(connection) => choose(row.key, { connection })}
                  testId={firstRunIds.route(row.key)}
                />
              </FormField>
              {dnsProfiles ? (
                <FormField label={dnsLabel} className="flex-[1_1_160px]">
                  <RouteDnsSelect
                    label={`${name} · ${dnsLabel}`}
                    value={choice.dnsProfileId ?? routeDnsProfileId(row.route)}
                    dnsProfiles={dnsProfiles}
                    disabled={saving}
                    onChange={(dnsProfileId) =>
                      choose(row.key, { dnsProfileId })
                    }
                    testId={firstRunIds.routeDns(row.key)}
                  />
                </FormField>
              ) : null}
            </div>
            {route === null ? null : (
              <RouteDnsProblem
                problem={dnsProblem}
                route={route}
                known={known}
                testId={firstRunIds.routeDnsProblem(row.key)}
              />
            )}
          </div>
        );
      })}
      {error ? <ErrorLine>{refusalMessage(t, error)}</ErrorLine> : null}
      {failures.map((failure) => (
        <ErrorLine key={failure}>{failure}</ErrorLine>
      ))}
    </StepBody>
  );
}
