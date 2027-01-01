// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useMemo } from "react";
import { useQuery } from "urql";
import { FLOW_DNS_QUERY } from "@/graphql/dns";
import { NETWORK_FLOW_QUERY } from "@/graphql/networking";
import { useTranslate } from "@/lib/context/translate-context";
import type { FlowDnsList, FlowDnsProfile } from "@/lib/dns";
import type { NetworkFlow as Flow } from "@/lib/networking";
import { refusalMessage } from "@/lib/refusal";
import { firstRunIds } from "@/next/testids";
import { EmptyState } from "../../components/chrome";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import { useTouchLayout } from "../../components/use-touch-layout";
import { routeRows, type RoutesFor } from "../../data/first-run-steps";
import { flowConsumers, plannedFlow } from "../networking/data";
import { NetworkFlow } from "../networking/NetworkFlow";
import { TouchFlow } from "../networking/TouchFlow";
import { ErrorLine, StepBody } from "../FirstRunStepParts";

/** Shows the routes just chosen as the networking overview draws them, with nothing to edit. */
export function NetworkOverviewStep({
  routesFor,
  onBack,
  onContinue,
}: {
  routesFor: RoutesFor;
  onBack: () => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  const touch = useTouchLayout();
  const [{ data, error }, reread] = useQuery<{ networkFlow: Flow }>({
    query: NETWORK_FLOW_QUERY,
    requestPolicy: "network-only",
  });
  const [{ data: dnsData, error: dnsError }, rereadDns] = useQuery<{
    dnsServerLists: FlowDnsList[];
    dnsProfiles: FlowDnsProfile[];
  }>({ query: FLOW_DNS_QUERY, requestPolicy: "network-only" });
  const drawn = useMemo(() => {
    if (data === undefined) return null;
    const measured = data.networkFlow;
    const profiles = measured.proxies ?? [];
    // The routes the step before this one lists, and no others.
    const consumers = [
      ...routeRows(
        {
          proxies: profiles,
          consumers: flowConsumers(measured, undefined, t),
        },
        routesFor,
      ),
    ];
    return {
      flow: plannedFlow(measured, consumers),
      egresses: measured.egresses ?? [],
      profiles,
      pools: measured.proxyPools ?? [],
      consumers,
    };
  }, [data, routesFor, t]);
  const dns = useMemo(
    () =>
      dnsData
        ? { profiles: dnsData.dnsProfiles, lists: dnsData.dnsServerLists }
        : undefined,
    [dnsData],
  );
  const loaded =
    (data !== undefined || error !== undefined) &&
    (dnsData !== undefined || dnsError !== undefined);
  const failure = error ?? dnsError;

  return (
    <StepBody
      title={t("settings.networkOverview")}
      footer={
        <>
          <SecondaryButton onClick={onBack} testId={firstRunIds.overviewBack}>
            {t("next.firstRun.back")}
          </SecondaryButton>
          <PrimaryButton
            onClick={onContinue}
            className="ml-auto"
            testId={firstRunIds.overviewContinue}
          >
            {t("next.firstRun.continue")}
          </PrimaryButton>
        </>
      }
    >
      {!loaded ? (
        <EmptyState loading title={t("next.common.loading")} />
      ) : drawn === null ? null : drawn.consumers.length === 0 ? (
        <EmptyState title={t("next.networking.flow.emptyTitle")} />
      ) : touch ? (
        <div data-testid={firstRunIds.overviewFlow} className="min-w-0">
          <TouchFlow {...drawn} dnsProfiles={dns?.profiles} summary />
        </div>
      ) : (
        // The drawing takes the card's whole width.
        <div
          data-testid={firstRunIds.overviewFlow}
          className="-mx-5 min-w-0 border-y border-wv-hairline sm:-mx-7"
        >
          <NetworkFlow {...drawn} trace fitWidth dns={dns} />
        </div>
      )}
      {failure ? (
        <div className="flex flex-wrap items-center gap-3">
          <ErrorLine>{refusalMessage(t, failure)}</ErrorLine>
          <SecondaryButton
            icon="refresh"
            onClick={() => {
              if (error) reread({ requestPolicy: "network-only" });
              if (dnsError) rereadDns({ requestPolicy: "network-only" });
            }}
            testId={firstRunIds.overviewRetry}
          >
            {t("next.networking.retry")}
          </SecondaryButton>
        </div>
      ) : null}
    </StepBody>
  );
}
