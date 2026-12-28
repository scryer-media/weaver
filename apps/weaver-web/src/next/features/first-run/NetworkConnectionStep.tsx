// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useState, type ReactNode } from "react";
import { useQuery } from "urql";
import { FIRST_RUN_ROUTING_QUERY } from "@/graphql/networking";
import {
  VPN_LINKED_ACCOUNTS_QUERY,
  VPN_PROVIDERS_QUERY,
} from "@/graphql/vpn-accounts";
import { useTranslate } from "@/lib/context/translate-context";
import type { ConsumerKind } from "@/lib/networking";
import { proxyLabel } from "@/lib/proxies";
import type { VpnAccount, VpnProvider } from "@/lib/vpn-accounts";
import { firstRunIds } from "@/next/testids";
import { Eyebrow } from "../../components/chrome";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import type { ConnectionChoice } from "../../data/first-run-routes";
import { readsAnswered, type Routing } from "../../data/first-run-steps";
import {
  NextDataContext,
  useDnsProfileReads,
  type NextData,
} from "../../data/next-data";
import { ProxyEditor } from "../../pages/settings/panels/ProxiesPanel";
import { LinkAccountDialog } from "../../pages/settings/panels/VpnAccounts";
import { ErrorLine, StepBody } from "../FirstRunStepParts";
import { SavedList, SavedRow } from "./SavedList";

/** Adds proxies and VPN accounts with the editors their settings page uses. */
export function NetworkConnectionStep({
  onSaved,
  onRouting,
  onBack,
  onContinue,
}: {
  /** Proxies were saved here, with these ids. */
  onSaved: (ids: number[]) => void;
  /** What can be routed, each time it is read. */
  onRouting: (routing: Routing) => void;
  onBack: () => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  const [routingRead, reread] = useQuery<{
    networkFlow: { consumers: { kind: ConsumerKind }[] };
    proxyProfiles: ConnectionChoice[];
  }>({
    query: FIRST_RUN_ROUTING_QUERY,
    requestPolicy: "network-only",
  });
  const [accountsRead, rereadAccounts] = useQuery<{
    vpnProviderAccounts: Pick<VpnAccount, "id" | "label" | "provider">[];
  }>({
    query: VPN_LINKED_ACCOUNTS_QUERY,
    requestPolicy: "network-only",
  });
  const { data, error } = routingRead;
  const { data: accountData, error: accountError } = accountsRead;
  const [{ data: providerData }] = useQuery<{ vpnProviders: VpnProvider[] }>({
    query: VPN_PROVIDERS_QUERY,
  });
  const [open, setOpen] = useState<"proxy" | "account" | null>(null);
  const [addingAnother, setAddingAnother] = useState(false);

  const proxies = data?.proxyProfiles ?? [];
  const accounts = accountData?.vpnProviderAccounts ?? [];
  const loaded =
    (data !== undefined || error !== undefined) &&
    (accountData !== undefined || accountError !== undefined);
  const held = proxies.length > 0 || accounts.length > 0;
  const failure = error ?? accountError;

  useEffect(() => {
    if (data !== undefined && error === undefined) {
      onRouting({
        proxies: data.proxyProfiles,
        consumers: data.networkFlow.consumers,
      });
    }
  }, [data, error, onRouting]);

  return (
    <StepBody
      title={t("next.monitoring.connections")}
      footer={
        <>
          <SecondaryButton
            onClick={onBack}
            testId={firstRunIds.connectionsBack}
          >
            {t("next.firstRun.back")}
          </SecondaryButton>
          {held && !addingAnother ? (
            <SecondaryButton
              icon="add"
              onClick={() => setAddingAnother(true)}
              testId={firstRunIds.connectionAddAnother}
            >
              {t("next.firstRun.addAnother")}
            </SecondaryButton>
          ) : null}
          <PrimaryButton
            onClick={onContinue}
            // What is saved decides which step comes next.
            disabled={!readsAnswered([routingRead, accountsRead])}
            className="ml-auto"
            testId={firstRunIds.connectionsContinue}
          >
            {t("next.firstRun.continue")}
          </PrimaryButton>
        </>
      }
    >
      {proxies.length > 0 ? (
        <section
          className="flex flex-col gap-2"
          data-testid={firstRunIds.connectionProxies}
        >
          <Eyebrow tone="rail">{t("next.settings.panel.proxies")}</Eyebrow>
          <SavedList>
            {proxies.map((proxy) => (
              <SavedRow
                key={`proxy-${proxy.id}`}
                name={proxy.name}
                detail={proxyLabel(t, proxy)}
                testId={firstRunIds.connection(proxy.id)}
              />
            ))}
          </SavedList>
        </section>
      ) : null}
      {accounts.length > 0 ? (
        <section
          className="flex flex-col gap-2"
          data-testid={firstRunIds.connectionAccounts}
        >
          <Eyebrow tone="rail">{t("next.vpn.accounts")}</Eyebrow>
          <SavedList>
            {accounts.map((account) => (
              <SavedRow
                key={`account-${account.id}`}
                name={account.label}
                detail={
                  providerData?.vpnProviders.find(
                    ({ id }) => id === account.provider,
                  )?.name ?? ""
                }
                testId={firstRunIds.connectionAccount(account.id)}
              />
            ))}
          </SavedList>
        </section>
      ) : null}
      {loaded && (!held || addingAnother) ? (
        <div className="flex flex-wrap gap-3">
          <SecondaryButton
            icon="add"
            onClick={() => setOpen("proxy")}
            testId={firstRunIds.connectionAddProxy}
          >
            {t("next.proxies.add")}
          </SecondaryButton>
          <SecondaryButton
            icon="add"
            onClick={() => setOpen("account")}
            testId={firstRunIds.connectionLinkAccount}
          >
            {t("next.vpn.link")}
          </SecondaryButton>
        </div>
      ) : null}
      {failure ? (
        <div className="flex flex-wrap items-center gap-3">
          <ErrorLine>{failure.message}</ErrorLine>
          <SecondaryButton
            icon="refresh"
            onClick={() => {
              if (error) reread({ requestPolicy: "network-only" });
              if (accountError)
                rereadAccounts({ requestPolicy: "network-only" });
            }}
            testId={firstRunIds.connectionsRetry}
          >
            {t("next.networking.retry")}
          </SecondaryButton>
        </div>
      ) : null}
      {open === "proxy" ? (
        <DnsProfiles>
          <ProxyEditor
            id="new"
            profile={null}
            onSaved={onSaved}
            onClose={() => setOpen(null)}
            onChanged={() => {
              setAddingAnother(false);
              reread({ requestPolicy: "network-only" });
            }}
            onShowAccounts={() => setOpen("account")}
          />
        </DnsProfiles>
      ) : null}
      {open === "account" ? (
        <LinkAccountDialog
          account={null}
          onClose={() => setOpen(null)}
          onDone={() => {
            setOpen(null);
            setAddingAnother(false);
            rereadAccounts({ requestPolicy: "network-only" });
          }}
        />
      ) : null}
    </StepBody>
  );
}

/** The DNS profile reads the proxy editor takes from the interface's data, which the setup runs without. */
function DnsProfiles({ children }: { children: ReactNode }) {
  const reads = useDnsProfileReads();
  return (
    <NextDataContext.Provider value={reads as NextData}>
      {children}
    </NextDataContext.Provider>
  );
}
