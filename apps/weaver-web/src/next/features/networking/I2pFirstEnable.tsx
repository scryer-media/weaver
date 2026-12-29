// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useQuery } from "urql";
import { I2P_FIRST_ENABLE_QUERY } from "@/graphql/proxies";
import { useTranslate } from "@/lib/context/translate-context";
import { dnsProfileName } from "@/lib/dns";
import {
  EMPTY_FIRST_ENABLE,
  i2pFirstEnableFilled,
  i2pFirstEnableInput,
  type I2pFirstEnable,
  type I2pFirstEnableDraft,
} from "@/lib/i2p";
import {
  chainHopProfiles,
  proxyLabel,
  withChainHop,
  type ProxyProfile,
} from "@/lib/proxies";
import { refusalMessage } from "@/lib/refusal";
import { networkIds, testIds } from "@/next/testids";
import { Dialog, DismissButton } from "../../components/Dialog";
import { PrimaryButton, Select } from "../../components/controls";
import { useProxyNameProfiles } from "./dns-choices";
import { ControlLabel } from "./presentation";
import type { RouteEgress } from "./RouteEditor";

/** The first hop's choice of no proxy at all. */
const DIRECT = "direct";
/** What carries the router leaves for the clearnet, so no I2P proxy may. */
const BENEATH = { end: "CLEAR" } as const;

/**
 * The route and the DNS profile the built-in I2P router runs on, asked the
 * first time it is enabled. Each starts on what is offered first, and it is
 * turned on with what the dialog shows.
 */
export function I2pFirstEnableDialog({
  busy,
  error,
  onConfirm,
  onDismiss,
}: {
  busy: boolean;
  error: string | null;
  onConfirm: (choice: I2pFirstEnable) => void;
  onDismiss: () => void;
}) {
  const t = useTranslate();
  const [{ data, error: loadError }] = useQuery<{
    egressInterfaces: RouteEgress[];
    proxyProfiles: Pick<ProxyProfile, "id" | "name" | "kind" | "enabled">[];
  }>({ query: I2P_FIRST_ENABLE_QUERY, requestPolicy: "cache-and-network" });
  const dns = useProxyNameProfiles();
  const [chosen, setDraft] = useState<I2pFirstEnableDraft>(EMPTY_FIRST_ENABLE);
  const patch = (change: Partial<I2pFirstEnableDraft>) =>
    setDraft((current) => ({ ...current, ...change }));
  const egresses = (data?.egressInterfaces ?? []).filter(
    ({ enabled }) => enabled,
  );
  // Each part starts on what is offered first, shown before it is turned on.
  const draft = i2pFirstEnableFilled(
    chosen,
    egresses.map(({ id }) => id),
    (dns ?? []).map(({ id }) => id),
  );
  const choice = i2pFirstEnableInput(draft);
  const proxies = (data?.proxyProfiles ?? []).filter(({ enabled }) => enabled);
  const chain = draft.proxyIds ?? [];
  const hopOptions = (hop: number) =>
    chainHopProfiles(proxies, chain, hop, BENEATH).map((profile) => ({
      value: String(profile.id),
      label: `${profile.name} · ${proxyLabel(t, profile)}`,
    }));
  const egress = t("next.networking.route.egress");
  const hop = (position: number) =>
    t("next.networking.route.hop", { position });
  const lookups = t("next.dns.routeProfile");

  return (
    <Dialog
      open
      title={t("next.settings.panel.i2p")}
      onDismiss={onDismiss}
      testId={testIds.dialog("i2p-first-enable")}
      footer={
        <>
          <DismissButton onClick={onDismiss} testId={testIds.confirmDismiss}>
            {t("action.cancel")}
          </DismissButton>
          <PrimaryButton
            disabled={busy || choice === null}
            onClick={() => {
              if (choice) onConfirm(choice);
            }}
            testId={testIds.confirmAccept}
          >
            {t("next.codes.turnOn")}
          </PrimaryButton>
        </>
      }
    >
      <div className="flex min-w-0 flex-col gap-4 px-4 py-5 sm:px-6">
        <ControlLabel label={egress}>
          <Select
            label={egress}
            value={draft.egressId === null ? "" : String(draft.egressId)}
            placeholder="—"
            onChange={(next) => patch({ egressId: Number(next) })}
            className="w-full min-w-0"
            testId={networkIds.routeLegEgress(0)}
            options={egresses.map(({ id, name }) => ({
              value: String(id),
              label: name,
            }))}
          />
        </ControlLabel>
        <ControlLabel label={t("next.networking.route.path")}>
          <Select
            label={hop(1)}
            value={
              draft.proxyIds === null
                ? ""
                : chain[0] === undefined
                  ? DIRECT
                  : String(chain[0])
            }
            placeholder="—"
            onChange={(next) =>
              patch({
                proxyIds:
                  next === DIRECT
                    ? []
                    : withChainHop(proxies, chain, 0, Number(next), BENEATH),
              })
            }
            className="w-full min-w-0"
            testId={testIds.field("i2p-first-hop")}
            options={[
              { value: DIRECT, label: t("next.networking.route.direct") },
              ...hopOptions(0),
            ]}
          />
          {chain.length > 0 ? (
            <Select
              label={hop(2)}
              value={chain[1] === undefined ? "" : String(chain[1])}
              onChange={(next) =>
                patch({
                  proxyIds: withChainHop(
                    proxies,
                    chain,
                    1,
                    next ? Number(next) : null,
                    BENEATH,
                  ),
                })
              }
              className="w-full min-w-0"
              testId={testIds.field("i2p-second-hop")}
              options={[
                { value: "", label: t("next.networking.route.noHop") },
                ...hopOptions(1),
              ]}
            />
          ) : null}
        </ControlLabel>
        <ControlLabel label={lookups}>
          <Select
            label={lookups}
            value={
              draft.dnsProfileId === null ? "" : String(draft.dnsProfileId)
            }
            placeholder="—"
            onChange={(next) => patch({ dnsProfileId: Number(next) })}
            className="w-full min-w-0"
            testId={testIds.field("i2p-first-dns")}
            options={(dns ?? []).map((profile) => ({
              value: String(profile.id),
              label: dnsProfileName(t, profile, "PROXY_NAME"),
            }))}
          />
        </ControlLabel>
        {error !== null || loadError ? (
          <p role="alert" className="text-[12.5px] text-wv-error-text">
            {error ?? (loadError ? refusalMessage(t, loadError) : null)}
          </p>
        ) : null}
      </div>
    </Dialog>
  );
}
