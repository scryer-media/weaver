// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import {
  SYSTEM_DNS_PROFILE_ID,
  dnsRouteProblem,
  dnsRouteProblemKey,
  wireGuardWithoutDns,
  type DnsProfileChoice,
  type DnsRouteProblem,
} from "@/lib/dns";
import type { NetworkRoute, ProxyPool } from "@/lib/networking";
import { routeOffers, type ProxyProfile } from "@/lib/proxies";
import { testIds } from "@/next/testids";
import { Select } from "../../components/controls";

/** The proxies and pools a route's DNS is checked against. */
export interface RouteDnsKnown {
  profiles: readonly Pick<
    ProxyProfile,
    "id" | "name" | "kind" | "dnsServers"
  >[];
  pools: readonly Pick<ProxyPool, "id" | "kind" | "memberIds">[];
  /** Whether a torrent consumer owns the route, which alone is offered I2P. */
  torrent: boolean;
}

const offered = ({ profiles, pools, torrent }: RouteDnsKnown) => ({
  proxies: routeOffers(profiles, torrent),
  pools: routeOffers(pools, torrent),
});

/** The DNS profile a route follows: System until one is chosen. */
export const routeDnsProfileId = (route: NetworkRoute | null): number =>
  route?.dnsProfileId ?? SYSTEM_DNS_PROFILE_ID;

/** Why `route` cannot follow the profile it names, or null while it can. */
export function routeDnsProblem(
  route: NetworkRoute,
  dnsProfiles: readonly DnsProfileChoice[] | undefined,
  known: RouteDnsKnown,
): DnsRouteProblem | null {
  const id = routeDnsProfileId(route);
  return dnsProfiles
    ? dnsRouteProblem(
        route,
        dnsProfiles.find((choice) => choice.id === id),
        offered(known),
      )
    : null;
}

/** Chooses the DNS profile a route follows. */
export function RouteDnsSelect({
  label,
  value,
  dnsProfiles,
  onChange,
  disabled,
  testId = testIds.field("dnsProfile"),
}: {
  label: string;
  value: number;
  dnsProfiles: readonly DnsProfileChoice[];
  onChange: (dnsProfileId: number) => void;
  disabled?: boolean;
  testId?: string;
}) {
  return (
    <Select<string>
      label={label}
      value={String(value)}
      options={dnsProfiles.map((choice) => ({
        value: String(choice.id),
        label: choice.name,
      }))}
      disabled={disabled}
      testId={testId}
      onChange={(id) => onChange(Number(id))}
    />
  );
}

/** Says why `route` cannot follow its DNS profile. */
export function RouteDnsProblem({
  problem,
  route,
  known,
  testId = testIds.fieldHelp("dnsProfile"),
}: {
  problem: DnsRouteProblem | null;
  route: NetworkRoute;
  known: RouteDnsKnown;
  testId?: string;
}) {
  const t = useTranslate();
  if (problem === null) return null;
  const { proxies, pools } = offered(known);
  return (
    <p
      role="alert"
      data-testid={testId}
      data-problem={problem}
      className="text-[12.5px] leading-[1.5] text-wv-error-text"
    >
      {t(dnsRouteProblemKey(problem), {
        proxies: wireGuardWithoutDns(route, { proxies, pools })
          .map(
            (id) =>
              proxies.find((proxy) => proxy.id === id)?.name ??
              t("next.networking.proxyNumber", { id }),
          )
          .join(", "),
      })}
    </p>
  );
}
