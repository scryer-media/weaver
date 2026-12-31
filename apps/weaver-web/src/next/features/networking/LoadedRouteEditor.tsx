// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useQuery } from "urql";
import { DRAFT_ROUTE_QUERY } from "@/graphql/networking";
import { useTranslate } from "@/lib/context/translate-context";
import type { ConsumerKind, NetworkRoute } from "@/lib/networking";
import { refusalMessage } from "@/lib/refusal";
import type { NetworkingData } from "./data";
import { useRouteDnsProfiles } from "./dns-choices";
import { RouteEditor, type RouteEgress, type RouteProxy } from "./RouteEditor";

type DraftRouteData = {
  egressInterfaces: RouteEgress[];
  proxyProfiles: RouteProxy[];
  proxyPools: NetworkingData["proxyPools"];
};

/**
 * A route set in its owner's own editor, in the route editor every other
 * route uses. Mounted only while one can be set there, so what the editor
 * offers is read only then.
 */
export function LoadedRouteEditor({
  value,
  onChange,
  kind,
  cap,
}: {
  value: NetworkRoute;
  onChange: (route: NetworkRoute) => void;
  /** What owns the route. */
  kind: ConsumerKind;
  /** The connections shared across the route's legs. */
  cap?: number;
}) {
  const t = useTranslate();
  const [{ data, error }] = useQuery<DraftRouteData>({
    query: DRAFT_ROUTE_QUERY,
  });
  const dnsProfiles = useRouteDnsProfiles();
  if (error && !data) {
    return (
      <p role="alert" className="text-[12.5px] text-wv-error-text">
        {refusalMessage(t, error)}
      </p>
    );
  }
  if (!data) {
    return (
      <p role="status" className="text-[12.5px] text-wv-muted">
        {t("next.common.loading")}
      </p>
    );
  }
  return (
    <RouteEditor
      value={value}
      onChange={onChange}
      egresses={data.egressInterfaces}
      profiles={data.proxyProfiles}
      pools={data.proxyPools}
      cap={cap}
      kind={kind}
      dnsProfiles={dnsProfiles}
    />
  );
}
