// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useQuery } from "urql";
import { DRAFT_ROUTE_QUERY } from "@/graphql/networking";
import { useTranslate } from "@/lib/context/translate-context";
import type { NetworkRoute } from "@/lib/networking";
import { refusalMessage } from "@/lib/refusal";
import type { NetworkingData } from "../networking/data";
import { useRouteDnsProfiles } from "../networking/dns-choices";
import {
  RouteEditor,
  type RouteEgress,
  type RouteProxy,
} from "../networking/RouteEditor";

type DraftRouteData = {
  egressInterfaces: RouteEgress[];
  proxyProfiles: RouteProxy[];
  proxyPools: NetworkingData["proxyPools"];
};

/**
 * A server's posting route, in the route editor every other route uses.
 * Mounted only while the server has a posting route of its own, so what the
 * editor offers is read only then.
 */
export function PostingRouteEditor({
  value,
  onChange,
  cap,
}: {
  value: NetworkRoute;
  onChange: (route: NetworkRoute) => void;
  /** The server's connections, shared across the route's legs. */
  cap: number;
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
      kind="SERVER"
      dnsProfiles={dnsProfiles}
    />
  );
}
