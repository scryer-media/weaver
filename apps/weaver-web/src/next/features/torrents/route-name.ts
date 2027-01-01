// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useQuery } from "urql";
import { TORRENT_ROUTE_NAMES_QUERY } from "@/graphql/queries";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { EM_DASH } from "../../data/format";

/** A scope that runs on a torrent route; the default has no name of its own. */
export interface TorrentRouteScope {
  scope: "DEFAULT" | "CATEGORY" | "TRACKER_RULE";
  name: string | null;
}

/** A torrent route by what runs on it; empty for a route nothing names. */
export function routeName(
  t: Translate,
  scopes: readonly TorrentRouteScope[],
): string {
  return scopes
    .map((scope) =>
      scope.scope === "DEFAULT"
        ? t("next.torrents.routeDefault")
        : (scope.name ?? EM_DASH),
    )
    .join(", ");
}

/** The name of the route `key` stands for; null until it is known, or while there is none. */
export function useTorrentRouteName(key: string | null): string | null {
  const t = useTranslate();
  const [{ data }] = useQuery<{
    torrentRoutes: { key: string; scopes: TorrentRouteScope[] }[];
  }>({
    query: TORRENT_ROUTE_NAMES_QUERY,
    requestPolicy: "cache-and-network",
    pause: key === null,
  });
  const route = data?.torrentRoutes.find((one) => one.key === key);
  return route === undefined ? null : routeName(t, route.scopes) || null;
}
