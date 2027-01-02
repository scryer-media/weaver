// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback } from "react";
import { useClient } from "urql";
import { POOL_NAMES_QUERY, ROUTE_NAMES_QUERY } from "@/graphql/dns";
import { useTranslate } from "@/lib/context/translate-context";
import type { ConsumerKind } from "@/lib/networking";
import {
  refusalMessage,
  refusalNamesNeeded,
  type FailedRequest,
} from "@/lib/refusal";
import { consumerName } from "./data";

type RouteNames = {
  networkFlow: {
    consumers: { key: string; name: string; kind: ConsumerKind }[] | null;
  } | null;
  servers: { id: number; host: string }[];
  rssFeeds: { id: number; name: string }[];
  proxyProfiles: { id: number; name: string }[];
};
type PoolNames = { proxyPools: { id: number; name: string }[] };

/**
 * The routes named by what they are, which the flow may not list yet. A
 * refusal says only their key.
 */
const STANDING_ROUTES: ReadonlyMap<string, ConsumerKind> = new Map([
  ["outbound", "OUTBOUND"],
  ["sign-in", "SIGN_IN"],
  ["cross_seed_search", "CROSS_SEED_SEARCH"],
  ["torrent:default", "TORRENT_DEFAULT"],
]);

/**
 * The sentence for a refusal, on a page that does not hold the routes,
 * proxies or pools it may name. A refusal names them by key and id; their
 * names are read only when one does, and the pools' only when it names a pool.
 */
export function useNamedRefusal(): (failed: FailedRequest) => Promise<string> {
  const t = useTranslate();
  const client = useClient();
  return useCallback(
    async (failed: FailedRequest) => {
      const needed = refusalNamesNeeded(failed);
      if (!needed.routes && !needed.pools) return refusalMessage(t, failed);
      const fresh = { requestPolicy: "network-only" } as const;
      const [names, poolNames] = await Promise.all([
        needed.routes
          ? client
              .query<RouteNames>(ROUTE_NAMES_QUERY, {}, fresh)
              .toPromise()
              .then(({ data }) => data)
          : undefined,
        needed.pools
          ? client
              .query<PoolNames>(POOL_NAMES_QUERY, {}, fresh)
              .toPromise()
              .then(({ data }) => data)
          : undefined,
      ]);
      const routes = new Map<string, { kind: ConsumerKind; name: string }>([
        ...(names?.servers ?? []).map(
          (server) =>
            [
              `server:${server.id}`,
              { kind: "SERVER", name: server.host },
            ] as const,
        ),
        ...(names?.rssFeeds ?? []).map(
          (feed) =>
            [`rss:${feed.id}`, { kind: "RSS", name: feed.name }] as const,
        ),
        ...(names?.networkFlow?.consumers ?? []).map(
          (consumer) => [consumer.key, consumer] as const,
        ),
      ]);
      const proxies = new Map(
        (names?.proxyProfiles ?? []).map(
          (proxy) => [proxy.id, proxy.name] as const,
        ),
      );
      const pools = new Map(
        (poolNames?.proxyPools ?? []).map(
          (pool) => [pool.id, pool.name] as const,
        ),
      );
      return refusalMessage(t, failed, {
        route: (key) => {
          const route = routes.get(key);
          if (route !== undefined)
            return consumerName(t, route.kind, route.name);
          // Any other route with no name is gone.
          const standing = STANDING_ROUTES.get(key);
          return standing === undefined
            ? t("next.networking.deletedRoute")
            : consumerName(t, standing, key);
        },
        proxy: (id) => proxies.get(id),
        pool: (id) => pools.get(id),
      });
    },
    [client, t],
  );
}
