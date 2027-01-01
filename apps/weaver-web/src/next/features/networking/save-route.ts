// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback } from "react";
import { useClient } from "urql";
import { SAVE_ROUTE } from "@/graphql/networking";
import { routeInput, type NetworkRoute } from "@/lib/networking";
import type { Consumer, NetworkingAction } from "./data";
import { useNamedRefusal } from "./refusal-names";

/** Saves the route `consumer` owns; resolves to the failure message, or null once it has landed. */
export function saveRoute(
  action: NetworkingAction,
  consumer: Pick<Consumer, "kind" | "id">,
  route: NetworkRoute,
): Promise<string | null> {
  return action(SAVE_ROUTE, {
    kind: consumer.kind,
    id: consumer.id,
    input: routeInput(route),
  });
}

/** Runs a networking change on a page that reads none of the networking pages' data. */
export function useNetworkingAction(): NetworkingAction {
  const client = useClient();
  const namedRefusal = useNamedRefusal();
  return useCallback(
    async (document, variables, onData) => {
      const result = await client.mutation(document, variables).toPromise();
      if (result.error) {
        return namedRefusal(result.error);
      }
      onData?.(result.data);
      return null;
    },
    [client, namedRefusal],
  );
}
