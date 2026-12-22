// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useClient, useMutation, useQuery, type CombinedError } from "urql";
import {
  OAUTH_CONNECTED_APPS_QUERY,
  REVOKE_OAUTH_APP_MUTATION,
} from "@/graphql/queries";

/** The apps linked with OAuth: a page at a time, and revoking one. */

export interface ConnectedApp {
  grantId: number;
  clientName: string;
  redirectHost: string;
  scope: string;
  linkedAt: number;
  lastUsedAt: number;
}

type Apps = { oauthConnectedApps: ConnectedApp[] };

const PAGE = 50;

export function useOauthApps() {
  const client = useClient();
  const [{ data, error }, refetch] = useQuery<Apps>({
    query: OAUTH_CONNECTED_APPS_QUERY,
    variables: { limit: PAGE, offset: 0 },
    requestPolicy: "network-only",
  });
  const [, revokeApp] = useMutation(REVOKE_OAUTH_APP_MUTATION);
  // The pages after the first, as they were asked for.
  const [later, setLater] = useState<ConnectedApp[][]>([]);
  const [busy, setBusy] = useState(false);

  const pages = [data?.oauthConnectedApps ?? [], ...later];
  const apps = pages.flat();
  const more = pages.at(-1)?.length === PAGE;

  const reload = () => refetch({ requestPolicy: "network-only" });

  /** Reads the next page; why that failed, or undefined. */
  const showMore = async (): Promise<CombinedError | undefined> => {
    setBusy(true);
    const result = await client
      .query<Apps>(
        OAUTH_CONNECTED_APPS_QUERY,
        { limit: PAGE, offset: apps.length },
        { requestPolicy: "network-only" },
      )
      .toPromise();
    setBusy(false);
    const page = result.data?.oauthConnectedApps;
    if (page) setLater((current) => [...current, page]);
    return result.error;
  };

  /** Ends an app's access; why that failed, or undefined. */
  const revoke = async (
    app: ConnectedApp,
  ): Promise<CombinedError | undefined> => {
    setBusy(true);
    const result = await revokeApp({ grantId: app.grantId });
    setBusy(false);
    return result.error;
  };

  /** Lists the first page anew. */
  const restart = () => {
    setLater([]);
    reload();
  };

  return { apps, more, error, busy, reload, showMore, revoke, restart };
}
