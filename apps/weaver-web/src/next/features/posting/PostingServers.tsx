// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { DetailBlock, KeyValueRow } from "../../components/chrome";
import { postingRouteText, type PostingServerRoute } from "./data";

/** The servers a job posts to, each with the route its posts take, by the name the networking pages give that route; a server the job chose whose posting is disabled says so. */
export function PostingServers({ servers }: { servers: PostingServerRoute[] }) {
  const t = useTranslate();
  return (
    <DetailBlock title={t("next.providers.servers")}>
      {servers.length ? (
        servers.map((server) => (
          <KeyValueRow
            key={server.serverId}
            label={server.host}
            value={
              server.mayPost
                ? postingRouteText(t, server)
                : t("next.posting.serverPostingDisabled")
            }
          />
        ))
      ) : (
        <p className="text-[12.5px] text-wv-muted">
          {t("next.posting.noPostingServers")}
        </p>
      )}
    </DetailBlock>
  );
}
