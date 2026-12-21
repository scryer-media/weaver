// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import type { Consumer } from "./data";

/** A server as the networking pages read its posting allow, only while posting things show. */
export type PostingServer = {
  id: number;
  host: string;
  connections: number;
  postingAllowed: boolean;
};

/**
 * The consumers with servers' posting routes as posting shows them. Hidden
 * (`servers` null), no posting route is drawn or listed. Shown, only a
 * server that may post has one: `drawn` holds those saved, and `listed`
 * adds, for each server that may post on its download route, a row that
 * says so.
 */
export function withPostingRoutes(
  consumers: Consumer[],
  servers: PostingServer[] | null,
  t: Translate,
): { drawn: Consumer[]; listed: Consumer[] } {
  const allowed = new Map(
    (servers ?? [])
      .filter((server) => server.postingAllowed)
      .map((server) => [server.id, server]),
  );
  const named = (server: PostingServer) =>
    t("next.networking.postingRoute", { name: server.host });
  const drawn = consumers.flatMap((consumer) => {
    if (consumer.kind !== "SERVER_POSTING") return [consumer];
    const server = allowed.get(consumer.id);
    return server ? [{ ...consumer, name: named(server) }] : [];
  });
  const saved = new Set(
    drawn
      .filter((consumer) => consumer.kind === "SERVER_POSTING")
      .map((consumer) => consumer.id),
  );
  const unsaved = [...allowed.values()]
    .filter((server) => !saved.has(server.id))
    .map((server) => ({
      key: `post:${server.id}`,
      id: server.id,
      name: named(server),
      kind: "SERVER_POSTING" as const,
      cap: server.connections,
      route: null,
      sameAsDownload: true,
    }));
  return { drawn, listed: unsaved.length ? [...drawn, ...unsaved] : drawn };
}
