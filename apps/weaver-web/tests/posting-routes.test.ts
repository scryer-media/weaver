// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { print } from "graphql";
import {
  NETWORK_FLOW_QUERY,
  NETWORKING_QUERY,
} from "../src/graphql/networking.ts";
import { NETWORK_POSTING_SERVERS_QUERY } from "../src/graphql/posting.ts";
import type { Consumer } from "../src/next/features/networking/data.ts";
import {
  withPostingRoutes,
  type PostingServer,
} from "../src/next/features/networking/posting-routes.ts";
import { englishTranslate as t } from "./english-translate.ts";

const route = { legs: [], failover: "REDISTRIBUTE" as const };
const consumers: Consumer[] = [
  {
    key: "post:1",
    id: 1,
    name: "a.example (posting)",
    kind: "SERVER_POSTING",
    cap: 8,
    route,
  },
  {
    key: "post:2",
    id: 2,
    name: "b.example (posting)",
    kind: "SERVER_POSTING",
    cap: 4,
    route,
  },
  { key: "server:1", id: 1, name: "a.example", kind: "SERVER", cap: 8, route },
  { key: "server:2", id: 2, name: "b.example", kind: "SERVER", cap: 4, route },
  { key: "server:3", id: 3, name: "c.example", kind: "SERVER", cap: 2, route },
];
const servers: PostingServer[] = [
  { id: 1, host: "a.example", connections: 8, postingAllowed: true },
  { id: 2, host: "b.example", connections: 4, postingAllowed: false },
  { id: 3, host: "c.example", connections: 2, postingAllowed: true },
];

test("posting hidden draws and lists no posting route", () => {
  const { drawn, listed } = withPostingRoutes(consumers, null, t);
  const keys = ["server:1", "server:2", "server:3"];
  assert.deepEqual(
    drawn.map((consumer) => consumer.key),
    keys,
  );
  assert.deepEqual(
    listed.map((consumer) => consumer.key),
    keys,
  );
});

test("posting shown draws the saved routes of servers that may post", () => {
  const { drawn, listed } = withPostingRoutes(consumers, servers, t);
  // Server 2's saved posting route is not drawn: it may not post.
  assert.deepEqual(
    drawn.map((consumer) => [consumer.key, consumer.name]),
    [
      ["post:1", "a.example (posting)"],
      ["server:1", "a.example"],
      ["server:2", "b.example"],
      ["server:3", "c.example"],
    ],
  );
  // Server 3 may post and saved no route: it is listed as on its download route, never drawn.
  const unsaved = listed.filter((consumer) => consumer.sameAsDownload);
  assert.deepEqual(unsaved, [
    {
      key: "post:3",
      id: 3,
      name: "c.example (posting)",
      kind: "SERVER_POSTING",
      cap: 2,
      route: null,
      sameAsDownload: true,
    },
  ]);
  assert.equal(listed.length, drawn.length + 1);
});

test("the networking pages ask for no posting field of their own", () => {
  for (const query of [NETWORKING_QUERY, NETWORK_FLOW_QUERY]) {
    assert.doesNotMatch(print(query), /posting/i);
  }
  assert.match(print(NETWORK_POSTING_SERVERS_QUERY), /postingAllowed/);
});
