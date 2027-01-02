// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  codedSentence,
  REFUSAL_CODES,
  refusalCode,
  refusalCodeOf,
  refusalKey,
  refusalMessage,
  refusalNamesNeeded,
} from "../src/lib/refusal.ts";
import { nextEn } from "../src/next/i18n/en.ts";
import { serverCodes } from "./refusal-codes.ts";

const SENTENCES: Record<string, string> = {
  [refusalKey("ROUTE_PROXY_REPEATED")]: "Ours, for a repeated proxy.",
};
const t = (key: string) => SENTENCES[key] ?? key;
const failed = (
  ...graphQLErrors: { message: string; extensions?: Record<string, unknown> }[]
) => ({
  message: "[GraphQL] the whole failure",
  graphQLErrors,
});

test("a refusal is worded by its code, whatever the daemon's message says", () => {
  for (const message of [
    "a proxy cannot appear twice in a ladder",
    "reworded by a later daemon",
  ]) {
    assert.equal(
      refusalMessage(
        t,
        failed({ message, extensions: { code: "ROUTE_PROXY_REPEATED" } }),
      ),
      "Ours, for a repeated proxy.",
    );
  }
});

test("the daemon's message stands in where there is no sentence for the code, or no code", () => {
  assert.equal(
    refusalMessage(
      t,
      failed({
        message: "from a newer daemon",
        extensions: { code: "NOT_KNOWN_HERE" },
      }),
    ),
    "from a newer daemon",
  );
  assert.equal(
    refusalMessage(t, failed({ message: "no code on this one" })),
    "no code on this one",
  );
  assert.equal(
    refusalMessage(
      t,
      failed({ message: "a code that is no string", extensions: { code: 7 } }),
    ),
    "a code that is no string",
  );
});

test("a failure that never reached the daemon keeps its own message", () => {
  assert.equal(refusalMessage(t, failed()), "[GraphQL] the whole failure");
});

// The dictionary as the app reads it: a missing key comes back as itself.
const english = (key: string, values: Record<string, unknown> = {}) =>
  Object.entries(values).reduce(
    (text, [name, value]) => text.replaceAll(`{{${name}}}`, String(value)),
    nextEn[key] ?? key,
  );

test("the route dialog's repeated proxy reads as our sentence, not the daemon's", () => {
  const refused = failed({
    message:
      "a proxy cannot appear twice in a ladder, including pools and chains",
    extensions: { code: "ROUTE_PROXY_REPEATED" },
  });
  assert.equal(
    refusalMessage(english, refused),
    "A proxy can appear only once in a proxy ladder, counting pools and chains.",
  );
});

test("a sentence repeats the numbers a refusal names", () => {
  const refused = failed({
    message: "routes require 3 WireGuard instances",
    extensions: {
      code: "WIREGUARD_INSTANCE_LIMIT",
      params: { required: 3, limit: 2, instanceMib: 516, paths: [[1]] },
    },
  });
  assert.equal(
    refusalMessage(english, refused),
    "These routes need 3 WireGuard instances; this host allows 2.",
  );
});

test("a server that cannot lend its connections says why by the reason's code", () => {
  const refused = (params: Record<string, unknown>) =>
    refusalMessage(
      english,
      failed({
        message: "the daemon's own sentence",
        extensions: {
          code: "SPEED_TEST_LEASE_REFUSED",
          params: {
            serverId: 2,
            name: "Primary",
            reason: "as sent",
            ...params,
          },
        },
      }),
    );
  assert.equal(
    refused({ reasonCode: "OUT_OF_SERVICE" }),
    "Primary cannot lend its connections: its health tracker has it out of service.",
  );
  assert.equal(
    refused({ reasonCode: "TOO_FEW_CONNECTIONS", configured: 4, planned: 20 }),
    "Primary cannot lend its connections: it has 4 connections, fewer than the 20 the run planned.",
  );
  // A code this build has no words for shows the reason as it came.
  assert.equal(
    refused({ reasonCode: "NOT_KNOWN_HERE" }),
    "Primary cannot lend its connections: as sent.",
  );
});

test("a feed whose route a webhook uses names the webhook", () => {
  const refused = failed({
    message: "the feed's route is used by webhook Chat",
    extensions: { code: "FEED_ROUTE_IN_USE", params: { webhook: "Chat" } },
  });
  assert.equal(
    refusalMessage(english, refused),
    "The webhook Chat uses this feed's route.",
  );
});

test("too many DNS servers and too many tunnel addresses each name their own limit", () => {
  const servers = failed({
    message: "a DNS setting lists at most 10 servers",
    extensions: { code: "PROXY_DNS_SERVER_COUNT", params: { limit: 10 } },
  });
  assert.equal(
    refusalMessage(english, servers),
    "List at most 10 DNS servers.",
  );
  const addresses = failed({
    message: "a WireGuard proxy takes at most 8 tunnel addresses",
    extensions: { code: "PROXY_ADDRESS_COUNT", params: { limit: 8 } },
  });
  assert.equal(
    refusalMessage(english, addresses),
    "A WireGuard proxy takes at most 8 tunnel addresses.",
  );
});

test("a refusal that names routes by key reads with their names, and a key with no name stands as itself", () => {
  const refused = failed({
    message: "DNS profile is used by server 3",
    extensions: {
      code: "DNS_PROFILE_IN_USE",
      params: { routes: ["server:3", "rss:9"] },
    },
  });
  const names: Record<string, string> = { "server:3": "news.example.com" };
  assert.equal(
    refusalMessage(english, refused, { route: (key) => names[key] ?? key }),
    "These routes still follow this profile: news.example.com, rss:9. Choose another profile for them first.",
  );
});

test("a profile in use names the proxies that find their address with it, with or without routes", () => {
  const proxy = (id: number) => (id === 7 ? "Relay" : undefined);
  const byProxies = failed({
    message: "in use",
    extensions: {
      code: "DNS_PROFILE_IN_USE",
      params: { routes: [], proxies: [7, 9] },
    },
  });
  assert.equal(
    refusalMessage(english, byProxies, { proxy }),
    "These proxies still use this profile to find their address: Relay, Proxy #9. Choose another profile for them first.",
  );
  const byBoth = failed({
    message: "in use",
    extensions: {
      code: "DNS_PROFILE_IN_USE",
      params: { routes: ["server:3"], proxies: [7] },
    },
  });
  assert.equal(
    refusalMessage(english, byBoth, { route: () => "news.example.com", proxy }),
    "These routes still follow this profile: news.example.com. These proxies still use it to find their address: Relay. Choose another profile for them first.",
  );
});

test("a refusal that names proxies by id reads with their names, and an unknown one by its number", () => {
  const silent = failed({
    message: "WireGuard proxies 4 and 7 list no tunnel DNS",
    extensions: {
      code: "DNS_PROFILE_NEEDS_TUNNEL_DNS",
      params: { proxies: [4, 7], routes: ["server:3"] },
    },
  });
  const names = {
    route: () => "news.example.com",
    proxy: (id: number) => (id === 4 ? "Mullvad" : undefined),
  };
  assert.equal(
    refusalMessage(english, silent, names),
    "These routes have the proxy answer DNS: news.example.com. These WireGuard proxies on them list no DNS servers for their tunnel: Mullvad, Proxy #7. Add the tunnel's DNS servers to each, or choose another profile.",
  );
});

test("a sentence names a list of names the refusal carries, joined", () => {
  const refused = failed({
    message: "server list is used by profiles",
    extensions: {
      code: "DNS_LIST_IN_USE",
      params: { profiles: ["Checked", "Tunnel"], ids: [1, 2] },
    },
  });
  assert.equal(
    refusalMessage(english, refused),
    "These DNS profiles still use this list: Checked, Tunnel.",
  );
});

// Left to the daemon's own words: the tunnel engine's text, and two refusals of
// requests this interface never sends.
const UNWORDED = [
  // Nothing here offers what these refuse.
  "SCRIPT_RUNTIME_UNSUPPORTED",
  "SCRIPT_RUNTIME_NOT_IN_CONTAINER",
  "SCRIPT_RUNTIME_UNAVAILABLE",
  "SCRIPT_RUNTIME_VERSION_INVALID",
  // Worded by the torrent import alone; other screens keep the daemon's words.
  "TORRENTS_DISABLED",
  "PROXY_TUNNEL_CONFIGURATION",
  "ROUTE_AND_ROUTING_BOTH",
  "ROUTE_DIRECT_PATH_FALSE",
];
/** The script runtimes' codes alone: the file lists the code of every API refusal. */
function scriptRuntimeCodes(): string[] {
  const codes = [...serverCodes("RefusalCode")]
    .filter(([name]) => name.startsWith("ScriptRuntime"))
    .map(([, code]) => code);
  assert.ok(codes.length > 0, "the script runtimes' codes were not found");
  return codes;
}

/** The error codes alone: the file also names each state and refusal of a torrent. */
function torrentImportCodes(): string {
  const source = readFileSync(
    new URL(
      "../../../server/app/weaver/src/http/torrent_import.rs",
      import.meta.url,
    ),
    "utf8",
  );
  const codes = source.match(/impl ImportCode \{[^]*?\n\}/)?.[0];
  assert.ok(codes, "the torrent import's codes were not found");
  return codes;
}

/** The code of torrents turned off, which the torrent import answers with by its protocol. */
function torrentsDisabledCode(): string {
  assert.match(
    torrentImportCodes(),
    /Protocol::Torrent\.names\(\)\.disabled_code/,
  );
  const code = serverCodes("DisabledCode").get("Torrents");
  assert.ok(code, "the code of torrents turned off was not found");
  return code;
}

test("every code the daemon refuses with has a sentence here", () => {
  const codes = [
    ...new Set([
      ...[
        "NetworkRefusalCode",
        "VpnProviderRefusalCode",
        "ShareRefusalCode",
        "ClientConfigCode",
        "WebhookRefusalCode",
      ].flatMap((type) => [...serverCodes(type).values()]),
      // A share whose name another has.
      serverCodes("RefusalCode").get("NameTaken")!,
      ...scriptRuntimeCodes(),
      ...[...torrentImportCodes().matchAll(/"([A-Z0-9_]+)"/g)].map(
        (match) => match[1]!,
      ),
      torrentsDisabledCode(),
    ]),
  ].sort();
  assert.ok(
    codes.length > 60,
    "the daemon's codes were not found where they are defined",
  );
  const worded = Object.keys(nextEn)
    .filter((key) => key.startsWith(refusalKey("")))
    .map((key) => key.slice(refusalKey("").length))
    // The codes of rules come from the API and are held to their sentences in rules-data.test.ts.
    .filter((code) => !/^RULES?_/.test(code))
    // The guard's own code, held to its sentence below.
    .filter((code) => code !== "REAUTH_REQUIRED");
  assert.deepEqual([...worded, ...UNWORDED].sort(), codes);
});

test("a change that needs the password checked again says so", () => {
  const code = "REAUTH_REQUIRED";
  const guards = readFileSync(
    new URL(
      "../../../server/crates/weaver-server-api-core/src/auth/guards.rs",
      import.meta.url,
    ),
    "utf8",
  );
  assert.ok(guards.includes("RefusalCode::ReauthRequired"));
  assert.equal(serverCodes("RefusalCode").get("ReauthRequired"), code);
  assert.equal(
    refusalMessage(
      english,
      failed({ message: "ignored", extensions: { code } }),
    ),
    "Check your password again to do this.",
  );
});

const failureKey = (code: string) => `next.networking.speed.failure.${code}`;

test("a speed test failure reads as our sentence for its code, and in the daemon's words for OTHER", () => {
  assert.equal(
    codedSentence(
      english,
      failureKey("HTTP_STATUS"),
      { url: "https://speed.fixture.invalid/", status: 503 },
      "GET https://speed.fixture.invalid/ answered HTTP 503 Service Unavailable",
    ),
    "The provider answered HTTP 503.",
  );
  assert.equal(
    codedSentence(english, failureKey("OTHER"), {}, "the response has no body"),
    "the response has no body",
  );
});

test("every kind of speed test failure but OTHER has a sentence here", () => {
  const source = readFileSync(
    new URL(
      "../../../server/crates/weaver-server-api-network/src/speed_test.rs",
      import.meta.url,
    ),
    "utf8",
  );
  const body =
    source.match(/pub enum SpeedTestFailureCode \{([^}]*)\}/)?.[1] ?? "";
  const codes = [...body.matchAll(/^\s*([A-Z][A-Za-z]*),$/gm)]
    .map((match) =>
      match[1]!.replace(/(?<=[a-z])(?=[A-Z])/g, "_").toUpperCase(),
    )
    .sort();
  assert.ok(
    codes.includes("RATE_LIMITED"),
    "the failure codes were not found where they are defined",
  );
  const worded = Object.keys(nextEn)
    .filter((key) => key.startsWith(failureKey("")))
    .map((key) => key.slice(failureKey("").length));
  assert.deepEqual([...worded, "OTHER"].sort(), codes);
});

test("a proxy that cannot go yet names every route and pool that still uses it", () => {
  const names = {
    route: (key: string) =>
      ({ outbound: "Default outbound", "rss:4": "Releases" })[key] ?? key,
    pool: (id: number) => (id === 2 ? "Exits" : undefined),
  };
  const reads = (code: string, params: Record<string, unknown>) => {
    const refused = failed({ message: code, extensions: { code, params } });
    return refusalMessage(english, refused, names);
  };
  assert.equal(
    reads("PROXY_IN_USE", {
      consumer: "outbound",
      routes: ["outbound", "rss:4"],
    }),
    "Still used by: Default outbound, Releases.",
  );
  assert.equal(
    reads("PROXY_IN_POOL", { poolId: 2, pools: [2, 7], routes: [] }),
    "Still in a pool: Exits, #7.",
  );
  assert.equal(
    reads("PROXY_IN_POOL", { poolId: 2, pools: [2], routes: ["rss:4"] }),
    "Still used by: Releases. Also in a pool: Exits.",
  );
  assert.equal(
    reads("PROXY_LAST_ON_ROUTE", { routes: ["outbound"] }),
    "This would leave no proxy for: Default outbound. Choose a proxy to use instead, or change the route first.",
  );
});

test("names are read only for what a refusal names", () => {
  const needed = (params?: Record<string, unknown>) =>
    refusalNamesNeeded(
      failed({ message: "", extensions: { code: "ANY", params } }),
    );
  assert.deepEqual(needed(), { routes: false, pools: false });
  assert.deepEqual(needed({ limit: 4 }), { routes: false, pools: false });
  for (const params of [
    { routes: ["rss:4"] },
    { proxies: [2] },
    { proxyId: 2 },
  ])
    assert.deepEqual(needed(params), { routes: true, pools: false });
  assert.deepEqual(needed({ pools: [2], routes: [] }), {
    routes: false,
    pools: true,
  });
  assert.deepEqual(needed({ pools: [2], routes: ["rss:4"] }), {
    routes: true,
    pools: true,
  });
});

test("a code this build does nothing about reads as none", () => {
  assert.equal(
    refusalCodeOf(failed({ message: "", extensions: { code: "CONFLICT" } })),
    "CONFLICT",
  );
  for (const code of ["LATER", "conflict", 7, null, undefined])
    assert.equal(refusalCode(code), null);
  assert.equal(refusalCodeOf(failed({ message: "no code" })), null);
  assert.equal(refusalCodeOf(failed()), null);
  assert.equal(refusalCodeOf(undefined), null);
});

test("every code this build decides by is one the daemon refuses with", () => {
  const source = readFileSync(
    new URL(
      "../../../server/crates/weaver-server-db/src/persistence/refusal_code.rs",
      import.meta.url,
    ),
    "utf8",
  );
  const sent = new Set(
    [...source.matchAll(/=> "([A-Z0-9_]+)"/g)].map((match) => match[1]!),
  );
  assert.deepEqual(
    REFUSAL_CODES.filter((code) => !sent.has(code)),
    [],
  );
});
