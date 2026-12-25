// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";

import {
  EMPTY_PICKER_FILTER,
  MAX_VPN_SERVERS_PER_CREATE,
  accountConfigProblems,
  linkNeeds,
  pageRange,
  proxyOrigins,
  serverFilterInput,
  serverFlags,
  toggleServer,
  tunnelInputFromConfig,
  type VpnServer,
} from "../src/lib/vpn-accounts.ts";
import { parseWireguardConfig } from "../src/lib/wireguard-config.ts";

const KEY = "yAnz5TF+lXXJte14tji3zlMNq+hd2rYUIgJBgB3fBmk=";
const PEER = "xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=";

const PROTON_CONF = `[Interface]
# Key for weaver
# NAT-PMP (Port Forwarding) = on
PrivateKey = ${KEY}
Address = 10.2.0.2/32
DNS = 10.2.0.1

[Peer]
PublicKey = ${PEER}
AllowedIPs = 0.0.0.0/0
Endpoint = 203.0.113.7:51820
`;

test("a provider configuration becomes the account's tunnel, endpoint and peer left out", () => {
  const parsed = parseWireguardConfig(PROTON_CONF)!;
  assert.deepEqual(accountConfigProblems(parsed), []);
  assert.deepEqual(tunnelInputFromConfig(parsed), {
    privateKey: KEY,
    presharedKey: null,
    tunnelAddresses: ["10.2.0.2/32"],
    dnsServers: ["10.2.0.1"],
    mtu: null,
    keepaliveSeconds: null,
    natpmp: true,
  });
});

test("what the file leaves out is sent empty for the provider to fill", () => {
  const parsed = parseWireguardConfig(
    `PrivateKey = ${KEY}\nMTU = 1380\nPersistentKeepalive = off\nPresharedKey = ${PEER}`,
  )!;
  assert.deepEqual(accountConfigProblems(parsed), []);
  assert.deepEqual(tunnelInputFromConfig(parsed), {
    privateKey: KEY,
    presharedKey: PEER,
    tunnelAddresses: [],
    dnsServers: [],
    mtu: 1380,
    keepaliveSeconds: 0,
    natpmp: false,
  });
});

test("an account configuration needs a well-formed private key and nothing of the server", () => {
  const missing = parseWireguardConfig("Address = 10.2.0.2/32")!;
  assert.deepEqual(accountConfigProblems(missing), [
    { kind: "missing", key: "PrivateKey", section: "Interface" },
  ]);
  const bad = parseWireguardConfig(`PrivateKey = nope\nEndpoint = broken`)!;
  assert.deepEqual(accountConfigProblems(bad), [
    { kind: "key", key: "PrivateKey" },
  ]);
});

test("the link form asks for a configuration or a sign-in as the provider needs them", () => {
  assert.deepEqual(linkNeeds(undefined), {
    configuration: false,
    signIn: null,
  });
  assert.deepEqual(
    linkNeeds({ signIn: "NONE", tunnelSource: "CONFIGURATION" }),
    { configuration: true, signIn: null },
  );
  assert.deepEqual(
    linkNeeds({ signIn: "EMAIL_PASSWORD", tunnelSource: "CONFIGURATION" }),
    { configuration: true, signIn: "email" },
  );
  assert.deepEqual(
    linkNeeds({ signIn: "USERNAME_PASSWORD", tunnelSource: "REGISTERED" }),
    { configuration: false, signIn: "username" },
  );
});

test("the filter sent names only what the provider supports and what is set", () => {
  const input = serverFilterInput(
    {
      text: { COUNTRY: "Sweden", CITY: " ", REGION: "Europe" },
      name: " se-12 ",
      flags: ["PORT_FORWARD", "TOR"],
    },
    ["COUNTRY", "CITY", "NAME", "PORT_FORWARD"],
  );
  assert.deepEqual(input, {
    country: "Sweden",
    name: "se-12",
    portForward: true,
  });
  assert.deepEqual(serverFilterInput(EMPTY_PICKER_FILTER, ["COUNTRY"]), {});
});

test("a selection toggles and stops at the most one request takes", () => {
  assert.deepEqual(toggleServer([], "a"), ["a"]);
  assert.deepEqual(toggleServer(["a", "b"], "a"), ["b"]);
  const full = Array.from(
    { length: MAX_VPN_SERVERS_PER_CREATE },
    (_, i) => `s${i}`,
  );
  assert.deepEqual(toggleServer(full, "extra"), full);
  assert.deepEqual(toggleServer(full, "s0").length, full.length - 1);
});

test("a server's flags are listed in the picker's order", () => {
  const server: VpnServer = {
    endpoint: "203.0.113.7",
    name: "SE#1",
    country: "Sweden",
    city: "Stockholm",
    portForward: true,
    free: false,
    secureCore: false,
    tor: true,
    stream: false,
    owned: false,
    dedicated: false,
  };
  assert.deepEqual(serverFlags(server), ["PORT_FORWARD", "TOR"]);
});

test("a proxy's origin names its account and server, and a server gone from the list", () => {
  const origins = proxyOrigins(
    [{ id: 1, label: "Proton" }],
    [
      { proxyId: 4, accountId: 1, serverName: "SE#1", listed: true },
      { proxyId: 5, accountId: 1, serverName: null, listed: false },
      { proxyId: 6, accountId: 9, serverName: "X", listed: true },
    ],
  );
  assert.deepEqual(origins.get(4), {
    account: "Proton",
    server: "SE#1",
    listed: true,
  });
  assert.deepEqual(origins.get(5), {
    account: "Proton",
    server: null,
    listed: false,
  });
  assert.equal(origins.has(6), false);
});

test("a page range counts from one and is empty with no rows", () => {
  assert.deepEqual(pageRange(0, 50, 812), { from: 1, to: 50, total: 812 });
  assert.deepEqual(pageRange(800, 12, 812), { from: 801, to: 812, total: 812 });
  assert.deepEqual(pageRange(0, 0, 0), { from: 0, to: 0, total: 0 });
});
