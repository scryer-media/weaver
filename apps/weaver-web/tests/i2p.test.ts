// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import test from "node:test";
import assert from "node:assert/strict";
import { I2P_DEFAULT_TUNNELS, I2P_SAM_PORT } from "../src/lib/proxies.ts";
import {
  compatibleDns,
  i2pProxyInput,
  tunnelRanges,
  listConfirmation,
  readI2pList,
  settingsPatch,
  type I2pSettings,
  type ReviewedList,
} from "../src/lib/i2p.ts";

test("switching to built-in drops the SAM endpoint and GraphQL metadata", () => {
  const received = { ...I2P_DEFAULT_TUNNELS, __typename: "I2pTunnels" };
  const builtIn = i2pProxyInput(
    "BUILT_IN",
    "sam.invalid",
    I2P_SAM_PORT,
    received,
  );
  assert.deepEqual(builtIn, {
    host: "",
    port: 0,
    i2pMode: "BUILT_IN",
    i2p: I2P_DEFAULT_TUNNELS,
  });
  assert.deepEqual(
    i2pProxyInput("EXTERNAL", " sam.invalid ", I2P_SAM_PORT, builtIn.i2p),
    {
      host: "sam.invalid",
      port: 7656,
      i2pMode: "EXTERNAL",
      i2p: I2P_DEFAULT_TUNNELS,
    },
  );
});

test("built-in hop counts and variance fit each direction, external keeps SAM bounds", () => {
  const paths = { ...I2P_DEFAULT_TUNNELS, inboundLength: 7, outboundLength: 7 };
  const local = tunnelRanges("BUILT_IN", paths);
  assert.equal(local.inboundLength.min, 1);
  assert.equal(local.outboundLength.min, 1);
  assert.deepEqual(local.inboundLengthVariance, { min: 0, max: 0 });
  assert.deepEqual(local.outboundLengthVariance, { min: -1, max: 1 });
  const remote = tunnelRanges("EXTERNAL", paths);
  assert.equal(remote.inboundLength.min, 0);
  assert.deepEqual(remote.outboundLengthVariance, { min: -7, max: 7 });
});

test("router DNS must match every enabled built-in proxy", () => {
  const proxy = {
    enabled: true,
    i2pMode: "BUILT_IN" as const,
    dnsProfileId: 9,
  };
  const other = { ...proxy, dnsProfileId: 8 };
  assert.equal(compatibleDns([proxy], null), true);
  assert.equal(compatibleDns([proxy], 0), false);
  assert.equal(compatibleDns([proxy, other], 9), false);
  assert.equal(compatibleDns([proxy, { ...other, enabled: false }], 9), true);
  assert.equal(
    compatibleDns([proxy, { ...other, i2pMode: "EXTERNAL" }], 9),
    true,
  );
});

const saved: I2pSettings = {
  inheritInbound: true,
  inheritOutbound: true,
  inboundKib: null,
  outboundKib: null,
  memoryMib: 128,
  tcpMaxLinks: 64,
  udpMaxLinks: 128,
  maxAddresses: 8,
  socketCeiling: 196,
  ipv4: true,
  ipv6: false,
  listenPort: 7654,
  publicEndpoint: "192.0.2.1:7654",
  reachability: "AUTO",
  relay: null,
  dnsProfileId: 7,
};

test("ordinary settings changes preserve the endpoint binding and excluded fields", () => {
  assert.deepEqual(settingsPatch(saved, saved, false), {});
  assert.deepEqual(
    settingsPatch(
      saved,
      {
        ...saved,
        memoryMib: 256,
        socketCeiling: 0,
        publicEndpoint: " 192.0.2.1:7654 ",
      },
      false,
    ),
    { memoryMib: 256 },
  );
  assert.deepEqual(settingsPatch(saved, saved, true), {
    publicEndpoint: saved.publicEndpoint,
  });
  assert.deepEqual(
    settingsPatch(
      saved,
      {
        ...saved,
        publicEndpoint: "",
        listenPort: null,
      },
      false,
    ),
    { publicEndpoint: null, listenPort: null },
  );
});

test("relay can be turned off and GraphQL metadata never enters an input object", () => {
  const options = {
    family: "IPV4" as const,
    sharePercent: 80,
    maxTunnels: 1000,
    stopAfterMs: 0,
  };
  const enabled = { ...saved, relay: { ...options, __typename: "I2pRelay" } };
  assert.deepEqual(settingsPatch(saved, enabled, false), { relay: options });
  assert.deepEqual(settingsPatch(enabled, saved, false), { relay: null });
});

test("explicit unlimited, finite and inherited rates are distinct", () => {
  const unlimited = { ...saved, inheritInbound: false };
  const capped = { ...unlimited, inboundKib: 80 };
  assert.deepEqual(settingsPatch(saved, unlimited, false), {
    inheritInbound: false,
  });
  assert.deepEqual(settingsPatch(unlimited, capped, false), { inboundKib: 80 });
  assert.deepEqual(settingsPatch(capped, unlimited, false), {
    inboundKib: null,
  });
});

test("starter list reads only bounded UTF-8 without normalization", async () => {
  const wire = "\ufeff{ }\r\n";
  assert.equal(await readI2pList(new Blob([wire])), wire);
  await assert.rejects(
    readI2pList(new Blob([new Uint8Array([255])])),
    TypeError,
  );
  await assert.rejects(readI2pList(new Blob()), RangeError);
  const huge = new Blob([new Uint8Array(1024 * 1024 + 1)]);
  huge.arrayBuffer = async () => assert.fail("must check size before reading");
  await assert.rejects(readI2pList(huge), RangeError);
});

test("list acceptance requires saved DNS and trust in the current digest", () => {
  const review: ReviewedList = {
    json: "{ }\n",
    preview: {
      version: 1,
      sha256: "a".repeat(64),
      sources: [],
      names: [],
      signers: [],
    },
  };
  const digest = review.preview.sha256;
  assert.equal(listConfirmation(null, digest, 1), null);
  assert.equal(listConfirmation(review, digest, null), null);
  assert.equal(listConfirmation(review, digest, 0), null);
  assert.equal(listConfirmation(review, null, 1), null);
  assert.equal(listConfirmation(review, "b".repeat(64), 1), null);
  assert.deepEqual(listConfirmation(review, digest, 1), {
    json: review.json,
    sha256: digest,
    trusted: true,
  });
});
