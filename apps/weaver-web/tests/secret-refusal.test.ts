// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  isSpeedUrl,
  refusedInForm,
  speedUrlField,
  speedUrlRefusal,
} from "../src/next/features/networking/speed-url.ts";
import {
  DNS_SECRET_CODES,
  scriptInputRefusal,
  SECRET_TEXT_REASONS,
  secretTextProblem,
  secretTextRefusal,
} from "../src/next/features/secrets/refusal.ts";
import { englishTranslate } from "./english-translate.ts";

const code = "INVALID_INPUT";
const refused = (extensions: Record<string, unknown>) => ({
  message: "said by the daemon",
  graphQLErrors: [{ message: "said by the daemon", extensions }],
});

test("each reason a text is refused for is said in words", () => {
  const cases = [
    ["URL_INVALID", null, "URL not valid"],
    [
      "SECRET_MISPLACED",
      null,
      "A secret may stand only in the path or query of the URL",
    ],
    ["SECRET_UNKNOWN", "Nobody", "Unknown secret: Nobody"],
    ["SECRET_UNKNOWN", null, "This secret no longer exists."],
    ["SECRET_INVALID", "Token", "Secret not valid: Token"],
    ["SECRET_INVALID", null, "Secret not valid"],
    ["I2P_HOST_OFF_I2P", null, "I2P address on a route without I2P"],
    ["OTHER_HOST_ON_I2P", null, "Not an I2P address, on an I2P route"],
    ["HTTPS_ON_I2P", null, "I2P address needs http, not https"],
  ] as const;
  for (const [reason, name, text] of cases) {
    const refusal = secretTextRefusal(
      refused({ code, reason, ...(name === null ? {} : { name }) }),
    );
    assert.deepEqual(refusal, { reason, name, allowed: "PATH_AND_QUERY" });
    assert.ok(refusal);
    assert.deepEqual(secretTextProblem(englishTranslate, refusal), {
      code: reason,
      text,
    });
  }
  assert.deepEqual(
    new Set(cases.map(([reason]) => reason)),
    new Set(SECRET_TEXT_REASONS),
  );
});

test("a DNS server's refusals are the same reasons, with a secret in the path alone", () => {
  const cases = [
    [
      "PROXY_DNS_URL_SECRET_MISPLACED",
      { index: 0 },
      "SECRET_MISPLACED",
      "A secret may stand only in the path of the URL.",
    ],
    [
      "PROXY_DNS_URL_SECRET_UNKNOWN",
      { index: 1, name: "Nobody" },
      "SECRET_UNKNOWN",
      "Unknown secret: Nobody",
    ],
    [
      "PROXY_DNS_URL_SECRET_UNKNOWN",
      undefined,
      "SECRET_UNKNOWN",
      "This secret no longer exists.",
    ],
    [
      "PROXY_DNS_URL_SECRET_INVALID",
      { index: 0, name: "Token" },
      "SECRET_INVALID",
      "Secret not valid: Token",
    ],
  ] as const;
  for (const [dnsCode, params, reason, text] of cases) {
    const refusal = secretTextRefusal(refused({ code: dnsCode, params }));
    assert.ok(refusal);
    assert.deepEqual(secretTextProblem(englishTranslate, refusal), {
      code: reason,
      text,
    });
  }
  assert.deepEqual(
    new Set(cases.map(([dnsCode]) => dnsCode)),
    new Set(DNS_SECRET_CODES),
  );
});

test("any other refusal, and a reason not known, is not of a secret", () => {
  for (const extensions of [
    { code },
    { code, reason: "NEW_REASON" },
    { code: "FORBIDDEN", reason: "SECRET_UNKNOWN" },
    { code: "PROXY_DNS_URL_INVALID", params: { index: 0 } },
    { code: "REAUTH_REQUIRED" },
  ])
    assert.equal(secretTextRefusal(refused(extensions)), null);
  assert.equal(
    secretTextRefusal({ message: "network", graphQLErrors: [] }),
    null,
  );
});

test("a refused script job is at fault in the input the daemon names", () => {
  const inputs = [{ name: "url" }, { name: "token" }];
  const error = refused({
    code,
    reason: "SECRET_UNKNOWN",
    name: "Nobody",
    input: "token",
  });
  const refusal = {
    reason: "SECRET_UNKNOWN",
    name: "Nobody",
    allowed: "PATH_AND_QUERY",
  };
  assert.deepEqual(scriptInputRefusal(error, inputs), {
    input: "token",
    refusal,
  });
  // One the form does not hold, or none named, is of no input.
  assert.equal(scriptInputRefusal(error, [{ name: "url" }]), null);
  assert.equal(
    scriptInputRefusal(refused({ code, reason: "SECRET_UNKNOWN" }), inputs),
    null,
  );
  assert.equal(
    scriptInputRefusal(refused({ code, input: "token" }), inputs),
    null,
  );
});

const shown = {
  kind: "BANDWIDTH",
  providerId: "",
  customUrl: " https://speed.example/{secret:Token} ",
  nzb: "URL",
  nzbUrl: "",
} as const;

test("a refused speed test is at fault in the URL that was sent", () => {
  const error = refused({ code, reason: "SECRET_UNKNOWN", name: "Token" });
  const url = "https://speed.example/{secret:Token}";
  const bandwidth = speedUrlRefusal({ bandwidth: { customUrl: url } }, error);
  assert.equal(bandwidth?.field, "customUrl");
  assert.equal(bandwidth?.url, url);
  assert.equal(
    speedUrlRefusal({ usenet: { nzbUrl: url } }, error)?.field,
    "nzbUrl",
  );
  assert.equal(speedUrlRefusal({}, error), null);
  assert.equal(
    speedUrlRefusal({ bandwidth: { customUrl: url } }, refused({ code })),
    null,
  );

  // At the field only while the form shows that URL.
  assert.ok(bandwidth);
  assert.equal(refusedInForm(bandwidth, shown), true);
  assert.equal(
    refusedInForm(bandwidth, { ...shown, customUrl: "https://other.example/" }),
    false,
  );
  assert.equal(refusedInForm(bandwidth, { ...shown, kind: "USENET" }), false);
  assert.equal(speedUrlField({ ...shown, providerId: "a" }), null);
  assert.equal(speedUrlField({ ...shown, kind: "TORRENT" }), null);
});

test("a speed test's URL can name a secret whose name holds spaces", () => {
  assert.equal(
    isSpeedUrl("customUrl", "https://a.example/{secret:My token}"),
    true,
  );
  assert.equal(
    isSpeedUrl("nzbUrl", "http://a.example/get?key={secret:My token}"),
    true,
  );
  assert.equal(isSpeedUrl("customUrl", "http://a.example/file"), false);
  assert.equal(isSpeedUrl("customUrl", "https://a.example/a b"), false);
  assert.equal(isSpeedUrl("nzbUrl", "{secret:My token}"), false);
});
