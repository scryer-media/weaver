// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import test from "node:test";

import {
  OIDC_REASONS,
  oidcAddresses,
  oidcReasonText,
  oidcRefusalText,
  oidcStartUrl,
  singleSignOnParts,
  takeOidcReason,
} from "../src/lib/oidc.ts";
import { nextEn as english } from "../src/next/i18n/en.ts";
import { englishTranslate as t } from "./english-translate.ts";

const read = (path: string) =>
  readFileSync(
    new URL(`../../../server/${path}`, import.meta.url),
    "utf8",
  ).split("#[cfg(test)]")[0]!;

test("every reason the server gives has its text", () => {
  const codes = (path: string, prefix: RegExp) =>
    [...read(path).matchAll(/"([A-Z]+(?:_[A-Z]+)+)"/g)]
      .map((match) => match[1]!)
      .filter((code) => prefix.test(code));
  const served = new Set([
    ...codes("crates/weaver-server-oidc/src/error.rs", /^(OAUTH|OIDC)_/),
    ...codes("crates/weaver-server-core/src/auth/oidc_reason.rs", /^SIGN_IN_/),
    ...codes("crates/weaver-server-core/src/auth/oidc_sign_in.rs", /^OIDC_/),
  ]);
  // The logout notice is the provider's own request; no page shows its answer.
  const shown = [...served].filter((code) => !code.startsWith("OIDC_LOGOUT_"));
  assert.ok(shown.length > 50);
  assert.deepEqual(shown.sort(), [...OIDC_REASONS].sort());
  for (const code of OIDC_REASONS) {
    assert.ok(`next.oidc.reason.${code}` in english, code);
  }
});

test("a code this page does not know shows the general text", () => {
  const general = t("next.oidc.reason.unknown");
  assert.equal(oidcReasonText(t, "<b>anything</b>"), general);
  assert.notEqual(oidcReasonText(t, "SIGN_IN_EXPIRED"), general);
  const refused = (code: string) =>
    oidcRefusalText(t, {
      message: "outer",
      graphQLErrors: [{ message: "inner", extensions: { code } }],
    });
  assert.equal(refused("FORBIDDEN"), "inner");
  assert.equal(
    refused("OIDC_GATE_REQUIRED"),
    t("next.oidc.reason.OIDC_GATE_REQUIRED"),
  );
});

test("the reason is taken out of the address", () => {
  assert.deepEqual(takeOidcReason("?oidc=SIGN_IN_EXPIRED&page=2"), {
    code: "SIGN_IN_EXPIRED",
    search: "?page=2",
  });
  assert.deepEqual(takeOidcReason("?oidc=X"), { code: "X", search: "" });
  // The router's own query text carries no question mark.
  assert.deepEqual(takeOidcReason("job=7&oidc=X"), {
    code: "X",
    search: "?job=7",
  });
  assert.deepEqual(takeOidcReason("?page=2"), {
    code: null,
    search: "?page=2",
  });
});

test("addresses keep the base path, and a sign-in comes back to its page", () => {
  const base = "https://host.example.test/weaver/";
  assert.deepEqual(oidcAddresses(base), {
    callback: `${base}auth/oidc/callback`,
    logout: `${base}auth/oidc/backchannel-logout`,
  });
  assert.equal(oidcStartUrl(base, base), `${base}auth/oidc/start`);
  assert.equal(
    oidcStartUrl(base, `${base}history?page=2#x`),
    `${base}auth/oidc/start?returnTo=${encodeURIComponent("/history?page=2")}`,
  );
  assert.equal(
    oidcStartUrl(base, "https://other.example.test/weaver/history"),
    `${base}auth/oidc/start`,
  );
});

test("every language says the sign-in texts in its own words", () => {
  const folder = new URL("../src/next/i18n/", import.meta.url);
  const text = (source: string, key: string) =>
    new RegExp(
      `"${key.replaceAll(".", "\\.")}":\\s*("(?:[^"\\\\]|\\\\.)*")`,
    ).exec(source)?.[1];
  const locales = readdirSync(folder).filter((name) =>
    /^[a-z]{2}(_[A-Z]{2})?\.ts$/.test(name),
  );
  assert.equal(locales.length, 25);
  for (const name of locales) {
    if (name === "en.ts") continue;
    const source = readFileSync(new URL(name, folder), "utf8");
    const seen = new Set<string>();
    for (const code of OIDC_REASONS) {
      const key = `next.oidc.reason.${code}` as const;
      const value = text(source, key);
      assert.ok(value, `${name} ${key}`);
      assert.notEqual(JSON.parse(value), english[key], `${name} ${key}`);
      assert.ok(!seen.has(value), `${name} ${key} repeats another reason`);
      seen.add(value);
    }
  }
});

test("the Android app has no single sign-on settings", () => {
  const parts = { block: "block", problem: "problem", dialogs: "dialogs" };
  assert.deepEqual(singleSignOnParts(null, parts), parts);
  for (const app of ["phone", "tv"] as const) {
    assert.deepEqual(singleSignOnParts(app, parts), {
      block: null,
      problem: null,
      dialogs: null,
    });
  }
});
