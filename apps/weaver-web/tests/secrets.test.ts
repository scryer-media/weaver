// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import type { UnknownName } from "../src/next/features/rules/builder-model.ts";
import {
  placeableSecrets,
  SECRET_USE_KINDS,
  secretChange,
  secretPlaceholder,
  secretUsesText,
  sortedSecrets,
  type Secret,
} from "../src/next/data/secrets.ts";
import { englishTranslate } from "./english-translate.ts";

function secret(id: string, name: string, uses: Secret["uses"] = []): Secret {
  return {
    id,
    name,
    createdAt: "2026-01-01T00:00:00Z",
    updatedAt: "2026-01-01T00:00:00Z",
    uses,
  };
}

test("a new secret needs a name within the limit and a value", () => {
  assert.deepEqual(secretChange({ name: "  ", value: "x" }, null), {
    ok: false,
    problem: "next.secrets.nameInvalid",
  });
  assert.deepEqual(secretChange({ name: "a".repeat(129), value: "x" }, null), {
    ok: false,
    problem: "next.secrets.nameInvalid",
  });
  // The limit is in bytes, as the daemon counts it.
  assert.deepEqual(secretChange({ name: "é".repeat(65), value: "x" }, null), {
    ok: false,
    problem: "next.secrets.nameInvalid",
  });
  assert.deepEqual(secretChange({ name: "Mail", value: "" }, null), {
    ok: false,
    problem: "next.secrets.valueRequired",
  });
  assert.deepEqual(secretChange({ name: " Mail ", value: "typed" }, null), {
    ok: true,
    name: "Mail",
    value: "typed",
  });
});

test("a saved secret sends only what changed, and a blank value keeps the saved one", () => {
  const saved = secret("s1", "Mail");
  assert.deepEqual(secretChange({ name: "Mail", value: "" }, saved), {
    ok: true,
    name: null,
    value: null,
  });
  assert.deepEqual(secretChange({ name: "Mail token", value: "" }, saved), {
    ok: true,
    name: "Mail token",
    value: null,
  });
  assert.deepEqual(secretChange({ name: "Mail", value: "rotated" }, saved), {
    ok: true,
    name: null,
    value: "rotated",
  });
});

test("secrets list by name ignoring case", () => {
  const listed = sortedSecrets([
    secret("b", "beta"),
    secret("a", "Alpha"),
    secret("c", "alpha"),
  ]);
  assert.deepEqual(
    listed.map((entry) => entry.id),
    ["a", "c", "b"],
  );
});

test("all that links a secret is named under its kind, in the daemon's order", () => {
  const text = (uses: Secret["uses"]) =>
    secretUsesText(englishTranslate, secret("s", "Mail", uses));
  assert.equal(text([]), "");
  assert.equal(
    text([
      // An id is a kind's own: the same one of two kinds is two uses.
      { kind: "SCRIPT_JOB", id: "1", name: "Mirror" },
      { kind: "SCRIPT_JOB", id: "2", name: "Notify" },
      { kind: "WEBHOOK", id: "1", name: "Chat" },
      { kind: "SEARCH_SOURCE", id: "1", name: "Linux images" },
      { kind: "RSS_FEED", id: "1", name: "Releases" },
      { kind: "DNS_SERVER_LIST", id: "1", name: "Home" },
      { kind: "IP_FILTER", id: "1", name: "IP filter" },
    ]),
    "Script job: Mirror, Notify · Webhook: Chat · Search source: Linux images · RSS feed: Releases · DNS server list: Home · IP filter",
  );
  for (const kind of SECRET_USE_KINDS)
    assert.doesNotMatch(text([{ kind, id: "1", name: "x" }]), /next\.|_/);
  // One a newer daemon names is still listed.
  const kind = "NEW_KIND" as UnknownName;
  assert.match(text([{ kind, id: "1", name: "Later" }]), /NEW_KIND.*Later/);
});

test("a secret is named in a text by its placeholder, unless its name holds a brace", () => {
  assert.equal(secretPlaceholder("Chat token"), "{secret:Chat token}");
  const named = ["Chat token", "a|b:c", "open {", "close }", "both {x}"].map(
    (name) => ({ id: name, name }),
  );
  assert.deepEqual(
    placeableSecrets(named).map(({ name }) => name),
    ["Chat token", "a|b:c"],
  );
});
