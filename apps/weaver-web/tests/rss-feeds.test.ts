// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  feedForm,
  feedInput,
  NEW_FEED,
  type EditedFeed,
  type FeedForm,
} from "../src/next/features/rss/form.ts";
import {
  feedFieldRefusal,
  feedRefusalText,
  RSS_FEED_REASONS,
} from "../src/next/features/rss/refusal.ts";
import {
  linkedChoice,
  switchedChoice,
  typedChoice,
} from "../src/next/features/secrets/choice.ts";
import { englishTranslate } from "./english-translate.ts";

const link = { id: "secret-feed", name: "Feed password" };

const saved = (passwordSecret: EditedFeed["passwordSecret"]): FeedForm =>
  feedForm({
    name: "Releases",
    url: "https://feed.example/{secret:Feed token}/rss",
    enabled: true,
    pollIntervalSecs: 900,
    username: "operator",
    passwordSecret,
    defaultCategory: null,
    defaultMetadata: [{ key: "site", value: "example" }],
  });

/** What saving sends of the password: only the fields that are there. */
function sent(form: FeedForm, password: FeedForm["password"] = form.password) {
  const input: Record<string, unknown> = feedInput({ ...form, password });
  return Object.fromEntries(
    ["password", "passwordSecretId"]
      .filter((field) => field in input)
      .map((field) => [field, input[field]]),
  );
}

test("a feed is saved as its form holds it, its placeholders as they are", () => {
  assert.deepEqual(feedInput(saved(link)), {
    name: "Releases",
    url: "https://feed.example/{secret:Feed token}/rss",
    enabled: true,
    pollIntervalSecs: 900,
    scriptInstanceIds: [],
    username: "operator",
    defaultCategory: "",
    defaultMetadata: [{ key: "site", value: "example" }],
  });
  const typed = { ...NEW_FEED, name: " New ", url: " https://feed.example " };
  const { name, url } = feedInput(typed);
  assert.deepEqual([name, url], ["New", "https://feed.example"]);
});

test("an untouched password sends neither field, typed or linked", () => {
  assert.deepEqual(sent(NEW_FEED), {});
  assert.deepEqual(sent(saved(null)), {});
  assert.deepEqual(sent(saved(link)), {});
  // The box alone, with no secret picked, changes nothing.
  assert.deepEqual(sent(saved(null), switchedChoice(true, null)), {});
  // Switched away and back, it is still the secret it was.
  assert.deepEqual(sent(saved(link), switchedChoice(true, link)), {});
});

test("a typed password is sent as text, over a typed or a linked one", () => {
  for (const stored of [null, link])
    assert.deepEqual(sent(saved(stored), typedChoice(" typed ", stored)), {
      password: "typed",
    });
});

test("a picked secret is sent by its id, over a typed or another linked one", () => {
  for (const stored of [null, link])
    assert.deepEqual(sent(saved(stored), linkedChoice("other", stored)), {
      passwordSecretId: "other",
    });
});

test("a cleared password is sent empty, and so is a link taken away", () => {
  const removed = { password: "" };
  assert.deepEqual(sent(saved(null), typedChoice(null, null)), removed);
  assert.deepEqual(sent(saved(link), switchedChoice(false, link)), removed);
  assert.deepEqual(sent(saved(link), linkedChoice(null, link)), removed);
  // Spaces alone are nothing typed: a typed one is kept, a link is gone.
  assert.deepEqual(sent(saved(null), typedChoice("  ", null)), {});
  assert.deepEqual(sent(saved(link), typedChoice("  ", link)), removed);
});

const refused = (extensions: Record<string, unknown>) => ({
  message: "said by the daemon",
  graphQLErrors: [{ message: "said by the daemon", extensions }],
});

test("each reason is shown at its field, in words", () => {
  const code = "INVALID_INPUT";
  const cases = [
    ["URL_INVALID", null, "url", "URL not valid"],
    [
      "SECRET_MISPLACED",
      null,
      "url",
      "A secret may stand only in the path or query of the URL",
    ],
    ["SECRET_UNKNOWN", "Nobody", "url", "Unknown secret: Nobody"],
    ["SECRET_UNKNOWN", null, "password", "This secret no longer exists."],
    ["SECRET_INVALID", null, "password", "Secret not valid"],
  ] as const;
  for (const [reason, name, field, said] of cases) {
    const refusal = feedFieldRefusal(
      refused({ code, reason, ...(name === null ? {} : { name }) }),
    );
    assert.deepEqual(refusal, { field, reason, name });
    assert.ok(refusal);
    assert.equal(feedRefusalText(englishTranslate, refusal), said);
  }
  // The part the daemon names wins over what the reason alone suggests.
  assert.equal(
    feedFieldRefusal(refused({ code, reason: "SECRET_INVALID", field: "URL" }))
      ?.field,
    "url",
  );
  assert.deepEqual(
    new Set(cases.map(([reason]) => reason)),
    new Set(RSS_FEED_REASONS),
  );
});

test("any other refusal, and a reason not known, is of no field", () => {
  for (const extensions of [
    { code: "INVALID_INPUT" },
    { code: "INVALID_INPUT", reason: "NEW_REASON" },
    { code: "FORBIDDEN", reason: "URL_INVALID" },
    { code: "REAUTH_REQUIRED" },
  ])
    assert.equal(feedFieldRefusal(refused(extensions)), null);
  assert.equal(
    feedFieldRefusal({ message: "network", graphQLErrors: [] }),
    null,
  );
});
