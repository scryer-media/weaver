// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { readFileSync } from "node:fs";
import {
  FEED_FAULT_LABELS,
  feedFailureText,
  type RssFeedFault,
} from "../src/next/features/rss/fault.ts";
import {
  feedForm,
  feedInput,
  NEW_FEED,
  newFeedInput,
  type EditedFeed,
  type FeedForm,
} from "../src/next/features/rss/form.ts";
import {
  directLeg,
  routeInput,
  type NetworkRoute,
} from "../src/lib/networking.ts";
import { feedFieldRefusal } from "../src/next/features/rss/refusal.ts";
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

test("a new feed is added with the route chosen for it, and only then", () => {
  const form = { ...NEW_FEED, name: "I2P", url: "http://feed.i2p/rss" };
  assert.deepEqual(newFeedInput(form), feedInput(form));

  const route: NetworkRoute = {
    failover: "REDISTRIBUTE",
    legs: [
      {
        ...directLeg(),
        path: {
          kind: "LADDER",
          directFallback: false,
          rungs: [{ kind: "PROXY", proxyId: 7, poolId: null, chainIds: [] }],
        },
      },
    ],
  };
  const routed = newFeedInput({ ...form, route });
  assert.ok("route" in routed);
  assert.deepEqual(routed.route, routeInput(route));
  assert.equal("routing" in routed, false);

  // Behind the kill switch nothing may leave, whatever route was chosen.
  const { route: chosen, ...held } = {
    route: undefined,
    ...newFeedInput({ ...form, route, killSwitch: true }),
  };
  assert.equal(chosen, undefined);
  assert.deepEqual(held, {
    ...feedInput(form),
    enabled: false,
    routing: { proxyIds: [], allowDirect: false },
  });
  // A saved feed keeps its route, which is set under Networking.
  assert.equal("route" in feedInput({ ...form, route }), false);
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

test("each reason is shown at its field", () => {
  const code = "INVALID_INPUT";
  const cases = [
    ["URL_INVALID", null, "url"],
    ["SECRET_MISPLACED", null, "url"],
    ["SECRET_UNKNOWN", "Nobody", "url"],
    ["SECRET_UNKNOWN", null, "password"],
    ["SECRET_INVALID", null, "password"],
    ["I2P_HOST_OFF_I2P", null, "url"],
    ["OTHER_HOST_ON_I2P", null, "url"],
    ["HTTPS_ON_I2P", null, "url"],
  ] as const;
  for (const [reason, name, field] of cases)
    assert.deepEqual(
      feedFieldRefusal(
        refused({ code, reason, ...(name === null ? {} : { name }) }),
      ),
      { field, refusal: { reason, name, allowed: "PATH_AND_QUERY" } },
    );
  // The part the daemon names wins over what the reason alone suggests.
  for (const [reason, field, shown] of [
    ["SECRET_INVALID", "URL", "url"],
    ["URL_INVALID", "PASSWORD", "password"],
    ["SECRET_INVALID", "NEW_PART", "password"],
  ])
    assert.equal(
      feedFieldRefusal(refused({ code, reason, field }))?.field,
      shown,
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

test("a failed feed says its cause by code, else the daemon's words", () => {
  const text = (lastFault: string | null, lastError: string | null) =>
    feedFailureText(englishTranslate, {
      lastFault: lastFault as RssFeedFault | null,
      lastError,
    });
  assert.equal(text(null, null), null);
  assert.equal(text(null, "HTTP 404"), "HTTP 404");
  assert.equal(
    text("I2P_HOST_OFF_I2P", "said by the daemon"),
    "I2P address on a route without I2P",
  );
  assert.equal(text("NEW_FAULT", "said by the daemon"), "Unknown: NEW_FAULT");
});

test("every cause the server names has a text", () => {
  const schema = readFileSync(
    new URL("../../../api/graphql/schema.graphql", import.meta.url),
    "utf8",
  );
  const body = /enum RssFeedFault \{([^}]*)\}/.exec(schema)![1]!;
  const causes = [...body.matchAll(/^\t([A-Z][A-Z0-9_]*)$/gm)].map(
    ([, cause]) => cause!,
  );
  assert.deepEqual(causes.sort(), Object.keys(FEED_FAULT_LABELS).sort());
  for (const cause of causes) {
    const lastFault = cause as RssFeedFault;
    const text = feedFailureText(englishTranslate, {
      lastFault,
      lastError: null,
    });
    assert.ok(text && !text.includes("next."), cause);
  }
});
