// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  fixtureWebhookApi,
  HEADER_FAULTS,
  TEMPLATE_FAULTS,
} from "../src/next/features/webhooks/fixtures.ts";
import {
  filledHeaders,
  keepsStoredValue,
  lostStoredValue,
  NEW_WEBHOOK,
  offeredFacts,
  routeOffered,
  toggledEvents,
  webhookForm,
  webhookInput,
  type WebhookForm,
} from "../src/next/features/webhooks/form.ts";
import { webhookFieldRefusal } from "../src/next/features/webhooks/refusal.ts";
import {
  indexAtByte,
  insertAt,
} from "../src/next/features/webhooks/template-text.ts";
import {
  WEBHOOK_CONTENT_TYPES,
  WEBHOOK_FAILURES,
  WEBHOOK_HEADER_PROBLEMS,
  WEBHOOK_OUTCOMES,
  WEBHOOK_TEMPLATE_PROBLEMS,
  type WebhookDetail,
  type WebhookEventFacts,
  type WebhookResult,
} from "../src/next/features/webhooks/types.ts";
import {
  CONTENT_TYPE_LABELS,
  failureText,
  headerProblemText,
  OUTCOME_LABELS,
  templateProblemText,
} from "../src/next/features/webhooks/words.ts";
import { englishTranslate } from "./english-translate.ts";

function answered<T>(result: WebhookResult<T>): T {
  assert.ok(result.ok, "the fixture answers");
  return result.data;
}

/** A sentence, not a key, and with nothing left to fill in. */
function reads(text: string) {
  assert.doesNotMatch(text, /^next\.|\{\{/);
  assert.notEqual(text.trim(), "");
}

const VALID: WebhookForm = {
  ...NEW_WEBHOOK,
  name: " Chat ",
  events: ["JOB_FINISHED"],
  address: " https://chat.example.org/hook ",
};

const saved = async (id: number): Promise<WebhookDetail> => {
  const webhook = answered(await fixtureWebhookApi().webhook(id));
  assert.ok(webhook, `the fixture holds webhook ${id}`);
  return webhook;
};

test("a byte of a template is found again in its text, whatever comes before it", () => {
  const text = "aé📦日z";
  const bytes = new TextEncoder();
  for (const [index, character] of [...text].entries()) {
    const before = [...text].slice(0, index).join("");
    const start = bytes.encode(before).length;
    for (let byte = 0; byte < bytes.encode(character).length; byte += 1)
      assert.equal(indexAtByte(text, start + byte), before.length);
  }
  assert.equal(indexAtByte(text, bytes.encode(text).length), text.length);
  assert.equal(indexAtByte(text, 1000), text.length);
  assert.equal(indexAtByte("", 0), 0);
});

test("a fact takes the place of what is selected and leaves the caret after it", () => {
  assert.deepEqual(insertAt("a XX b", "{name}", 2, 4), {
    text: "a {name} b",
    caret: 8,
  });
  assert.deepEqual(insertAt("", "{name}", 0, 0), { text: "{name}", caret: 6 });
});

test("the default body is sent as no template, and as JSON whatever was chosen before", () => {
  const typed = { contentType: "TEXT", template: "{name}" } as const;
  const input = (form: Partial<WebhookForm>) => {
    const { contentType, bodyTemplate } = webhookInput({
      ...VALID,
      ...typed,
      ...form,
    });
    return { contentType, bodyTemplate };
  };
  const none = { contentType: "JSON", bodyTemplate: null };
  assert.deepEqual(input({ body: "DEFAULT" }), none);
  assert.deepEqual(input({ body: "TEMPLATE", method: "GET" }), none);
  assert.deepEqual(input({ body: "TEMPLATE" }), {
    contentType: "TEXT",
    bodyTemplate: "{name}",
  });
  assert.equal(webhookInput(VALID).name, "Chat");
  assert.equal(webhookInput(VALID).address, "https://chat.example.org/hook");
});

test("an untouched secret is left out of a save, a cleared one is null, a typed one is sent", async () => {
  const form = webhookForm(await saved(1));
  const kept = webhookInput(form);
  assert.equal("password" in kept, false);
  assert.equal("signingSecret" in kept, false);
  const changed = webhookInput({
    ...form,
    password: null,
    signingSecret: "0123456789abcdef",
  });
  assert.equal(changed.password, null);
  assert.equal(changed.signingSecret, "0123456789abcdef");
});

test("a stored header value stays with its name and never with another", async () => {
  const [stored] = webhookForm(await saved(1)).headers;
  assert.ok(stored);
  assert.equal(keepsStoredValue(stored), true);
  const cased = { ...stored, name: stored.name.toLowerCase() };
  assert.equal(keepsStoredValue(cased), true);
  const renamed = { ...stored, name: "X-Other" };
  assert.equal(keepsStoredValue(renamed), false);
  assert.equal(lostStoredValue(renamed), true);
  const replaced = { ...renamed, value: "new" };
  assert.equal(lostStoredValue(replaced), false);
  const added = { key: 9, name: "X-New", value: "", storedAs: null };
  const blank = { ...added, name: " " };
  // A blank row is not sent, so a refused header's place is counted without it.
  assert.deepEqual(filledHeaders([blank, stored, added]), [stored, added]);
  assert.deepEqual(
    webhookInput({ ...VALID, headers: [blank, stored, replaced, added] })
      .headers,
    [
      { name: stored.name },
      { name: "X-Other", value: "new" },
      { name: "X-New", value: "" },
    ],
  );
});

test("the facts offered are those of any chosen event, marked where one lacks them", () => {
  const offered: WebhookEventFacts[] = [
    {
      event: "JOB_FINISHED",
      facts: [
        { name: "name", kind: "TEXT" },
        { name: "tags", kind: "LIST" },
      ],
    },
    { event: "URL_COMPLETED", facts: [{ name: "url", kind: "TEXT" }] },
    { event: "NZB_ADDED", facts: [{ name: "name", kind: "TEXT" }] },
  ];
  assert.deepEqual(offeredFacts([], offered), []);
  assert.deepEqual(offeredFacts(["NZB_ADDED", "JOB_FINISHED"], offered), [
    { name: "name", kind: "TEXT", everyEvent: true },
    { name: "tags", kind: "LIST", everyEvent: false },
  ]);
  // Events are kept in the server's order, not in the order they were ticked.
  assert.deepEqual(
    toggledEvents(["NZB_ADDED"], "JOB_FINISHED", true, offered),
    ["JOB_FINISHED", "NZB_ADDED"],
  );
  assert.deepEqual(
    toggledEvents(["JOB_FINISHED", "NZB_ADDED"], "NZB_ADDED", false, offered),
    ["JOB_FINISHED"],
  );
});

test("a feed that is gone is no longer a route on offer", async () => {
  const routes = answered(await fixtureWebhookApi().webhookRoutes());
  assert.equal(routeOffered((await saved(2)).route, routes), true);
  assert.equal(routeOffered((await saved(3)).route, routes), false);
});

test("a refused template or header is placed at its field, and an unknown reason is not", async () => {
  const api = fixtureWebhookApi();
  const refusalOf = async (form: Partial<WebhookForm>) => {
    const result = await api.addWebhook(webhookInput({ ...VALID, ...form }));
    assert.equal(result.ok, false);
    return result.ok ? null : result.error;
  };
  for (const code of WEBHOOK_TEMPLATE_PROBLEMS) {
    const { template, problem } = TEMPLATE_FAULTS[code];
    for (const form of [
      { body: "TEMPLATE", template },
      { address: template },
    ] as const) {
      const error = await refusalOf(form);
      assert.ok(error);
      const refusal = webhookFieldRefusal(error);
      assert.equal(refusal?.code, "WEBHOOK_TEMPLATE_INVALID");
      if (refusal?.code !== "WEBHOOK_TEMPLATE_INVALID") return;
      assert.equal(refusal.field, "address" in form ? "ADDRESS" : "BODY");
      assert.equal(refusal.problem.code, code);
      assert.equal(refusal.problem.offset, problem.offset ?? null);
      reads(templateProblemText(englishTranslate, refusal.problem));
    }
  }
  for (const reason of WEBHOOK_HEADER_PROBLEMS) {
    const { name, value } = HEADER_FAULTS[reason];
    const good = { name: "X-Good", value: "good" };
    const result = await api.addWebhook({
      ...webhookInput(VALID),
      headers: [good, { name, value }],
    });
    assert.equal(result.ok, false);
    const refusal = result.ok ? null : webhookFieldRefusal(result.error);
    assert.equal(refusal?.code, "WEBHOOK_HEADER_INVALID");
    if (refusal?.code !== "WEBHOOK_HEADER_INVALID") return;
    assert.equal(refusal.problem.index, 1);
    assert.equal(refusal.problem.reason, reason);
    reads(headerProblemText(englishTranslate, refusal.problem));
  }
  const unplaced = (code: string, params: Record<string, unknown>) =>
    webhookFieldRefusal({
      message: code,
      graphQLErrors: [{ message: code, extensions: { code, params } }],
    } as Parameters<typeof webhookFieldRefusal>[0]);
  assert.equal(
    unplaced("WEBHOOK_TEMPLATE_INVALID", { field: "BODY", code: "NEW_CODE" }),
    null,
  );
  assert.equal(unplaced("WEBHOOK_LIMIT_REACHED", { limit: 100 }), null);
});

test("every outcome, cause and content type has words, and the fixtures show each", async () => {
  const seen = { outcomes: new Set<string>(), causes: new Set<string>() };
  const api = fixtureWebhookApi();
  let before: number | null = null;
  let pages = 0;
  do {
    const page = answered(
      await api.webhookDeliveries({ webhookId: 1, limit: 25, before }),
    );
    for (const delivery of page.deliveries) {
      seen.outcomes.add(delivery.outcome);
      if (delivery.cause === null) continue;
      seen.causes.add(delivery.cause);
      reads(failureText(englishTranslate, delivery.cause, delivery.httpStatus));
    }
    pages += 1;
    before = page.nextBefore;
  } while (before !== null);
  assert.equal(pages, 3);
  assert.deepEqual([...seen.outcomes].sort(), [...WEBHOOK_OUTCOMES].sort());
  assert.deepEqual([...seen.causes].sort(), [...WEBHOOK_FAILURES].sort());
  for (const outcome of WEBHOOK_OUTCOMES)
    reads(englishTranslate(OUTCOME_LABELS[outcome]));
  for (const type of WEBHOOK_CONTENT_TYPES)
    reads(englishTranslate(CONTENT_TYPE_LABELS[type]));
});
