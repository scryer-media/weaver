// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import type { GraphQLEnumType } from "graphql";
import { cacheExchange, Client, fetchExchange } from "urql";
import { webhookApi } from "../src/next/features/webhooks/data.ts";
import {
  EVENT_GROUPS,
  filledHeaders,
  groupedEvents,
  HEADER_NAMES,
  headerWithoutValue,
  keepsStoredValue,
  listedEvents,
  lostStoredValue,
  NEW_WEBHOOK,
  offeredFacts,
  offeredHeaderNames,
  toggledEvents,
  webhookForm,
  webhookInput,
  type HeaderRow,
  type WebhookForm,
} from "../src/next/features/webhooks/form.ts";
import {
  choiceHeld,
  linkedChoice,
  switchedChoice,
  typedChoice,
  type SecretChoice,
  type SecretEdit,
} from "../src/next/features/secrets/choice.ts";
import { refusalMessage } from "../src/lib/refusal.ts";
import { webhookFieldRefusal } from "../src/next/features/webhooks/refusal.ts";
import {
  indexAtByte,
  insertAt,
} from "../src/next/features/webhooks/template-text.ts";
import {
  WEBHOOK_CONTENT_TYPES,
  WEBHOOK_FACT_KINDS,
  WEBHOOK_FAILURES,
  WEBHOOK_HEADER_PROBLEMS,
  WEBHOOK_METHODS,
  WEBHOOK_OUTCOMES,
  WEBHOOK_ROUTE_KINDS,
  WEBHOOK_SECRET_FIELDS,
  WEBHOOK_SECRET_PROBLEMS,
  WEBHOOK_TEMPLATE_FIELDS,
  WEBHOOK_TEMPLATE_PROBLEMS,
  WEBHOOK_TEST_OUTCOMES,
  type WebhookDetail,
  type WebhookEvent,
  type WebhookEventFacts,
  type WebhookInput,
  type WebhookResult,
} from "../src/next/features/webhooks/types.ts";
import {
  CONTENT_TYPE_LABELS,
  failureText,
  headerProblemText,
  OUTCOME_LABELS,
  outcomeLabel,
  secretProblemText,
  templateProblemText,
} from "../src/next/features/webhooks/words.ts";
import {
  isTorrentQueueEvent,
  readQueueEvent,
  QUEUE_EVENTS,
} from "../src/next/data/script-instances.ts";
import { englishTranslate } from "./english-translate.ts";
import {
  HEADER_FAULTS,
  servedSchema,
  TEMPLATE_FAULTS,
  webhookServer,
  type WebhookRequest,
} from "./webhook-server.ts";

/** The screens' own reads and writes, over a server that answers by the served schema. */
function connected(caching = false) {
  const server = webhookServer();
  let down = false;
  const client = new Client({
    url: "http://weaver.invalid/graphql",
    exchanges: caching ? [cacheExchange, fetchExchange] : [fetchExchange],
    preferGetMethod: false,
    requestPolicy: caching ? "cache-first" : "network-only",
    fetch: async (_input, init) => {
      if (down) throw new TypeError("no network");
      const request = JSON.parse(String(init?.body)) as WebhookRequest;
      return new Response(JSON.stringify(await server.answer(request)), {
        headers: { "content-type": "application/json" },
      });
    },
  });
  return {
    api: webhookApi(client),
    asked: () => server.requests.map((request) => request.operationName),
    last: () => server.requests.at(-1)!.variables,
    cut: (now: boolean) => {
      down = now;
    },
  };
}

function answered<T>(result: WebhookResult<T>): T {
  assert.ok(result.ok, result.ok ? "" : result.error.message);
  return result.data;
}

/** A sentence, not a key, and with nothing left to fill in. */
function reads(text: string) {
  assert.doesNotMatch(text, /^next\.|\{\{/);
  assert.notEqual(text.trim(), "");
}

const typed = (edit: SecretEdit): SecretChoice => ({ kind: "typed", edit });

const VALID: WebhookForm = {
  ...NEW_WEBHOOK,
  name: " Chat ",
  events: ["JOB_FINISHED"],
  address: " https://chat.example.org/hook ",
};

const saved = async (id: number): Promise<WebhookDetail> => {
  const webhook = answered(await connected().api.webhook(id));
  assert.ok(webhook, `the server holds webhook ${id}`);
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
    password: typed(null),
    signingSecret: typed("0123456789abcdef"),
  });
  assert.equal(changed.password, null);
  assert.equal(changed.signingSecret, "0123456789abcdef");
});

test("a password or signing secret is sent typed, linked, or removed with its link", () => {
  const link = { id: "secret-chat", name: "Chat token" };
  // What saving sends of either field, which is the same of both.
  const sent = (choice: SecretChoice) => {
    const input = webhookInput({
      ...VALID,
      password: choice,
      signingSecret: choice,
    });
    const password = { typed: input.password, id: input.passwordSecretId };
    assert.deepEqual(
      { typed: input.signingSecret, id: input.signingSecretId },
      password,
    );
    assert.equal(
      "password" in input || "passwordSecretId" in input,
      password.typed !== undefined || password.id !== undefined,
    );
    return password;
  };
  const nothing = { typed: undefined, id: undefined };
  const removed = { typed: null, id: undefined };

  // Not linked as saved: the box alone, or "No secret", changes nothing.
  assert.deepEqual(sent(switchedChoice(true, null)), nothing);
  assert.deepEqual(sent(linkedChoice(null, null)), nothing);
  assert.deepEqual(sent(switchedChoice(false, null)), nothing);
  assert.deepEqual(sent(typedChoice(undefined, null)), nothing);
  assert.deepEqual(sent(linkedChoice(link.id, null)), {
    typed: undefined,
    id: link.id,
  });

  // Linked as saved: it stays, gives way to what is typed, or goes.
  assert.deepEqual(sent(switchedChoice(true, link)), {
    typed: undefined,
    id: link.id,
  });
  assert.deepEqual(sent(switchedChoice(false, link)), removed);
  assert.deepEqual(sent(typedChoice(undefined, link)), removed);
  assert.deepEqual(sent(linkedChoice(null, link)), removed);
  assert.deepEqual(sent(typedChoice("typed", link)), {
    typed: "typed",
    id: undefined,
  });

  // Whether the webhook has one goes by the choice, and by what it held.
  assert.equal(choiceHeld(switchedChoice(true, link), true), true);
  assert.equal(choiceHeld(switchedChoice(false, link), true), false);
  assert.equal(choiceHeld(typedChoice("typed", null), false), true);
  assert.equal(choiceHeld(typedChoice(undefined, null), true), true);
  assert.equal(choiceHeld(typedChoice(undefined, null), false), false);
});

test("a linked secret is saved, read back by its name, and refused at its field", async () => {
  const { api } = connected();
  const held = answered(await api.webhook(4));
  assert.ok(held);
  assert.deepEqual(webhookForm(held).signingSecret, {
    kind: "linked",
    id: "secret-signing",
  });
  answered(await api.updateWebhook(4, webhookInput(webhookForm(held))));
  assert.deepEqual(answered(await api.webhook(4)), held);
  const save = (form: Partial<WebhookForm>) =>
    api.updateWebhook(4, webhookInput({ ...webhookForm(held), ...form }));
  answered(
    await save({
      password: linkedChoice("secret-chat", null),
      signingSecret: switchedChoice(false, held.signingSecret),
    }),
  );
  const changed = answered(await api.webhook(4));
  assert.deepEqual(changed?.passwordSecret, {
    id: "secret-chat",
    name: "Chat token",
  });
  assert.equal(changed?.hasPassword, true);
  assert.equal(changed?.signingSecret, null);
  assert.equal(changed?.hasSigningSecret, false);

  for (const [id, code] of [
    ["secret-gone", "WEBHOOK_SECRET_UNKNOWN"],
    ["secret-sealed", "WEBHOOK_SECRET_UNUSABLE"],
  ] as const) {
    const choice = linkedChoice(id, null);
    for (const [form, field] of [
      [{ password: choice }, "PASSWORD"],
      [{ signingSecret: choice }, "SIGNING_SECRET"],
    ] as const) {
      const result = await save(form);
      assert.equal(result.ok, false);
      assert.deepEqual(result.ok ? null : webhookFieldRefusal(result.error), {
        code,
        field,
      });
    }
  }
});

test("a refusal of a linked secret is placed at each part that may link one", () => {
  const refusal = (code: string, params: Record<string, unknown>) =>
    webhookFieldRefusal({
      message: code,
      graphQLErrors: [{ message: code, extensions: { code, params } }],
    });
  for (const code of WEBHOOK_SECRET_PROBLEMS) {
    for (const field of WEBHOOK_SECRET_FIELDS)
      assert.deepEqual(refusal(code, { field }), { code, field });
    assert.equal(refusal(code, { field: "NEW_FIELD" }), null);
    reads(secretProblemText(englishTranslate, code));
  }
  // One named in a text is told by its name, or without one once it is gone.
  const gone = secretProblemText(englishTranslate, "WEBHOOK_SECRET_UNKNOWN");
  for (const [name, said] of [
    ["Chat token", "Unknown secret: Chat token"],
    [null, gone],
  ] as const) {
    const template = refusal("WEBHOOK_TEMPLATE_INVALID", {
      field: "BODY",
      code: "SECRET_UNKNOWN",
      offset: 3,
      name,
    });
    assert.equal(template?.code, "WEBHOOK_TEMPLATE_INVALID");
    if (template?.code !== "WEBHOOK_TEMPLATE_INVALID") return;
    assert.equal(templateProblemText(englishTranslate, template.problem), said);
    const header = refusal("WEBHOOK_HEADER_INVALID", {
      index: 2,
      reason: "SECRET_UNKNOWN",
      name,
    });
    assert.equal(header?.code, "WEBHOOK_HEADER_INVALID");
    if (header?.code !== "WEBHOOK_HEADER_INVALID") return;
    assert.equal(header.problem.index, 2);
    assert.equal(headerProblemText(englishTranslate, header.problem), said);
  }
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

test("a header named without a value is told at its row, and a stored value left alone is one", async () => {
  const [stored] = webhookForm(await saved(1)).headers;
  assert.ok(stored);
  const added = { key: 9, name: "auth", value: "", storedAs: null };
  const missing = (key: number, index: number) => ({
    key,
    problem: { index, reason: "VALUE_MISSING", limit: null, name: null },
  });
  assert.equal(headerWithoutValue([]), null);
  assert.equal(headerWithoutValue([stored]), null);
  assert.deepEqual(headerWithoutValue([stored, added]), missing(9, 1));
  assert.deepEqual(
    headerWithoutValue([{ ...added, value: "  " }]),
    missing(9, 0),
  );
  assert.equal(headerWithoutValue([{ ...added, value: "token" }]), null);
  // A blank row is not sent, and one without a name is another refusal.
  assert.equal(headerWithoutValue([{ ...added, name: " " }]), null);
  // Under another name, or typed over with blanks, the stored one is not kept.
  for (const change of [{ name: "X-Other" }, { value: " " }])
    assert.deepEqual(
      headerWithoutValue([{ ...stored, ...change }]),
      missing(stored.key, 0),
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

test("events are listed under their headings, in the order a download goes through them", () => {
  const listed = (events: readonly WebhookEvent[]) =>
    groupedEvents(events.map((event) => ({ event, facts: [] }))).map(
      ({ group, events: under }) => [group, under.map(({ event }) => event)],
    );
  const ordered = [
    [
      "jobs",
      [
        "JOB_ADDED",
        "URL_COMPLETED",
        "FILE_DOWNLOADED",
        "JOB_DOWNLOADED",
        "JOB_FINISHED",
        "JOB_DELETED",
      ],
    ],
    [
      "usenet",
      ["NZB_ADDED", "NZB_NAMED", "NZB_DOWNLOADED", "NZB_MARKED", "NZB_DELETED"],
    ],
    [
      "torrents",
      [
        "TORRENT_ADDED",
        "TORRENT_DOWNLOADED",
        "TORRENT_MARKED",
        "SEEDING_FINISHED",
        "SEEDING_STOPPED",
        "TORRENT_DELETED",
        "CROSS_SEED_ADDED",
        "CROSS_SEED_FAILED",
      ],
    ],
    ["quota", ["QUOTA_NORMAL", "QUOTA_TRICKLE", "QUOTA_STOPPED"]],
    ["routes", ["ROUTE_UP", "ROUTE_DOWN"]],
  ];
  assert.deepEqual(listed(QUEUE_EVENTS), ordered);
  assert.deepEqual(listed([...QUEUE_EVENTS].reverse()), ordered);
  // One this page does not know is still listed, last.
  assert.deepEqual(listed([readQueueEvent("GONE")!, "NZB_ADDED"]), [
    ["usenet", ["NZB_ADDED"]],
    ["unknown", ["GONE"]],
  ]);
  // Every event there is, once.
  assert.deepEqual(
    listed(QUEUE_EVENTS)
      .flatMap(([, events]) => events)
      .sort(),
    [...QUEUE_EVENTS].sort(),
  );
  assert.deepEqual(listed(["ROUTE_DOWN", "NZB_ADDED"]), [
    ["usenet", ["NZB_ADDED"]],
    ["routes", ["ROUTE_DOWN"]],
  ]);
  assert.deepEqual(listed([]), []);
  for (const group of EVENT_GROUPS)
    reads(englishTranslate(`next.webhooks.eventGroup.${group}`));
});

test("a header row offers the standard names, no other row's and none the server sets", () => {
  const row = (key: number, name: string): HeaderRow => ({
    key,
    name,
    value: "",
    storedAs: null,
  });
  const offered = (name: string, others: string[] = [], basicLogin = false) => {
    const own = row(0, name);
    const rows = [own, ...others.map((other, at) => row(at + 1, other))];
    return offeredHeaderNames(own, rows, basicLogin);
  };
  assert.deepEqual(offered(""), [...HEADER_NAMES]);
  const without = (...left: string[]) =>
    HEADER_NAMES.filter((name) => !left.includes(name));
  assert.deepEqual(
    offered("", ["x-auth-TOKEN ", "X-Own-Name"]),
    without("X-Auth-Token"),
  );
  // The row's own name is not another row's.
  assert.deepEqual(offered("Cookie"), [...HEADER_NAMES]);
  // A username or password is itself sent as Authorization.
  assert.deepEqual(offered("", [], true), without("Authorization"));

  // Those `weaver-server-webhook-message` and `weaver-server-webhooks` refuse.
  const refused = [
    "host",
    "content-length",
    "content-type",
    "transfer-encoding",
    "connection",
    "upgrade",
    "webhook-id",
    "webhook-timestamp",
    "webhook-signature",
  ];
  for (const name of HEADER_NAMES)
    assert.equal(refused.includes(name.toLowerCase()), false, name);
});

test("on a server without torrents only the torrent events a webhook already has are listed", () => {
  const offered: WebhookEventFacts[] = QUEUE_EVENTS.map((event) => ({
    event,
    facts: [],
  }));
  const listed = (available: boolean, kept: readonly WebhookEvent[] = []) =>
    listedEvents(offered, available, kept).map((entry) => entry.event);
  assert.deepEqual(listed(true), [...QUEUE_EVENTS]);
  assert.deepEqual(
    listed(false),
    QUEUE_EVENTS.filter((event) => !isTorrentQueueEvent(event)),
  );
  // A stored one stays in its place, ticked, and can be taken out alone.
  const stored: WebhookEvent[] = ["SEEDING_STOPPED", "JOB_FINISHED"];
  assert.deepEqual(
    listed(false, stored).filter((event) => isTorrentQueueEvent(event)),
    ["SEEDING_STOPPED"],
  );
  assert.deepEqual(
    toggledEvents(
      stored,
      "SEEDING_STOPPED",
      false,
      listedEvents(offered, false, stored),
    ),
    ["JOB_FINISHED"],
  );
  // Another event ticked beside it leaves it as it is.
  assert.deepEqual(
    toggledEvents(
      stored,
      "NZB_ADDED",
      true,
      listedEvents(offered, false, stored),
    ),
    ["NZB_ADDED", "SEEDING_STOPPED", "JOB_FINISHED"],
  );
});

test("every list of values here is the served schema's own, in its order", () => {
  const served = (name: string) =>
    (servedSchema.getType(name) as GraphQLEnumType)
      .getValues()
      .map((value) => value.name);
  for (const [name, values] of [
    ["ScriptQueueEvent", QUEUE_EVENTS],
    ["WebhookMethod", WEBHOOK_METHODS],
    ["WebhookContentType", WEBHOOK_CONTENT_TYPES],
    ["WebhookOutcome", WEBHOOK_OUTCOMES],
    ["WebhookFailure", WEBHOOK_FAILURES],
    ["WebhookTemplateField", WEBHOOK_TEMPLATE_FIELDS],
    ["WebhookTemplateProblemCode", WEBHOOK_TEMPLATE_PROBLEMS],
    ["WebhookRouteKind", WEBHOOK_ROUTE_KINDS],
    ["WebhookFactKind", WEBHOOK_FACT_KINDS],
    ["WebhookTestOutcome", WEBHOOK_TEST_OUTCOMES],
  ] as const)
    assert.deepEqual(served(name), [...values], name);
});

test("each question the screens ask is one the schema answers, in the shape they read", async () => {
  const { api, last } = connected();
  const page = answered(await api.webhooks({ limit: 2, after: null }));
  assert.deepEqual(
    page.webhooks.map(({ id, destination }) => ({ id, destination })),
    [
      { id: 1, destination: "https://chat.example.org:443" },
      { id: 2, destination: "http://library.example.org:8096" },
    ],
  );
  assert.equal(page.nextAfter, 2);
  const rest = answered(await api.webhooks({ limit: 2, after: 2 }));
  assert.deepEqual(
    rest.webhooks.map(({ id, lastDelivery }) => [id, lastDelivery?.outcome]),
    [
      [3, undefined],
      [4, "DELIVERED"],
    ],
  );
  assert.equal(rest.nextAfter, null);

  assert.equal(answered(await api.webhook(99)), null);
  assert.deepEqual(answered(await api.webhookNames())[0], {
    id: 1,
    name: "Chat",
  });
  assert.deepEqual(answered(await api.webhookRoutes()).slice(0, 3), [
    { kind: "OUTBOUND", feedId: null, feedName: null },
    { kind: "CROSS_SEED_SEARCH", feedId: null, feedName: null },
    { kind: "RSS_FEED", feedId: 4, feedName: "Linux images" },
  ]);
  const facts = answered(await api.webhookEventFacts());
  assert.deepEqual(
    facts.map(({ event }) => event),
    QUEUE_EVENTS.filter((event) => event !== "NZB_NAMED"),
  );

  const preview = (template: string) =>
    api.previewWebhookTemplate({
      field: "BODY",
      template,
      contentType: "TEXT",
      events: ["JOB_FINISHED"],
      sample: "JOB_FINISHED",
    });
  assert.deepEqual(answered(await preview("{event}: {status}")), {
    text: "JOB_FINISHED: complete",
    problem: null,
  });
  assert.deepEqual(answered(await preview("{name|shout}")), {
    text: null,
    problem: {
      code: "UNKNOWN_FILTER",
      offset: 6,
      limit: null,
      filter: "shout",
      name: null,
    },
  });

  assert.deepEqual(answered(await api.testWebhook(2, "JOB_FINISHED")), {
    outcome: "FAILED",
    cause: "HTTP_STATUS",
    httpStatus: 503,
    durationMs: 212,
  });
  assert.deepEqual(last(), { id: 2, event: "JOB_FINISHED" });
});

test("a change answers with the webhook as the list shows it", async () => {
  const { api } = connected();
  const added = answered(await api.addWebhook(webhookInput(VALID)));
  assert.deepEqual(added, {
    id: 5,
    name: "Chat",
    enabled: true,
    destination: "https://chat.example.org:443",
    events: ["JOB_FINISHED"],
    lastDelivery: null,
  });
  assert.equal(answered(await api.setWebhookEnabled(5, false)).enabled, false);
  const feed = { kind: "RSS_FEED", feedId: 7 } as const;
  answered(await api.updateWebhook(5, webhookInput({ ...VALID, route: feed })));
  assert.deepEqual(answered(await api.webhook(5))?.route, feed);
  assert.equal(answered(await api.removeWebhook(5)), true);
  const gone = await api.removeWebhook(5);
  assert.equal(gone.ok, false);
  if (gone.ok) return;
  assert.equal(
    refusalMessage(englishTranslate, gone.error),
    "This webhook no longer exists.",
  );
});

test("a save that leaves the secrets alone keeps them, and says nothing of them", async () => {
  const { api, last } = connected();
  const held = answered(await api.webhook(1));
  assert.ok(held);
  answered(await api.updateWebhook(1, webhookInput(webhookForm(held))));
  const input = last().input as Record<string, unknown>;
  assert.equal("password" in input, false);
  assert.equal("signingSecret" in input, false);
  assert.deepEqual(input.headers, [
    { name: "X-Api-Key" },
    { name: "X-Source" },
  ]);
  assert.deepEqual(answered(await api.webhook(1)), held);

  answered(
    await api.updateWebhook(
      1,
      webhookInput({
        ...webhookForm(held),
        signingSecret: typed(null),
        headers: [],
      }),
    ),
  );
  assert.deepEqual(answered(await api.webhook(1)), {
    ...held,
    hasSigningSecret: false,
    headers: [],
  });
});

test("an address that does not open is empty in the form, and the webhook is still listed and switched", async () => {
  const { api } = connected();
  const held = answered(await api.webhook(3));
  assert.equal(held?.address, null);
  assert.equal(webhookForm(held!).address, "");
  assert.equal(
    answered(await api.setWebhookEnabled(3, true)).destination,
    "https://monitoring.example.org:443",
  );
});

test("the events and their facts are asked for once, and again after a failure", async () => {
  const { api, asked, cut } = connected();
  cut(true);
  const failed = await api.webhookEventFacts();
  assert.equal(failed.ok, false);
  cut(false);
  const first = answered(await api.webhookEventFacts());
  assert.equal(answered(await api.webhookEventFacts()), first);
  assert.deepEqual(asked(), ["WebhookEventFacts"]);
});

test("a refused template or header is placed at its field, and an unknown reason is not", async () => {
  const { api } = connected();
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
      headers: [good, value === undefined ? { name } : { name, value }],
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

test("a signing secret is refused by the key it stands for, and a blank header value on add and update", async () => {
  const { api } = connected();
  const saves = (form: Partial<WebhookForm>) => {
    const input = webhookInput({ ...VALID, ...form });
    return [() => api.addWebhook(input), () => api.updateWebhook(1, input)];
  };
  const key = (bytes: number) => Buffer.alloc(bytes, 0xfb).toString("base64");
  const unpadded = (bytes: number) => key(bytes).replace(/=+$/, "");
  const length =
    "The signing secret must hold 16 to 512 bytes once decoded from base64.";
  const notBase64 =
    "Write the signing secret in base64, with or without whsec_ ahead of it.";
  for (const [signingSecret, said] of [
    // Long enough as text, and too short as a key.
    [key(15), length],
    [`whsec_${key(15)}`, length],
    [key(16), null],
    [`whsec_${key(16)}`, null],
    [unpadded(16), null],
    [`whsec_${unpadded(16)}`, null],
    // Too long as text, and not as a key.
    [key(512), null],
    [key(513), length],
    ["correct horse battery staple", notBase64],
    ["whsec_this is not base64", notBase64],
    // The URL alphabet is another one.
    [key(16).replaceAll("+", "-").replaceAll("/", "_"), notBase64],
  ] as const) {
    for (const save of saves({ signingSecret: typed(signingSecret) })) {
      const result = await save();
      assert.equal(
        result.ok ? null : refusalMessage(englishTranslate, result.error),
        said,
        signingSecret,
      );
    }
  }
  for (const value of ["", " \t"]) {
    const headers = [{ key: 1, name: "X-Blank", value, storedAs: null }];
    for (const save of saves({ headers })) {
      const result = await save();
      const refusal = result.ok ? null : webhookFieldRefusal(result.error);
      assert.equal(refusal?.code, "WEBHOOK_HEADER_INVALID");
      if (refusal?.code !== "WEBHOOK_HEADER_INVALID") return;
      assert.equal(refusal.problem.reason, "VALUE_MISSING");
    }
  }
});

test("a made signing secret is another one each time, is taken as it is, and is nowhere but in the save", async () => {
  // Of a client that would answer again from what it holds.
  const { api, asked, last } = connected(true);
  const first = answered(await api.newWebhookSecret());
  const second = answered(await api.newWebhookSecret());
  assert.match(first, /^whsec_[A-Za-z0-9+/]{43}=$/);
  assert.notEqual(second, first);
  assert.deepEqual(asked(), ["NewWebhookSecret", "NewWebhookSecret"]);
  const row = answered(
    await api.addWebhook(
      webhookInput({ ...VALID, signingSecret: typed(second) }),
    ),
  );
  assert.equal((last().input as WebhookInput).signingSecret, second);
  // Once saved it is only said to be there, and a save of the rest leaves it out.
  const held = answered(await api.webhook(row.id));
  assert.ok(held);
  assert.equal(held.hasSigningSecret, true);
  assert.equal(JSON.stringify(held).includes("whsec_"), false);
  assert.deepEqual(webhookForm(held).signingSecret, typed(undefined));
});

test("every outcome, cause and content type has words, and the server says each", async () => {
  const seen = { outcomes: new Set<string>(), causes: new Set<string>() };
  const { api } = connected();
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

test("a value this page does not know is kept, sent back and told as unknown", async () => {
  const answers: Record<string, unknown> = {
    webhook: {
      ...(await saved(1)),
      method: "PATCH",
      contentType: "XML",
      route: { kind: "OWN", feedId: null },
      bodyTemplate: "x",
    },
    testWebhook: {
      outcome: "HELD",
      cause: "ASLEEP",
      httpStatus: null,
      durationMs: 1,
    },
  };
  const api = webhookApi(
    new Client({
      url: "http://weaver.invalid/graphql",
      exchanges: [fetchExchange],
      preferGetMethod: false,
      fetch: async () =>
        new Response(JSON.stringify({ data: answers }), {
          headers: { "content-type": "application/json" },
        }),
    }),
  );
  const webhook = answered(await api.webhook(1));
  assert.ok(webhook);
  const input = webhookInput(webhookForm(webhook));
  assert.equal(input.method, "PATCH");
  assert.equal(input.contentType, "XML");
  assert.deepEqual(input.route, { kind: "OWN", feedId: null });
  const tested = answered(await api.testWebhook(1, "JOB_ADDED"));
  assert.ok(tested.cause);
  assert.equal(outcomeLabel(englishTranslate, tested.outcome), "Unknown: HELD");
  assert.equal(
    failureText(englishTranslate, tested.cause, null),
    "Unknown: ASLEEP",
  );
});
