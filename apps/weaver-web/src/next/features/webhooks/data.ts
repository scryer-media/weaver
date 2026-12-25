// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useClient,
  type Client,
  type OperationContext,
  type OperationResult,
} from "urql";
import {
  ADD_WEBHOOK_MUTATION,
  NEW_WEBHOOK_SECRET_QUERY,
  PREVIEW_WEBHOOK_TEMPLATE_QUERY,
  REMOVE_WEBHOOK_MUTATION,
  SET_WEBHOOK_ENABLED_MUTATION,
  TEST_WEBHOOK_MUTATION,
  UPDATE_WEBHOOK_MUTATION,
  WEBHOOK_DELIVERIES_QUERY,
  WEBHOOK_EVENT_FACTS_QUERY,
  WEBHOOK_NAMES_QUERY,
  WEBHOOK_QUERY,
  WEBHOOK_ROUTES_QUERY,
  WEBHOOKS_QUERY,
} from "../../../graphql/webhooks.ts";
import { readNamed } from "../../data/named.ts";
import { readQueueEvent } from "../../data/script-instances.ts";
import {
  WEBHOOK_CONTENT_TYPES,
  WEBHOOK_FACT_KINDS,
  WEBHOOK_FAILURES,
  WEBHOOK_METHODS,
  WEBHOOK_OUTCOMES,
  WEBHOOK_ROUTE_KINDS,
  WEBHOOK_TEMPLATE_PROBLEMS,
  WEBHOOK_TEST_OUTCOMES,
  type WebhookApi,
  type WebhookDeliveryPage,
  type WebhookDetail,
  type WebhookEvent,
  type WebhookEventFacts,
  type WebhookPreview,
  type WebhookResult,
  type WebhookRoute,
  type WebhookRow,
  type WebhookTestResult,
} from "./types.ts";

/** `T` as the server answers it, its enum values not read yet. */
type Unread<T> = T extends string
  ? string
  : T extends readonly (infer Entry)[]
    ? readonly Unread<Entry>[]
    : T extends object
      ? { [Key in keyof T]: Unread<T[Key]> }
      : T;

const readEvents = (named: readonly string[]): WebhookEvent[] =>
  named.map(readQueueEvent).filter((event) => event !== null);

/** Each of `answered` with its event read; the server names one in every row. */
function withEvent<T extends { event: string }>(answered: readonly T[]) {
  return answered.flatMap((row) => {
    const event = readQueueEvent(row.event);
    return event === null ? [] : [{ ...row, event }];
  });
}

const readCause = (named: string | null) =>
  named === null ? null : readNamed(WEBHOOK_FAILURES, named);

const readRow = (row: Unread<WebhookRow>): WebhookRow => ({
  ...row,
  events: readEvents(row.events),
  lastDelivery:
    row.lastDelivery === null
      ? null
      : {
          ...row.lastDelivery,
          outcome: readNamed(WEBHOOK_OUTCOMES, row.lastDelivery.outcome),
        },
});

const readRoute = <T extends Unread<WebhookRoute>>(route: T) => ({
  ...route,
  kind: readNamed(WEBHOOK_ROUTE_KINDS, route.kind),
});

const readDetail = (detail: Unread<WebhookDetail>): WebhookDetail => ({
  ...detail,
  events: readEvents(detail.events),
  method: readNamed(WEBHOOK_METHODS, detail.method),
  route: readRoute(detail.route),
  contentType: readNamed(WEBHOOK_CONTENT_TYPES, detail.contentType),
});

const readDeliveries = (
  page: Unread<WebhookDeliveryPage>,
): WebhookDeliveryPage => ({
  ...page,
  deliveries: withEvent(page.deliveries).map((delivery) => ({
    ...delivery,
    outcome: readNamed(WEBHOOK_OUTCOMES, delivery.outcome),
    cause: readCause(delivery.cause),
  })),
});

const readEventFacts = (
  answered: readonly Unread<WebhookEventFacts>[],
): WebhookEventFacts[] =>
  withEvent(answered).map((entry) => ({
    ...entry,
    facts: entry.facts.map((fact) => ({
      ...fact,
      kind: readNamed(WEBHOOK_FACT_KINDS, fact.kind),
    })),
  }));

const readPreview = (preview: Unread<WebhookPreview>): WebhookPreview =>
  preview.problem === null
    ? preview
    : {
        text: null,
        problem: {
          ...preview.problem,
          code: readNamed(WEBHOOK_TEMPLATE_PROBLEMS, preview.problem.code),
        },
      };

const readTest = (test: Unread<WebhookTestResult>): WebhookTestResult => ({
  ...test,
  outcome: readNamed(WEBHOOK_TEST_OUTCOMES, test.outcome),
  cause: readCause(test.cause),
});

/** An answer read, or the refusal as it is. */
const readAs = <A, T>(
  answer: WebhookResult<A>,
  read: (data: A) => T,
): WebhookResult<T> =>
  answer.ok ? { ok: true, data: read(answer.data) } : answer;

/** The one field `Name` of an answer: what `WebhookApi` makes of it, not read yet. */
type Answer<Name extends keyof WebhookApi> = Record<
  Name,
  Unread<Extract<Awaited<ReturnType<WebhookApi[Name]>>, { ok: true }>["data"]>
>;

/** What was answered, or the refusal. */
function result<Data, T>(
  { data, error }: OperationResult<Data>,
  read: (data: Data) => T,
): WebhookResult<T> {
  if (error === undefined && data !== undefined && data !== null)
    return { ok: true, data: read(data) };
  return {
    ok: false,
    error: error ?? {
      message: "The server sent no answer.",
      graphQLErrors: [],
    },
  };
}

/** The webhooks the server behind `client` holds. */
export function webhookApi(client: Client): WebhookApi {
  const query = async <Name extends keyof WebhookApi>(
    name: Name,
    document: typeof WEBHOOKS_QUERY,
    variables: Record<string, unknown> = {},
    context?: Partial<OperationContext>,
  ) =>
    result(
      await client
        .query<Answer<Name>>(document, variables, context)
        .toPromise(),
      (data) => data[name],
    );
  const mutate = async <Name extends keyof WebhookApi>(
    name: Name,
    document: typeof WEBHOOKS_QUERY,
    variables: Record<string, unknown>,
  ) =>
    result(
      await client.mutation<Answer<Name>>(document, variables).toPromise(),
      (data) => data[name],
    );
  // The events and their facts are the server's own and never change under it.
  let facts: readonly WebhookEventFacts[] | null = null;

  return {
    webhooks: async (page) =>
      readAs(await query("webhooks", WEBHOOKS_QUERY, page), (data) => ({
        ...data,
        webhooks: data.webhooks.map(readRow),
      })),
    webhook: async (id) =>
      readAs(await query("webhook", WEBHOOK_QUERY, { id }), (data) =>
        data === null ? null : readDetail(data),
      ),
    webhookNames: () => query("webhookNames", WEBHOOK_NAMES_QUERY),
    webhookDeliveries: async (page) =>
      readAs(
        await query("webhookDeliveries", WEBHOOK_DELIVERIES_QUERY, page),
        readDeliveries,
      ),
    webhookEventFacts: async () => {
      if (facts !== null) return { ok: true, data: facts };
      const answer = readAs(
        await query("webhookEventFacts", WEBHOOK_EVENT_FACTS_QUERY),
        readEventFacts,
      );
      if (answer.ok) facts = answer.data;
      return answer;
    },
    webhookRoutes: async () =>
      readAs(await query("webhookRoutes", WEBHOOK_ROUTES_QUERY), (data) =>
        data.map(readRoute),
      ),
    previewWebhookTemplate: async (preview) =>
      readAs(
        await query(
          "previewWebhookTemplate",
          PREVIEW_WEBHOOK_TEMPLATE_QUERY,
          preview,
        ),
        readPreview,
      ),
    // Another one each time, whatever policy the client reads by.
    newWebhookSecret: () =>
      query(
        "newWebhookSecret",
        NEW_WEBHOOK_SECRET_QUERY,
        {},
        {
          requestPolicy: "network-only",
        },
      ),
    addWebhook: async (input) =>
      readAs(
        await mutate("addWebhook", ADD_WEBHOOK_MUTATION, { input }),
        readRow,
      ),
    updateWebhook: async (id, input) =>
      readAs(
        await mutate("updateWebhook", UPDATE_WEBHOOK_MUTATION, { id, input }),
        readRow,
      ),
    setWebhookEnabled: async (id, enabled) =>
      readAs(
        await mutate("setWebhookEnabled", SET_WEBHOOK_ENABLED_MUTATION, {
          id,
          enabled,
        }),
        readRow,
      ),
    removeWebhook: (id) =>
      mutate("removeWebhook", REMOVE_WEBHOOK_MUTATION, { id }),
    testWebhook: async (id, event) =>
      readAs(
        await mutate("testWebhook", TEST_WEBHOOK_MUTATION, { id, event }),
        readTest,
      ),
  };
}

const APIS = new WeakMap<Client, WebhookApi>();

/** Where the webhooks screens read and write: one for each client, so that they share what it holds. */
export function useWebhookApi(): WebhookApi {
  const client = useClient();
  let api = APIS.get(client);
  if (api === undefined) {
    api = webhookApi(client);
    APIS.set(client, api);
  }
  return api;
}
