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
import type { WebhookApi, WebhookEventFacts, WebhookResult } from "./types.ts";

/** The one field `Name` of an answer, typed as `WebhookApi` says it is. */
type Answer<Name extends keyof WebhookApi> = Record<
  Name,
  Extract<Awaited<ReturnType<WebhookApi[Name]>>, { ok: true }>["data"]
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
    webhooks: (page) => query("webhooks", WEBHOOKS_QUERY, page),
    webhook: (id) => query("webhook", WEBHOOK_QUERY, { id }),
    webhookNames: () => query("webhookNames", WEBHOOK_NAMES_QUERY),
    webhookDeliveries: (page) =>
      query("webhookDeliveries", WEBHOOK_DELIVERIES_QUERY, page),
    webhookEventFacts: async () => {
      if (facts !== null) return { ok: true, data: facts };
      const answer = await query(
        "webhookEventFacts",
        WEBHOOK_EVENT_FACTS_QUERY,
      );
      if (answer.ok) facts = answer.data;
      return answer;
    },
    webhookRoutes: () => query("webhookRoutes", WEBHOOK_ROUTES_QUERY),
    previewWebhookTemplate: (preview) =>
      query("previewWebhookTemplate", PREVIEW_WEBHOOK_TEMPLATE_QUERY, preview),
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
    addWebhook: (input) =>
      mutate("addWebhook", ADD_WEBHOOK_MUTATION, { input }),
    updateWebhook: (id, input) =>
      mutate("updateWebhook", UPDATE_WEBHOOK_MUTATION, { id, input }),
    setWebhookEnabled: (id, enabled) =>
      mutate("setWebhookEnabled", SET_WEBHOOK_ENABLED_MUTATION, {
        id,
        enabled,
      }),
    removeWebhook: (id) =>
      mutate("removeWebhook", REMOVE_WEBHOOK_MUTATION, { id }),
    testWebhook: (id, event) =>
      mutate("testWebhook", TEST_WEBHOOK_MUTATION, { id, event }),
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
