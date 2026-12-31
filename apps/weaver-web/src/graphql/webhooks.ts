// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { gql } from "urql";

/** A webhook as the list shows it: what each read of the list, and each change of a webhook, sends back. */
const ROW_FIELDS = `id name enabled destination events
  lastDelivery { outcome httpStatus at }`;

export const WEBHOOKS_QUERY = gql`
  query Webhooks($limit: Int!, $after: Int) {
    webhooks(limit: $limit, after: $after) {
      webhooks { ${ROW_FIELDS} }
      nextAfter
    }
  }
`;
/** One webhook for its editor: of a stored secret, only that there is one, and of a linked one its name. */
export const WEBHOOK_QUERY = gql`
  query Webhook($id: Int!) {
    webhook(id: $id) {
      id
      name
      enabled
      events
      method
      address
      route {
        kind
        feedId
      }
      contentType
      bodyTemplate
      headers {
        name
        hasValue
      }
      username
      hasPassword
      passwordSecret {
        id
        name
      }
      hasSigningSecret
      signingSecret {
        id
        name
      }
    }
  }
`;
export const WEBHOOK_NAMES_QUERY = gql`
  query WebhookNames {
    webhookNames {
      id
      name
    }
  }
`;
export const WEBHOOK_DELIVERIES_QUERY = gql`
  query WebhookDeliveries($webhookId: Int!, $limit: Int!, $before: Int) {
    webhookDeliveries(webhookId: $webhookId, limit: $limit, before: $before) {
      deliveries {
        id
        at
        event
        outcome
        cause
        httpStatus
        attempts
        durationMs
      }
      nextBefore
    }
  }
`;
export const WEBHOOK_EVENT_FACTS_QUERY = gql`
  query WebhookEventFacts {
    webhookEventFacts {
      event
      facts {
        name
        kind
      }
    }
  }
`;
export const WEBHOOK_ROUTES_QUERY = gql`
  query WebhookRoutes {
    webhookRoutes {
      kind
      feedId
      feedName
    }
  }
`;
export const PREVIEW_WEBHOOK_TEMPLATE_QUERY = gql`
  query PreviewWebhookTemplate(
    $field: WebhookTemplateField!
    $template: String!
    $contentType: WebhookContentType!
    $events: [ScriptQueueEvent!]!
    $sample: ScriptQueueEvent!
  ) {
    previewWebhookTemplate(
      field: $field
      template: $template
      contentType: $contentType
      events: $events
      sample: $sample
    ) {
      text
      problem {
        code
        offset
        limit
        filter
        name
      }
    }
  }
`;
export const NEW_WEBHOOK_SECRET_QUERY = gql`
  query NewWebhookSecret {
    newWebhookSecret
  }
`;
export const ADD_WEBHOOK_MUTATION = gql`
  mutation AddWebhook($input: WebhookInput!) {
    addWebhook(input: $input) { ${ROW_FIELDS} }
  }
`;
export const UPDATE_WEBHOOK_MUTATION = gql`
  mutation UpdateWebhook($id: Int!, $input: WebhookInput!) {
    updateWebhook(id: $id, input: $input) { ${ROW_FIELDS} }
  }
`;
export const SET_WEBHOOK_ENABLED_MUTATION = gql`
  mutation SetWebhookEnabled($id: Int!, $enabled: Boolean!) {
    setWebhookEnabled(id: $id, enabled: $enabled) { ${ROW_FIELDS} }
  }
`;
export const REMOVE_WEBHOOK_MUTATION = gql`
  mutation RemoveWebhook($id: Int!) {
    removeWebhook(id: $id)
  }
`;
export const TEST_WEBHOOK_MUTATION = gql`
  mutation TestWebhook($id: Int!, $event: ScriptQueueEvent!) {
    testWebhook(id: $id, event: $event) {
      outcome
      cause
      httpStatus
      durationMs
    }
  }
`;
