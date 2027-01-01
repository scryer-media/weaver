// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { APIRequestContext } from "@playwright/test";
import { graphql } from "../../helpers";

export type StoredWebhook = { id: number; name: string; address: string };

/** The event the seeded webhooks are sent for: raised by a download quota, which no test here sets. */
export const SEEDED_EVENT = "QUOTA_STOPPED";

/** Store a webhook that is on, sent for `SEEDED_EVENT` to `address`. */
export async function createWebhook(request: APIRequestContext, name: string, address: string): Promise<StoredWebhook> {
  const { addWebhook } = await graphql<{ addWebhook: { id: number } }>(
    request,
    "mutation WeaverE2EAddWebhook($input: WebhookInput!) { addWebhook(input: $input) { id } }",
    {
      input: {
        name,
        address,
        enabled: true,
        events: [SEEDED_EVENT],
        method: "POST",
        route: { kind: "OUTBOUND" },
        contentType: "JSON",
      },
    },
  );
  return { id: addWebhook.id, name, address };
}

/** Whether the server holds the webhook `id`. */
export async function webhookStored(request: APIRequestContext, id: number): Promise<boolean> {
  const { webhook } = await graphql<{ webhook: { id: number } | null }>(
    request,
    "query WeaverE2EWebhook($id: Int!) { webhook(id: $id) { id } }",
    { id },
  );
  return webhook !== null;
}

/** Remove the webhook `id`, unless its test already did. */
export async function dropWebhook(request: APIRequestContext, id: number): Promise<void> {
  if (!(await webhookStored(request, id))) return;
  await graphql(request, "mutation WeaverE2ERemoveWebhook($id: Int!) { removeWebhook(id: $id) }", { id });
}
