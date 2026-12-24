// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { expect, test as base, weaverRoute } from "./helpers";
import { expectReceived, receivedCount, receiverAddress } from "./support/external-control/webhook-receiver";
import { confirmDialog } from "./support/settings-locators";
import { SEEDED_EVENT, createWebhook, dropWebhook, webhookStored, type StoredWebhook } from "./support/setup/webhooks";
import { settingsIds, testIds } from "./support/testids";
import { openWebhook, openWebhooks, saveWebhook, sendTest, switchWebhook, webhookRow } from "./support/webhooks-page";

/** Webhooks as an operator keeps them in Settings: each test has its own, sent to an address of its own. */
const test = base.extend<{
  /** What this test's webhook is named and addressed by. */
  key: string;
  /** A stored webhook that is on. */
  webhook: StoredWebhook;
  /** The ids of the webhooks the test adds itself, removed after it. */
  added: number[];
}>({
  key: async ({}, use, testInfo) => {
    await use(`webhook-${testInfo.testId}`);
  },
  webhook: async ({ request, key }, use) => {
    const webhook = await createWebhook(request, key, receiverAddress(key));
    await use(webhook);
    await dropWebhook(request, webhook.id);
  },
  added: async ({ request }, use) => {
    const ids: number[] = [];
    await use(ids);
    for (const id of ids) await dropWebhook(request, id);
  },
});

test("a webhook added in the editor is stored with its name, address and event", async ({ cleanPage: page, key, added }) => {
  await openWebhooks(page);
  await page.getByTestId(testIds.tableAdd("webhooks")).click();
  const form = page.getByTestId(testIds.dialog("webhook"));
  await form.getByTestId(testIds.field("webhookName")).fill(key);
  await form.getByTestId(settingsIds.webhookEvent(SEEDED_EVENT)).click();
  await form.getByTestId(settingsIds.webhookTemplate("ADDRESS")).fill(receiverAddress(key));
  const id = await saveWebhook(page, "AddWebhook");
  added.push(id);
  await expect(webhookRow(page, id), `webhook ${id} should be listed`).toBeVisible();

  await page.reload();
  const editor = await openWebhook(page, id);
  await expect(editor.getByTestId(testIds.field("webhookName"))).toHaveValue(key);
  await expect(editor.getByTestId(settingsIds.webhookTemplate("ADDRESS"))).toHaveValue(receiverAddress(key));
  await expect(editor.getByTestId(settingsIds.webhookEvent(SEEDED_EVENT)), `${SEEDED_EVENT} should be chosen`).toBeChecked();
});

test("an edited webhook keeps its new address and events", async ({ cleanPage: page, key, webhook }) => {
  const address = receiverAddress(`${key}-edited`);
  await openWebhooks(page);
  const form = await openWebhook(page, webhook.id);
  await form.getByTestId(settingsIds.webhookTemplate("ADDRESS")).fill(address);
  await form.getByTestId(settingsIds.webhookEvent("QUOTA_NORMAL")).click();
  await form.getByTestId(settingsIds.webhookEvent(SEEDED_EVENT)).click();
  expect(await saveWebhook(page, "UpdateWebhook"), "the edited webhook should be the one saved").toBe(webhook.id);

  await page.reload();
  const editor = await openWebhook(page, webhook.id);
  await expect(editor.getByTestId(settingsIds.webhookTemplate("ADDRESS"))).toHaveValue(address);
  await expect(editor.getByTestId(settingsIds.webhookEvent("QUOTA_NORMAL")), "QUOTA_NORMAL should be chosen").toBeChecked();
  await expect(editor.getByTestId(settingsIds.webhookEvent(SEEDED_EVENT)), `${SEEDED_EVENT} should be taken out`).not.toBeChecked();
});

test("a webhook switched off in the list stays off until it is switched on", async ({ cleanPage: page, webhook }) => {
  const enabled = webhookRow(page, webhook.id).getByTestId(settingsIds.webhookEnabled);
  await openWebhooks(page);
  await expect(enabled, `webhook ${webhook.id} should start on`).toBeChecked();

  await switchWebhook(page, webhook.id);
  await expect(enabled, `webhook ${webhook.id} should be off`).not.toBeChecked();
  await page.reload();
  await expect(enabled, `webhook ${webhook.id} should still be off`).not.toBeChecked();

  await switchWebhook(page, webhook.id);
  await expect(enabled, `webhook ${webhook.id} should be on`).toBeChecked();
  await page.reload();
  await expect(enabled, `webhook ${webhook.id} should still be on`).toBeChecked();
});

test("a test reaches the receiver once and shows how it was answered", async ({ cleanPage: page, request, key, webhook }) => {
  const before = await receivedCount(request, key);
  await openWebhooks(page);
  const dialog = await sendTest(page, webhook.id);
  await expect(dialog.getByTestId(settingsIds.webhookOutcome("DELIVERED")), `webhook ${webhook.id} should be delivered`).toBeVisible();
  await expect(dialog.getByTestId(testIds.field("webhookTestStatus"))).toHaveText("200"); // copy-is-claim: the receiver's own status is what a test reports
  // Secondary evidence: the receiver's own tally.
  await expectReceived(request, key, before + 1);
});

test("a test is not listed among the webhook's deliveries", async ({ cleanPage: page, webhook }) => {
  await openWebhooks(page);
  const dialog = await sendTest(page, webhook.id);
  await expect(dialog.getByTestId(settingsIds.webhookOutcome("DELIVERED")), `webhook ${webhook.id} should be delivered`).toBeVisible();

  await page.goto(weaverRoute(`/settings/webhooks/deliveries?webhook=${webhook.id}`));
  await expect(
    page.getByTestId(testIds.selected(settingsIds.webhookDeliveriesOf, String(webhook.id))),
    `the deliveries should be those of webhook ${webhook.id}`,
  ).toBeVisible();
  await expect(page.getByTestId(testIds.tableEmpty("webhookDeliveries")), "no delivery should be listed").toBeVisible();
});

test("a removed webhook leaves the list and the server", async ({ cleanPage: page, request, webhook }) => {
  await openWebhooks(page);
  await webhookRow(page, webhook.id).getByTestId(settingsIds.webhookRemove).click();
  await confirmDialog(page, "webhook-remove");
  await expect(webhookRow(page, webhook.id), `webhook ${webhook.id} should be gone`).toBeHidden();
  // Secondary evidence: the server no longer holds it.
  expect(await webhookStored(request, webhook.id), `webhook ${webhook.id} should not be stored`).toBe(false);
});
