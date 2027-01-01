// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Locator, Page } from "@playwright/test";
import { expect, weaverRoute } from "../helpers";
import { operationResponse } from "./graphql-operations";
import { settingsIds, testIds } from "./testids";

/** The row of the webhook `id` in the list. */
export const webhookRow = (page: Page, id: number): Locator => page.getByTestId(testIds.row("webhooks", String(id)));

export async function openWebhooks(page: Page): Promise<void> {
  await page.goto(weaverRoute("/settings/webhooks/configuration"));
}

/** Open the editor of the webhook `id` from its row. */
export async function openWebhook(page: Page, id: number): Promise<Locator> {
  await webhookRow(page, id).click();
  const editor = page.getByTestId(testIds.dialog("webhook"));
  await expect(editor.getByTestId(settingsIds.webhookTemplate("ADDRESS")), `webhook ${id} should open`).toBeVisible();
  return editor;
}

/** Save the open editor, wait for `operation` to be answered, and read the id it answered with. */
export async function saveWebhook(page: Page, operation: "AddWebhook" | "UpdateWebhook"): Promise<number> {
  const editor = page.getByTestId(testIds.dialog("webhook"));
  const answered = operationResponse(page, operation);
  await editor.getByTestId(testIds.editorSave).click();
  const { data } = (await (await answered).json()) as {
    data: Partial<Record<"addWebhook" | "updateWebhook", { id: number }>> | null;
  };
  const saved = operation === "AddWebhook" ? data?.addWebhook : data?.updateWebhook;
  expect(saved, `${operation} should answer with the webhook`).toBeTruthy();
  await expect(editor).toBeHidden();
  return saved!.id;
}

/** Turn the webhook `id` on or off in its row, and wait for the server's answer. */
export async function switchWebhook(page: Page, id: number): Promise<void> {
  const answered = operationResponse(page, "SetWebhookEnabled");
  await webhookRow(page, id).getByTestId(settingsIds.webhookEnabled).click();
  await answered;
}

/** Send the webhook `id` a test from its row, and leave the dialog open on how it went. */
export async function sendTest(page: Page, id: number): Promise<Locator> {
  await webhookRow(page, id).getByTestId(settingsIds.webhookTest).click();
  const dialog = page.getByTestId(testIds.dialog("webhook-test"));
  const answered = operationResponse(page, "TestWebhook");
  await dialog.getByTestId(settingsIds.webhookTestSend).click();
  await answered;
  return dialog;
}
