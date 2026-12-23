// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { join } from "node:path";
import { after, before, test } from "node:test";
import { createServer } from "vite";
import { webhookServer } from "../webhook-server.ts";
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);
let server, browser, baseUrl;
before(async () => {
  server = await createServer({
    cacheDir: "node_modules/.vite/browser-webhooks",
    server: { host: "127.0.0.1", port: 0 },
  });
  await server.listen();
  baseUrl = `http://127.0.0.1:${server.httpServer.address().port}`;
  browser = await chromium.launch({ headless: true });
});
after(async () => {
  await browser?.close();
  await server?.close();
});
const DESKTOP = { width: 1440, height: 1000 };
const PHONE = { width: 360, height: 800 };
async function open(query = "", viewport = DESKTOP, colorScheme = "dark") {
  const page = await browser.newPage({
    viewport,
    colorScheme,
    hasTouch: viewport === PHONE,
    isMobile: viewport === PHONE,
  });
  page.setDefaultTimeout(0);
  page.on("pageerror", (error) => console.error(error));
  const webhooks = webhookServer();
  await page.route("**/*", async (route) => {
    const { origin, pathname } = new URL(route.request().url());
    if (origin !== baseUrl) return route.abort();
    if (pathname !== "/graphql") return route.continue();
    return route.fulfill({
      json: await webhooks.answer(route.request().postDataJSON()),
    });
  });
  page.asked = (name) =>
    webhooks.requests.filter((request) => request.operationName === name)
      .length;
  await page.goto(`${baseUrl}/tests/browser/webhooks.html${query}`);
  return page;
}
/** With `WEBHOOKS_SCREENSHOT_DIR` set to a directory, the page as it stands is saved there as `name`.png. */
async function shot(page, name) {
  if (!process.env.WEBHOOKS_SCREENSHOT_DIR) return;
  await page.screenshot({
    // A list sliding open is taken where it ends.
    animations: "disabled",
    path: join(process.env.WEBHOOKS_SCREENSHOT_DIR, `${name}.png`),
  });
}
const id = (scope, name) => scope.getByTestId(name);
const editorOf = (page) => page.getByRole("dialog");
const edit = async (page, name) => {
  await page.getByText(name, { exact: true }).first().click();
  const editor = editorOf(page);
  await id(editor, "webhook-template-ADDRESS").waitFor();
  return editor;
};
const save = (editor) =>
  editor.getByRole("button", { name: "Save", exact: true });
const caret = (field) =>
  field.evaluate((node) => [
    document.activeElement === node,
    node.selectionStart,
  ]);

test("a refused template says why under itself and puts the caret where the server stopped", async () => {
  const page = await open();
  try {
    const editor = await edit(page, "Chat");
    const body = id(editor, "webhook-template-BODY");
    const text = '{{"text": "Téléchargé 📦 {nom}"}}';
    await body.fill(text);
    await save(editor).click();
    const problem = id(editor, "webhook-template-BODY-problem");
    await problem.waitFor();
    assert.equal(await problem.getAttribute("data-problem"), "UNKNOWN_NAME");
    assert.equal(await body.getAttribute("aria-invalid"), "true");
    assert.deepEqual(await caret(body), [true, text.indexOf("{nom}")]);
    // Typing answers it.
    await body.press("End");
    await body.pressSequentially(" ");
    await problem.waitFor({ state: "detached" });
  } finally {
    await page.close();
  }
});

test("a fact goes in at the caret, and a preview shows the text a sample event gives", async () => {
  const page = await open();
  try {
    const editor = await edit(page, "Chat");
    const body = id(editor, "webhook-template-BODY");
    await body.fill("ab");
    await body.evaluate((node) => node.setSelectionRange(1, 1));
    await id(editor, "webhook-template-BODY-facts").click();
    await id(editor, "webhook-template-BODY-fact-name").click();
    assert.equal(await body.inputValue(), "a{name}b");
    assert.deepEqual(await caret(body), [true, "a{name}".length]);
    await id(editor, "webhook-template-BODY-preview").click();
    const preview = id(editor, "webhook-template-BODY-text");
    await preview.waitFor();
    assert.equal(await preview.textContent(), "alinux-image-26.04-amd64b");
    // The text shown is never one of an earlier template.
    await body.pressSequentially("!");
    await preview.waitFor({ state: "detached" });
  } finally {
    await page.close();
  }
});

test("a refused header is marked on its own row", async () => {
  const page = await open();
  try {
    const editor = await edit(page, "Chat");
    await id(editor, "webhook-header-add").click();
    await id(editor, "webhook-header-2-name").fill("X-Weaver-Delivery");
    await id(editor, "webhook-header-2-value").fill("value");
    await save(editor).click();
    const problem = id(editor, "webhook-header-problem");
    await problem.waitFor();
    assert.equal(await problem.getAttribute("data-problem"), "SET_BY_SENDER");
    assert.deepEqual(
      await Promise.all(
        [0, 1, 2].map((index) =>
          id(editor, `webhook-header-${index}-name`).getAttribute(
            "aria-invalid",
          ),
        ),
      ),
      [null, null, "true"],
    );
  } finally {
    await page.close();
  }
});

test("a stored address that does not open is said, and typed again before a save", async () => {
  const page = await open();
  try {
    // The list still shows where the webhook goes.
    await page
      .getByText("https://monitoring.example.org:443", { exact: true })
      .first()
      .waitFor();
    const editor = await edit(page, "Monitoring");
    const sealed = id(editor, "editor-error").getByText(
      "The stored address cannot be read.",
      { exact: true },
    );
    await sealed.waitFor();
    const address = id(editor, "webhook-template-ADDRESS");
    assert.equal(await address.inputValue(), "");
    assert.equal(await save(editor).isDisabled(), true);
    await address.fill("https://monitoring.example.org/events");
    await sealed.waitFor({ state: "detached" });
    assert.equal(await save(editor).isDisabled(), false);
  } finally {
    await page.close();
  }
});

test("a webhook switched or saved shows what the server answered, and the list is not read again", async () => {
  const page = await open();
  try {
    const row = id(page, "row-webhooks-1");
    const enabled = id(row, "webhook-enabled");
    await enabled.waitFor();
    const reads = page.asked("Webhooks");
    await enabled.click();
    await row
      .locator('[data-testid="webhook-enabled"][aria-checked="false"]')
      .waitFor();
    const editor = await edit(page, "Chat");
    await id(editor, "field-webhookName").fill("Chat room");
    await save(editor).click();
    await row.getByText("Chat room", { exact: true }).first().waitFor();
    assert.equal(page.asked("Webhooks"), reads);
  } finally {
    await page.close();
  }
});

test("a test is sent when asked for, and says how it ended", async () => {
  const page = await open();
  try {
    await id(page, "webhook-test").nth(1).click();
    const dialog = id(page, "dialog-webhook-test");
    await id(dialog, "webhook-test-send").waitFor();
    assert.equal(await id(dialog, "webhook-outcome-FAILED").count(), 0);
    await id(dialog, "webhook-test-send").click();
    await id(dialog, "webhook-outcome-FAILED").waitFor();
    await dialog.getByText("503", { exact: true }).waitFor();
  } finally {
    await page.close();
  }
});

test("a webhook's deliveries are read a page at a time", async () => {
  const page = await open();
  try {
    await id(page, "webhook-deliveries").first().click();
    const rows = page.getByTestId(/^row-webhookDeliveries-/);
    await id(page, "row-webhookDeliveries-1000").waitFor();
    assert.equal(await rows.count(), 25);
    await page.getByRole("button", { name: "Next" }).click();
    await id(page, "row-webhookDeliveries-975").waitFor();
    assert.equal(await rows.count(), 25);
    assert.equal(await id(page, "row-webhookDeliveries-1000").count(), 0);
    await page.getByRole("button", { name: "Previous" }).click();
    await id(page, "row-webhookDeliveries-1000").waitFor();
  } finally {
    await page.close();
  }
});

for (const [size, viewport] of [
  ["desktop", DESKTOP],
  ["360", PHONE],
])
  for (const theme of ["dark", "light"])
    test(`every screen fits at ${size}, ${theme}`, async () => {
      const name = (screen) => `${screen}-${size}-${theme}`;
      const fits = async (page) =>
        assert.equal(
          await page.evaluate(
            () => document.documentElement.scrollWidth <= innerWidth,
          ),
          true,
        );
      let page = await open("", viewport, theme);
      try {
        await page.getByText("Chat", { exact: true }).first().waitFor();
        await fits(page);
        await shot(page, name("list"));
        const editor = await edit(page, "Chat");
        await fits(page);
        await shot(page, name("editor-top"));
        const body = id(editor, "webhook-template-BODY");
        await id(editor, "webhook-template-BODY-facts").click();
        await id(editor, "webhook-template-BODY-preview").click();
        await id(editor, "webhook-template-BODY-text").waitFor();
        await body.evaluate((node) => node.scrollIntoView());
        await shot(page, name("editor-body"));
        await body.fill('{{"text": "Téléchargé 📦 {nom}"}}');
        await save(editor).click();
        await id(editor, "webhook-template-BODY-problem").waitFor();
        await body.evaluate((node) => node.scrollIntoView());
        await shot(page, name("editor-problem"));
        await id(editor, "webhook-header-add").evaluate((node) =>
          node.scrollIntoView(),
        );
        await fits(page);
        await shot(page, name("editor-secrets"));
        await page.keyboard.press("Escape");
        await editor.waitFor({ state: "detached" });
        const sealed = await edit(page, "Monitoring");
        await id(sealed, "editor-error").waitFor();
        await id(sealed, "webhook-template-ADDRESS").evaluate((node) =>
          node.scrollIntoView(),
        );
        await fits(page);
        await shot(page, name("editor-sealed-address"));
        await page.keyboard.press("Escape");
        await sealed.waitFor({ state: "detached" });
        // A card keeps its actions behind a button of its own.
        const row = id(page, "row-webhooks-2");
        if (viewport === PHONE)
          await row.getByRole("button", { name: "More actions" }).click();
        await id(viewport === PHONE ? page : row, "webhook-test").click();
        await id(page, "webhook-test-send").click();
        await id(page, "webhook-outcome-FAILED").last().waitFor();
        await shot(page, name("test"));
      } finally {
        await page.close();
      }
      page = await open("?deliveries=1", viewport, theme);
      try {
        await id(page, "row-webhookDeliveries-1000").waitFor();
        await fits(page);
        await shot(page, name("deliveries"));
      } finally {
        await page.close();
      }
    });
