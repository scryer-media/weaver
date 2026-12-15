// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer } from "vite";
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);

let server, browser, baseUrl;
before(async () => {
  server = await createServer({
    cacheDir: "node_modules/.vite/browser-job-files",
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

const WEBVIEW =
  "Mozilla/5.0 (Linux; Android 14; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/151.0.0.0 Safari/537.36";
const PHONE = { width: 412, height: 892 };

/** The fixture in the Android app (`app`) or in a browser, as a finger or a mouse uses it. */
async function open({ app, query = "", viewport = PHONE, touch = true }) {
  const context = await browser.newContext({
    viewport,
    hasTouch: touch,
    userAgent: app ? `${WEBVIEW} WeaverAndroid/1 (phone)` : WEBVIEW,
  });
  const page = await context.newPage();
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  // Nothing leaves the page.
  await page.route("**/*", (route) =>
    new URL(route.request().url()).origin === baseUrl
      ? route.continue()
      : route.abort(),
  );
  const search = new URLSearchParams(query);
  if (!app) search.set("browser", "");
  await page.goto(`${baseUrl}/tests/browser/job-files.html?${search}`);
  await page.getByText("Sintel 2160p.mkv", { exact: true }).waitFor();
  return { page, context, errors };
}

const openButtons = (page) => page.getByRole("button", { name: /^Open / });

test("inside the app each output file opens in another app, and a refusal shows the app's words", async () => {
  const { page, context, errors } = await open({ app: true });
  assert.equal(await openButtons(page).count(), 3);
  assert.equal(
    await page.getByRole("button", { name: /^Download / }).count(),
    0,
  );
  const button = page.getByRole("button", {
    name: "Open Tears of Steel 2160p.mkv",
    exact: true,
  });
  const size = await button.boundingBox();
  assert.ok(size.width >= 44 && size.height >= 44);
  await button.click();
  await page.waitForFunction(() =>
    window.androidHost.sent.some((entry) => entry.type === "openFile"),
  );
  const sent = await page.evaluate(() =>
    window.androidHost.sent.filter((entry) => entry.type === "openFile"),
  );
  assert.equal(sent.length, 1);
  assert.equal(
    sent[0].path,
    "/storage/Download/Weaver/Films/Tears of Steel 2160p.mkv",
  );
  await page.evaluate(
    (text) => window.androidHost.deliver(text),
    JSON.stringify({
      type: "opened",
      id: sent[0].id,
      ok: false,
      message: "No app on this device opens this file.",
    }),
  );
  await page
    .getByLabel("Report", { exact: true })
    .getByText("No app on this device opens this file.", { exact: true })
    .waitFor();
  assert.equal(errors.length, 0, errors.join("\n"));
  await context.close();
});

test("in any other browser an output file has no Open button and posts nothing", async () => {
  const { page, context, errors } = await open({ app: false });
  assert.equal(await openButtons(page).count(), 0);
  await page
    .getByRole("button", { name: "Download Sintel 2160p.mkv", exact: true })
    .click();
  assert.deepEqual(await page.evaluate(() => window.jobFilesFixture.fetched), [
    "/storage/Download/Weaver/Films/Sintel 2160p.mkv",
  ]);
  assert.equal(await page.evaluate(() => "androidHost" in window), false);
  assert.equal(errors.length, 0, errors.join("\n"));
  await context.close();
});

test("the files of an archived entry have no Open button, inside the app or not", async () => {
  for (const app of [true, false]) {
    const { page, context, errors } = await open({ app, query: "archived" });
    assert.equal(await page.getByTestId("job-file-archived").count(), 3);
    assert.equal(await openButtons(page).count(), 0);
    assert.equal(await page.getByRole("button").count(), 0);
    assert.equal(errors.length, 0, errors.join("\n"));
    await context.close();
  }
});

test("with a mouse on a wide screen the files keep their desktop rows, even inside the app", async () => {
  const { page, context, errors } = await open({
    app: true,
    viewport: { width: 1280, height: 800 },
    touch: false,
  });
  assert.equal(await openButtons(page).count(), 0);
  await page
    .getByRole("button", { name: "Download", exact: true })
    .first()
    .waitFor();
  assert.equal(await page.getByRole("button", { name: "Copy" }).count(), 3);
  assert.equal(errors.length, 0, errors.join("\n"));
  await context.close();
});
