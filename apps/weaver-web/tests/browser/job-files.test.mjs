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
    "/storage/Download/Weaver/Films/Extras/Tears of Steel 2160p.mkv",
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

test("a file in a folder of the job's is told with that folder, by touch and by mouse", async () => {
  for (const touch of [true, false]) {
    const { page, context } = await open({
      app: false,
      ...(touch ? {} : { viewport: { width: 1280, height: 800 }, touch }),
    });
    await page.getByText("Extras/", { exact: true }).waitFor();
    assert.equal(await page.getByText("Films/", { exact: true }).count(), 0);
    await context.close();
  }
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

/** The job page fixture at `path`, under a finger, in a browser. */
async function openJob(path, viewport) {
  const context = await browser.newContext({
    viewport,
    hasTouch: true,
    userAgent: WEBVIEW,
  });
  const page = await context.newPage();
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  // Nothing leaves the page, and nothing reaches a daemon.
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    return url.origin === baseUrl &&
      !url.pathname.startsWith("/graphql") &&
      !url.pathname.startsWith("/api")
      ? route.continue()
      : route.abort();
  });
  await page.goto(
    `${baseUrl}/tests/browser/job-page.html?${new URLSearchParams({ path })}`,
  );
  return { page, context, errors };
}

/** What of the job's figures, or its stage labels, the page cuts off. */
async function cutFigures(page) {
  const cell = page.getByText("Downloaded", { exact: true }).first();
  await cell.waitFor();
  return cell.evaluate((eyebrow) => {
    const grid = eyebrow.closest(".grid");
    const cut = [];
    for (const element of grid.querySelectorAll("*")) {
      if (!element.textContent.trim() || element.children.length > 0) continue;
      const box = element.getBoundingClientRect();
      const cellBox = element.closest(".grid > *").getBoundingClientRect();
      if (
        element.scrollWidth > element.clientWidth + 1 ||
        box.right > cellBox.right + 0.5
      )
        cut.push(element.textContent.trim());
    }
    for (const label of document.querySelectorAll("[title] span")) {
      if (label.scrollHeight > label.clientHeight + 1 && label.textContent)
        cut.push(label.textContent.trim());
    }
    return { width: grid.getBoundingClientRect().width, cut };
  });
}

test("a job's figures and stage names show whole in a 448px and an 800px column", async () => {
  for (const [viewport, width] of [
    [{ width: 472, height: 900 }, 448],
    [{ width: 912, height: 1280 }, 800],
  ]) {
    for (const path of ["/jobs/7", "/jobs/12", "/history?job=12"]) {
      if (path.includes("?") && viewport.width < 600) continue;
      const { page, context, errors } = await openJob(path, viewport);
      const figures = await cutFigures(page);
      assert.equal(figures.width, width, path);
      assert.deepEqual(figures.cut, [], `${path} at ${width}px`);
      assert.equal(errors.length, 0, errors.join("\n"));
      await context.close();
    }
  }
});

test("in a tablet's job pane each route is its card, with Edit route a finger's size", async () => {
  for (const viewport of [
    { width: 1280, height: 800 },
    { width: 800, height: 1280 },
  ]) {
    const { page, context, errors } = await openJob(
      "/history?job=12",
      viewport,
    );
    const network = page.locator("#network");
    await network.getByText("No fallback").first().waitFor();
    assert.equal(await network.getByText("Egress interfaces").count(), 0);
    assert.equal(await network.getByText("Amsterdam").count(), 1);
    const edit = await network
      .getByRole("button", { name: "Edit route" })
      .boundingBox();
    assert.ok(edit.height >= 44 && edit.width >= 44);
    assert.equal(errors.length, 0, errors.join("\n"));
    await context.close();
  }
});

test("a missing job names the list it was opened from, and its own screen offers only Back", async () => {
  for (const [path, list] of [
    ["/history?job=99", "History"],
    ["/?job=99", "Downloads"],
  ]) {
    const { page, context, errors } = await openJob(path, {
      width: 800,
      height: 1280,
    });
    await page.getByText("No such job").waitFor();
    const button = page.getByRole("button", { name: list, exact: true });
    const box = await button.boundingBox();
    assert.ok(box.height >= 44);
    assert.equal(await page.getByText("Back to History").count(), 0);
    await button.click();
    await page.waitForURL((url) => !url.search.includes("job="));
    assert.equal(errors.length, 0, errors.join("\n"));
    await context.close();
  }
  const { page, context, errors } = await openJob("/jobs/99", PHONE);
  await page.getByText("No such job").waitFor();
  assert.equal(
    await page.getByRole("button", { name: /History|Downloads/ }).count(),
    0,
  );
  assert.equal(errors.length, 0, errors.join("\n"));
  await context.close();
});

test("a job that just finished shows its finish time before History answers for it", async () => {
  const { page, context, errors } = await openJob("/jobs/13", PHONE);
  const line = page.getByText(/^Finished /);
  await line.waitFor();
  assert.match(
    await line.innerText(),
    /^Finished \d\d:\d\d:\d\d · 2m 48s end to end/,
  );
  assert.deepEqual(errors, []);
  await context.close();
});
