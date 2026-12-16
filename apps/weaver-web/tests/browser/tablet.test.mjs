// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer } from "vite";
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);

// The tablet layout: a coarse pointer at 40rem or wider, in a browser or the
// app. The screens and their data are the Android fixture's.
let server, browser, baseUrl;
before(async () => {
  server = await createServer({
    cacheDir: "node_modules/.vite/browser-tablet",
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

async function open({
  viewport = { width: 1280, height: 800 },
  touch = true,
  query = "",
} = {}) {
  const context = await browser.newContext({
    viewport,
    hasTouch: touch,
    userAgent: `${WEBVIEW} WeaverAndroid/1 (tablet)`,
  });
  const page = await context.newPage();
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  // Nothing leaves the page: not the daemon, not any other host.
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    return url.origin === baseUrl &&
      !url.pathname.startsWith("/graphql") &&
      !url.pathname.startsWith("/api")
      ? route.continue()
      : route.abort();
  });
  await page.goto(`${baseUrl}/tests/browser/android.html${query}`);
  return { page, context, errors };
}

const at = (page) =>
  page.evaluate(() => {
    const url = new URL(location.href);
    return (
      (url.pathname.replace("/tests/browser/android.html", "") || "/") +
      url.search
    );
  });
const waitFor = (page, check) =>
  page.waitForFunction(check, undefined, { polling: "raf" });
const go = (page, path) =>
  page.evaluate((path) => window.androidFixture.navigate(path), path);

test("on a tablet the rail stands for the bottom bar and reaches every screen", async () => {
  const { page, context, errors } = await open();
  const rail = page.getByTestId("rail-nav");
  await rail.waitFor();
  assert.equal(await page.getByTestId("bottom-nav").count(), 0);
  const box = await rail.boundingBox();
  assert.equal(Math.round(box.width), 88);
  for (const [screen, path] of [
    ["history", "/history"],
    ["monitoring", "/monitoring"],
    ["more", "/settings/general"],
    ["downloads", "?job="],
  ]) {
    const entry = page.getByTestId(`bottom-nav-${screen}`);
    const height = (await entry.boundingBox()).height;
    assert.ok(height >= 64, `${screen} is ${height}px tall`);
    await entry.click();
    await waitFor(page, () => document.readyState === "complete");
    await page.waitForFunction(
      (path) => (location.pathname + location.search).includes(path),
      path,
    );
    await page
      .locator(`[data-testid="bottom-nav-${screen}"][aria-current="page"]`)
      .waitFor();
  }
  // Add opens its dialog over a deeper screen as well, as a centred card.
  await go(page, "/system-info");
  await page
    .locator('[data-testid="bottom-nav-more"][aria-current="page"]')
    .waitFor();
  await page.getByTestId("rail-add").click();
  const dialog = page.getByTestId("dialog-add");
  await dialog.waitFor();
  const card = await dialog.boundingBox();
  assert.ok(card.width <= 560, `the dialog is ${card.width}px wide`);
  assert.ok(
    Math.abs(card.x + card.width / 2 - 640) <= 1,
    "the dialog stands in the middle",
  );
  assert.equal(
    await dialog.evaluate((node) => getComputedStyle(node).borderTopLeftRadius),
    "28px",
  );
  assert.deepEqual(errors, []);
  await context.close();
});

test("below 30rem of height the rail keeps its icons and drops its labels", async () => {
  const { page, context } = await open({
    viewport: { width: 892, height: 412 },
  });
  const rail = page.getByTestId("rail-nav");
  await rail.waitFor();
  assert.equal(Math.round((await rail.boundingBox()).width), 64);
  const history = page.getByTestId("bottom-nav-history");
  assert.equal(await history.getAttribute("aria-label"), "History");
  assert.equal(
    await history.locator("span[aria-hidden]").last().isVisible(),
    false,
  );
  await context.close();
});

// The list's own scroller, measured from its first card.
const listScroll = (page) =>
  page.evaluate(
    () =>
      document
        .querySelector('[data-testid="queue-row-1"]')
        .closest(".overflow-y-auto").scrollTop,
  );
const scrollList = (page, top) =>
  page.evaluate((top) => {
    const scroller = document
      .querySelector('[data-testid="queue-row-1"]')
      .closest(".overflow-y-auto");
    scroller.scrollTop = top;
    return scroller.scrollTop;
  }, top);

test("two panes keep the open job and the list's place through a rotation", async () => {
  const { page, context, errors } = await open({ query: "?jobs=24" });
  // The first job opens on arrival, beside the list.
  await waitFor(page, () => location.search.endsWith("job=1"));
  const first = page.getByTestId("queue-row-1");
  await page
    .locator('[data-testid="queue-row-1"][aria-current="true"]')
    .waitFor();
  await page.getByTestId("queue-row-2").getByTestId("queue-entry-name").tap();
  await waitFor(page, () => location.search.endsWith("job=2"));
  await page
    .locator('[data-testid="queue-row-2"][aria-current="true"]')
    .waitFor();
  assert.equal(await first.getAttribute("aria-current"), null);
  const list = page.getByTestId("queue-row-2");
  assert.equal(Math.round((await list.boundingBox()).width), 448 - 1 - 24);
  const top = await scrollList(page, 300);
  assert.ok(top > 0, "the list scrolls");
  // Upright there is room for one pane: the job keeps the screen, with Back.
  await page.setViewportSize({ width: 800, height: 1280 });
  await page.getByTestId("shell-back").waitFor();
  await waitFor(page, () => history.state?.usr?.fromList === true);
  assert.equal(await at(page), "/?jobs=24&job=2");
  assert.equal(await list.isVisible(), false);
  // On its side again both panes return with the same job and the list's place.
  await page.setViewportSize({ width: 1280, height: 800 });
  await page
    .locator('[data-testid="queue-row-2"][aria-current="true"]')
    .waitFor();
  assert.equal(await at(page), "/?jobs=24&job=2");
  assert.equal(await listScroll(page), top);
  // Back in one pane goes to the list, which kept its place.
  await page.setViewportSize({ width: 800, height: 1280 });
  await page.getByTestId("shell-back").click();
  await page.getByTestId("queue-row-1").waitFor();
  assert.equal(await at(page), "/?jobs=24");
  assert.deepEqual(errors, []);
  await context.close();
});

test("in one pane a card covers the list with its job, and Back takes it away", async () => {
  const { page, context, errors } = await open({
    viewport: { width: 892, height: 412 },
    query: "?jobs=24",
  });
  await page.getByTestId("queue-row-1").waitFor();
  // An entry before the list, for the last Back to go to.
  await go(page, "/history");
  await page.getByTestId("history-row-901").waitFor();
  await go(page, "/?jobs=24");
  await page.getByTestId("queue-row-1").waitFor();
  const top = await scrollList(page, 240);
  assert.ok(top > 0, "the list scrolls");
  for (const id of [3, 4]) {
    const name = page
      .getByTestId(`queue-row-${id}`)
      .getByTestId("queue-entry-name");
    await name.tap();
    await waitFor(page, () => /job=\d/.test(location.search));
    await page.getByTestId("shell-back").waitFor();
    assert.equal(await page.getByTestId(`queue-row-${id}`).isVisible(), false);
    // The job's header has focus while it covers the list.
    await waitFor(page, () =>
      document.activeElement?.hasAttribute("data-pane-head"),
    );
    await page.getByTestId("shell-back").click();
    await page.getByTestId(`queue-row-${id}`).waitFor();
    assert.equal(await at(page), "/?jobs=24");
    assert.equal(await listScroll(page), top);
    // Focus is back on the card the job came from.
    assert.equal(
      await page.evaluate(
        () =>
          document.activeElement?.closest("[data-testid^=queue-row-]")?.dataset
            .testid,
      ),
      `queue-row-${id}`,
    );
  }
  // No entries piled up: one Back leaves the list.
  await page.goBack();
  await page.getByTestId("history-row-901").waitFor();
  assert.equal(await at(page), "/history");
  assert.deepEqual(errors, []);
  await context.close();
});

test("a job open in one pane becomes the job's own screen at a phone's width, in one step", async () => {
  const { page, context, errors } = await open({
    viewport: { width: 892, height: 412 },
  });
  await page.getByTestId("queue-row-1").waitFor();
  await go(page, "/history");
  await page.getByTestId("history-row-901").waitFor();
  await go(page, "/");
  await page.getByTestId("queue-row-3").getByTestId("queue-entry-name").tap();
  await waitFor(page, () => location.search === "?job=3");
  await page.setViewportSize({ width: 412, height: 892 });
  await waitFor(page, () => location.pathname.endsWith("/jobs/3"));
  // Back goes to the list once, and the list does not send it on again.
  await page.goBack();
  await page.getByTestId("queue-row-3").waitFor();
  assert.equal(await at(page), "/");
  await page.goBack();
  await page.getByTestId("history-row-901").waitFor();
  assert.equal(await at(page), "/history");
  assert.deepEqual(errors, []);
  await context.close();
});

test("Back from Settings on a tablet goes past More rather than to General again", async () => {
  const { page, context, errors } = await open({
    viewport: { width: 412, height: 892 },
  });
  await page.getByTestId("queue-row-1").waitFor();
  await go(page, "/more");
  await page.getByTestId("more-general").click();
  await waitFor(page, () => location.pathname.endsWith("/settings/general"));
  await page.setViewportSize({ width: 1280, height: 800 });
  await page.getByTestId("rail-nav").waitFor();
  await page.goBack();
  await waitFor(page, () => !location.pathname.includes("/settings"));
  await page.getByTestId("queue-row-1").waitFor();
  assert.equal(await at(page), "/?job=1");
  assert.deepEqual(errors, []);
  await context.close();
});

test("More reached by Back and then turned on its side opens Settings", async () => {
  const { page, context, errors } = await open({
    viewport: { width: 892, height: 412 },
  });
  await page.getByTestId("queue-row-1").waitFor();
  await go(page, "/more");
  await page.getByTestId("more-general").click();
  await waitFor(page, () => location.pathname.endsWith("/settings/general"));
  await page.goBack();
  await waitFor(page, () => location.pathname.endsWith("/more"));
  await page.getByTestId("more-general").waitFor();
  await page.setViewportSize({ width: 1280, height: 800 });
  await waitFor(page, () => location.pathname.endsWith("/settings/general"));
  assert.deepEqual(errors, []);
  await context.close();
});

test("a job picked in two panes still closes by going back once turned upright", async () => {
  const { page, context, errors } = await open({
    viewport: { width: 800, height: 1280 },
  });
  await page.getByTestId("queue-row-1").waitFor();
  await go(page, "/history");
  await page.getByTestId("history-row-901").waitFor();
  await go(page, "/");
  const name = (id) =>
    page.getByTestId(`queue-row-${id}`).getByTestId("queue-entry-name");
  await name(2).tap();
  await waitFor(page, () => location.search === "?job=2");
  await page.getByTestId("shell-back").waitFor();
  await page.setViewportSize({ width: 1280, height: 800 });
  await page
    .locator('[data-testid="queue-row-2"][aria-current="true"]')
    .waitFor();
  await name(3).tap();
  await page
    .locator('[data-testid="queue-row-3"][aria-current="true"]')
    .waitFor();
  await page.setViewportSize({ width: 800, height: 1280 });
  await page.getByTestId("shell-back").click();
  await waitFor(page, () => location.search === "");
  await page.goBack();
  await page.getByTestId("history-row-901").waitFor();
  assert.deepEqual(errors, []);
  await context.close();
});

test("Back shows the list once a job that stood beside it covers it", async () => {
  const { page, context, errors } = await open();
  await page.getByTestId("queue-row-1").waitFor();
  await page
    .locator('[data-testid="queue-row-1"][aria-current="true"]')
    .waitFor();
  await page.setViewportSize({ width: 800, height: 1280 });
  await page.getByTestId("shell-back").waitFor();
  await waitFor(page, () => history.state?.usr?.fromList === true);
  assert.equal(await at(page), "/?job=1");
  await page.goBack();
  await page.getByTestId("queue-row-1").waitFor();
  assert.equal(await at(page), "/");
  assert.deepEqual(errors, []);
  await context.close();
});

test("the rail's Add on Downloads opens the page's own dialog, and only one", async () => {
  const { page, context } = await open();
  await page.getByTestId("queue-row-1").waitFor();
  await page.getByTestId("rail-add").click();
  await page.getByTestId("dialog-add").waitFor();
  assert.equal(await page.getByTestId("dialog-add").count(), 1);
  await context.close();
});

test("a setting's draft survives a rotation", async () => {
  const { page, context, errors } = await open();
  await page.getByTestId("queue-row-1").waitFor();
  await go(page, "/settings/general");
  // More's list stands beside the screen, and the screen has no Back.
  await page
    .locator('[data-testid="more-general"][aria-current="page"]')
    .waitFor();
  assert.equal(await page.getByTestId("shell-back").count(), 0);
  // A setting's sheet holds its draft until Done, across every rotation.
  await page
    .locator("main")
    .getByText("Article retries", { exact: true })
    .tap();
  const field = page.getByRole("dialog").locator("input");
  await field.fill("7");
  for (const size of [
    { width: 800, height: 1280 },
    { width: 892, height: 412 },
    { width: 1280, height: 800 },
  ]) {
    await page.setViewportSize(size);
    await page
      .locator('[data-testid="bottom-nav-more"][aria-current="page"]')
      .waitFor();
    assert.equal(await field.inputValue(), "7", `${size.width}x${size.height}`);
  }
  await page.getByRole("dialog").getByRole("button", { name: "Done" }).click();
  await page.locator("main").getByText("7 attempts").waitFor();
  assert.deepEqual(errors, []);
  await context.close();
});

test("a hold on every download shows at the head of both lists", async () => {
  const { page, context } = await open();
  await page.getByTestId("queue-row-1").waitFor();
  assert.equal(await page.getByTestId("hold-strip").count(), 0);
  await page.evaluate(() => window.androidFixture.holdDownloads("WIFI"));
  const strip = page.getByTestId("hold-strip");
  await strip.waitFor();
  assert.match(await strip.innerText(), /Waiting for Wi-Fi\s+6 downloads left/);
  await go(page, "/history");
  await page.getByTestId("history-row-901").waitFor();
  assert.match(await strip.innerText(), /Waiting for Wi-Fi/);
  await page.evaluate(() => window.androidFixture.holdDownloads("NONE"));
  await strip.waitFor({ state: "detached" });
  await context.close();
});

test("a fine pointer keeps the desktop layout, and a split screen is a phone", async () => {
  const wide = await open({ touch: false });
  await wide.page.getByTestId("queue-row-1").waitFor();
  assert.equal(await wide.page.getByTestId("rail-nav").count(), 0);
  assert.equal(await wide.page.getByTestId("bottom-nav").count(), 0);
  assert.equal(await at(wide.page), "/");
  await wide.context.close();
  const split = await open({ viewport: { width: 507, height: 768 } });
  await split.page.getByTestId("bottom-nav").waitFor();
  assert.equal(await split.page.getByTestId("rail-nav").count(), 0);
  await split.context.close();
});
