// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer } from "vite";
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);

// The TV app's Settings, on the network and RSS feeds of `tv-settings.ts`,
// driven by a remote's keys alone.
let server, browser, baseUrl;
before(async () => {
  server = await createServer({
    cacheDir: "node_modules/.vite/browser-tv-settings",
    server: { host: "127.0.0.1", port: 0 },
  });
  await server.listen();
  baseUrl = `http://127.0.0.1:${server.httpServer.address().port}`;
  browser = await chromium.launch({
    headless: true,
    args: ["--enable-spatial-navigation"],
  });
});
after(async () => {
  await browser?.close();
  await server?.close();
});

const WEBVIEW =
  "Mozilla/5.0 (Linux; Android 14; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/151.0.0.0 Safari/537.36";

/** The app at the queue. `form` is the Android form, or null for a plain browser. */
async function open({ form = "tv", torrents = "on" } = {}) {
  const context = await browser.newContext({
    viewport: { width: 1280, height: 720 },
    userAgent: form === null ? WEBVIEW : `${WEBVIEW} WeaverAndroid/1 (${form})`,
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
  const search = new URLSearchParams(
    "tv-settings&device&allowed&lan=192.0.2.9",
  );
  if (form === null) search.set("browser", "");
  await page.goto(`${baseUrl}/tests/browser/android.html?${search}`);
  await page.getByTestId("queue-tab-all").waitFor();
  await page.evaluate(
    (torrents) => window.androidFixture.setTorrents(torrents),
    torrents,
  );
  const close = async () => {
    assert.deepEqual(errors, []);
    await context.close();
  };
  return { page, close };
}

const focusOn = (page, testId) =>
  page.waitForFunction(
    (testId) =>
      document.activeElement?.closest(`[data-testid="${testId}"]`) != null,
    testId,
  );

/**
 * Presses `key` until the control `testId`, or with `any` one whose id starts
 * so, has focus. A press moves focus
 * before it returns, so one that leaves it where it was has nowhere to go.
 */
async function press(page, key, testId, any = false) {
  const target = `[data-testid${any ? "^" : ""}="${testId}"]`;
  await page.locator(target).first().waitFor({ state: "attached" });
  const at = () =>
    page.evaluate((target) => {
      const now = document.activeElement;
      const moved = window.remoteAt !== now;
      window.remoteAt = now;
      return {
        there: now.closest(target) !== null,
        moved,
        on: now.outerHTML.slice(0, 200),
      };
    }, target);
  let state = await at();
  while (!state.there) {
    await page.keyboard.press(key);
    state = await at();
    assert.ok(
      state.there || state.moved,
      `${key} stops short of ${testId}, on ${state.on}`,
    );
  }
}

/** Types into the field with focus, which takes text once Enter opens it. */
async function type(page, text) {
  await page.keyboard.press("Enter");
  await page.keyboard.press("End");
  await page.keyboard.type(text);
}

/** Down an editor's fields to its buttons, and Save. */
async function save(page) {
  await press(page, "ArrowDown", "editor-", true);
  await press(page, "ArrowRight", "editor-save");
  await page.keyboard.press("Enter");
}

/** From the rail into Settings, on its first row. */
async function settings(page) {
  await press(page, "ArrowDown", "nav-settings");
  await page.keyboard.press("Enter");
  await press(page, "ArrowRight", "tv-browser-setup");
}
/** From Settings' list to the panel `slug`, open. */
async function panel(page, slug) {
  await press(page, "ArrowDown", `tv-settings-${slug}`);
  await page.keyboard.press("Enter");
}

/** The first change `name` the page has asked for. */
const change = async (page, name) => {
  const found = await page.waitForFunction(
    (name) => window.androidFixture.sent.find((entry) => entry.name === name),
    name,
  );
  return (await found.jsonValue()).variables;
};
const path = (page) =>
  page.evaluate(() => location.pathname.replace(/^.*\.html/, ""));
const at = (page, path) =>
  page.waitForFunction((path) => location.pathname.endsWith(path), path);

const ROWS = [
  "tv-browser-setup",
  "tv-settings-general",
  "tv-settings-servers",
  "tv-settings-shares",
  "tv-settings-security",
  "tv-settings-rss",
  "tv-settings-categories",
  "tv-settings-torrents/general",
  "tv-settings-networking/overview",
  "tv-settings-schedules",
  "tv-settings-scripts/configuration",
  "tv-settings-watch-folder",
  "tv-settings-backup",
  "tv-settings-devices",
];

test("the list holds every panel and group, and keeps the row with focus in view", async () => {
  for (const [torrents, expected] of [
    ["on", ROWS],
    ["unknown", ROWS.filter((row) => row !== "tv-settings-torrents/general")],
  ]) {
    const { page, close } = await open({ torrents });
    await settings(page);
    const list = page.getByTestId("settings-nav");
    assert.deepEqual(
      await list
        .locator("[data-testid]")
        .evaluateAll((all) => all.map((one) => one.dataset.testid)),
      expected,
    );
    const frame = await list.boundingBox();
    for (const row of expected) {
      await press(page, "ArrowDown", row);
      const box = await page.getByTestId(row).boundingBox();
      assert.ok(
        box.y >= frame.y && box.y + box.height <= frame.y + frame.height,
        `${row} is in view`,
      );
    }
    await close();
  }
});

test("Settings opens on the way in from a browser, and one Back leaves it", async () => {
  const { page, close } = await open();
  await settings(page);
  assert.equal(await path(page), "/settings");
  await page.getByTestId("devices-qr").waitFor();
  await page.getByTestId("devices-address").waitFor();
  await page.getByTestId("devices-code").waitFor();
  assert.equal(
    await page.getByTestId("tv-browser-setup").getAttribute("aria-current"),
    "page",
  );
  await press(page, "ArrowRight", "tv-new-code");
  await press(page, "ArrowLeft", "tv-browser-setup");
  await panel(page, "general");
  await page.getByTestId("field-maxRetries").waitFor();
  await page.goBack();
  await page.getByTestId("queue-tab-all").waitFor();
  await close();
});

test("anywhere but on a TV, Settings opens on General", async () => {
  for (const form of [null, "tablet", "phone"]) {
    const { page, close } = await open({ form });
    await page.evaluate(() => window.androidFixture.navigate("/settings"));
    await at(page, "/settings/general");
    assert.equal(await page.getByTestId("tv-browser-setup").count(), 0);
    await close();
  }
});

test("a group's pages are tabs over its panel, and one Back still leaves Settings", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "scripts/configuration");
  const tab = (slug) => `tv-settings-pages-tab-scripts/${slug}`;
  await page.getByTestId(tab("configuration")).waitFor();
  assert.deepEqual(
    await page
      .locator('[data-testid^="tv-settings-pages-tab-"]')
      .evaluateAll((all) => all.map((one) => one.dataset.testid)),
    ["configuration", "secrets", "list", "runs"].map(tab),
  );
  const pressed = (slug) =>
    page.getByTestId(tab(slug)).getAttribute("aria-pressed");
  assert.equal(await pressed("configuration"), "true");
  await page.keyboard.press("ArrowRight");
  await press(page, "ArrowUp", tab(""), true);
  await press(page, "ArrowLeft", tab("configuration"));
  await press(page, "ArrowRight", tab("secrets"));
  await page.keyboard.press("Enter");
  await at(page, "/settings/scripts/secrets");
  await page.getByTestId("add-secrets").waitFor();
  assert.equal(await pressed("secrets"), "true");
  assert.equal(await pressed("configuration"), "false");
  assert.equal(
    await page
      .getByTestId("tv-settings-scripts/configuration")
      .getAttribute("aria-current"),
    "page",
  );
  await page.goBack();
  await page.getByTestId("queue-tab-all").waitFor();
  await close();
});

test("Networking takes the whole screen, its diagram's boxes open their editors, and Back returns to its row", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "networking/overview");
  const diagram = page.getByTestId("flow-diagram");
  await diagram.waitFor();
  assert.equal(await page.locator("aside").count(), 0);
  assert.equal(await page.getByTestId("settings-nav").count(), 0);
  assert.ok(
    await page
      .locator('[data-testid^="flow-box-"]')
      .evaluateAll((all) =>
        all
          .map((one) => one.getBoundingClientRect())
          .every(({ left, right }) => left >= 32 && right <= 1280 - 32),
      ),
    "inside the edges",
  );
  assert.equal(
    await page.evaluate(() =>
      [...document.querySelectorAll('[data-testid="tv-whole-screen"] *')].some(
        (element) =>
          element.scrollWidth > element.clientWidth &&
          ["auto", "scroll"].includes(getComputedStyle(element).overflowX),
      ),
    ),
    false,
    "nothing scrolls sideways",
  );

  const card = "flow-box-endpoint-server:8";
  await press(page, "ArrowDown", "flow-public-check-server:8-0");
  await press(page, "ArrowRight", card);
  const shown = await page.getByTestId(card).boundingBox();
  assert.ok(shown.y >= 0 && shown.y + shown.height <= 720, "scrolled to it");
  await page.keyboard.press("Enter");
  await page.getByTestId("dialog-route").waitFor();
  await focusOn(page, "dialog-route");
  await page.goBack();
  await page.getByTestId("dialog-route").waitFor({ state: "detached" });
  await focusOn(page, card);

  await page.goBack();
  await page.getByTestId("settings-nav").waitFor();
  assert.equal(await path(page), "/settings");
  await focusOn(page, "tv-settings-networking/overview");
  await close();
});

test("an RSS feed and a rule are added, edited, polled and removed with the remote", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "rss");

  await press(page, "ArrowRight", "add-feeds");
  await page.keyboard.press("Enter");
  await focusOn(page, "dialog-feed");
  await press(page, "ArrowDown", "field-name");
  await type(page, "Images");
  await press(page, "ArrowDown", "field-url");
  await type(page, "https://feed.fixture.invalid/rss");
  await save(page);
  const { input: feed } = await change(page, "AddRssFeed");
  assert.equal(feed.name, "Images");
  assert.equal(feed.url, "https://feed.fixture.invalid/rss");
  await page.getByTestId("dialog-feed").waitFor({ state: "detached" });
  await focusOn(page, "add-feeds");

  await press(page, "ArrowUp", "row-feeds-11");
  await page.keyboard.press("Enter");
  await focusOn(page, "dialog-feed");
  await press(page, "ArrowDown", "field-name");
  await type(page, " weekly");
  await save(page);
  const edited = await change(page, "UpdateRssFeed");
  assert.equal(edited.id, 11);
  assert.equal(edited.input.name, "Images weekly");
  await page.getByTestId("dialog-feed").waitFor({ state: "detached" });
  await focusOn(page, "row-feeds-11");

  await press(page, "ArrowDown", "add-rules");
  await page.keyboard.press("Enter");
  await focusOn(page, "dialog-rss-rule");
  await press(page, "ArrowDown", "field-titleRegex");
  await type(page, "arm64");
  await save(page);
  const rule = await change(page, "AddRssRule");
  assert.equal(rule.feedId, 11);
  assert.equal(rule.input.titleRegex, "arm64");
  await page.getByTestId("dialog-rss-rule").waitFor({ state: "detached" });
  await focusOn(page, "add-rules");

  await press(page, "ArrowUp", "rss-poll-all");
  await page.keyboard.press("Enter");
  await change(page, "RunRssSync");

  // Removing asks first, over the editor, and both close onto the page.
  const remove = async (row, editor, question) => {
    await press(page, "ArrowDown", row);
    await page.keyboard.press("Enter");
    await focusOn(page, editor);
    await press(page, "ArrowDown", "editor-", true);
    await press(page, "ArrowLeft", "editor-delete");
    await page.keyboard.press("Enter");
    await focusOn(page, question);
    await press(page, "ArrowRight", "confirm-accept");
    await page.keyboard.press("Enter");
    await page.getByTestId(question).waitFor({ state: "detached" });
    await page.getByTestId(editor).waitFor({ state: "detached" });
    await page.getByTestId(row).waitFor({ state: "detached" });
  };
  await remove("row-rules-21", "dialog-rss-rule", "dialog-rss-rule-remove");
  assert.deepEqual(await change(page, "DeleteRssRule"), { id: 21 });
  await press(page, "ArrowUp", "rss-poll-all");
  await remove("row-feeds-11", "dialog-feed", "dialog-feed-remove");
  assert.deepEqual(await change(page, "DeleteRssFeed"), { id: 11 });
  await close();
});

test("Backup offers no file to choose and no download on a TV", async () => {
  for (const [form, count] of [
    ["tv", 0],
    [null, 1],
  ]) {
    const { page, close } = await open({ form });
    await page.evaluate(() =>
      window.androidFixture.navigate("/settings/backup"),
    );
    await page.getByTestId("backup-create").waitFor();
    for (const id of ["backup-download", "backup-choose-file"])
      assert.equal(await page.getByTestId(id).count(), count, `${form} ${id}`);
    await close();
  }
});
