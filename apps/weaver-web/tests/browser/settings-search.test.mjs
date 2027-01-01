// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { join } from "node:path";
import { after, before, test } from "node:test";
import { createServer } from "vite";
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);

// The settings search over the real settings pages, on the Android fixture's
// data: it is the one that mounts every screen under a router.
let server, browser, baseUrl;
before(async () => {
  server = await createServer({
    cacheDir: "node_modules/.vite/browser-settings-search",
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

async function open(path, options = {}) {
  const context = await browser.newContext({
    viewport: { width: 1280, height: 480 },
    ...options,
  });
  const page = await context.newPage();
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  // Every setting that is highlighted, kept past the highlight's own end.
  await page.addInitScript(() => {
    window.landed = [];
    new MutationObserver((changes) => {
      for (const { target } of changes)
        if (target.hasAttribute("data-wv-landed"))
          window.landed.push(
            target.dataset.wvSettingField ?? target.dataset.wvSettingBlock,
          );
    }).observe(document, {
      attributeFilter: ["data-wv-landed"],
      subtree: true,
    });
  });
  // Nothing leaves the page: not the daemon, not any other host.
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    return url.origin === baseUrl &&
      !url.pathname.startsWith("/graphql") &&
      !url.pathname.startsWith("/api")
      ? route.continue()
      : route.abort();
  });
  await page.goto(`${baseUrl}/tests/browser/android.html?browser`);
  await page.waitForFunction(() => window.androidFixture?.navigate);
  await page.evaluate((path) => window.androidFixture.navigate(path), path);
  const close = async () => {
    assert.deepEqual(errors, []);
    await context.close();
  };
  return { page, close };
}

/** With `SETTINGS_SEARCH_SCREENSHOT_DIR` set to a directory, the page is saved there as `name`.png. */
async function shot(page, name) {
  if (process.env.SETTINGS_SEARCH_SCREENSHOT_DIR) {
    await page.screenshot({
      path: join(process.env.SETTINGS_SEARCH_SCREENSHOT_DIR, `${name}.png`),
    });
  }
}

const search = (page) => page.getByTestId("settings-search");
const list = (page) => page.getByTestId("settings-search-menu");
const option = (page, name) => list(page).getByRole("option", { name });
const at = (page, path, hash) =>
  page.waitForFunction(
    ([path, hash]) =>
      location.pathname.endsWith(path) &&
      (hash === null || location.hash === hash),
    [path, hash],
  );
const landedOn = (page, id) =>
  page.waitForFunction((id) => window.landed.includes(id), id);
const inView = (page, id) =>
  page.waitForFunction((id) => {
    const row = document.querySelector(`[data-wv-setting-field="${id}"]`);
    const { top, bottom, left, width } = row.getBoundingClientRect();
    return (
      top >= 0 &&
      bottom <= innerHeight &&
      row.contains(
        document.elementFromPoint(left + width / 4, (top + bottom) / 2),
      )
    );
  }, id);

const categories = (page) =>
  page.locator('[data-wv-setting-block="categories"]');

test("typing lists settings over the page, and Enter on one opens it highlighted", async () => {
  const { page, close } = await open("/settings/categories");
  await categories(page).waitFor();
  await search(page).fill("article ret");
  const retries = option(page, /^Article retries/);
  await retries.waitFor();
  assert.equal(
    await retries.textContent(),
    "Article retriesGeneral › Downloads",
  );
  assert.deepEqual(await retries.locator("mark").allTextContents(), [
    "Article",
    "ret",
  ]);
  // The page is as it was, and the list lies over it, inside the window.
  assert.equal(await categories(page).isVisible(), true);
  const box = await list(page).boundingBox();
  assert.ok(box.x >= 0 && box.x + box.width <= 1280, JSON.stringify(box));
  assert.ok(box.y >= 0 && box.y + box.height <= 480, JSON.stringify(box));
  await shot(page, "list");

  await search(page).press("ArrowDown");
  await retries.and(page.locator('[aria-selected="true"]')).waitFor();
  assert.equal(
    await search(page).getAttribute("aria-activedescendant"),
    await retries.getAttribute("id"),
  );
  await search(page).press("Enter");
  await at(page, "/settings/general", null);
  await landedOn(page, "maxRetries");
  await list(page).waitFor({ state: "detached" });
  assert.equal(await search(page).inputValue(), "");
  await inView(page, "maxRetries");
  await shot(page, "landed");
  // The address is the page's own again once the highlight is over.
  await at(page, "/settings/general", "");
  await page.locator("[data-wv-landed]").waitFor({ state: "detached" });
  assert.deepEqual(await page.evaluate(() => window.landed), ["maxRetries"]);
  await close();
});

test("an address that names a setting opens it, and one that names none is left alone", async () => {
  const { page, close } = await open(
    "/settings/general#storage.historyRetentionDays",
    { reducedMotion: "reduce" },
  );
  await landedOn(page, "historyRetentionDays");
  await inView(page, "historyRetentionDays");
  await at(page, "/settings/general", "");
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/categories#storage.gone"),
  );
  await categories(page).waitFor();
  assert.deepEqual(await page.evaluate(() => window.landed), [
    "historyRetentionDays",
  ]);
  await close();
});

test("the results across the panels stand for the page only when all are asked for", async () => {
  const { page, close } = await open("/settings/categories");
  await categories(page).waitFor();
  const results = page.getByRole("button", { name: "Open General" });
  await search(page).fill("article ret");
  await option(page, /^Article retries/).waitFor();
  assert.equal(await results.count(), 0);

  // Escape shuts the list and keeps the query; the next one clears it.
  await search(page).press("Escape");
  await list(page).waitFor({ state: "detached" });
  assert.equal(await search(page).inputValue(), "article ret");
  await search(page).press("Escape");
  await page.waitForFunction(
    () =>
      document.querySelector('[data-testid="settings-search"]').value === "",
  );

  await search(page).fill("article ret");
  await option(page, /^Show all results \(\d+\)$/).click();
  await results.waitFor();
  assert.equal(await list(page).count(), 0);
  assert.equal(await categories(page).count(), 0);
  // Typing on brings the page back under the list.
  await search(page).press("End");
  await search(page).press("r");
  await categories(page).waitFor();
  await results.waitFor({ state: "detached" });
  await search(page).press("Tab");
  await list(page).waitFor({ state: "detached" });
  await close();
});

test("on a phone the list is as wide as the field, and a tap opens the setting", async () => {
  const { page, close } = await open("/settings/categories", {
    viewport: { width: 390, height: 780 },
    hasTouch: true,
  });
  await page.getByTestId("settings-search-open").click();
  await search(page).fill("article ret");
  const retries = option(page, /^Article retries/);
  await retries.waitFor();
  const [field, box] = [
    await search(page).boundingBox(),
    await list(page).boundingBox(),
  ];
  assert.equal(Math.round(box.width), Math.round(field.width));
  await shot(page, "phone-list");
  await retries.tap();
  await landedOn(page, "maxRetries");
  await inView(page, "maxRetries");
  await shot(page, "phone-landed");
  await close();
});
