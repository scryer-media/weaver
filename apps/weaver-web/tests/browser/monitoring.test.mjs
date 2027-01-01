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
    cacheDir: "node_modules/.vite/browser-monitoring",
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

test("switching dashboards keeps the shell and swaps only what the dashboard fills", async () => {
  const page = await browser.newPage({
    viewport: { width: 1400, height: 1000 },
  });
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/*", (route) =>
    new URL(route.request().url()).origin === baseUrl
      ? route.continue()
      : route.abort(),
  );
  await page.goto(`${baseUrl}/tests/browser/monitoring.html?dashboard=engine`);
  // The Engine dashboard fills the title controls with its range.
  await page.getByRole("radiogroup", { name: "Time range" }).waitFor();
  // Mark the shell's footer, which a shell drawn again would replace.
  const footer = page.getByTestId("shell-footer");
  await footer.evaluate((node) => {
    node.dataset.marked = "kept";
  });
  const engineAsked = await page.evaluate(
    () =>
      window.monitoringFixture.asked.filter((name) => name === "MetricsHistory")
        .length,
  );

  await page.getByTestId("monitoring-tab-integrity").click();
  await page.waitForFunction(
    () =>
      document
        .querySelector("[data-testid='monitoring-tab-integrity']")
        ?.getAttribute("aria-pressed") === "true",
  );
  // The Engine's range has left the title bar with its dashboard.
  await page.waitForFunction(
    () =>
      document.querySelectorAll("[role='radiogroup'][aria-label='Time range']")
        .length === 0,
  );
  // The Integrity dashboard has drawn from its answer, so its mount has settled.
  await page.getByText("Repaired per day", { exact: false }).waitFor();
  assert.equal(await footer.getAttribute("data-marked"), "kept");
  // A mount asks each of its reads at most twice, and a read the shell
  // already holds is never asked again by a dashboard mounting beside it.
  const asked = await page.evaluate(() => window.monitoringFixture.asked);
  const counts = Object.groupBy(asked, (name) => name);
  for (const [name, list] of Object.entries(counts))
    assert.ok(list.length <= 2, `${name} asked ${list.length} times`);
  assert.ok(counts.IntegrityHistory?.length >= 1);
  // The Engine's reads stay where they were once it has gone.
  assert.equal(
    asked.filter((name) => name === "MetricsHistory").length,
    engineAsked,
  );
  assert.equal(errors.length, 0, errors.join("\n"));
  await page.close();
});

test("on a touch screen the overview takes two columns from 54rem of width and one below it", async () => {
  const context = await browser.newContext({
    viewport: { width: 1280, height: 800 },
    hasTouch: true,
  });
  const page = await context.newPage();
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/*", (route) =>
    new URL(route.request().url()).origin === baseUrl
      ? route.continue()
      : route.abort(),
  );
  await page.goto(
    `${baseUrl}/tests/browser/monitoring.html?dashboard=overview&full`,
  );
  const trail = page.getByRole("img", {
    name: "Download speed over the last minute",
  });
  const storage = page.getByRole("heading", { name: "Storage", exact: true });
  await trail.waitFor();
  // Whether Storage sits beside the speed (two columns) or under it (one).
  const beside = () =>
    page.waitForFunction(() => {
      const trail = document.querySelector(
        "[role='img'][aria-label='Download speed over the last minute']",
      );
      const heading = [...document.querySelectorAll("h2")].find(
        (node) => node.textContent === "Storage",
      );
      if (!trail || !heading) return null;
      const a = trail.getBoundingClientRect();
      const b = heading.getBoundingClientRect();
      if (b.left >= a.right) return "two";
      if (b.top >= a.bottom) return "one";
      return null;
    });
  assert.equal(await (await beside()).jsonValue(), "two");
  // With a busy server's figures, the day's figures sit two by two and
  // none of their notes runs past two lines.
  const figures = await page.evaluate(() =>
    [...document.querySelectorAll(".wv-tap-kids")].map((note) => ({
      lines: Math.round(
        note.getBoundingClientRect().height /
          parseFloat(getComputedStyle(note).lineHeight),
      ),
      left: Math.round(note.getBoundingClientRect().left),
    })),
  );
  assert.equal(figures.length, 3);
  assert.ok(
    figures.every((figure) => figure.lines <= 2),
    JSON.stringify(figures),
  );
  assert.equal(new Set(figures.map((figure) => figure.left)).size, 2);
  await storage.waitFor();
  await page.setViewportSize({ width: 800, height: 1280 });
  await page.waitForFunction(() => {
    const heading = [...document.querySelectorAll("h2")].find(
      (node) => node.textContent === "Storage",
    );
    const trail = document.querySelector(
      "[role='img'][aria-label='Download speed over the last minute']",
    );
    return (
      heading &&
      trail &&
      heading.getBoundingClientRect().top >=
        trail.getBoundingClientRect().bottom
    );
  });
  assert.equal(await (await beside()).jsonValue(), "one");
  assert.equal(errors.length, 0, errors.join("\n"));
  await context.close();
});

test("with every job paused the overview says so, and not that nothing is left", async () => {
  const page = await browser.newPage({
    viewport: { width: 1280, height: 720 },
  });
  page.setDefaultTimeout(0);
  await page.route("**/*", (route) =>
    new URL(route.request().url()).origin === baseUrl
      ? route.continue()
      : route.abort(),
  );
  await page.goto(
    `${baseUrl}/tests/browser/monitoring.html?dashboard=overview&full&paused`,
  );
  await page.waitForFunction(() =>
    [...document.querySelectorAll("*")].some(
      (node) => node.childElementCount === 0 && /^6 /.test(node.textContent),
    ),
  );
  const note = await page.evaluate(
    () =>
      [...document.querySelectorAll("*")].find(
        (node) => node.childElementCount === 0 && /^6 /.test(node.textContent),
      ).textContent,
  );
  assert.match(note, /Paused$/);
  await page.close();
});

test("on a TV a provider's figures stand in line, whatever the state says below it", async () => {
  const context = await browser.newContext({
    viewport: { width: 1280, height: 720 },
    userAgent:
      "Mozilla/5.0 (Linux; Android 14; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/151.0.0.0 Safari/537.36 WeaverAndroid/1 (tv)",
  });
  const page = await context.newPage();
  page.setDefaultTimeout(0);
  await page.addInitScript(() => {
    window.weaverAndroid = { postMessage() {}, addEventListener() {} };
  });
  await page.route("**/*", (route) =>
    new URL(route.request().url()).origin === baseUrl
      ? route.continue()
      : route.abort(),
  );
  await page.goto(
    `${baseUrl}/tests/browser/monitoring.html?full&dashboard=providers`,
  );
  const top = async (label) => {
    const word = page.getByText(label, { exact: true }).first();
    await word.waitFor();
    return (await word.boundingBox()).y;
  };
  // The page is still: every label is read from one drawing of it.
  assert.equal(await top("State"), await top("In use"));
  await context.close();
});
