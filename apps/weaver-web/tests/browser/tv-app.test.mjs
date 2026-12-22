// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer } from "vite";
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);

// The TV app's screens, on the jobs of `tv-jobs.ts`: 1 repairs, 2 downloads,
// 3 is a torrent downloading and 4 one seeding; 901 to 903 are over.
let server, browser, baseUrl;
before(async () => {
  server = await createServer({
    cacheDir: "node_modules/.vite/browser-tv-app",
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

async function open({
  form = "tv",
  query = "tv-jobs&device&allowed&lan=192.0.2.9",
  path = "/",
  colorScheme = "light",
} = {}) {
  const context = await browser.newContext({
    viewport: { width: 1280, height: 720 },
    colorScheme,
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
  const search = new URLSearchParams(query);
  if (form === null) search.set("browser", "");
  await page.goto(`${baseUrl}/tests/browser/android.html?${search}`);
  await page.getByTestId("queue-tab-all").waitFor();
  if (path !== "/")
    await page.evaluate((path) => window.androidFixture.navigate(path), path);
  const close = async () => {
    assert.deepEqual(errors, []);
    await context.close();
  };
  return { page, close };
}

const row = (page, id) => page.getByTestId(`queue-row-${id}`);
const focusOn = (page, testId) =>
  page.waitForFunction(
    (testId) =>
      document.activeElement?.closest(`[data-testid="${testId}"]`) != null,
    testId,
  );
const sent = (page) => page.evaluate(() => window.androidFixture.sent);
const texts = (locator) =>
  locator.evaluateAll((all) => all.map((one) => one.textContent.trim()));
/** The lines of the open panel, by their words. */
const panelLines = async (page) => {
  await page.getByTestId("context-menu").waitFor();
  return texts(page.locator('[data-testid^="context-menu-item-"]'));
};

test("only the TV app sets the viewport's width; a phone and a browser keep the page's own", async () => {
  for (const [form, content] of [
    ["tv", "width=1280"],
    ["phone", "width=device-width, initial-scale=1"],
    [null, "width=device-width, initial-scale=1"],
  ]) {
    const { page, close } = await open({ form });
    assert.equal(
      await page.locator('meta[name="viewport"]').getAttribute("content"),
      content,
      String(form),
    );
    await close();
  }
});

test("the rail lists the TV's places, and nothing else of the browser's", async () => {
  const { page, close } = await open();
  assert.deepEqual(
    await page
      .locator("aside :is(a, button)")
      .evaluateAll((all) => all.map((one) => one.dataset.testid)),
    [
      "nav-downloads",
      "nav-history",
      "nav-monitoring",
      "nav-settings",
      "nav-thisDevice",
      "nav-linkDevice",
    ],
  );
  assert.match(await page.getByTestId("nav-downloads").textContent(), /4$/);
  assert.equal(
    await page.getByTestId("shell-throughput-rates").isVisible(),
    true,
  );
  // The title bar holds the pause and the speed limit alone.
  assert.deepEqual(
    await page
      .locator("header :is(a, button, input, select)")
      .evaluateAll((all) => all.map((one) => one.dataset.testid)),
    ["queue-pause-all", "tv-speed-limit"],
  );
  assert.equal(await page.getByTestId("add-open").count(), 0);
  assert.equal(await page.getByPlaceholder("Search downloads").count(), 0);
  assert.equal(
    await page.locator('[data-testid^="pagination-page-size"]').count(),
    0,
  );
  await close();
});

test("a browser at the same size keeps its own rail, title bar and rows", async () => {
  const { page, close } = await open({ form: null });
  for (const id of ["add-open", "nav-systemInfo", "nav-logs"])
    assert.equal(await page.getByTestId(id).first().isVisible(), true, id);
  assert.equal(await page.getByPlaceholder("Search downloads").count(), 1);
  assert.equal(await page.getByTestId("nav-linkDevice").count(), 0);
  assert.equal(await page.getByTestId("tv-speed-limit").count(), 0);
  await row(page, 1).getByRole("button", { name: "Cancel download" }).waitFor();
  assert.equal(await page.locator(".wv-tv-page").count(), 0);
  // The link screen is the TV's own.
  await page.evaluate(() => window.androidFixture.navigate("/link"));
  await page.waitForFunction(() => !location.pathname.endsWith("/link"));
  await row(page, 1).waitFor();
  // Settings keep the search and every panel.
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/general"),
  );
  await page.getByLabel("Article retries").waitFor();
  assert.equal(await page.getByTestId("settings-search").count(), 1);
  assert.equal(
    await page.locator('a[href$="/settings/security"]').first().isVisible(),
    true,
  );
  await close();
});

const SCREENS = [
  ["/", (page) => row(page, 1)],
  ["/history", (page) => page.getByTestId("history-row-902")],
  ["/jobs/1", (page) => page.getByTestId("tv-lead")],
  ["/jobs/3", (page) => page.getByTestId("tv-file-0")],
  ["/jobs/901", (page) => page.getByTestId("tv-file-0")],
  ["/jobs/902", (page) => page.getByRole("alert")],
  ["/link", (page) => page.getByTestId("tv-new-code")],
  ["/settings/general", (page) => page.getByLabel("Article retries")],
  ["/settings/servers", (page) => page.getByText("Add provider")],
  ["/monitoring", (page) => page.getByText("Finished today")],
];

test("rules and grounds run to the screen's edges, and only text and controls keep 32 by 18 inside", async () => {
  const { page, close } = await open();
  for (const [path, ready] of SCREENS) {
    await page.evaluate((path) => window.androidFixture.navigate(path), path);
    await ready(page).waitFor();
    const found = await page.evaluate(() => {
      const box = (element) => element.getBoundingClientRect();
      const wrong = [];
      const rail = box(document.querySelector("aside"));
      if (rail.left !== 0 || rail.top !== 0 || rail.bottom !== 720)
        wrong.push(`rail ${JSON.stringify(rail)}`);
      // Each part that carries a rule or a ground goes from the rail to the edge.
      const spans = [
        ...document.querySelectorAll(
          "[data-tv-header], [data-tv-footer], [data-tv-strip], main",
        ),
      ];
      for (const part of spans)
        if (box(part).left !== rail.right || box(part).right !== 1280)
          wrong.push(`${part.outerHTML.slice(0, 90)} is short of an edge`);
      const footer = document.querySelector("[data-tv-footer]");
      if (footer !== null && box(footer).bottom !== 720)
        wrong.push("the footer ends above the edge");
      // No line, ground or outline is drawn at the safe line itself; a
      // chart's own baseline ends where its bars do.
      for (const part of document.querySelectorAll(".wv-tv-page *")) {
        const style = getComputedStyle(part);
        if (
          part.getAttribute("role") !== "img" &&
          box(part).right === 1248 &&
          box(part).width > 600 &&
          part.checkVisibility() &&
          (style.borderBottomWidth !== "0px" ||
            style.borderTopWidth !== "0px" ||
            style.borderRightWidth !== "0px")
        )
          wrong.push(
            `an edge at the safe line: ${part.outerHTML.slice(0, 90)}`,
          );
      }
      const check = (at, name) => {
        if (at.width === 0 || at.height === 0) return;
        if (at.left < 32 || at.right > 1248.5 || at.top < 18)
          wrong.push(`${name.slice(0, 120)} at ${JSON.stringify(at)}`);
      };
      const seen = (element) =>
        element.checkVisibility({ visibilityProperty: true }) &&
        !element.closest(".sr-only") &&
        !element.closest('[data-testid="touch-probe"]');
      for (const control of document.querySelectorAll("button, a[href], input"))
        if (seen(control)) check(box(control), control.outerHTML);
      const walker = document.createTreeWalker(
        document.body,
        NodeFilter.SHOW_TEXT,
      );
      while (walker.nextNode()) {
        const node = walker.currentNode;
        if (node.data.trim() === "" || !seen(node.parentElement)) continue;
        // Text cut short is drawn no wider than what cuts it.
        const cut = node.parentElement.closest(".truncate");
        const range = document.createRange();
        range.selectNodeContents(node);
        check(box(cut ?? range), node.data);
      }
      // What does not scroll keeps off the foot of the screen too.
      for (const part of document.querySelectorAll(
        "aside :is(a, button, span), [data-tv-footer] *",
      ))
        if (seen(part) && box(part).bottom > 702)
          wrong.push(`too low: ${part.outerHTML.slice(0, 90)}`);
      return wrong;
    });
    assert.deepEqual(found, [], path);
  }
  await close();
});

test("the queue's lines tell each download's kind, size, speed and state", async () => {
  const { page, close } = await open();
  await page.waitForFunction(() =>
    document
      .querySelector('[data-testid="queue-row-4"]')
      ?.textContent.includes("1.40"),
  );
  const line = (id) => row(page, id).textContent();
  assert.match(await line(1), /^NZB.*debian.*100%3\.7 GB38%Repairing$/);
  assert.match(await line(2), /^NZB.*ubuntu.*62%6\.1 GB.*MB\/sDownloading$/);
  assert.match(await line(3), /^TOR.*archlinux.*71%1\.2 GB.*Downloading$/);
  assert.match(await line(4), /^TOR.*fedora.*100%2\.3 GB1\.40.*MB\/sSeeding$/);
  // One control a line: the line itself.
  assert.equal(await row(page, 1).getByRole("button").count(), 1);
  // Each state has its own colour.
  const colour = (id, label) =>
    row(page, id)
      .getByText(label, { exact: true })
      .evaluate((element) => getComputedStyle(element).color);
  assert.notEqual(await colour(1, "Repairing"), await colour(4, "Seeding"));
  assert.equal(await page.getByTestId("queue-count-all").textContent(), "4");
  assert.match(
    await page.locator("[data-tv-footer]").textContent(),
    /1–4 of 4/,
  );
  await close();
});

test("a press on a line opens its actions, Back closes them onto the line", async () => {
  const { page, close } = await open();
  await row(page, 2).getByRole("button").focus();
  await page.keyboard.press("Enter");
  assert.deepEqual(await panelLines(page), [
    "Details",
    "Pause",
    "Top of queue",
    "Category",
    "Cancel download",
  ]);
  await page.waitForFunction(
    () => document.activeElement?.textContent.trim() === "Details",
  );
  await page.keyboard.press("ArrowDown");
  await page.waitForFunction(
    () => document.activeElement?.textContent.trim() === "Pause",
  );
  await page.goBack();
  await page.getByTestId("context-menu").waitFor({ state: "detached" });
  await focusOn(page, "queue-row-2");

  await row(page, 4).getByRole("button").focus();
  await page.keyboard.press("Enter");
  assert.deepEqual(await panelLines(page), [
    "Details",
    "Pause",
    "Top of queue",
    "Recheck",
    "Category",
    "Remove",
  ]);
  await close();
});

test("Details opens the job from its line, and Back returns to the line", async () => {
  const { page, close } = await open();
  await row(page, 2).getByRole("button").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "context-menu-item-open");
  await page.keyboard.press("Enter");
  await page.getByTestId("tv-lead").waitFor();
  assert.equal(await page.getByTestId("tv-lead").textContent(), "62%");
  // The rail still marks Downloads as the place.
  assert.equal(
    await page.getByTestId("nav-downloads").getAttribute("aria-current"),
    "page",
  );
  await page.goBack();
  await row(page, 2).waitFor();
  await focusOn(page, "queue-row-2");
  await close();
});

test("a job's page shows its concurrent work side by side, and repair only while there is one", async () => {
  const { page, close } = await open({ path: "/jobs/1" });
  await page.getByTestId("tv-lead").waitFor();
  const bars = () =>
    page
      .locator('[data-testid^="job-progress-"]')
      .evaluateAll((all) =>
        all.map((one) => [
          one.textContent.replace(/\d+%$/, ""),
          Math.round(one.getBoundingClientRect().top),
        ]),
      );
  const repairing = await bars();
  assert.deepEqual(
    repairing.map(([label]) => label),
    ["Downloaded", "Repaired", "Extracted"],
  );
  assert.equal(new Set(repairing.map(([, top]) => top)).size, 1);
  await page.evaluate(() => window.androidFixture.navigate("/jobs/2"));
  await page.getByText("ubuntu-24.04.1-desktop-amd64").first().waitFor();
  assert.deepEqual(
    (await bars()).map(([label]) => label),
    ["Downloaded", "Extracted"],
  );
  assert.deepEqual(await texts(page.locator("[data-tv-footer] button")), [
    "Pause",
    "Top of queue",
    "Cancel download",
  ]);
  await close();
});

test("a job's page reads only what the TV shows", async () => {
  const { page, close } = await open({ path: "/jobs/2" });
  await page.getByTestId("tv-lead").waitFor();
  const asked = await page.evaluate(() => window.androidFixture.asked);
  assert.ok(asked.includes("TvJob"), asked.join(", "));
  assert.ok(!asked.includes("JobDetail"), asked.join(", "));
  await close();
});

test("a seeding torrent leads with its ratio, and its trackers show no passkey", async () => {
  const { page, close } = await open({ path: "/jobs/4" });
  await page.getByTestId("tv-lead").waitFor();
  assert.equal(await page.getByTestId("tv-lead").textContent(), "1.40");
  await page.getByTestId("tv-swarm").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("tv-peer-0").waitFor();
  assert.match(
    await page.getByTestId("tv-tracker-0").textContent(),
    /^tracker\.fixture\.invalid.*Working/,
  );
  const drawn = await page.content();
  assert.ok(!drawn.includes("fixturepasskey"));
  assert.ok(!drawn.includes("/announce"));
  // Peers come a page at a time.
  assert.equal(await page.locator('[data-testid^="tv-peer-"]').count(), 25);
  await page.getByTestId("pagination-next").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("tv-peer-25").waitFor();
  assert.equal(await page.locator('[data-testid^="tv-peer-"]').count(), 7);
  await page.getByTestId("tv-reannounce").focus();
  await page.keyboard.press("Enter");
  await page.waitForFunction(() =>
    window.androidFixture.sent.some(({ name }) => name === "ReannounceTorrent"),
  );
  // Back goes up to the torrent, not out to the list.
  await page.goBack();
  await page.getByTestId("tv-lead").waitFor();
  await page.goBack();
  await row(page, 4).waitFor();
  await close();
});

test("History tells how each job ended, and Back returns to its line", async () => {
  const { page, close } = await open({ path: "/history" });
  const line = page.getByTestId("history-row-902");
  await line.waitFor();
  assert.match(await line.textContent(), /opensuse.*Failed4\.0 GB/);
  assert.match(
    await page.getByTestId("history-row-901").textContent(),
    /mint.*Complete4\.0 GB/,
  );
  assert.equal(await line.getByRole("button").count(), 1);
  await line.getByRole("button").focus();
  await page.keyboard.press("Enter");
  await page.getByRole("alert").waitFor();
  assert.equal(
    await page.getByRole("alert").textContent(),
    "3 articles missing, not enough recovery",
  );
  assert.deepEqual(await texts(page.locator("[data-tv-footer] button")), [
    "Re-download",
    "Reprocess",
    "Back",
    "Delete from history",
  ]);
  await page.getByTestId("tv-back").focus();
  await page.keyboard.press("Enter");
  await line.waitFor();
  await focusOn(page, "history-row-902");
  const asked = await page.evaluate(() => window.androidFixture.asked);
  // Figures the TV does not draw are not read.
  assert.ok(!asked.includes("NextHistorySample"), asked.join(", "));
  await close();
});

test("a delivered file opens in another app, and one sent to a share does not", async () => {
  const { page, close } = await open({ path: "/jobs/901" });
  const file = page.getByTestId("tv-file-0");
  await file.waitFor();
  // Up from the actions reaches the files.
  await focusOn(page, "tv-back");
  await page.keyboard.press("ArrowUp");
  await focusOn(page, "tv-file-2");
  await page.keyboard.press("ArrowUp");
  await page.keyboard.press("ArrowUp");
  await focusOn(page, "tv-file-0");
  await page.keyboard.press("Enter");
  await page.waitForFunction(() =>
    window.androidHost.sent.some(({ type }) => type === "openFile"),
  );
  const asked = await page.evaluate(() =>
    window.androidHost.sent.find(({ type }) => type === "openFile"),
  );
  assert.equal(
    asked.path,
    "/storage/Download/Weaver/linux/mint-22.1-cinnamon-64bit/disc 1.iso",
  );
  // What the app says of a file no app opens is told in the page.
  await page.evaluate(
    (id) =>
      window.androidHost.deliver(
        JSON.stringify({
          type: "opened",
          id,
          ok: false,
          message: "No app opens this file",
        }),
      ),
    asked.id,
  );
  await page.getByText("No app opens this file").waitFor();

  await page.evaluate(() => window.androidFixture.navigate("/jobs/903"));
  await page.getByText("\\\\nas.lan\\media\\linux\\alpine").waitFor();
  await file.waitFor();
  assert.equal(await file.getByRole("button").count(), 0);
  await close();
});

test("Link a device shows the code, asks for a new one, and leads to the devices", async () => {
  const { page, close } = await open();
  await page.getByTestId("nav-linkDevice").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "tv-new-code");
  const opened = async () =>
    (await sent(page)).filter(({ name }) => name === "OpenPairing").length;
  const before = await opened();
  assert.ok(before > 0);
  await page.keyboard.press("Enter");
  await page.waitForFunction(
    (before) =>
      window.androidFixture.sent.filter(({ name }) => name === "OpenPairing")
        .length > before,
    before,
  );
  await page.getByTestId("tv-linked-devices").focus();
  await page.keyboard.press("Enter");
  await page.getByText("Android phone").waitFor();
  await close();
});

test("an empty queue offers to link a device", async () => {
  const { page, close } = await open({
    query: "jobs=0&device&allowed&lan=192.0.2.9",
  });
  const link = page.getByTestId("tv-empty-link");
  await link.waitFor();
  await page.getByText("K7P 2XQ").waitFor();
  await link.focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("tv-new-code").waitFor();
  await close();
});

test("an empty queue offers to let other devices in while they are off", async () => {
  const { page, close } = await open({
    query: "jobs=0&device&lan=192.0.2.9",
  });
  const allow = page.getByTestId("tv-allow-devices");
  await allow.waitFor();
  assert.equal(await page.getByTestId("tv-empty-link").count(), 0);
  await allow.focus();
  await page.keyboard.press("Enter");
  await page.waitForFunction(() =>
    window.androidFixture.sent.some(
      ({ name, variables }) =>
        name === "SetOtherDevices" && variables.enabled === true,
    ),
  );
  await close();
});

test("Settings lists the TV's panels beside the one that is open", async () => {
  const { page, close } = await open();
  await page.getByTestId("nav-settings").focus();
  await page.keyboard.press("Enter");
  await page.getByLabel("Article retries").waitFor();
  const list = page.getByTestId("settings-nav");
  assert.deepEqual(await texts(list.getByRole("link")), [
    "General",
    "Providers",
    "SMB shares",
    "Categories",
    "Torrents",
    "Networking",
    "Devices and apps",
  ]);
  assert.equal(await page.getByTestId("settings-search").count(), 0);
  const side = await list.boundingBox();
  const rail = await page.locator("aside").boundingBox();
  assert.equal(side.x, rail.x + rail.width);
  // From the rail into the list, down it, and over to the panel.
  await page.keyboard.press("ArrowRight");
  await focusOn(page, "settings-nav");
  await list.getByRole("link", { name: "Providers" }).focus();
  await page.keyboard.press("Enter");
  await page.getByText("Add provider").waitFor();
  assert.equal(
    await list
      .getByRole("link", { name: "Providers" })
      .getAttribute("aria-current"),
    "page",
  );
  await page.goBack();
  await row(page, 1).waitFor();
  await close();
});

test("a TV is dark until the operator chooses a mode", async () => {
  const scheme = (page) =>
    page.evaluate(() => getComputedStyle(document.documentElement).colorScheme);
  const system = (page) =>
    page.evaluate(() => window.androidFixture.appearance("SYSTEM"));
  const { page, close } = await open({ colorScheme: "light" });
  await system(page);
  assert.equal(await scheme(page), "dark");
  await page.evaluate(() => window.androidFixture.appearance("LIGHT"));
  assert.equal(await scheme(page), "light");
  await close();
  const other = await open({ form: null });
  await system(other.page);
  assert.equal(await scheme(other.page), "light dark");
  await other.close();
});
