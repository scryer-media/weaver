// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer } from "vite";
import { insetFaults } from "./tv-inset.mjs";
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

test("every page's ground reaches the edges, and its content starts 2.5% inside them", async () => {
  const { page, close } = await open();
  for (const [path, ready] of SCREENS) {
    await page.evaluate((path) => window.androidFixture.navigate(path), path);
    await ready(page).waitFor();
    assert.deepEqual(
      // With no provider there is only the button that adds one, in the middle.
      await insetFaults(page, {
        short: path === "/link" || path === "/settings/servers",
      }),
      [],
      path,
    );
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

test("with no bytes left to fetch, the line under the queue says why", async () => {
  const { page, close } = await open();
  const line = page.locator("[data-tv-footer]");
  for (const [counts, words] of [
    [[{ state: "PAUSED", count: 4 }], "Paused"],
    [
      [
        { state: "STALLED", count: 1 },
        { state: "SEEDING", count: 3 },
      ],
      "Stalled",
    ],
    [[{ state: "EXTRACTING", count: 4 }], "0 B left"],
  ]) {
    await page.evaluate(
      (counts) => window.androidFixture.nothingLeft(counts),
      counts,
    );
    await line.getByText(words, { exact: true }).waitFor();
  }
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
  await page
    .getByTestId("context-menu-item-recheck")
    .locator("svg.lucide-refresh-cw")
    .waitFor();
  await close();
});

test("a line's actions and their choices are whole screens inside the inset", async () => {
  const { page, close } = await open();
  await row(page, 2).getByRole("button").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "context-menu-item-open");
  assert.deepEqual(await insetFaults(page), []);
  const title = () => page.locator('[role="dialog"] h1').textContent();
  const name = await title();
  await page.getByTestId("context-menu-item-category").focus();
  await page.keyboard.press("Enter");
  await page.waitForFunction(
    () => document.activeElement?.getAttribute("role") === "menuitemradio",
  );
  assert.deepEqual(await insetFaults(page), []);
  assert.equal(await title(), "Category");
  // The arrows reach the way back, which leads to the actions first.
  while (
    await page.evaluate(
      () => document.activeElement.closest("[data-remote-bar]") === null,
    )
  )
    await page.keyboard.press("ArrowDown");
  await page.keyboard.press("Enter");
  await focusOn(page, "context-menu-item-category");
  assert.equal(await title(), name);
  await page.goBack();
  await focusOn(page, "queue-row-2");
  await close();
});

test("Details opens the job from its line, and Back returns to the line", async () => {
  const { page, close } = await open();
  const before = await page.evaluate(() => history.length);
  await row(page, 2).getByRole("button").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "context-menu-item-open");
  await page.keyboard.press("Enter");
  await page.getByTestId("tv-lead").waitFor();
  assert.equal(await page.getByTestId("tv-lead").textContent(), "62%");
  // Back's next stop is the page the line was noted on, not the panel's place.
  assert.equal(await page.evaluate(() => history.length), before + 1);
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

test("a long status takes the room of the figure beside it before it is cut", async () => {
  const { page, close } = await open();
  await row(page, 4).waitFor();
  const cut = await page
    .locator('[data-testid="queue-row-4"] [data-testid^="queue-entry-status-"]')
    .evaluate((status) => {
      status.textContent = "Fetching metadata";
      return status.scrollWidth - status.clientWidth;
    });
  assert.ok(cut <= 0, `${cut} px cut`);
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
  // It opens on what can be done here, not on the way out.
  await focusOn(page, "tv-reannounce");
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
  await focusOn(page, "tv-swarm");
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
  // A file in a folder of the job's is told with that folder.
  await page.getByTestId("tv-file-2").getByText("docs/").waitFor();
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
  await page.getByText("\\\\nas.lan:1445\\media\\linux\\alpine").waitFor();
  await file.waitFor();
  // Its files are told below that place, folders and all.
  await page.getByTestId("tv-file-2").getByText("docs\\").waitFor();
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

test("a finished job is History's, and opens on Back, while the server still calls it queued", async () => {
  const { page, close } = await open({
    query: "tv-jobs&just-ended&device&allowed&lan=192.0.2.9",
    path: "/history",
  });
  await page.getByTestId("history-row-901").getByRole("button").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "tv-back");
  assert.equal(
    await page.getByTestId("nav-history").getAttribute("aria-current"),
    "page",
  );
  await close();
});

test("a page let go while it was out of sight takes up its focus again", async () => {
  const { page, close } = await open({ path: "/history" });
  await page.getByTestId("history-row-901").getByRole("button").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "tv-back");
  await page.getByTestId("tv-file-0").getByRole("button").focus();
  await page.evaluate(() => {
    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      value: "hidden",
    });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  // Loaded again where it is, as the app does, with the history it had.
  const html = `${baseUrl}/tests/browser/android.html`;
  await page.route(`${html}/**`, async (route) =>
    route.fulfill({ response: await route.fetch({ url: html }) }),
  );
  // The page behind it is not kept either: it is loaded as Back reaches it.
  await page.addInitScript(() => {
    history.replaceState(history.state, "", "?tv-jobs");
    const load = (event) => {
      event.stopImmediatePropagation();
      location.reload();
    };
    addEventListener("popstate", load, { capture: true });
  });
  await page.reload();
  await focusOn(page, "tv-file-0");
  await page.goBack();
  await focusOn(page, "history-row-901");
  await close();
});

test("a list opens again on the tab it was left on", async () => {
  const { page, close } = await open({ path: "/history" });
  const tabOpen = (testId) =>
    page.locator(`[data-testid="${testId}"][aria-pressed="true"]`);
  await page.getByTestId("history-tab-failure").click();
  await tabOpen("history-tab-failure").waitFor();
  await page.locator('[data-testid^="history-row-"] button').first().focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "tv-back");
  await page.keyboard.press("Enter");
  await tabOpen("history-tab-failure").waitFor();
  await page.evaluate(() => window.androidFixture.navigate("/"));
  await page.getByTestId("queue-tab-paused").click();
  await tabOpen("queue-tab-paused").waitFor();
  await page.evaluate(() => window.androidFixture.navigate("/monitoring"));
  await page.getByTestId("monitoring-tab-providers").waitFor();
  await page.goBack();
  await tabOpen("queue-tab-paused").waitFor();
  await close();
});

test("a row's panel shows its category whole", async () => {
  const { page, close } = await open({
    query: "tv-jobs&device&allowed&lan=192.0.2.9&categories",
  });
  await row(page, 1).getByRole("button").focus();
  await page.keyboard.press("Enter");
  const value = page
    .getByTestId("context-menu-item-category")
    .locator("span:nth-of-type(2)");
  const cut = await value.evaluate((element) => {
    element.textContent = "Audiobooks, long";
    return element.scrollWidth - element.clientWidth;
  });
  assert.equal(cut, 0, `${cut}px of the category are cut`);
  await close();
});

test("a dialog that takes its opener with it leaves focus where it was opened", async () => {
  const { page, close } = await open();
  await page.evaluate(() => {
    const host = document.createElement("main");
    host.style.cssText =
      "position:fixed;inset:0;z-index:99;background:#000;display:flex";
    host.innerHTML = `
      <nav><button data-testid="beside" style="margin:300px 0 0 300px">x</button></nav>
      <section data-remote-region="page" style="margin-left:500px">
        <button data-testid="kept">x</button>
        <button data-testid="opener" style="margin-top:300px">x</button>
      </section>
      <div role="dialog" style="position:fixed;left:400px;top:300px">
        <button data-testid="accept">x</button>
      </div>`;
    document.body.append(host);
  });
  await page.getByTestId("opener").focus();
  await page.getByTestId("accept").focus();
  await page.evaluate(() => {
    document.querySelector('[data-testid="opener"]').remove();
    document.querySelector('[data-testid="accept"]').parentElement.remove();
  });
  await focusOn(page, "kept");
  await close();
});

test("removing a torrent is asked with Cancel in hand, and its menu's labels line up", async () => {
  const { page, close } = await open();
  await row(page, 4).getByRole("button").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "context-menu-item-open");
  const starts = await page
    .locator('[data-testid^="context-menu-item-"]')
    .evaluateAll((items) =>
      items.map((item) => {
        const label = [...item.children].find((part) => part.textContent);
        return Math.round(label.getBoundingClientRect().left);
      }),
    );
  assert.equal(new Set(starts).size, 1, `labels start at ${starts}`);
  await page.getByTestId("context-menu-item-cancel").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "confirm-dismiss");
  await page.keyboard.press("ArrowUp");
  await focusOn(page, "torrent-remove-delete-files");
  await close();
});

test("the ring on a filled button is drawn inside its fill", async () => {
  const { page, close } = await open();
  const fill = await page.evaluate(() => {
    const button = document.createElement("button");
    button.className = "bg-wv-accent";
    document.body.append(button);
    button.focus({ focusVisible: true });
    const { outlineWidth, outlineOffset } = getComputedStyle(button);
    return -parseFloat(outlineOffset) - parseFloat(outlineWidth);
  });
  assert.ok(fill >= 3, `${fill}px of the fill is left around the ring`);
  await close();
});

test("the ring on a switch and on a link in a line is drawn around it", async () => {
  const { page, close } = await open();
  const offsets = await page.evaluate(() => {
    const control = document.createElement("button");
    document.body.append(control);
    control.focus({ focusVisible: true });
    const offset = () => parseFloat(getComputedStyle(control).outlineOffset);
    control.setAttribute("role", "switch");
    const onSwitch = offset();
    control.removeAttribute("role");
    control.className = "wv-tap";
    return [onSwitch, offset()];
  });
  assert.ok(
    offsets.every((offset) => offset > 0),
    `the rings are at ${offsets}px`,
  );
  await close();
});

test("Link a device starts on the way to let other devices in while they are off", async () => {
  const { page, close } = await open({ query: "tv-jobs&device&lan=192.0.2.9" });
  await page.getByTestId("nav-linkDevice").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "tv-allow-devices");
  await close();
});

test("an app asking to be linked is met on Deny", async () => {
  const { page, close } = await open();
  // It is the first page the app opens, with nothing before it to come from.
  const html = `${baseUrl}/tests/browser/android.html`;
  await page.route(`${html}/oauth/**`, async (route) =>
    route.fulfill({ response: await route.fetch({ url: html }) }),
  );
  await page.goto(
    `${html}/oauth/authorize?client_id=app&redirect_uri=http%3A%2F%2F127.0.0.1%2Fcb`,
  );
  await focusOn(page, "oauth-consent-deny");
  await page.keyboard.press("ArrowRight");
  await focusOn(page, "oauth-consent-allow");
  await close();
});

test("Monitoring's tabs are the ones of the other pages", async () => {
  const { page, close } = await open({ path: "/monitoring" });
  const tab = page.getByTestId("monitoring-tab-providers");
  await tab.waitFor();
  assert.deepEqual(
    await tab.evaluate((button) => [
      button.parentElement.hasAttribute("data-tv-strip"),
      button.getBoundingClientRect().height,
    ]),
    [true, 44],
  );
  await close();
});

test("BACK leaves Monitoring from whichever tab is open", async () => {
  const { page, close } = await open();
  await page.evaluate(() => window.androidFixture.navigate("/monitoring"));
  for (const id of ["providers", "integrity"]) {
    await page.getByTestId(`monitoring-tab-${id}`).focus();
    await page.keyboard.press("Enter");
    await page
      .locator(`[data-testid="monitoring-tab-${id}"][aria-pressed="true"]`)
      .waitFor();
  }
  await page.evaluate(() => history.back());
  await page.waitForFunction(
    () => !location.pathname.endsWith("/monitoring/integrity"),
  );
  assert.doesNotMatch(new URL(page.url()).pathname, /monitoring/);
  await close();
});

/** What within `testId` is cut off instead of shown whole. */
const cut = (page, testId) =>
  page.getByTestId(testId).evaluate((area) =>
    [area, ...area.querySelectorAll("*")]
      .filter((part) => part.scrollWidth > part.clientWidth + 1)
      .filter((part) => getComputedStyle(part).overflowX !== "visible")
      .map((part) => part.textContent),
  );

/** What each line of a text on the page reads, in the page's own scope. */
const LINES = `window.wrapped = (element) => {
  const lines = [];
  const words = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
  let top = null;
  while (words.nextNode()) {
    const node = words.currentNode;
    for (let at = 0; at < node.length; at += 1) {
      const range = document.createRange();
      range.setStart(node, at);
      range.setEnd(node, at + 1);
      const box = range.getBoundingClientRect();
      if (top === null || box.top > top + 2) lines.push("");
      top = box.top;
      lines[lines.length - 1] += node.data[at];
    }
  }
  return lines;
}`;

test("the pipeline's figures show whole", async () => {
  const { page, close } = await open({ path: "/monitoring/engine" });
  const pipeline = page.getByTestId("monitoring-pipeline");
  await pipeline.getByText(/downloads, \d+ repairs$/).waitFor();
  assert.deepEqual(await cut(page, "monitoring-pipeline"), []);
  await close();
});

test("Downloads has its tabs straight under the header, and neither shows nor asks for storage", async () => {
  const { page, close } = await open();
  const tabs = page.getByTestId("queue-tab-all");
  await row(page, 1).waitFor();
  const gap = await tabs.evaluate((tab) => {
    const header = document.querySelector("header");
    const strip = tab.closest("[data-tv-strip]");
    return (
      strip.getBoundingClientRect().top - header.getBoundingClientRect().bottom
    );
  });
  assert.equal(gap, 0);
  const asked = await page.evaluate(() => window.androidFixture.asked);
  assert.ok(!asked.includes("StorageVolumes"), asked.join(", "));

  // From the rail to the tabs, up to the header's buttons, and down to the rows.
  await page.getByTestId("nav-downloads").focus();
  await page.keyboard.press("ArrowRight");
  await focusOn(page, "queue-tab-all");
  await page.keyboard.press("ArrowUp");
  await page.waitForFunction(
    () => document.activeElement?.closest("header") != null,
  );
  await page.keyboard.press("ArrowDown");
  await focusOn(page, "queue-tab-all");
  await page.keyboard.press("ArrowDown");
  await page.waitForFunction(() =>
    document.activeElement
      ?.closest("[data-testid]")
      ?.getAttribute("data-testid")
      .startsWith("queue-row-"),
  );
  await close();
});

test("the backup folder under its field wraps between its names", async () => {
  const { page, close } = await open();
  const folder =
    "/storage/emulated/0/Android/data/media.example.weaver/files/weaver/backups";
  await answer(page, "BackupLibrary", {
    backups: [],
    backupSettings: { customBackupPath: null, backupPath: folder },
    autoBackupSettings: {
      enabled: false,
      dailyTimeLocal: "03:00",
      autoBackupKeyPresent: false,
      nextRunAt: null,
    },
  });
  await page.evaluate(() => window.androidFixture.navigate("/settings/backup"));
  const help = page.getByTestId("help-backupPath");
  await help.filter({ hasText: folder }).waitFor();
  await page.evaluate(LINES);
  const lines = await help.evaluate((element) => wrapped(element));
  assert.equal(lines.join(""), folder);
  assert.ok(lines.length > 1);
  for (const line of lines.slice(0, -1)) assert.match(line, /\/$/);
  await close();
});

test("the rail leads to the tab that is open", async () => {
  const { page, close } = await open({ path: "/monitoring" });
  await page.getByTestId("monitoring-tab-torrents").click();
  await page
    .locator('[data-testid="monitoring-tab-torrents"][aria-pressed="true"]')
    .waitFor();
  await page.locator('aside [aria-current="page"]').focus();
  await page.keyboard.press("ArrowRight");
  await page.locator('[data-testid="monitoring-tab-torrents"]:focus').waitFor();
  await close();
});

test("a table wider than the page is read across with the arrows", async () => {
  const { page, close } = await open();
  await page.evaluate(() => {
    const area = document.createElement("div");
    area.id = "wide";
    area.dataset.remoteScroll = "";
    area.tabIndex = 0;
    area.style.cssText = "overflow-x:auto;width:400px;height:60px";
    area.innerHTML = '<div style="width:600px">wide</div>';
    document.querySelector('[data-remote-region="page"]').append(area);
    area.focus();
  });
  const left = () => page.evaluate(() => document.activeElement.scrollLeft);
  await page.keyboard.press("ArrowRight");
  assert.equal(await left(), 200);
  await page.keyboard.press("ArrowLeft");
  assert.equal(await left(), 0);
  await close();
});

test("text past the last control is read with the focus on the area it is in, never on a control out of sight", async () => {
  const { page, close } = await open();
  await page.evaluate(() => {
    const box = document.createElement("div");
    box.setAttribute("role", "dialog");
    box.style.cssText = "position:fixed;inset:0;padding-top:100px";
    box.innerHTML =
      '<button data-testid="above">Above</button><div data-testid="area" class="overflow-y-auto" style="overflow-y:auto;height:400px"><button data-testid="last">Last</button><div style="height:1000px">Text</div></div>';
    document.body.append(box);
    box.querySelector('[data-testid="last"]').focus();
  });
  const seen = () =>
    page.evaluate(() => [
      document.activeElement.dataset.testid,
      Math.round(document.querySelector('[data-testid="area"]').scrollTop),
    ]);
  // Down reads on, a part of the area at a time, to its end and no further.
  const read = [];
  for (const _ of [1, 2, 3, 4]) {
    await page.keyboard.press("ArrowDown");
    read.push(await seen());
  }
  const end = await page
    .getByTestId("area")
    .evaluate((area) => area.scrollHeight - area.clientHeight);
  assert.deepEqual(read, [
    ["area", 240],
    ["area", 480],
    ["area", end],
    ["area", end],
  ]);
  // Up reads back the same way, and takes the control as it comes into view.
  const back = [];
  for (const _ of [1, 2, 3, 4]) {
    await page.keyboard.press("ArrowUp");
    back.push(await seen());
  }
  assert.deepEqual(back, [
    ["area", end - 240],
    ["area", end - 480],
    ["last", 0],
    ["above", 0],
  ]);
  await close();
});

/** What a page reports, where it stands, checked and put away with the remote. */
async function reported(page) {
  const report = page.getByTestId("shell-snackbar");
  await report.waitFor();
  const at = await report.evaluate((report) => {
    const box = (element) => element.getBoundingClientRect().toJSON();
    const words = document.createRange();
    words.selectNodeContents(report.querySelector("span"));
    const around = report.closest('[data-remote-region="page"]');
    return {
      page: box(around),
      report: box(report),
      words: box(words),
      close: box(report.querySelector("button")),
      // The rows of a list pass under it; what a page offers to do does not.
      pressed: [...around.querySelectorAll("button, a")]
        .filter((control) => !report.contains(control))
        .filter((control) => !control.closest('[data-testid^="queue-row"]'))
        .map(box),
    };
  });
  assert.equal(Math.round(at.page.right - at.report.right), 32);
  assert.ok(
    at.report.top >= 18 && at.report.top < 200,
    `it starts ${at.report.top}px down`,
  );
  assert.ok(
    at.close.left - at.words.right < 24,
    `${at.close.left - at.words.right}px is left empty in it`,
  );
  assert.deepEqual(
    at.pressed.filter(
      (control) =>
        control.left < at.report.right &&
        control.right > at.report.left &&
        control.top < at.report.bottom &&
        control.bottom > at.report.top,
    ),
    [],
  );
  await report.getByRole("button", { name: "Close" }).focus();
  await page.keyboard.press("Enter");
  await report.waitFor({ state: "detached" });
}

test("what a page reports stands at its top right, as wide as its words, clear of every action", async () => {
  const { page, close } = await open();
  await page.evaluate(() => {
    for (const name of ["MoveJobToTop", "PauseJob"])
      window.androidFixture.refuse(name, "INTERNAL");
  });
  await row(page, 2).getByRole("button").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("context-menu-item-top").focus();
  await page.keyboard.press("Enter");
  await reported(page);
  await row(page, 2).getByRole("button").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "context-menu-item-open");
  await page.keyboard.press("Enter");
  await page.getByTestId("tv-lead").waitFor();
  await page.getByRole("button", { name: "Pause", exact: true }).focus();
  await page.keyboard.press("Enter");
  await reported(page);
  await close();
});

/** Today, yesterday and 40 days ago, as the daemon names a day. */
const days = (page) =>
  page.evaluate(() =>
    [0, 1, 40].map((back) => {
      const date = new Date();
      date.setDate(date.getDate() - back);
      const two = (part) => String(part).padStart(2, "0");
      return `${date.getFullYear()}-${two(date.getMonth() + 1)}-${two(date.getDate())}`;
    }),
  );

test("a provider's figures are all on the screen, with nothing to read across to", async () => {
  const { page, close } = await open();
  const totals = {
    bytes: 1024,
    articlesTried: 1,
    articlesSucceeded: 1,
    downSeconds: 60,
    bytesUploaded: 0,
    events: 0,
    durationMs: 0,
  };
  const [today] = await days(page);
  await answer(page, "ProvidersUsage", {
    usageHistory: {
      today,
      rangeStart: today,
      rangeEnd: today,
      consumers: [
        {
          kind: "server",
          id: "1",
          removedHost: "news.fixture.invalid",
          today: totals,
          week: totals,
          month: totals,
          allTime: totals,
          range: totals,
          days: [{ day: today, bytes: 1024 }],
        },
      ],
    },
  });
  await page.evaluate(() =>
    window.androidFixture.navigate("/monitoring/providers"),
  );
  await page.getByText("news.fixture.invalid").first().waitFor();
  const area = page.locator('[data-remote-region="page"]');
  for (const label of ["State", "Down"]) {
    const word = area.getByText(label, { exact: true }).locator("visible=true");
    assert.equal(await word.count(), 1, label);
    const box = await word.boundingBox();
    assert.ok(
      box.x + box.width <= 1248,
      `${label} ends at ${box.x + box.width}`,
    );
  }
  assert.deepEqual(
    await area.evaluate((page) =>
      [...page.querySelectorAll("*")]
        .filter((part) => part.scrollWidth > part.clientWidth + 1)
        .filter((part) => /auto|scroll/.test(getComputedStyle(part).overflowX))
        .map((part) => part.className),
    ),
    [],
  );
  await close();
});

test("an empty History says so", async () => {
  const { page, close } = await open({
    query: "jobs=0&no-history&device&allowed&lan=192.0.2.9",
    path: "/history",
  });
  const empty = page.getByText("nothing finished yet");
  await empty.waitFor();
  assert.equal(
    await empty.evaluate(
      (text) => getComputedStyle(text, "::first-letter").textTransform,
    ),
    "uppercase",
  );
  await close();
});

test("an empty queue offers to link a device", async () => {
  const { page, close } = await open({
    query: "jobs=0&device&allowed&lan=192.0.2.9",
  });
  const link = page.getByTestId("tv-empty-link");
  await link.waitFor();
  // The code is drawn as Link a device draws it, with the address to type it at.
  const code = page.getByTestId("devices-code");
  await code.waitFor();
  assert.equal(await code.getAttribute("aria-label"), "K7P-2XQ");
  assert.deepEqual(await texts(code.locator("span")), [..."K7P2XQ"]);
  await page.getByRole("progressbar").waitFor();
  const address = await page.getByTestId("devices-address").textContent();
  assert.deepEqual(await insetFaults(page), []);
  await link.focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("tv-new-code").waitFor();
  assert.equal(
    await page.getByTestId("devices-address").textContent(),
    address,
  );
  await page.getByRole("progressbar").waitFor();
  assert.deepEqual(await texts(code.locator("span")), [..."K7P2XQ"]);
  await close();
});

test("an empty queue lets other devices in, and is not left while Weaver restarts", async () => {
  const { page, close } = await open({
    query: "jobs=0&device&lan=192.0.2.9",
  });
  await page.route("**/api/system/restart", (route) =>
    route.fulfill({ status: 202, json: {} }),
  );
  const looking = Promise.withResolvers();
  const restarted = Promise.withResolvers();
  await page.route("**/api/auth/status", async (route) => {
    looking.resolve();
    await restarted.promise;
    await route.fulfill({ json: { enabled: false, authenticated: true } });
  });
  // A page to go back to, as the app would be left.
  await page.evaluate(() => window.androidFixture.navigate("/history"));
  await page.waitForFunction(() => location.pathname.endsWith("/history"));
  await page.evaluate(() => window.androidFixture.navigate("/"));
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
  // The page looks for Weaver, which is not back yet: Back does nothing.
  await looking.promise;
  for (const press of ["first", "second"])
    assert.doesNotMatch(
      await page.evaluate(
        () =>
          new Promise((resolve) => {
            addEventListener("popstate", () => resolve(location.pathname), {
              once: true,
            });
            history.back();
          }),
      ),
      /history$/,
      `${press} Back`,
    );
  assert.equal(await allow.count(), 0);
  // The app that answers again lets other devices in.
  await page.addInitScript(() =>
    history.replaceState(
      history.state,
      "",
      "?jobs=0&device&allowed&lan=192.0.2.9",
    ),
  );
  restarted.resolve();
  await page.getByTestId("tv-empty-link").waitFor();
  await focusOn(page, "tv-empty-link");
  assert.equal(await page.getByTestId("tv-allow-devices").count(), 0);
  // Nothing of the restart is left on the way back.
  assert.equal(
    await page.evaluate(() => history.state?.weaverLayer),
    undefined,
  );
  await close();
});

test("Settings lists its panels beside the one that is open", async () => {
  const { page, close } = await open();
  await page.getByTestId("nav-settings").focus();
  await page.keyboard.press("Enter");
  const list = page.getByTestId("settings-nav");
  await list.waitFor();
  assert.equal(await page.getByTestId("settings-search").count(), 0);
  const side = await list.boundingBox();
  const rail = await page.locator("aside").boundingBox();
  assert.equal(side.x, rail.x + rail.width);
  // From the rail into the list, down it, and over to the panel.
  await page.keyboard.press("ArrowRight");
  await focusOn(page, "tv-browser-setup");
  await page.keyboard.press("ArrowDown");
  await focusOn(page, "tv-settings-general");
  await page.keyboard.press("ArrowDown");
  await focusOn(page, "tv-settings-servers");
  await page.keyboard.press("Enter");
  await page.getByTestId("add-servers").waitFor();
  assert.equal(
    await page.getByTestId("tv-settings-servers").getAttribute("aria-current"),
    "page",
  );
  await page.goBack();
  await row(page, 1).waitFor();
  await close();
});

test("the list of settings shows whole entries, however far down it is", async () => {
  const { page, close } = await open();
  await page.getByTestId("nav-settings").focus();
  await page.keyboard.press("Enter");
  const list = page.getByTestId("settings-nav");
  await list.waitFor();
  await page.keyboard.press("ArrowRight");
  await focusOn(page, "tv-browser-setup");
  const entries = await list
    .locator("a")
    .evaluateAll((all) => all.map((one) => one.dataset.testid));
  const partly = () =>
    list.evaluate((list) => {
      let area = list;
      while (!/auto|scroll/.test(getComputedStyle(area).overflowY))
        area = area.firstElementChild;
      const view = area.getBoundingClientRect();
      const bottom = Math.min(view.bottom, innerHeight);
      return [...list.querySelectorAll("a")]
        .filter((entry) => {
          const box = entry.getBoundingClientRect();
          return [view.top, bottom].some(
            (edge) => box.top < edge - 0.5 && box.bottom > edge + 0.5,
          );
        })
        .map((entry) => entry.textContent);
    });
  assert.deepEqual(await partly(), [], "at the start");
  for (const way of ["ArrowDown", "ArrowUp"]) {
    const next =
      way === "ArrowDown" ? entries.slice(1) : entries.toReversed().slice(1);
    for (const entry of next) {
      await page.keyboard.press(way);
      await focusOn(page, entry);
      assert.deepEqual(await partly(), [], `${way} to ${entry}`);
    }
  }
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

const answer = (page, name, data) =>
  page.evaluate(
    ([name, data]) => window.androidFixture.answer(name, data),
    [name, data],
  );

test("a torrent with no tracker and no peer says so in both lists", async () => {
  const { page, close } = await open();
  await answer(page, "TorrentPeers", {
    torrent: { id: 4, peerConnections: [] },
  });
  await page.evaluate(() => {
    window.androidFixture.editTorrent(4, { trackers: [] });
    window.androidFixture.navigate("/jobs/4");
  });
  await page.getByTestId("tv-swarm").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("tv-reannounce").waitFor();
  await page.getByText("No tracker", { exact: true }).waitFor();
  await page.getByText("0 peers", { exact: true }).waitFor();
  // Both start under their captions.
  const starts = await page.evaluate(() => {
    const walk = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
    const found = {};
    while (walk.nextNode()) {
      const range = document.createRange();
      range.selectNodeContents(walk.currentNode);
      found[walk.currentNode.data] = range.getBoundingClientRect().x;
    }
    return ["Trackers", "No tracker", "0 peers"].map((text) => found[text]);
  });
  assert.equal(typeof starts[0], "number");
  assert.deepEqual(starts, [starts[0], starts[0], starts[0]]);
  await close();
});

test("a torrent's route is told by its name, and its id is not shown", async () => {
  const { page, close } = await open();
  await answer(page, "TorrentRouteNames", {
    torrentRoutes: [
      { key: "direct", scopes: [{ scope: "DEFAULT", name: null }] },
      { key: "5e0c", scopes: [{ scope: "CATEGORY", name: "linux images" }] },
    ],
  });
  await page.evaluate(() => {
    window.androidFixture.editTorrent(4, { routeKey: "5e0c" });
    window.androidFixture.navigate("/jobs/4");
  });
  await page.getByText("linux images", { exact: true }).waitFor();
  assert.equal(await page.getByText("5e0c").count(), 0);
  await close();
});

test("a torrent says why it is held, on its row's panel and its page, and each tracker its message", async () => {
  const { page, close } = await open();
  await page.evaluate(() => {
    const [{ url }] = window.androidFixture.torrent(3).trackers;
    const tracker = window.androidFixture.torrent(3).trackers[0];
    window.androidFixture.editTorrent(3, {
      state: "STALLED",
      routeReason: "LEG_DOWN",
      trackers: [
        { ...tracker, url, status: "TRACKER_ERROR", message: "not registered" },
        { ...tracker, url, message: null },
      ],
    });
  });
  const line = row(page, 3).getByRole("button");
  await line.focus();
  await page.keyboard.press("Enter");
  const reason = page.getByTestId("tv-reason");
  await reason.waitFor();
  assert.equal(await reason.textContent(), "Leg down");
  await page.keyboard.press("Enter");
  await page.getByTestId("tv-lead").waitFor();
  assert.equal(await reason.textContent(), "Leg down");
  await page.getByTestId("tv-swarm").focus();
  await page.keyboard.press("Enter");
  const message = page.getByTestId("tv-tracker-message-0");
  await message.waitFor();
  assert.equal(await message.textContent(), "not registered");
  assert.equal(await page.getByTestId("tv-tracker-message-1").count(), 0);
  await close();
  // One with nothing to say has no line for it.
  const other = await open();
  await row(other.page, 4).getByRole("button").focus();
  await other.page.keyboard.press("Enter");
  await other.page.getByTestId("context-menu").waitFor();
  assert.equal(await other.page.getByTestId("tv-reason").count(), 0);
  await other.close();
});

test("a torrent stopped before it is whole reads what it holds, not 100% and a ratio", async () => {
  const { page, close } = await open();
  await row(page, 3).waitFor();
  const before = await row(page, 3).textContent();
  await page.evaluate(() => {
    window.androidFixture.editTorrent(3, { state: "STOPPED" });
    window.androidFixture.navigate("/history");
  });
  await row(page, 3).waitFor({ state: "detached" });
  await page.evaluate(() => window.androidFixture.navigate("/"));
  // The torrents' own figures are in once the one that seeds shows its ratio.
  await row(page, 4).getByText("1.40").waitFor();
  assert.equal(await row(page, 3).textContent(), before);
  await close();
});

test("a seeding torrent's ratio and rate show whole in the queue", async () => {
  const { page, close } = await open();
  await row(page, 4).getByText("1.40").waitFor();
  await page.evaluate(() => {
    window.androidFixture.editTorrent(4, {
      ratio: 12.34,
      uploadBps: 101069,
    });
    window.androidFixture.navigate("/history");
  });
  await row(page, 4).waitFor({ state: "detached" });
  await page.evaluate(() => window.androidFixture.navigate("/"));
  const figures = row(page, 4).getByText("12.34 · 98.7 KB/s");
  await figures.waitFor();
  assert.ok(
    await figures.evaluate((element) => {
      const room = element.closest(".truncate");
      return room.scrollWidth <= room.clientWidth;
    }),
  );
  await close();
});

test("a finished job its share has no room for says so in its row, panel and page", async () => {
  const { page, close } = await open();
  await row(page, 2).waitFor();
  await page.evaluate(() =>
    window.androidFixture.editJob(2, {
      status: "FINALIZING",
      waitReason: "SHARE_FULL",
    }),
  );
  await row(page, 2).getByText("Share is full").waitFor();
  await row(page, 2).getByRole("button").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "context-menu-item-open");
  await page.getByRole("dialog").getByText("Share is full").waitFor();
  await page.keyboard.press("Enter");
  await page.getByTestId("tv-lead").waitFor();
  assert.equal(
    (await page.getByTestId("tv-reason").textContent()).trim(),
    "Share is full",
  );
  await close();
});

test("a failed job with no damaged block does not colour that figure", async () => {
  const { page, close } = await open();
  const damaged = async (job) => {
    await page.evaluate(
      (job) => window.androidFixture.navigate(`/jobs/${job}`),
      job,
    );
    const figure = page.locator('[data-tv-fact="damaged-blocks"]');
    await figure.waitFor();
    return figure
      .getByText(/^\d+$/)
      .evaluate((value) => getComputedStyle(value).color);
  };
  const red = await damaged(902);
  await page.evaluate(() => {
    window.androidFixture.navigate("/history");
    window.androidFixture.noDamage();
  });
  await page.getByTestId("history-row-902").waitFor();
  assert.notEqual(await damaged(902), red);
  await close();
});

test("a file of a download still under way is not offered to other apps", async () => {
  const { page, close } = await open();
  await answer(page, "JobOutputFiles", {
    jobOutputFiles: {
      outputDir: "/storage/Download/Weaver/linux",
      files: [{ name: "part.iso", path: "/storage/part.iso", sizeBytes: 2048 }],
      totalBytes: 2048,
      totalCount: 1,
      archived: false,
      nextCursor: null,
    },
  });
  for (const [job, buttons] of [
    [2, 0],
    [901, 1],
  ]) {
    await page.evaluate(
      (job) => window.androidFixture.navigate(`/jobs/${job}`),
      job,
    );
    await page.waitForFunction(
      (job) => location.pathname.endsWith(`/jobs/${job}`),
      job,
    );
    // The page of the job before stays until this one is read.
    await page.waitForFunction(
      (buttons) =>
        document.querySelectorAll('[data-testid="tv-file-0"]').length === 1 &&
        document.querySelectorAll('[data-testid="tv-file-0"] button').length ===
          buttons,
      buttons,
    );
  }
  await close();
});

test("a day reads the same in Monitoring as in the TV's other lists", async () => {
  for (const form of ["tv", null]) {
    const { page, close } = await open({ form });
    const [today, yesterday, before] = await days(page);
    const consumer = {
      kind: "SERVER",
      id: "1",
      removedHost: "news.fixture.invalid",
      ...Object.fromEntries(
        ["today", "week", "month", "allTime", "range"].map((name) => [
          name,
          {
            bytes: 1024,
            articlesTried: 1,
            articlesSucceeded: 1,
            downSeconds: 0,
            bytesUploaded: 0,
            events: 0,
            durationMs: 0,
          },
        ]),
      ),
      days: [
        { day: yesterday, bytes: 512 },
        { day: today, bytes: 512 },
      ],
    };
    await answer(page, "ProvidersUsage", {
      usageHistory: {
        today,
        rangeStart: before,
        rangeEnd: today,
        consumers: [consumer],
      },
    });
    await page.evaluate(() =>
      window.androidFixture.navigate("/monitoring/providers"),
    );
    if (form === null) {
      await page.getByText(`${before} – ${today}`).waitFor();
    } else {
      await page.getByText(/ – Today$/).waitFor();
      assert.equal(await page.getByText(before).count(), 0);
      assert.equal(await page.getByText(yesterday).count(), 0);
    }
    await close();
  }
});

test("Top of queue moves the job to the top and leaves its priority, from each place that offers it", async () => {
  const waiting = async (options) => {
    const opened = await open(options);
    await opened.page.evaluate(() => {
      for (const id of [2, 3])
        window.androidFixture.editJob(id, { status: "QUEUED" });
    });
    return opened;
  };
  const moved = async (page) => {
    await page.waitForFunction(() => window.androidFixture.sent.length > 0);
    assert.deepEqual(await sent(page), [
      { name: "MoveJobToTop", variables: { id: 3 } },
    ]);
  };
  /** The rows of the two waiting downloads, in the order they are drawn. */
  const inOrder = (page, order) =>
    page.waitForFunction(
      (order) =>
        [...document.querySelectorAll('[data-testid^="queue-row-"]')]
          .map((one) => one.dataset.testid)
          .filter((id) => /^queue-row-[23]$/.test(id))
          .join() === order.map((id) => `queue-row-${id}`).join(),
      order,
    );

  // The line's own actions.
  const line = await waiting();
  await inOrder(line.page, [2, 3]);
  await row(line.page, 3).getByRole("button").focus();
  await line.page.keyboard.press("Enter");
  await line.page.getByTestId("context-menu-item-top").focus();
  await line.page.keyboard.press("Enter");
  await moved(line.page);
  await inOrder(line.page, [3, 2]);
  await line.close();

  // The job's page.
  const job = await waiting({ path: "/jobs/3" });
  await job.page.getByRole("button", { name: "Top of queue" }).focus();
  await job.page.keyboard.press("Enter");
  await moved(job.page);
  await job.page.evaluate(() => window.androidFixture.navigate("/"));
  await inOrder(job.page, [3, 2]);
  await job.close();

  // The panel a browser opens beside the list.
  const beside = await waiting({ form: null });
  await inOrder(beside.page, [2, 3]);
  await row(beside.page, 3).click();
  await beside.page.getByTestId("inspector-close").waitFor();
  await beside.page.getByRole("button", { name: "Top of queue" }).click();
  await moved(beside.page);
  await inOrder(beside.page, [3, 2]);
  await beside.close();
});
