// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer } from "vite";
import { insetFaults } from "./tv-inset.mjs";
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
  await focusOn(page, "editor-save");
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
  "tv-settings-rules",
  "tv-settings-scripts/configuration",
  "tv-settings-webhooks/configuration",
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

test("every panel's ground reaches the edges, and its content starts 2.5% inside them", async () => {
  const { page, close } = await open();
  // Each with a control of its own, there once the panel is drawn. A panel
  // whose list is empty has only its button, in the middle.
  for (const [slug, own, short = false] of [
    ["", "tv-new-code", true],
    ["/general", "field-normalizedName"],
    ["/servers", "add-servers"],
    ["/shares", "share-server-1"],
    ["/rss", "add-rules"],
    ["/categories", "add-categories", true],
    ["/torrents/i2p", "action-i2p-refresh"],
    ["/networking/overview", "section-flow"],
    ["/networking/egress", "add-egress"],
    ["/networking/proxies", "add-proxies"],
    ["/networking/routes", "row-routes-server:8"],
    ["/networking/speed", "speed-run"],
    ["/schedules", "add-schedules", true],
    ["/scripts/runs", "tv-settings-pages-tab-scripts/runs"],
    ["/watch-folder", "field-path-browse"],
    ["/backup", "field-autoTime"],
    ["/devices", "devices-app-3"],
  ]) {
    const path = `/settings${slug}`;
    await page.evaluate((path) => window.androidFixture.navigate(path), path);
    await page.getByTestId(own).first().waitFor();
    assert.deepEqual(await insetFaults(page, { short }), [], path);
  }
  await close();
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

test("Settings' own entry in the rail starts it over, and one Back still leaves it", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "general");
  await page.getByTestId("field-maxRetries").waitFor();
  await press(page, "ArrowLeft", "nav-settings");
  await page.keyboard.press("Enter");
  await at(page, "/settings");
  await page.goBack();
  await page.getByTestId("queue-tab-all").waitFor();
  await close();
});

test("turning torrents on shows the routes they opened, each in full, and offers no import of files", async () => {
  const { page, close } = await open();
  const answer = (name, data) =>
    page.evaluate(
      ([name, data]) => window.androidFixture.answer(name, data),
      [name, data],
    );
  const settingsWith = (enabled) => ({
    seeding: null,
    uploadCap: null,
    torrent: { enabled, stunServer: "" },
  });
  const route = {
    key: "96db",
    scopes: [
      { scope: "DEFAULT", name: null },
      { scope: "CATEGORY", name: "linux images" },
    ],
    open: false,
    listenAddress: null,
    utp: true,
    mappings: [],
    externalAddresses: [],
    reason: "TORRENTS_DISABLED",
    resolvedBy: null,
    exposure: null,
  };
  await answer("TorrentSettings", { settings: settingsWith(false) });
  await answer("TorrentRoutes", { torrentRoutes: [route] });
  await answer("TrackerRules", { trackerRules: [] });
  await settings(page);
  await panel(page, "torrents/general");
  await press(page, "ArrowRight", "field-enabled");
  await press(page, "ArrowDown", "field-enableTorrents");
  assert.equal(
    await page.getByTestId("tv-settings-pages-tab-torrents/import").count(),
    0,
  );
  await page.keyboard.press("Enter");
  await focusOn(page, "confirm-accept");
  const address = "[2001:db8:85a3:8d3:1319:8a2e:370:7348]:19467";
  await answer("TorrentSettings", { settings: settingsWith(true) });
  await answer("UpdateTorrentSettings", {
    updateSettings: settingsWith(true),
  });
  await answer("TorrentRoutes", {
    torrentRoutes: [
      { ...route, open: true, reason: null, listenAddress: address },
    ],
  });
  await page.keyboard.press("Enter");
  const shown = page.getByTestId("row-torrentRoutes-96db");
  await shown.getByText(`${address} TCP+uTP`).waitFor();
  // The switch stands where the button was, and has the focus it had.
  await focusOn(page, "field-enabled");
  assert.equal(await shown.getByText("Torrents disabled").count(), 0);
  assert.deepEqual(
    await shown.evaluate((row) =>
      [...row.querySelectorAll("*")]
        .filter((part) => part.scrollWidth > part.clientWidth + 1)
        .filter((part) => getComputedStyle(part).overflow === "hidden")
        .map((part) => part.textContent),
    ),
    [],
  );
  await close();
});

test("a host added to a tracker rule leaves focus on the field for the next one", async () => {
  const { page, close } = await open();
  await page.evaluate(() => {
    const { answer } = window.androidFixture;
    answer("TorrentSettings", {
      settings: {
        seeding: null,
        uploadCap: null,
        torrent: { enabled: true, stunServer: "" },
      },
    });
    answer("TorrentRoutes", { torrentRoutes: [] });
    answer("TrackerRules", { trackerRules: [] });
  });
  await settings(page);
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/torrents/general"),
  );
  await page.getByTestId("add-trackerRules").focus();
  await page.keyboard.press("Enter");
  const form = page.getByRole("dialog");
  await form.getByRole("radio", { name: "Public Tracker" }).focus();
  await page.keyboard.press("Enter");
  const host = form.getByPlaceholder("tracker.example").last();
  await host.focus();
  await page.keyboard.press("Enter");
  await page.keyboard.type("linux.example");
  await form.getByRole("button", { name: "Add", exact: true }).focus();
  await page.keyboard.press("Enter");
  await form.getByText("linux.example").first().waitFor();
  assert.ok(await host.evaluate((field) => document.activeElement === field));
  assert.equal(await host.inputValue(), "");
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

test("passing over a number field is no edit: nothing to save, and Back does not ask", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "scripts/configuration");
  await page.getByTestId("field-concurrency").focus();
  await press(page, "ArrowUp", "field-executionEnabled");
  assert.equal(
    await page.locator('[data-testid="settings-save"]:enabled').count(),
    0,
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
  const span = await diagram
    .locator("a")
    .evaluateAll((all) => [
      Math.round(
        Math.min(...all.map((one) => one.getBoundingClientRect().left)),
      ),
      Math.round(
        Math.max(...all.map((one) => one.getBoundingClientRect().right)),
      ),
    ]);
  assert.deepEqual(span, [32, 1280 - 32], "from one inset to the other");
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

test("a page of Networking that leads on to another panel leaves the remote on that panel's row", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "networking/overview");
  await page.getByTestId("tv-settings-pages-tab-networking/proxies").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("action-i2p-router").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("settings-nav").waitFor();
  assert.equal(await path(page), "/settings/torrents/i2p");
  await focusOn(page, "tv-settings-torrents/general");
  await close();
});

test("a WireGuard configuration is typed in a box as wide as its line", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "networking/overview");
  await page.getByTestId("tv-settings-pages-tab-networking/proxies").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("add-providerAccounts").focus();
  await page.keyboard.press("Enter");
  const typed = page.getByTestId("field-vpnConfig");
  const box = await typed.boundingBox();
  assert.deepEqual([box.x, box.x + box.width], [32, 1280 - 32]);
  assert.equal(
    await typed.evaluate((area) => getComputedStyle(area).resize),
    "none",
    "no grip for a mouse",
  );
  await close();
});

test("up from a page comes to the tab that is open, not the one nearest above", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "networking/overview");
  await page.getByTestId("tv-settings-pages-tab-networking/proxies").focus();
  await page.keyboard.press("Enter");
  const add = page.getByTestId("add-pools");
  await add.waitFor();
  await add.focus();
  await press(page, "ArrowUp", "tv-settings-pages-tab-networking/proxies");
  await close();
});

test("up and down go from row to row, and right to a row's own controls", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "servers");
  const line = page.getByTestId("row-servers-1");
  await line.waitFor();
  await line.focus();
  const more = line.getByRole("button", { name: "More actions" });
  await page.keyboard.press("ArrowRight");
  await focusOn(page, "provider-enabled");
  await page.keyboard.press("ArrowRight");
  assert.ok(await more.evaluate((button) => button === document.activeElement));
  await page.keyboard.press("ArrowDown");
  await focusOn(page, "add-servers");
  await page.keyboard.press("ArrowUp");
  assert.ok(
    await line.evaluate((line) => line.contains(document.activeElement)),
  );
  await line.focus();
  await page.keyboard.press("ArrowDown");
  await focusOn(page, "add-servers");
  await close();
});

test("Back out of a panel comes to the rail's entry for the page it leads to", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "servers");
  await page.getByTestId("add-servers").waitFor();
  await page.getByTestId("add-servers").focus();
  await page.goBack();
  await page.getByTestId("queue-tab-all").waitFor();
  await focusOn(page, "nav-downloads");
  await close();
});

test("focus comes back to a choice whose whole group was disabled while it was saved", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "general");
  await page.getByTestId("appearance-mode-DARK").focus();
  await page.evaluate(async () => {
    const choice = document.activeElement;
    const group = choice.closest("fieldset");
    group.disabled = true;
    while (document.activeElement === choice)
      await new Promise((frame) => requestAnimationFrame(frame));
    group.disabled = false;
  });
  await focusOn(page, "appearance-mode-DARK");
  await close();
});

test("a time is set with the arrows and OK alone", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "schedules");
  await page.getByTestId("add-schedules").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "field-time");
  await page.keyboard.press("Enter");
  await focusOn(page, "field-time-option-08");
  const hidden = await page
    .getByTestId("field-time-option-08")
    .evaluate((option) => {
      const list = option.closest('[role="menu"]').getBoundingClientRect();
      const box = option.getBoundingClientRect();
      return Math.max(list.top - box.top, box.bottom - list.bottom);
    });
  assert.ok(hidden <= 0, `the hour in force is ${hidden}px out of its list`);
  await page.keyboard.press("ArrowDown");
  await page.keyboard.press("Enter");
  await page.getByTestId("field-time-selected-09").waitFor();
  await focusOn(page, "field-time");
  await page.keyboard.press("ArrowRight");
  await focusOn(page, "field-time-minute");
  await page.keyboard.press("Enter");
  await focusOn(page, "field-time-minute-option-00");
  await page.keyboard.press("ArrowDown");
  await page.keyboard.press("Enter");
  await page.getByTestId("field-time-minute-selected-01").waitFor();
  await page.getByTestId("field-time-selected-09").waitFor();
  await close();
});

test("OK on a time is left to the picker, where a typed field takes it for its keyboard", async () => {
  const { page, close } = await open();
  const taken = await page.evaluate(() => {
    const press = (type) => {
      const field = document.body.appendChild(document.createElement("input"));
      field.type = type;
      field.focus();
      const locked = field.readOnly;
      const enter = new KeyboardEvent("keydown", {
        key: "Enter",
        bubbles: true,
        cancelable: true,
      });
      field.dispatchEvent(enter);
      field.remove();
      return { locked, taken: enter.defaultPrevented };
    };
    return { time: press("time"), text: press("text") };
  });
  assert.deepEqual(taken, {
    time: { locked: false, taken: false },
    text: { locked: true, taken: true },
  });
  await close();
});

test("the keyboard is asked to leave what is typed in a provider's form as it is", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "servers");
  await page.getByTestId("add-servers").click();
  const host = page.getByTestId("field-host");
  await host.waitFor();
  assert.equal(await host.getAttribute("autocapitalize"), "none");
  assert.equal(await host.getAttribute("autocorrect"), "off");
  await close();
});

test("an arrow passes over a speed test's Up and Down switch, and OK turns it", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "networking/overview");
  await page.getByTestId("tv-settings-pages-tab-networking/speed").focus();
  await page.keyboard.press("Enter");
  const side = (down) =>
    page.locator(
      `[data-testid^="flow-switch-egress-"][data-testid$="-${down ? "down" : "up"}"]`,
    );
  await side(false).first().waitFor();
  await side(false).first().focus();
  const checked = (down) => side(down).first().getAttribute("aria-checked");
  await page.keyboard.press("ArrowDown");
  assert.equal(await checked(false), "true", "an arrow leaves it as it is");
  assert.equal(
    await side(false)
      .first()
      .evaluate((up) => up.contains(document.activeElement)),
    false,
    "and goes on",
  );
  await side(false).first().focus();
  await page.keyboard.press("Enter");
  assert.equal(await checked(true), "true", "OK turns it down");
  await page.keyboard.press("Enter");
  assert.equal(await checked(false), "true", "and up again");
  await close();
});

test("a provider's line shows its host whole, in line with the heading above it", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "servers");
  const line = page.getByTestId("row-servers-1");
  await line.waitFor();
  const cut = await line.evaluate((line) =>
    [...line.querySelectorAll("*")]
      .filter((part) => part.scrollWidth > part.clientWidth + 1)
      .filter((part) => part.clientWidth > 0)
      .map((part) => part.textContent),
  );
  assert.deepEqual(cut, []);
  const left = (locator) =>
    locator.evaluate((element) => {
      const words = document.createRange();
      words.selectNodeContents(element);
      return Math.round(words.getBoundingClientRect().left);
    });
  assert.equal(
    await left(line.getByText("news.example.com")),
    await left(
      page.getByTestId("section-servers").getByText("Servers").first(),
    ),
  );
  await close();
});

test("a form shows what stopped it, and up from its buttons goes to its last control", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "servers");
  await page.getByTestId("add-servers").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("editor-save").focus();
  await page.keyboard.press("Enter");
  const problem = await page.getByTestId("editor-error").boundingBox();
  const footer = await page.getByTestId("editor-save").boundingBox();
  assert.ok(problem.y + problem.height <= footer.y, "above the buttons");
  await press(page, "ArrowUp", "field-killSwitch");
  await close();
});

test("the ring on a row that is a switch is drawn inside the row", async () => {
  const { page, close } = await open();
  await settings(page);
  await page.getByTestId("tv-settings-devices").focus();
  await page.keyboard.press("Enter");
  const allow = page.locator('[data-testid="devices-allow"]:focus');
  await allow.waitFor();
  const offset = await allow.evaluate((row) =>
    parseFloat(getComputedStyle(row).outlineOffset),
  );
  assert.ok(offset < 0, `the ring is ${offset}px outside`);
  await close();
});

for (const slug of ["shares", "devices"])
  test(`one Back from ${slug} returns to its row in the list`, async () => {
    const { page, close } = await open();
    await settings(page);
    await page.getByTestId(`tv-settings-${slug}`).focus();
    await page.keyboard.press("Enter");
    await page.getByRole("button", { name: "Back", exact: true }).waitFor();
    await page.goBack();
    await page.getByTestId("tv-browser-setup").waitFor();
    await focusOn(page, `tv-settings-${slug}`);
    assert.equal(await path(page), "/settings");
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
    await press(page, "ArrowRight", "editor-delete");
    await page.keyboard.press("Enter");
    await focusOn(page, question);
    await press(page, "ArrowLeft", "confirm-accept");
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

/** Where the open screen has its title, and its buttons from left to right. */
const screenParts = (page) =>
  page.evaluate(() => {
    const over = [...document.querySelectorAll('[role="dialog"]')].at(-1);
    const left = (element) => element.getBoundingClientRect().left;
    const bar = [...over.querySelectorAll("[data-remote-bar] button")].sort(
      (a, b) => left(a) - left(b),
    );
    return {
      title: over.querySelector("h1").textContent,
      buttons: bar.map((button) => button.dataset.testid),
      ends: [
        left(bar[0]),
        innerWidth - bar.at(-1).getBoundingClientRect().right,
      ],
      foot: innerHeight - bar[0].getBoundingClientRect().bottom,
    };
  });

test("an editor, its question and its choices are whole screens laid out as the TV's own", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "rss");
  await press(page, "ArrowRight", "add-feeds");
  await page.keyboard.press("Enter");
  await focusOn(page, "field-name");
  await type(page, "Images");
  await press(page, "ArrowDown", "field-url");
  await type(page, "https://feed.fixture.invalid/rss");
  await save(page);
  await page.getByTestId("dialog-feed").waitFor({ state: "detached" });
  await press(page, "ArrowUp", "row-feeds-11");
  await page.keyboard.press("Enter");
  await focusOn(page, "dialog-feed");
  assert.deepEqual(await insetFaults(page), []);
  assert.deepEqual(
    await screenParts(page).then(({ buttons, ends, foot }) => ({
      buttons,
      ends,
      foot,
    })),
    {
      buttons: ["editor-save", "editor-delete", "editor-cancel"],
      ends: [32, 32],
      foot: 18,
    },
  );

  // The question: the way out has focus, and is where every screen has it.
  await press(page, "ArrowDown", "editor-save");
  await press(page, "ArrowRight", "editor-delete");
  await page.keyboard.press("Enter");
  await focusOn(page, "dialog-feed-remove");
  await focusOn(page, "confirm-dismiss");
  assert.deepEqual(await insetFaults(page), []);
  const question = await screenParts(page);
  assert.deepEqual(question.buttons, ["confirm-accept", "confirm-dismiss"]);
  assert.deepEqual(question.ends, [32, 32]);
  await page.goBack();
  await page.getByTestId("dialog-feed-remove").waitFor({ state: "detached" });
  await focusOn(page, "editor-delete");

  // A choice: a screen of its options, on the one it holds.
  await press(page, "ArrowUp", "field-defaultCategory");
  await page.keyboard.press("Enter");
  const menu = page.getByTestId("field-defaultCategory-menu");
  await menu.waitFor();
  assert.deepEqual(
    await menu.evaluate((menu) => {
      const { left, top, right, bottom } = menu.getBoundingClientRect();
      const held = document.activeElement;
      return [
        [left, top, right, bottom],
        held.getAttribute("aria-checked"),
        held.getBoundingClientRect().height >= 44,
      ];
    }),
    [[0, 0, 1280, 720], "true", true],
  );
  await page.goBack();
  await menu.waitFor({ state: "detached" });
  await focusOn(page, "field-defaultCategory");

  await page.goBack();
  await page.getByTestId("dialog-feed").waitFor({ state: "detached" });
  await focusOn(page, "row-feeds-11");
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

/** In the form that is open, with the field `id` edited. */
async function edit(page, id, text) {
  await press(page, "ArrowDown", `field-${id}`);
  await type(page, text);
}
const question = (page) => page.getByTestId("confirm-dismiss");
/** The question is up, with the way to keep the edits in hand. */
async function asked(page) {
  await question(page).waitFor();
  await focusOn(page, "confirm-dismiss");
  assert.equal(await question(page).textContent(), "Keep editing");
  assert.equal(
    await page.getByTestId("confirm-accept").textContent(),
    "Discard",
  );
}
/** Back, which is asked about. */
async function backAsks(page) {
  await page.goBack();
  await asked(page);
}
const discard = async (page) => {
  await press(page, "ArrowLeft", "confirm-accept");
  await page.keyboard.press("Enter");
  await question(page).waitFor({ state: "detached" });
};

test("the I2P router's settings, with a Save of their own, are not left edited without a question", async () => {
  const { page, close } = await open();
  await page.evaluate(() => {
    const { answer } = window.androidFixture;
    answer("I2pStatus", {
      i2pRouterStatus: {
        state: "OFF",
        reason: null,
        supported: true,
        changePending: false,
        outboundOnly: false,
        sourceIssues: [],
        counters: null,
      },
    });
    answer("I2pSettings", {
      i2pRouterSettings: {
        inheritInbound: true,
        inheritOutbound: true,
        inboundKib: null,
        outboundKib: null,
        autoMemory: true,
        autoTcp: true,
        autoUdp: true,
        autoAddresses: true,
        maxMemoryMib: 512,
        profile: {
          memoryMib: 64,
          tcpMaxLinks: 32,
          udpMaxLinks: 64,
          maxAddresses: 4,
          workers: 1,
        },
        memoryMib: 64,
        tcpMaxLinks: 32,
        udpMaxLinks: 64,
        maxAddresses: 4,
        socketCeiling: 100,
        ipv4: true,
        ipv6: false,
        listenPort: null,
        publicEndpoint: null,
        reachability: "AUTO",
        relay: null,
        dnsProfileId: null,
      },
    });
  });
  await settings(page);
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/torrents/i2p"),
  );
  const ipv6 = page.getByTestId("field-ipv6");
  await ipv6.focus();
  await page.keyboard.press("Enter");
  await page.waitForFunction(
    () =>
      document
        .querySelector("[data-testid='field-ipv6']")
        .getAttribute("aria-checked") === "true",
  );
  // The panel's own button is the one that saves.
  assert.equal(await page.getByTestId("settings-save").count(), 0);
  await backAsks(page);
  await page.keyboard.press("Enter");
  await question(page).waitFor({ state: "detached" });
  assert.equal(await ipv6.getAttribute("aria-checked"), "true");
  await backAsks(page);
  await press(page, "ArrowLeft", "confirm-accept");
  await page.keyboard.press("Enter");
  await question(page).waitFor({ state: "detached" });
  await page.waitForFunction(
    () => !location.pathname.endsWith("/settings/torrents/i2p"),
  );
  await close();
});

test("the focused control shows whole, down and up a long page", async () => {
  const { page, close } = await open();
  await settings(page);
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/general"),
  );
  await page.getByTestId("appearance-palette-WEAVER").focus();
  // Fields of several lines among the others, which a focus scrolls to only as
  // far as their caret.
  await page.evaluate(() => {
    const rows = new Set(
      [...document.querySelectorAll('[data-testid^="field-"]')].map((field) =>
        field.closest(".border-b"),
      ),
    );
    [...rows].forEach((row, index) => {
      const field = document.createElement("textarea");
      field.setAttribute("data-testid", `lines-${index}`);
      field.style.cssText = `flex:none;width:200px;height:90px;margin:${7 * (index % 9)}px 0`;
      row?.after(field);
    });
  });
  // The control in focus, unless the last arrow left it where it was, and
  // whether the edge of the safe area or a heading held above covers any of it.
  const focused = () =>
    page.evaluate(() => {
      const control = document.activeElement;
      if (window.lastFocused === control) return null;
      window.lastFocused = control;
      const box = control.getBoundingClientRect();
      const over = document.elementFromPoint(
        box.left + box.width / 2,
        box.top + 1,
      );
      return {
        control: control.outerHTML.slice(0, 120),
        covered: !control.contains(over),
        below: box.bottom > innerHeight * 0.975,
      };
    });
  const seen = [];
  for (const key of ["ArrowDown", "ArrowUp"]) {
    await page.evaluate(() => (window.lastFocused = null));
    for (let at = await focused(); at !== null; at = await focused()) {
      seen.push(at);
      await page.keyboard.press(key);
    }
  }
  assert.ok(seen.length > 20);
  assert.deepEqual(
    seen.filter((at) => at.covered || at.below),
    [],
  );
  await close();
});

test("a backup folder typed and not saved is not left without a question", async () => {
  const { page, close } = await open();
  await settings(page);
  await page.evaluate(() => window.androidFixture.navigate("/settings/backup"));
  const path = page.getByTestId("field-backupPath");
  await path.focus();
  await page.keyboard.press("Enter");
  await page.keyboard.type("/spare");
  await page.waitForFunction(
    () =>
      document.querySelector("[data-testid='field-backupPath']").value ===
      "/spare",
  );
  await backAsks(page);
  await discard(page);
  await page.waitForFunction(
    () => !location.pathname.endsWith("/settings/backup"),
  );
  await close();
});

test("Back from an edited form asks first, on Keep editing, and leaves an unedited one", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "rss");
  await press(page, "ArrowRight", "add-feeds");
  const form = page.getByTestId("dialog-feed");

  // Nothing was edited: the one press closes it.
  await page.keyboard.press("Enter");
  await focusOn(page, "dialog-feed");
  await page.goBack();
  await form.waitFor({ state: "detached" });
  await focusOn(page, "add-feeds");

  await page.keyboard.press("Enter");
  await focusOn(page, "dialog-feed");
  await edit(page, "name", "Images");
  await backAsks(page);
  // OK there keeps the form as it was, with focus where it was.
  await page.keyboard.press("Enter");
  await question(page).waitFor({ state: "detached" });
  await focusOn(page, "field-name");
  assert.equal(await page.getByTestId("field-name").inputValue(), "Images");
  // So does Back.
  await backAsks(page);
  await page.goBack();
  await question(page).waitFor({ state: "detached" });
  await focusOn(page, "field-name");
  // The question's other button drops the edit and the form with it.
  await backAsks(page);
  await press(page, "ArrowLeft", "confirm-accept");
  await page.keyboard.press("Enter");
  await form.waitFor({ state: "detached" });
  await focusOn(page, "add-feeds");
  assert.deepEqual(
    await page.evaluate(() =>
      window.androidFixture.sent.filter(({ name }) => name === "AddRssFeed"),
    ),
    [],
  );
  // Settings has kept its own place in the history.
  await page.goBack();
  await page.getByTestId("queue-tab-all").waitFor();
  await close();
});

test("Back from a panel edited as a draft asks first, and Discard leaves with it", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "watch-folder");
  const toggle = page.getByTestId("field-categoryFromSubfolders");
  const flip = async () => {
    await toggle.focus();
    await page.keyboard.press("Enter");
  };
  const saves = (dirty) =>
    page.waitForFunction(
      (dirty) =>
        document.querySelector('[data-testid="settings-revert"]').disabled !==
        dirty,
      dirty,
    );
  await toggle.waitFor();
  const before = await toggle.getAttribute("aria-checked");
  await flip();
  await saves(true);
  await backAsks(page);
  await page.getByRole("dialog").getByText("Watch folder").waitFor();
  await page.keyboard.press("Enter");
  await question(page).waitFor({ state: "detached" });
  await focusOn(page, "field-categoryFromSubfolders");
  assert.notEqual(await toggle.getAttribute("aria-checked"), before);
  await backAsks(page);
  await discard(page);
  await page.getByTestId("queue-tab-all").waitFor();
  assert.deepEqual(
    await page.evaluate(() =>
      window.androidFixture.sent.filter(({ name }) =>
        name.startsWith("Update"),
      ),
    ),
    [],
  );
  // Reverted, one Back leaves.
  await settings(page);
  await panel(page, "watch-folder");
  await flip();
  await saves(true);
  await page.getByTestId("settings-revert").focus();
  await page.keyboard.press("Enter");
  await saves(false);
  await page.goBack();
  await page.getByTestId("queue-tab-all").waitFor();
  assert.equal(await question(page).count(), 0);
  await close();
});

test("another page chosen over an edited draft asks first, and one Back still leaves Settings", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "watch-folder");
  const toggle = page.getByTestId("field-categoryFromSubfolders");
  await toggle.focus();
  await page.keyboard.press("Enter");
  await page.waitForFunction(
    () => !document.querySelector('[data-testid="settings-revert"]').disabled,
  );
  await page.getByTestId("tv-settings-general").focus();
  await page.keyboard.press("Enter");
  await asked(page);
  await page.keyboard.press("Enter");
  await question(page).waitFor({ state: "detached" });
  assert.equal(await path(page), "/settings/watch-folder");
  await page.getByTestId("tv-settings-general").focus();
  await page.keyboard.press("Enter");
  await asked(page);
  await discard(page);
  await page.getByTestId("field-normalizedName").first().waitFor();
  await page.goBack();
  await page.getByTestId("queue-tab-all").waitFor();
  await close();
});

test("a rule as it was offered is left without a question, and an edited one asks on every way out", async () => {
  const { page, close } = await open();
  const enter = async (testId) => {
    await page.getByTestId(testId).focus();
    await page.keyboard.press("Enter");
  };
  await settings(page);
  await panel(page, "rules");
  await enter("add-rules");
  await focusOn(page, "field-rule-blank");
  await enter("rule-template-option-TAG_PRIVATE");
  await focusOn(page, "field-rule-name");
  // BACK is the way back, and no button says so.
  assert.equal(await page.getByTestId("field-rules-back").count(), 0);
  // It can be saved as it stands, and nothing typed is lost by leaving it.
  assert.equal(await page.getByTestId("settings-save").isEnabled(), true);
  await page.goBack();
  await page.getByTestId("rule-template-option-TAG_PRIVATE").waitFor();
  assert.equal(await question(page).count(), 0);

  await enter("rule-template-option-TAG_PRIVATE");
  await page.getByTestId("field-rule-name").focus();
  await type(page, " too");
  await page.goBack();
  await asked(page);
  await page.keyboard.press("Enter");
  await question(page).waitFor({ state: "detached" });
  assert.match(await page.getByTestId("field-rule-name").inputValue(), / too$/);
  await page.goBack();
  await asked(page);
  await discard(page);
  await page.getByTestId("rule-template-option-TAG_PRIVATE").waitFor();
  await page.goBack();
  await page.getByTestId("rules-tab-actions").waitFor();

  // Saved, the new rule opens as a rule: that is no way out.
  await enter("add-rules");
  await enter("rule-template-option-TAG_PRIVATE");
  await page.getByTestId("field-rule-name").focus();
  await type(page, " kept");
  await enter("settings-save");
  await page.getByTestId("rule-tab-revisions").waitFor();
  assert.equal(await question(page).count(), 0);
  // The page is drawn anew, and focus is where Save was: Check took its place.
  await focusOn(page, "field-rule-check");
  // Its other tabs keep an edit.
  await page.getByTestId("field-rule-name").focus();
  await type(page, " again");
  await enter("rule-tab-actions");
  await page.waitForFunction(() => location.search.includes("view=actions"));
  assert.equal(await question(page).count(), 0);
  // BACK leaves the rule, not the tab for the one before it.
  await enter("rule-tab-rule");
  await page.waitForFunction(() => !location.search.includes("view="));
  await page.goBack();
  await asked(page);
  await discard(page);
  // The templates it was made from are not on the way back to the list.
  const on = (testId) =>
    page.waitForFunction(
      (testId) => document.activeElement?.dataset.testid === testId,
      testId,
    );
  await page.waitForFunction(() =>
    document.activeElement?.dataset.testid?.startsWith("row-rules-"),
  );
  const row = await page.evaluate(() => document.activeElement.dataset.testid);
  await page.keyboard.press("Enter");
  await page.getByTestId("rule-tab-revisions").waitFor();
  await on("field-rule-name");
  await page.goBack();
  await on(row);
  await enter("rules-tab-actions");
  await page.waitForFunction(() => location.search === "?view=actions");
  await page.goBack();
  // Out of Settings, and not to its other tab.
  await page.getByTestId("queue-tab-all").waitFor();
  await close();
});

/** Settings at the one webhook there is, sent for two events. */
async function webhooks(page) {
  const events = ["JOB_DOWNLOADED", "TORRENT_ADDED"];
  await page.evaluate((events) => {
    const { answer } = window.androidFixture;
    answer("Webhooks", {
      webhooks: {
        webhooks: [
          {
            id: 1,
            name: "Notify",
            enabled: true,
            events,
            destination: "https://hooks.example.invalid",
            lastDelivery: null,
          },
        ],
        nextAfter: null,
      },
    });
    answer("WebhookEventFacts", {
      webhookEventFacts: events.map((event) => ({ event, facts: [] })),
    });
  }, events);
  await settings(page);
  await panel(page, "webhooks/configuration");
}
/** The test of that webhook, open. */
async function webhookTest(page) {
  await page
    .getByTestId("row-webhooks-1")
    .getByRole("button", { name: "More actions" })
    .focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("webhook-test").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "field-webhookTestEvent");
}

test("the arrows go down a dialog from its field to its action, not to Close", async () => {
  const { page, close } = await open();
  await webhooks(page);
  await webhookTest(page);
  await page.keyboard.press("ArrowDown");
  await focusOn(page, "webhook-test-send");
  await close();
});

/**
 * The headings drawn at the top of the scrolling area around the focused
 * control that it shows only a part of, and what stands over the area's edge
 * in place of a heading that is held there.
 */
const cutHeadings = (page) =>
  page.evaluate(() => {
    let area = document.activeElement.parentElement;
    const scrolls = (box) =>
      /auto|scroll/.test(getComputedStyle(box).overflowY) &&
      box.scrollHeight > box.clientHeight;
    while (area !== null && !scrolls(area)) area = area.parentElement;
    if (area === null) return [];
    const edge = area.getBoundingClientRect().top;
    return [...area.querySelectorAll("[data-heading]")]
      .map((heading) => [heading, heading.getBoundingClientRect()])
      .filter(([heading, box]) =>
        getComputedStyle(heading).position === "sticky" && area.scrollTop > 1
          ? // Pushed out by the next one, or held on the edge itself, where a
            // rounded pixel of what is under it shows.
            Math.abs(box.top - edge) < 30 &&
            Math.abs(box.top - edge + 1) > 0.5 &&
            box.top <= edge + 0.5
          : box.top < edge - 1.01 && box.bottom > edge,
      )
      .map(([heading, box]) => `${heading.textContent} at ${box.top - edge}`);
  });

/** The rows that a heading held at the top of the scrolling area covers in part. */
const coveredRows = (page) =>
  page.evaluate(() => {
    const area = document.querySelector("[data-remote-first].overflow-y-auto");
    if (area === null) return [];
    const edge = area.getBoundingClientRect().top;
    const held = [...area.querySelectorAll("[data-heading]")].find(
      (heading) =>
        getComputedStyle(heading).position === "sticky" &&
        Math.abs(heading.getBoundingClientRect().top - edge) <= 1.5,
    );
    if (held === undefined) return [];
    const line = held.getBoundingClientRect().bottom;
    return [...area.querySelectorAll(".border-b:not([data-heading])")]
      .map((row) => [row, row.getBoundingClientRect()])
      .filter(
        ([, box]) =>
          box.height <= 120 && box.top < line - 1.5 && box.bottom > line + 1.5,
      )
      .map(([row]) => row.textContent);
  });

test("no heading of a scrolled panel is cut in two, at any stop down it and back up", async () => {
  const { page, close } = await open();
  await page.evaluate(() => {
    const { answer } = window.androidFixture;
    answer("TorrentSettings", {
      settings: {
        seeding: null,
        uploadCap: null,
        torrent: { enabled: true, stunServer: "" },
      },
    });
    answer("TorrentRoutes", { torrentRoutes: [] });
    answer("TrackerRules", { trackerRules: [] });
  });
  await settings(page);
  for (const [slug, last] of [
    ["general", "field-intermediateDir"],
    ["torrents/general", "field-dhtBootstrapNodes"],
    ["backup", "field-autoTime"],
  ]) {
    await panel(page, slug);
    await page.getByTestId(last).waitFor();
    await page.keyboard.press("ArrowRight");
    let held = 0;
    for (const key of ["ArrowDown", "ArrowUp"]) {
      for (;;) {
        const before = await page.evaluateHandle(() => document.activeElement);
        await page.keyboard.press(key);
        assert.deepEqual(await cutHeadings(page), [], `${slug}, ${key}`);
        assert.deepEqual(await coveredRows(page), [], `${slug}, ${key}`);
        held += await page.evaluate(
          () =>
            [...document.querySelectorAll("[data-heading]")].filter(
              (heading) => getComputedStyle(heading).position === "sticky",
            ).length,
        );
        const stays = await page.evaluate((before) => {
          const now = document.activeElement;
          if (now !== before) return false;
          return true;
        }, before);
        if (stays) break;
      }
    }
    assert.ok(held > 0, `${slug} has headings held at its top`);
    await page.locator(`[data-testid="tv-settings-${slug}"]`).focus();
  }
  await close();
});

test("what stands after a panel's last control comes whole into view, under a whole row", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "backup");
  await page.getByTestId("field-autoTime").waitFor();
  await page.keyboard.press("ArrowRight");
  const scrolled = () =>
    page.evaluate(() => {
      const area = document.querySelector(
        "[data-remote-first].overflow-y-auto",
      );
      return [document.activeElement.outerHTML, area?.scrollTop ?? 0].join();
    });
  for (let before = ""; before !== (await scrolled());) {
    before = await scrolled();
    await page.keyboard.press("ArrowDown");
  }
  const [text, foot] = await page.evaluate(() => {
    const area = document.querySelector("[data-remote-first].overflow-y-auto");
    const last = [...area.querySelectorAll("[data-heading]")].at(-1);
    return [
      last.parentElement.lastElementChild.getBoundingClientRect().bottom,
      area.getBoundingClientRect().bottom,
    ];
  });
  assert.ok(text <= foot + 1, `it ends at ${text} of ${foot}`);
  assert.deepEqual(await coveredRows(page), []);
  assert.deepEqual(await cutHeadings(page), []);
  await close();
});

test("a row's actions are a whole screen inside the inset, on the first of them", async () => {
  const { page, close } = await open();
  await webhooks(page);
  await page
    .getByTestId("row-webhooks-1")
    .getByRole("button", { name: "More actions" })
    .focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "webhook-deliveries");
  assert.deepEqual(await insetFaults(page), []);
  assert.deepEqual(
    await page.getByTestId("webhook-remove").evaluate((action) => {
      const { left, right } = action.getBoundingClientRect();
      return {
        ends: [Math.round(left), Math.round(innerWidth - right)],
        edge: getComputedStyle(action).borderTopColor,
      };
    }),
    // Removing is told by its color, with no box around it alone.
    { ends: [32, 32], edge: "rgba(0, 0, 0, 0)" },
  );
  await close();
});

test("no heading of an editor's form is cut in two, at any stop down it and back up", async () => {
  const { page, close } = await open();
  await webhooks(page);
  await page.getByTestId("add-webhooks").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "field-webhookName");
  const inForm = () =>
    page.evaluate(
      () => document.activeElement.closest(".overflow-y-auto") !== null,
    );
  let stops = 0;
  for (const key of ["ArrowDown", "ArrowUp"]) {
    for (;;) {
      const before = await page.evaluateHandle(() => document.activeElement);
      await page.keyboard.press(key);
      assert.deepEqual(await cutHeadings(page), [], key);
      stops += 1;
      if (!(await inForm())) break;
      if (await page.evaluate((el) => el === document.activeElement, before))
        break;
    }
  }
  assert.ok(stops > 20, `${stops} stops`);
  await close();
});

test("Back from a webhook's deliveries comes to its row, on the tab it was opened from", async () => {
  const { page, close } = await open();
  await webhooks(page);
  await page.evaluate(() => {
    const { answer } = window.androidFixture;
    answer("WebhookNames", {
      webhookNames: [{ id: 1, name: "Notify" }],
    });
    answer("WebhookDeliveries", {
      webhookDeliveries: { deliveries: [], nextBefore: null },
    });
  });
  const row = page.getByTestId("row-webhooks-1");
  await row.getByRole("button", { name: "More actions" }).focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "webhook-deliveries");
  await page.keyboard.press("Enter");
  const tab = (slug) =>
    page.getByTestId(`tv-settings-pages-tab-webhooks/${slug}`);
  await page.getByTestId("section-webhookDeliveries").waitFor();
  assert.equal(await tab("deliveries").getAttribute("aria-pressed"), "true");
  // A key pressed there does not lose the way back.
  await tab("deliveries").focus();
  await page.keyboard.press("ArrowDown");
  await page.goBack();
  await focusOn(page, "row-webhooks-1");
  assert.equal(await tab("configuration").getAttribute("aria-pressed"), "true");
  // It leads back over nothing more: one more Back leaves Settings.
  await page.goBack();
  await page.getByTestId("queue-tab-all").waitFor();
  await close();
});

test("a webhook's events and a rule's facts and outputs are told in words", async () => {
  const { page, close } = await open();
  await webhooks(page);
  const row = page.getByTestId("row-webhooks-1");
  await row.waitFor();
  assert.match(await row.textContent(), /All files downloaded \+1/);
  await webhookTest(page);
  assert.equal(
    await page.getByTestId("field-webhookTestEvent").textContent(),
    "All files downloaded",
  );
  await page.goBack();

  await page.evaluate(() => window.androidFixture.navigate("/settings/rules"));
  for (const testId of ["add-rules", "rule-template-option-TAG_PRIVATE"]) {
    await page.getByTestId(testId).focus();
    await page.keyboard.press("Enter");
  }
  await page.getByTestId("section-rule-when").waitFor();
  assert.match(
    await page.getByTestId("section-rule-when").textContent(),
    /Private/,
  );
  assert.match(
    await page.getByTestId("section-rule-then").textContent(),
    /Add tag/,
  );
  await close();
});

test("RSS names its own rules apart from the page called Rules", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "rss");
  const section = page.getByTestId("section-rules");
  await section.waitFor();
  assert.match(await section.textContent(), /^Feed rules/);
  await close();
});

test("right from the list of settings comes to the first rule, and to Add rule while there is none", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "rules");
  await page.getByTestId("add-rules").waitFor();
  await page.keyboard.press("ArrowRight");
  assert.equal(
    await page.evaluate(
      () =>
        document.activeElement ===
        document.querySelector('[data-testid^="row-rules-"]'),
    ),
    true,
  );
  await page.evaluate(() => {
    window.androidFixture.answer("Rules", { rules: [] });
    window.androidFixture.navigate("/settings");
  });
  await page.getByTestId("tv-settings-general").focus();
  await panel(page, "rules");
  await page.getByTestId("empty-rules").waitFor();
  await page.keyboard.press("ArrowRight");
  await focusOn(page, "add-rules");
  await close();
});

test("right from the list of settings comes to the first control of every panel, wherever its row is", async () => {
  const { page, close } = await open();
  await settings(page);
  for (const [slug, first] of [
    ["general", "appearance-palette-"],
    ["torrents/general", "field-"],
    ["schedules", "add-schedules"],
    ["backup", "field-"],
  ]) {
    await panel(page, slug);
    await page.locator(`main [data-testid^="${first}"]`).first().waitFor();
    await page.keyboard.press("ArrowRight");
    assert.deepEqual(
      await page.evaluate(() => {
        const at = document.activeElement;
        const body = at.closest("[data-remote-first]");
        return [
          body !== null,
          [...body.querySelectorAll("button, input, select")].indexOf(at),
        ];
      }),
      [true, 0],
      slug,
    );
    await page.locator(`[data-testid="tv-settings-${slug}"]`).focus();
  }
  await close();
});

test("a category just made has the focus once it is listed", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "categories");
  await page.getByTestId("add-categories").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "field-name");
  await type(page, "linux images");
  await page.evaluate(() => {
    const { answer } = window.androidFixture;
    const made = {
      id: 77,
      name: "linux images",
      destDir: null,
      aliases: "",
      shareDest: null,
    };
    answer("AddCategory", { addCategory: made });
    answer("CategoryEditor", {
      categories: [{ ...made, id: 5, name: "books" }, made],
    });
  });
  await page.getByTestId("editor-save").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "row-categories-77");
  await close();
});

test("the tabs inside a panel are the TV's own", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "rules");
  const strip = page.locator("[data-tv-strip]").filter({
    has: page.getByTestId("rules-tab-actions"),
  });
  await strip.waitFor();
  const box = await page.getByTestId("rules-tab-list").boundingBox();
  assert.ok(box.height >= 44, `${box.height}`);
  await press(page, "ArrowRight", "row-rules-", true);
  await press(page, "ArrowUp", "rules-tab-list");
  await press(page, "ArrowRight", "rules-tab-actions");
  await page.keyboard.press("Enter");
  await page.waitForFunction(() => location.search === "?view=actions");
  await close();
});

test("the arrows go past a rule's code until OK opens it, and out of it again", async () => {
  const { page, close } = await open();
  const enter = async (testId) => {
    await page.getByTestId(testId).focus();
    await page.keyboard.press("Enter");
  };
  await settings(page);
  await panel(page, "rules");
  await enter("add-rules");
  await enter("rule-template-option-TAG_PRIVATE");
  await enter("rule-editor-tab-REGO");
  const code = page.getByRole("textbox", { name: "Rego", exact: true });
  await code.waitFor();
  // The code a builder rule makes is only read.
  await press(page, "ArrowDown", "field-rule-edit-as-rego");
  await press(page, "ArrowDown", "field-rule-source");
  await press(page, "ArrowUp", "field-rule-edit-as-rego");
  await page.keyboard.press("Enter");
  await page.getByTestId("field-rule-edit-as-rego").waitFor({
    state: "detached",
  });
  // The editor that takes its place takes the focus, and is all on screen.
  await focusOn(page, "field-rule-source");
  await page.waitForFunction(() => {
    const box = document
      .querySelector("[data-testid='field-rule-source']")
      .getBoundingClientRect();
    return box.top >= 0 && box.bottom <= innerHeight;
  });

  await page.getByTestId("rule-editor-tab-REGO").focus();
  await press(page, "ArrowDown", "field-rule-source");
  // Focus alone calls up no keyboard.
  assert.equal(await code.getAttribute("contenteditable"), "false");
  await press(page, "ArrowUp", "rule-editor-tab-REGO");
  await press(page, "ArrowDown", "field-rule-source");

  await page.keyboard.press("Enter");
  assert.equal(await code.getAttribute("contenteditable"), "true");
  const before = await code.innerText();
  await page.keyboard.type("#");
  assert.equal(await code.innerText(), `#${before}`);
  // The keyboard leaves the line being typed in sight.
  await page.keyboard.press("Control+End");
  await page.setViewportSize({ width: 1280, height: 400 });
  await page.waitForFunction(
    () =>
      document.querySelector(".cm-activeLine").getBoundingClientRect().bottom <=
      innerHeight,
  );
  await page.setViewportSize({ width: 1280, height: 720 });
  await page.keyboard.press("Control+Home");
  // The cursor goes a line down and up again, and then there is no line left.
  await page.keyboard.press("ArrowDown");
  await focusOn(page, "field-rule-source");
  await page.keyboard.press("ArrowUp");
  await page.keyboard.press("Home");
  await focusOn(page, "field-rule-source");
  await press(page, "ArrowUp", "rule-editor-tab-REGO");
  await press(page, "ArrowDown", "field-rule-source");
  assert.equal(await code.getAttribute("contenteditable"), "false");
  await close();
});

test("the ring on a card turns the card's corners", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "rules");
  await page.getByTestId("add-rules").focus();
  await page.keyboard.press("Enter");
  const card = page.getByTestId("field-rule-blank");
  await card.waitFor();
  const radii = await card.evaluate((button) => [
    getComputedStyle(button).borderRadius,
    getComputedStyle(button.parentElement).borderRadius,
  ]);
  assert.notEqual(radii[1], "0px");
  assert.equal(radii[0], radii[1]);
  await close();
});

test("a form that opens before its fields are read starts on its first field", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "webhooks/configuration");
  await page.getByTestId("add-webhooks").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("field-webhookName").waitFor();
  await focusOn(page, "field-webhookName");
  await close();
});

test("an arrow with nothing that way in a dialog is not left to the WebView", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "webhooks/configuration");
  await page.getByTestId("add-webhooks").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "field-webhookName");
  await press(page, "ArrowDown", "field-webhookMethod-option-POST");
  await page.evaluate(() =>
    window.addEventListener("keydown", (event) => {
      window.arrowKept = event.defaultPrevented;
    }),
  );
  await page.keyboard.press("ArrowLeft");
  assert.equal(await page.evaluate(() => window.arrowKept), true);
  await focusOn(page, "field-webhookMethod-option-POST");
  await close();
});

test("a whole screen's draft is asked about, and Discard returns to its row", async () => {
  const { page, close } = await open();
  await page.evaluate(() =>
    window.androidFixture.answer("Bandwidth", {
      networking: {
        bandwidth: { downloadBps: 5_000_000, uploadBps: null, split: null },
      },
    }),
  );
  await settings(page);
  await panel(page, "networking/overview");
  await page.getByTestId("tv-settings-pages-tab-networking/egress").focus();
  await page.keyboard.press("Enter");
  const limit = page.getByTestId("field-downloadBps");
  for (const back of ["key", "button"]) {
    if (back === "button") {
      await page.keyboard.press("Enter");
      await page.getByTestId("tv-settings-pages-tab-networking/egress").focus();
      await page.keyboard.press("Enter");
    }
    await limit.focus();
    await page.keyboard.press("Enter");
    await page.waitForFunction(
      () => !document.querySelector('[data-testid="settings-revert"]').disabled,
    );
    if (back === "key") await page.goBack();
    else {
      await page.getByTestId("tv-back").focus();
      await page.keyboard.press("Enter");
    }
    await asked(page);
    await discard(page);
    await page.getByTestId("settings-nav").waitFor();
    await focusOn(page, "tv-settings-networking/overview");
  }
  await close();
});

test("the sign-in provider's route is not drawn, listed or offered: the app has no sign-in", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "networking/overview");
  const diagram = page.getByTestId("flow-diagram");
  await diagram.waitFor();
  await page.getByTestId("flow-box-endpoint-server:8").waitFor();
  assert.equal(await page.getByText("Sign-in provider").count(), 0);
  assert.equal(await page.locator('[data-testid*="sign-in"]').count(), 0);
  for (const other of ["routes", "speed"]) {
    await page.evaluate(
      (path) => window.androidFixture.navigate(path),
      `/settings/networking/${other}`,
    );
    await page.getByText("news-8.fixture.invalid").first().waitFor();
    assert.equal(await page.getByText("Sign-in provider").count(), 0, other);
  }
  await close();
});

test("the diagram tells when its figures were taken as the TV tells a moment", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "networking/overview");
  const words = await page
    .getByTestId("flow-diagram")
    .getByText(/^Weaver · /)
    .textContent();
  assert.match(words, /\d\d:\d\d$/);
  assert.doesNotMatch(words, /T\d\d:|Z$/);
  await close();
});

test("focus that a page drops goes to a control beside the area that scrolls, not to the area", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "watch-folder");
  await page.evaluate(() => {
    const content = document.querySelector('[data-remote-region="page"]');
    const host = document.createElement("div");
    host.style.cssText = "position:fixed;inset:200px 0 auto 400px;z-index:1";
    host.innerHTML = `
      <button id="beside">beside</button>
      <div class="overflow-y-auto" id="area" style="height:200px">
        <div style="height:900px"><p><button id="inside">inside</button></p></div>
      </div>`;
    content.append(host);
    host.querySelector("#inside").focus();
  });
  // An arrow is what makes the areas that scroll stops of their own.
  await page.keyboard.press("ArrowUp");
  await page.waitForFunction(
    () => document.getElementById("area").tabIndex === 0,
  );
  await page.evaluate(() => {
    const inside = document.getElementById("inside");
    inside.focus();
    inside.parentElement.replaceWith("no longer here");
  });
  await page.waitForFunction(() => document.activeElement !== document.body);
  assert.equal(await page.evaluate(() => document.activeElement.id), "beside");
  await close();
});

test("a form put back as it was closes on one Back", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "servers");
  await page.getByTestId("add-servers").focus();
  await page.keyboard.press("Enter");
  const form = page.getByTestId("editor-save");
  await form.waitFor();
  await press(page, "ArrowDown", "field-host");
  await type(page, "x");
  await page.keyboard.press("Backspace");
  await page.goBack();
  await form.waitFor({ state: "detached" });
  assert.equal(await question(page).count(), 0);
  await close();
});

test("the cancel button of an edited form is not asked about", async () => {
  const { page, close } = await open();
  await settings(page);
  await panel(page, "rss");
  await press(page, "ArrowRight", "add-feeds");
  await page.keyboard.press("Enter");
  await focusOn(page, "dialog-feed");
  await edit(page, "name", "Images");
  await page.getByTestId("dialog-feed").getByText("Cancel").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("dialog-feed").waitFor({ state: "detached" });
  assert.equal(await question(page).count(), 0);
  await close();
});

test("in a browser Escape closes an edited form at once", async () => {
  const { page, close } = await open({ form: null });
  await page.evaluate(() => window.androidFixture.navigate("/settings/rss"));
  await page.getByTestId("add-feeds").click();
  await page.getByTestId("field-name").fill("Images");
  await page.keyboard.press("Escape");
  await page.getByTestId("dialog-feed").waitFor({ state: "detached" });
  assert.equal(await question(page).count(), 0);
  await close();
});

test("Back from the speed limit asks once a limit is changed", async () => {
  const { page, close } = await open();
  await page.getByTestId("tv-speed-limit").focus();
  await page.keyboard.press("Enter");
  const limit = page.getByRole("dialog").getByRole("switch").first();
  await limit.focus();
  await page.keyboard.press("Enter");
  await backAsks(page);
  await page.keyboard.press("Enter");
  await question(page).waitFor({ state: "detached" });
  // Turned off again it is as it was.
  await limit.focus();
  await page.keyboard.press("Enter");
  await page.goBack();
  await page.getByRole("dialog").waitFor({ state: "detached" });
  await close();
});

test("the title bar has Revert and Save only where a panel is edited as a draft", async () => {
  const { page, close } = await open();
  for (const [path, own, count] of [
    ["general", "field-normalizedName", 0],
    ["servers", "add-servers", 0],
    ["watch-folder", "field-path-browse", 1],
  ]) {
    await page.evaluate(
      (path) => window.androidFixture.navigate(`/settings/${path}`),
      path,
    );
    await page.getByTestId(own).first().waitFor();
    assert.equal(
      await page.getByTestId("settings-revert").count(),
      count,
      path,
    );
    assert.equal(
      await page.locator("[data-tv-settings-bar]").isVisible(),
      count === 1,
      `${path}'s bar`,
    );
  }
  await close();
});

test("the app's way to the download folders lands on them, time after time", async () => {
  const { page, close } = await open();
  for (let time = 0; time < 2; time += 1) {
    await page.evaluate(() =>
      window.androidFixture.navigate("/settings/general#intermediateDir"),
    );
    await focusOn(page, "field-intermediateDir-browse");
    await page.waitForFunction(() => location.hash === "");
    const box = await page
      .getByTestId("field-intermediateDir-browse")
      .boundingBox();
    assert.ok(box.y >= 0 && box.y + box.height <= 720, "in view");
    await page.getByTestId("field-maxRetries").focus();
  }
  await close();
});

test("the ring on a colour goes around it, where the chosen one has an edge of its own", async () => {
  const { page, close } = await open();
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/general"),
  );
  const colour = page.locator(
    '[data-testid^="appearance-progress-"][aria-pressed="false"]',
  );
  await colour.first().focus();
  // An arrow is what a remote's ring is drawn for.
  await page.keyboard.press("ArrowRight");
  const ring = await page
    .locator('[data-testid^="appearance-progress-"][aria-pressed]:focus')
    .evaluate((one) => {
      const style = getComputedStyle(one);
      return [style.outlineStyle, parseFloat(style.outlineOffset)];
    });
  assert.equal(ring[0], "solid");
  assert.ok(ring[1] > 0, `the ring is ${ring[1]}px outside`);
  await close();
});
