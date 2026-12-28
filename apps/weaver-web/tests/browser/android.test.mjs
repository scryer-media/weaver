// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer } from "vite";
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);

// The WebView of Android TV moves focus with the arrow keys; desktop Chromium
// does the same behind this switch.
let server, browser, baseUrl;
before(async () => {
  server = await createServer({
    cacheDir: "node_modules/.vite/browser-android",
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
  query = "",
  hash = "",
  viewport = form === "tv"
    ? { width: 1280, height: 720 }
    : { width: 960, height: 540 },
  touch = form === "phone",
} = {}) {
  const context = await browser.newContext({
    viewport,
    hasTouch: touch,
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
  await page.goto(`${baseUrl}/tests/browser/android.html?${search}${hash}`);
  return { page, context, errors };
}

const posted = (page, type) =>
  page.evaluate(
    (type) => window.androidHost.sent.filter((entry) => entry.type === type),
    type,
  );
const postedCount = (page, type, count) =>
  page.waitForFunction(
    ([type, count]) =>
      window.androidHost.sent.filter((entry) => entry.type === type).length >=
      count,
    [type, count],
  );
const deliver = (page, message) =>
  page.evaluate(
    (text) => window.androidHost.deliver(text),
    JSON.stringify(message),
  );
const focused = (page) =>
  page.evaluate(() => {
    const element = document.activeElement;
    return element === null || element === document.body
      ? null
      : (element.getAttribute("data-testid") ??
          element.getAttribute("aria-label") ??
          element.textContent.trim());
  });
const focusedIn = (page, selector) =>
  page.evaluate(
    (selector) => document.activeElement?.closest(selector) !== null,
    selector,
  );
const isFocused = (testId) => ({
  fn: (testId) =>
    document.activeElement?.getAttribute("data-testid") === testId,
  arg: testId,
});
const focusInside = (selector) => ({
  fn: (selector) => document.activeElement?.closest(selector) != null,
  arg: selector,
});

test("an ordinary browser gets none of the app's additions", async () => {
  const { page, context, errors } = await open({ form: null });
  await page.getByTestId("shell-open-navigation").waitFor();
  assert.equal(
    await page.evaluate(() => document.documentElement.dataset.weaverAndroid),
    undefined,
  );
  const entries = await page.evaluate(() => history.length);
  await page.getByTestId("shell-open-navigation").click();
  await page.getByTestId("nav-settings").filter({ visible: true }).waitFor();
  assert.equal(await page.getByTestId("nav-thisDevice").count(), 0);
  // Back in a browser is the browser's own: opening the drawer added no entry.
  assert.equal(await page.evaluate(() => history.length), entries);
  // A row's buttons take taps from their drawn box alone.
  await page.keyboard.press("Escape");
  const pause = page.getByTestId("queue-entry-pause").first();
  assert.equal(
    await pause.evaluate(
      (element) => getComputedStyle(element, "::after").content,
    ),
    "none",
  );
  assert.deepEqual(errors, []);
  await context.close();
});

test("on a phone a card's pause button pauses, and the rest of the card opens the download", async () => {
  const { page, context, errors } = await open({
    form: "phone",
    viewport: { width: 360, height: 800 },
  });
  const pause = page
    .getByTestId("queue-row-1")
    .getByTestId("queue-entry-pause");
  await pause.waitFor();
  const pauses = () =>
    page.evaluate(
      () =>
        window.androidFixture.asked.filter((name) => name === "PauseJob")
          .length,
    );
  const box = await pause.boundingBox();
  assert.ok(
    box.width >= 44 && box.height >= 44,
    "the button is a whole target",
  );

  const before = await pauses();
  await pause.tap();
  await page.waitForFunction(
    (before) =>
      window.androidFixture.asked.filter((name) => name === "PauseJob").length >
      before,
    before,
  );
  assert.ok(!page.url().includes("/jobs/"), "the pause opened the download");

  await page.getByTestId("queue-row-2").getByTestId("queue-entry-name").tap();
  await page.waitForURL(/\/jobs\/2$/);
  assert.deepEqual(errors, []);
  await context.close();
});

test("the app hears hello and the live colours, again on every change", async () => {
  const { page, context, errors } = await open();
  await postedCount(page, "appearance", 1);
  assert.deepEqual(await posted(page, "hello"), [{ type: "hello" }]);
  // Hello comes first, before anything else the page tells the app.
  assert.equal(
    await page.evaluate(() => window.androidHost.sent[0].type),
    "hello",
  );
  const [dark] = await posted(page, "appearance");
  assert.equal(dark.dark, true);
  const names = [
    "app",
    "rail",
    "chrome",
    "list",
    "section",
    "hairline",
    "lineStrong",
    "fg",
    "muted",
    "accent",
    "onAccent",
    "ok",
    "warn",
    "error",
  ];
  assert.deepEqual(Object.keys(dark.colors).sort(), [...names].sort());
  for (const name of names) assert.match(dark.colors[name], /^#[0-9a-f]{6}$/);
  // The app's bars take the page's own ground.
  assert.equal(
    dark.colors.app,
    await page.evaluate(() => {
      const [r, g, b] = getComputedStyle(document.body)
        .backgroundColor.match(/\d+/g)
        .map(Number);
      return `#${[r, g, b].map((v) => v.toString(16).padStart(2, "0")).join("")}`;
    }),
  );

  await page.evaluate(() => window.androidFixture.appearance("LIGHT"));
  await postedCount(page, "appearance", 2);
  const light = (await posted(page, "appearance")).at(-1);
  assert.equal(light.dark, false);
  assert.notEqual(light.colors.app, dark.colors.app);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a fixed palette is told again when the system's scheme changes", async () => {
  const { page, context, errors } = await open();
  await page.evaluate(() => window.androidFixture.appearance("DARK"));
  const night = await page.evaluate(
    () => matchMedia("(prefers-color-scheme: dark)").matches,
  );
  // The app keeps one palette for each scheme of the system, and this page
  // looks the same under both.
  const sent = (await posted(page, "appearance")).length;
  await page.emulateMedia({ colorScheme: night ? "light" : "dark" });
  await postedCount(page, "appearance", sent + 1);
  const [before, after] = (await posted(page, "appearance")).slice(-2);
  assert.deepEqual(after, before);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a link the app hands over waits in the Add dialog for the person", async () => {
  const { page, context, errors } = await open();
  await page.getByTestId("nav-downloads").waitFor();
  await page.evaluate(() => window.androidFixture.navigate("/history"));
  await page.getByRole("heading", { name: "History", exact: true }).waitFor();
  // Not a message from the app: ignored whole.
  await deliver(page, { type: "open", items: [{ kind: "link", uri: "a b" }] });
  await deliver(page, {
    type: "open",
    items: [{ kind: "link", uri: "magnet:?xt=urn:btih:fixture" }],
  });
  const link = page.getByTestId("add-link");
  await link.waitFor();
  assert.equal(await link.inputValue(), "magnet:?xt=urn:btih:fixture");
  // It opened over Downloads, where the dialog lives.
  await page.waitForFunction(
    () => location.pathname === "/tests/browser/android.html",
  );
  assert.deepEqual(
    await page.evaluate(() => window.androidFixture.sent),
    [],
    "nothing is added before the person confirms",
  );
  assert.deepEqual(errors, []);
  await context.close();
});

test("a file the app hands over is staged in the Add dialog", async () => {
  const { page, context, errors } = await open();
  await page.getByTestId("nav-downloads").waitFor();
  const nzb = '<?xml version="1.0"?><nzb></nzb>';
  await deliver(page, {
    type: "open",
    items: [
      {
        kind: "file",
        name: "../Fixture.Release.nzb",
        base64: Buffer.from(nzb).toString("base64"),
      },
    ],
  });
  const dialog = page.getByTestId("dialog-add");
  await dialog.getByText("Fixture.Release.nzb", { exact: true }).waitFor();
  assert.deepEqual(await page.evaluate(() => window.androidFixture.sent), []);
  assert.deepEqual(errors, []);
  await context.close();
});

const torrentFile = {
  type: "open",
  items: [
    {
      kind: "file",
      name: "Fixture.torrent",
      base64: Buffer.from("d4:infod4:name1:aee").toString("base64"),
    },
  ],
};
const torrentUpload = (page) =>
  page.waitForRequest((request) =>
    (request.postData() ?? "").includes("Fixture.torrent"),
  );

test("a torrent file waits for the server to say whether torrents are on", async () => {
  const { page, context, errors } = await open();
  await page.getByTestId("nav-downloads").waitFor();
  await page.evaluate(() => window.androidFixture.setTorrents("unknown"));
  await deliver(page, torrentFile);
  const dialog = page.getByTestId("dialog-add");
  await dialog.getByText("Fixture.torrent", { exact: true }).waitFor();
  const refused = dialog.getByText("Unsupported file extension.");
  assert.equal(await refused.count(), 0);
  // Off: it is refused now. On: it is taken after all.
  await page.evaluate(() => window.androidFixture.setTorrents("off"));
  await refused.waitFor();
  const upload = torrentUpload(page);
  await page.evaluate(() => window.androidFixture.setTorrents("on"));
  await upload;
  await refused.waitFor({ state: "detached" });
  assert.deepEqual(errors, []);
  await context.close();
});

test("a torrent file the server refused while torrents were off is sent again once they are on", async () => {
  const { page, context, errors } = await open();
  await page.getByTestId("nav-downloads").waitFor();
  await page.evaluate(() => window.androidFixture.setTorrents("on"));
  await page.route("**/graphql", (route) =>
    route.fulfill({
      json: {
        data: {
          stageNzbUpload: {
            accepted: false,
            kind: "TORRENT",
            error: "torrents are off",
          },
        },
      },
    }),
  );
  await deliver(page, torrentFile);
  const dialog = page.getByTestId("dialog-add");
  await dialog.getByText("torrents are off").waitFor();
  await page.evaluate(() => window.androidFixture.setTorrents("off"));
  await dialog.getByText("Drop NZB files here").waitFor();
  const upload = torrentUpload(page);
  await page.evaluate(() => window.androidFixture.setTorrents("on"));
  await upload;
  assert.deepEqual(errors, []);
  await context.close();
});

test("a remote walks the rail down to This device", async () => {
  const { page, context, errors } = await open();
  await page.waitForFunction(isFocused("nav-downloads").fn, "nav-downloads");
  for (let step = 0; step < 20; step++) {
    if ((await focused(page)) === "nav-thisDevice") break;
    await page.keyboard.press("ArrowDown");
  }
  assert.equal(await focused(page), "nav-thisDevice");
  await page.keyboard.press("Enter");
  await postedCount(page, "openDevice", 1);
  assert.deepEqual(errors, []);
  await context.close();
});

test("Back shuts the drawer in the app where a mouse is the pointer", async () => {
  const { page, context, errors } = await open({ form: "phone", touch: false });
  await page.getByTestId("shell-open-navigation").click();
  const device = page.getByTestId("nav-thisDevice").filter({ visible: true });
  await device.waitFor();
  await page.goBack();
  await device.waitFor({ state: "detached" });
  assert.deepEqual(errors, []);
  await context.close();
});

/** Where the shell's parts are, and what is drawn of them. */
const shellParts = (page) =>
  page.evaluate(() => {
    const find = (id) =>
      [...document.querySelectorAll(`[data-testid="${id}"]`)].find((element) =>
        element.checkVisibility(),
      );
    const box = (element) => {
      if (!element) return null;
      const { left, top, right, bottom } = element.getBoundingClientRect();
      return { left, top, right, bottom };
    };
    const rail = find("shell-nav")?.closest("aside");
    return {
      rail: box(rail),
      nav: box(find("shell-nav")),
      menu: box(find("shell-open-navigation")),
      header: box(document.querySelector("header")),
      titleLeft: document.querySelector("h1").getBoundingClientRect().left,
      main: box(document.querySelector("main")),
      footer: box(find("shell-footer")),
      footerRight: getComputedStyle(find("shell-footer")).paddingRight,
      safe: getComputedStyle(document.documentElement)
        .getPropertyValue("--wv-safe-x")
        .trim(),
      marked: document.querySelectorAll(
        '[class*="wv-safe-"], [data-remote-region]',
      ).length,
    };
  });

test("any other browser keeps the drawer at 960px and the rail at 1280px, to the edges", async () => {
  for (const [width, height, railWidth] of [
    [960, 540, 0],
    [1280, 720, 236],
  ]) {
    const { page, context, errors } = await open({
      form: null,
      viewport: { width, height },
    });
    await page.getByTestId("queue-tab-all").waitFor();
    const seen = await shellParts(page);
    assert.deepEqual(
      seen,
      {
        rail:
          railWidth === 0
            ? null
            : { left: 0, top: 0, right: railWidth, bottom: height },
        nav:
          railWidth === 0
            ? null
            : { left: 0, top: 56, right: 235, bottom: seen.nav?.bottom },
        menu:
          railWidth === 0 ? { left: 0, top: 0, right: 48, bottom: 56 } : null,
        header: { left: railWidth, top: 0, right: width, bottom: 56 },
        titleLeft: railWidth === 0 ? 48 : railWidth + 24,
        main: {
          left: railWidth,
          top: seen.main.top,
          right: width,
          bottom: seen.main.bottom,
        },
        footer: {
          left: railWidth,
          top: height - 34,
          right: width,
          bottom: height,
        },
        footerRight: "24px",
        safe: "0px",
        marked: 0,
      },
      `at ${width}px`,
    );
    assert.deepEqual(errors, []);
    await context.close();
  }
});

test("the TV app has the rail and no drawer button at any width", async () => {
  for (const viewport of [
    { width: 1280, height: 720 },
    { width: 960, height: 540 },
  ]) {
    const { page, context, errors } = await open({ viewport });
    await page.getByTestId("nav-downloads").waitFor();
    assert.equal(await page.locator("aside").isVisible(), true);
    assert.equal(
      await page.getByTestId("shell-open-navigation").count(),
      0,
      `at ${viewport.width}px`,
    );
    assert.deepEqual(errors, []);
    await context.close();
  }
});

test("on a TV a dialog is the whole screen, with its title and its buttons in the safe area", async () => {
  const { page, context, errors } = await open();
  await page.getByTestId("tv-speed-limit").click();
  const dialog = page.getByRole("dialog");
  await dialog.waitFor();
  assert.deepEqual(await dialog.boundingBox(), {
    x: 0,
    y: 0,
    width: 1280,
    height: 720,
  });
  const title = await dialog.getByRole("heading").boundingBox();
  assert.deepEqual([title.x, title.y], [32, 18]);
  const buttons = await Promise.all(
    (await dialog.locator("[data-remote-bar] button").all()).map((button) =>
      button.boundingBox(),
    ),
  );
  const ends = buttons.map((button) => button.x + button.width);
  assert.deepEqual(
    [Math.min(...buttons.map((button) => button.x)), Math.max(...ends)],
    [32, 1248],
  );
  assert.ok(buttons.every((button) => button.y + button.height === 702));
  assert.deepEqual(errors, []);
  await context.close();
});

test("a TV opens on the current page's rail entry, and left and right go between rail and page", async () => {
  const { page, context, errors } = await open();
  await page.getByTestId("queue-tab-all").waitFor();
  assert.equal(await focused(page), "nav-downloads");
  const inPage = () => focusedIn(page, '[data-remote-region="page"]');
  await page.keyboard.press("ArrowRight");
  assert.equal(await inPage(), true);
  await page.keyboard.press("ArrowLeft");
  assert.equal(await focused(page), "nav-downloads");

  // From another entry of the rail too, and back to the current page's.
  await page.getByTestId("nav-thisDevice").focus();
  await page.keyboard.press("ArrowRight");
  assert.equal(await inPage(), true);
  await page.keyboard.press("ArrowLeft");
  assert.equal(await focused(page), "nav-downloads");

  // From the far end of the title bar, left passes the page's controls first.
  await page.getByTestId("tv-speed-limit").focus();
  const stops = [];
  do {
    await page.keyboard.press("ArrowLeft");
    stops.push(await focused(page));
  } while (await inPage());
  assert.equal(stops[0], "queue-pause-all");
  assert.equal(stops.at(-1), "nav-downloads");

  // Down at the foot of the page stays in the page.
  await page.getByTestId("queue-row-6").getByRole("button").focus();
  await page.keyboard.press("ArrowDown");
  assert.equal(await inPage(), true);

  // OK on another entry opens it and keeps the remote on it.
  await page.getByTestId("nav-history").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("history-row-902").waitFor();
  await page.waitForFunction(isFocused("nav-history").fn, "nav-history");
  assert.deepEqual(errors, []);
  await context.close();
});

test("on a TV the arrows reach every control in the rail and the title bar", async () => {
  const { page, context, errors } = await open();
  await page.getByTestId("queue-tab-all").waitFor();
  const reach = (start, selector) =>
    page.evaluate(
      ([start, selector]) => {
        const wanted = [...document.querySelectorAll(selector)].filter(
          (element) => element.checkVisibility(),
        );
        const met = new Set();
        const queue = [document.querySelector(start)];
        while (queue.length > 0) {
          const from = queue.pop();
          if (met.has(from)) continue;
          met.add(from);
          for (const key of [
            "ArrowUp",
            "ArrowDown",
            "ArrowLeft",
            "ArrowRight",
          ]) {
            from.focus();
            from.dispatchEvent(
              new KeyboardEvent("keydown", {
                key,
                bubbles: true,
                cancelable: true,
              }),
            );
            queue.push(document.activeElement);
          }
        }
        return {
          wanted: wanted.length,
          missed: wanted
            .filter((element) => !met.has(element))
            .map((element) => element.outerHTML.slice(0, 160)),
        };
      },
      [start, selector],
    );
  const { wanted, missed } = await reach(
    '[data-testid="nav-downloads"]',
    '[data-remote-region="rail"] :is(a[href], button:not([disabled])), header :is(a[href], button:not([disabled]), input)',
  );
  assert.equal(wanted, 8);
  assert.deepEqual(missed, []);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a remote keeps to an open dialog, and Back closes it onto its opener", async () => {
  const { page, context, errors } = await open();
  const limit = page.getByTestId("tv-speed-limit");
  await limit.focus();
  await page.keyboard.press("Enter");
  const dialog = page.getByRole("dialog");
  await dialog.waitFor();
  await page.waitForFunction(
    focusInside('[role="dialog"]').fn,
    '[role="dialog"]',
  );
  for (const key of [
    "ArrowUp",
    "ArrowLeft",
    "ArrowUp",
    "ArrowRight",
    "ArrowDown",
    "ArrowDown",
    "ArrowDown",
    "ArrowDown",
  ]) {
    await page.keyboard.press(key);
    assert.equal(await focusedIn(page, '[role="dialog"]'), true, key);
  }
  const before = await page.evaluate(() => history.length);
  await page.goBack();
  await dialog.waitFor({ state: "detached" });
  await page.waitForFunction(isFocused("tv-speed-limit").fn, "tv-speed-limit");
  assert.equal(
    await page.evaluate(() => location.pathname),
    "/tests/browser/android.html",
  );
  assert.ok((await page.evaluate(() => history.length)) <= before);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a remote reaches the rows inside the scrolling list", async () => {
  const { page, context, errors } = await open();
  await page.getByText("Fixture Release 1 1080p").waitFor();
  await page.getByTestId("queue-tab-all").focus();
  for (let step = 0; step < 6; step++) {
    if (await focusedIn(page, '[data-testid^="queue-row"], [role="row"]'))
      break;
    await page.keyboard.press("ArrowDown");
  }
  const row = await page.evaluate(() => document.activeElement.textContent);
  assert.match(row, /Fixture Release 1/);
  assert.deepEqual(errors, []);
  await context.close();
});

test("focus stays near a row the queue drops", async () => {
  const { page, context, errors } = await open();
  const row = page.getByTestId("queue-row-2").getByRole("button");
  await row.focus();
  await page.evaluate(() => window.androidFixture.removeJob(2));
  await row.waitFor({ state: "detached" });
  await page.waitForFunction(
    () =>
      document.activeElement !== document.body &&
      document.activeElement !== null,
  );
  const top = await page.evaluate(
    () => document.activeElement.getBoundingClientRect().top,
  );
  assert.ok(top > 150, `focus went to ${await focused(page)}, not the top`);
  assert.deepEqual(errors, []);
  await context.close();
});

test("focus follows a row the queue moves", async () => {
  const { page, context, errors } = await open();
  const row = page.getByTestId("queue-row-2");
  await row.getByRole("button").focus();
  await page.evaluate(() => window.androidFixture.pauseJob(2));
  await page.waitForFunction(
    () =>
      document.activeElement
        ?.closest('[data-testid="queue-row-2"]')
        ?.textContent.includes("Paused") === true,
  );
  assert.deepEqual(errors, []);
  await context.close();
});

test("focus goes to a control nearby while its own is disabled, and comes back", async () => {
  const { page, context, errors } = await open();
  const limit = page.getByTestId("tv-speed-limit");
  await limit.focus();
  await limit.evaluate((button) => {
    button.disabled = true;
  });
  // It goes on at once, with no key pressed, to one that can be used.
  await page.waitForFunction(
    (limit) =>
      document.activeElement !== limit &&
      document.activeElement.matches("button, a[href], input, [tabindex]"),
    await limit.elementHandle(),
  );
  await limit.evaluate((button) => {
    button.disabled = false;
  });
  await page.waitForFunction(
    () =>
      document.activeElement?.getAttribute("data-testid") === "tv-speed-limit",
  );
  assert.deepEqual(errors, []);
  await context.close();
});

test("focus moves on when a control is disabled and then taken away", async () => {
  const { page, context, errors } = await open();
  const limit = page.getByTestId("tv-speed-limit");
  await limit.focus();
  await limit.evaluate((button) => {
    button.disabled = true;
  });
  // It goes on at once, with no key pressed, to one that can be used.
  await page.waitForFunction(
    (limit) =>
      document.activeElement !== limit &&
      document.activeElement.matches("button, a[href], input, [tabindex]"),
    await limit.elementHandle(),
  );
  await limit.evaluate((button) => button.remove());
  await page.waitForFunction(
    () =>
      document.activeElement !== document.body &&
      document.activeElement?.isConnected,
  );
  assert.deepEqual(errors, []);
  await context.close();
});

test("a file the page makes goes to the app in parts, each after the last answer", async () => {
  const { page, context, errors } = await open({ form: "phone" });
  await page.evaluate(async () => {
    const { saveBlobAsDownload } = await import("/src/lib/download.ts");
    const bytes = Uint8Array.from({ length: 400_000 }, (_, at) => at % 251);
    window.saving = saveBlobAsDownload(
      new Blob([bytes], { type: "text/csv" }),
      "list.csv",
    ).then(
      () => "saved",
      (error) => error.message,
    );
  });
  for (const [index, size] of [196608, 196608, 6784].entries()) {
    await postedCount(page, "save", index + 1);
    const parts = await posted(page, "save");
    assert.equal(parts.length, index + 1);
    const part = parts[index];
    assert.equal(part.name, index === 0 ? "list.csv" : undefined);
    assert.equal(part.mime, index === 0 ? "text/csv" : undefined);
    assert.equal(part.last, index === 2);
    const bytes = Buffer.from(part.base64, "base64");
    assert.equal(bytes.length, size);
    assert.equal(bytes[0], (index * 196608) % 251);
    await deliver(page, { type: "saved", id: part.id, ok: true, message: "" });
  }
  assert.equal(await page.evaluate(() => window.saving), "saved");
  // The app's reason reaches the page, and nothing more is sent.
  await page.evaluate(async () => {
    const { saveBlobAsDownload } = await import("/src/lib/download.ts");
    window.saving = saveBlobAsDownload(new Blob(["x"]), "x.txt").then(
      () => "saved",
      (error) => error.message,
    );
  });
  await postedCount(page, "save", 4);
  const { id } = (await posted(page, "save"))[3];
  await deliver(page, { type: "saved", id, ok: false, message: "No room" });
  assert.equal(await page.evaluate(() => window.saving), "No room");
  assert.deepEqual(errors, []);
  await context.close();
});

test("a downloaded file to open goes to the app by its path, and the app's refusal comes back", async () => {
  const { page, context, errors } = await open({ form: "phone" });
  const ask = (path) =>
    page.evaluate(async (path) => {
      const { openWithAndroid } = await import("/src/lib/android-bridge.ts");
      window.opening = openWithAndroid(path).then(
        () => "opened",
        (error) => error.message,
      );
    }, path);
  const film = '/storage/emulated/0/Android/media/app/complete/A "b" é.mkv';
  await ask(film);
  await postedCount(page, "openFile", 1);
  const [first] = await posted(page, "openFile");
  assert.equal(first.path, film);
  await deliver(page, {
    type: "opened",
    id: first.id,
    ok: true,
    message: "",
  });
  assert.equal(await page.evaluate(() => window.opening), "opened");
  await ask("/gone.mkv");
  await postedCount(page, "openFile", 2);
  const second = (await posted(page, "openFile"))[1];
  assert.notEqual(second.id, first.id);
  await deliver(page, {
    type: "opened",
    id: second.id,
    ok: false,
    message: "No app",
  });
  assert.equal(await page.evaluate(() => window.opening), "No app");
  assert.deepEqual(errors, []);
  await context.close();
});

test("a press with nothing focused only brings focus back", async () => {
  const { page, context, errors } = await open();
  const limit = page.getByTestId("tv-speed-limit");
  await limit.focus();
  await page.evaluate(() => document.activeElement.blur());
  await page.keyboard.press("Enter");
  assert.equal(await focused(page), "tv-speed-limit");
  assert.equal(await page.getByRole("dialog").count(), 0);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a remote moves on from a number field without changing it", async () => {
  const { page, context, errors } = await open();
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/general"),
  );
  const retries = page.getByLabel("Article retries");
  await retries.waitFor();
  await retries.focus();
  const value = await retries.inputValue();
  await page.keyboard.press("ArrowDown");
  await page.waitForFunction(
    () =>
      document.activeElement?.getAttribute("aria-label") !== "Article retries",
  );
  assert.equal(await retries.inputValue(), value);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a remote goes down the whole of a settings page, past what is out of sight", async () => {
  const { page, context, errors } = await open();
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/general"),
  );
  await page.getByLabel("Article retries").waitFor();
  await page.locator("main button:enabled").first().focus();
  await page.evaluate(() => {
    window.walked = [];
    document.addEventListener("focusin", (event) =>
      window.walked.push(event.target.getAttribute("aria-label")),
    );
  });
  const at = () =>
    page.evaluate(() =>
      [...document.querySelectorAll("*")].indexOf(document.activeElement),
    );
  let before;
  do {
    before = await at();
    await page.keyboard.press("ArrowDown");
  } while ((await at()) !== before);
  const walked = await page.evaluate(() => window.walked);
  for (const label of [
    "Language",
    "Article retries",
    "Working directory",
    "History retention (days)",
  ])
    assert.ok(walked.includes(label), `${label}: ${walked.join(", ")}`);
  assert.ok(walked.includes("Completed directory"), walked.join(", "));
  assert.deepEqual(errors, []);
  await context.close();
});

test("a remote goes down the queue's lines to the last", async () => {
  const { page, context, errors } = await open();
  await page.getByTestId("queue-row-1").getByRole("button").focus();
  for (let line = 2; line <= 6; line++) {
    await page.keyboard.press("ArrowDown");
    assert.equal(
      await focusedIn(page, `[data-testid="queue-row-${line}"]`),
      true,
      `line ${line}`,
    );
  }
  assert.deepEqual(errors, []);
  await context.close();
});

test("a remote passes over a path field without opening the picker", async () => {
  const { page, context, errors } = await open();
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/general"),
  );
  const field = page.getByLabel("Working directory");
  await field.waitFor();
  await field.focus();
  await page.keyboard.press("ArrowDown");
  await page.waitForFunction(
    () =>
      document.activeElement?.getAttribute("aria-label") !==
      "Working directory",
  );
  assert.equal(await page.getByRole("dialog").count(), 0);
  assert.deepEqual(errors, []);
  await context.close();
});

test("the focus ring is heavier in the TV app than in a browser", async () => {
  const ring = async (form) => {
    const { page, context } = await open({ form });
    const tab = page.getByTestId("queue-tab-all");
    await tab.waitFor();
    await page.keyboard.press("Tab");
    await tab.focus();
    const width = await tab.evaluate((element) =>
      element.matches(":focus-visible")
        ? getComputedStyle(element).outlineWidth
        : "none",
    );
    await context.close();
    return width;
  };
  assert.equal(await ring("tv"), "3px");
  assert.equal(await ring(null), "2px");
});

test("a setup code in the address fills the form and leaves the address", async () => {
  const { page, context, errors } = await open({
    form: "phone",
    query: "screen=setup",
    hash: "#setup-code=ABCD-2345",
  });
  const field = page.locator("#setup-code");
  await page.getByRole("button", { name: "Finish setup" }).waitFor();
  assert.equal(await page.evaluate(() => location.hash), "");
  // The app handed it over, so it is not shown until the form is turned down.
  assert.equal(await field.count(), 0);
  await page.getByLabel("Username", { exact: true }).fill("operator");
  await page.getByLabel("Password", { exact: true }).fill("test-only");
  await page.getByLabel("Confirm password", { exact: true }).fill("test-only");
  await page.getByRole("button", { name: "Finish setup" }).click();
  await field.waitFor();
  assert.equal(await field.inputValue(), "ABCD-2345");
  // The app pins the address itself; the page says nothing of how.
  assert.equal(await page.getByText("WEAVER_HTTP_BIND_ADDRESS").count(), 0);
  // The code is gone from history too: no entry was added that holds it.
  const plain = await open({ form: "phone", query: "screen=setup" });
  await plain.page.locator("#setup-code").waitFor();
  assert.equal(
    await page.evaluate(() => history.length),
    await plain.page.evaluate(() => history.length),
  );
  assert.equal(await plain.page.locator("#setup-code").inputValue(), "");
  await plain.context.close();
  assert.deepEqual(errors, []);
  await context.close();
});

test("a phone's queue card is its name, its figures on one line, its bar, and the pause button", async () => {
  const { page, context, errors } = await open({
    form: "phone",
    viewport: { width: 360, height: 800 },
  });
  const row = page.getByTestId("queue-row-1");
  await row.waitFor();
  const layout = await row.evaluate((row) => {
    const box = (element) => {
      const { top, bottom, left, right } = element.getBoundingClientRect();
      return { top, bottom, left, right };
    };
    const find = (selector) => box(row.querySelector(selector));
    return {
      row: box(row),
      name: find("[data-testid=queue-entry-name]"),
      pause: find("[data-testid=queue-entry-pause]"),
      bar: find(".wv-meter"),
      status: find("[data-testid^=queue-entry-status]"),
      size: box(
        [...row.querySelectorAll("span")].find(
          (element) =>
            element.checkVisibility() &&
            /^[\d.]+ [KMGT]B/.test(element.textContent.trim()),
        ),
      ),
    };
  });
  const middle = ({ top, bottom }) => (top + bottom) / 2;
  const within = (inner, outer) =>
    middle(inner) > outer.top && middle(inner) < outer.bottom;
  assert.ok(layout.pause.left >= layout.name.right);
  assert.ok(layout.pause.right <= layout.row.right);
  assert.ok(layout.status.top >= layout.name.bottom);
  assert.ok(layout.bar.top >= layout.status.bottom);
  assert.ok(within(layout.size, layout.status), "the figures are one line");
  assert.ok(layout.size.right <= layout.pause.left);
  assert.deepEqual(errors, []);
  await context.close();
});

test("on a phone the bottom bar and More reach every screen, and a deeper screen has Back instead", async () => {
  const { page, context, errors } = await open({
    form: "phone",
    viewport: { width: 412, height: 892 },
  });
  const bar = page.getByTestId("bottom-nav");
  await bar.waitFor();
  for (const [screen, path] of [
    ["history", /\/history$/],
    ["monitoring", /\/monitoring/],
    ["more", /\/more$/],
    ["downloads", /\/android\.html$/],
  ]) {
    await page.getByTestId(`bottom-nav-${screen}`).tap();
    await page.waitForURL(path);
    await page
      .getByTestId(`bottom-nav-${screen}`)
      .and(page.locator('[aria-current="page"]'))
      .waitFor();
  }

  await page.getByTestId("bottom-nav-more").tap();
  await page.waitForURL(/\/more$/);
  await page.getByTestId("more-general").waitFor();
  const links = await page
    .locator('[data-testid^="more-"]:not([data-testid="more-search"])')
    .evaluateAll((links) => links.map((link) => link.dataset.testid));
  assert.ok(links.includes("more-general"), `settings listed: ${links}`);
  const tools = ["nav-systemInfo", "nav-logs", "nav-inspectFile"];
  for (const id of [...links, ...tools]) {
    await page.getByTestId(id).tap();
    await page.waitForURL((url) => !url.pathname.endsWith("/more"));
    // A screen under More is a deeper one: Back, and no bottom bar.
    await page.getByTestId("shell-back").waitFor();
    assert.equal(await bar.count(), 0, `${id} kept the bottom bar`);
    await page.getByTestId("shell-back").tap();
    await page.waitForURL(/\/more$/);
    await bar.waitFor();
  }
  assert.deepEqual(errors, []);
  await context.close();
});

test("the touch variant and the touch hook agree: phones and tablets, never a fine pointer or the TV app", async () => {
  for (const [form, viewport, touch, expected] of [
    ["phone", { width: 412, height: 892 }, true, true],
    ["phone", { width: 892, height: 412 }, true, true],
    ["phone", { width: 1280, height: 800 }, true, true],
    ["phone", { width: 800, height: 1280 }, true, true],
    [null, { width: 1280, height: 800 }, true, true],
    [null, { width: 1280, height: 800 }, false, false],
    [null, { width: 768, height: 1024 }, false, false],
    [null, { width: 412, height: 892 }, false, true],
    ["tv", { width: 1280, height: 800 }, true, false],
    ["tv", { width: 960, height: 540 }, false, false],
  ]) {
    const { page, context, errors } = await open({ form, viewport, touch });
    const probe = page.getByTestId("touch-probe");
    await probe.waitFor({ state: "attached" });
    const seen = await probe.evaluate((element) => ({
      hook: element.dataset.touch === "true",
      css: getComputedStyle(element).display === "none",
    }));
    const where = `${form} ${viewport.width}x${viewport.height} touch=${touch}`;
    assert.equal(seen.hook, expected, `hook at ${where}`);
    assert.equal(seen.css, expected, `variant at ${where}`);
    assert.deepEqual(errors, []);
    await context.close();
  }
});

test("on a phone a group of settings is a list of its own, and its screens go Back to it", async () => {
  const { page, context, errors } = await open({
    form: "phone",
    viewport: { width: 412, height: 892 },
  });
  await page.getByTestId("bottom-nav-more").tap();
  await page.getByTestId("more-networking").tap();
  await page.waitForURL(/\/more\/networking$/);
  const list = page.getByRole("navigation", { name: "Networking" });
  await list.waitFor();
  const panels = await list
    .locator('[data-testid^="more-"]')
    .evaluateAll((links) => links.map((link) => link.dataset.testid));
  assert.ok(
    panels.includes("more-networking/overview") &&
      panels.includes("more-networking/dns"),
    `networking listed: ${panels}`,
  );
  await page.getByTestId("more-networking/dns").tap();
  await page.waitForURL(/\/settings\/networking\/dns$/);
  await page.getByTestId("shell-back").tap();
  await page.waitForURL(/\/more\/networking$/);
  await page.getByTestId("shell-back").tap();
  await page.waitForURL(/\/more$/);
  await page.getByTestId("more-scripts").tap();
  await page.waitForURL(/\/more\/scripts$/);
  await page.getByTestId("more-scripts/list").waitFor();
  assert.deepEqual(errors, []);
  await context.close();
});

test("a server that offers no scripts shows none of their settings or actions", async () => {
  const { page, context, errors } = await open({
    form: "phone",
    query: "scripts=off",
    viewport: { width: 412, height: 892 },
  });
  await page.getByTestId("bottom-nav-more").tap();
  await page.getByTestId("more-networking").waitFor();
  assert.equal(await page.getByTestId("more-scripts").count(), 0);
  // A saved address of a script panel is one no panel answers.
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/scripts/list"),
  );
  await page.getByText("No such settings panel").waitFor();
  await page.evaluate(() => window.androidFixture.navigate("/history"));
  await page
    .getByTestId("history-row-901")
    .getByRole("checkbox")
    .press("Space");
  await page.getByRole("button", { name: "More actions" }).click();
  const sheet = page.getByRole("dialog", { name: "1 selected" });
  await sheet.getByRole("button", { name: "Reprocess" }).waitFor();
  assert.equal(
    await sheet.getByRole("button", { name: "Re-run scripts" }).count(),
    0,
  );
  assert.deepEqual(errors, []);
  await context.close();
});

test("on a phone pressing and holding a card selects it, and taps then pick more", async () => {
  const { page, context, errors } = await open({
    form: "phone",
    viewport: { width: 412, height: 892 },
  });
  const card = (id) => page.getByTestId(`queue-row-${id}`);
  const box = (id) => card(id).getByRole("checkbox");
  const checked = (id) =>
    box(id).and(page.locator('[aria-checked="true"]')).waitFor();
  await card(2).waitFor();
  // Before a hold the box is there for the keyboard only.
  assert.ok(
    (await box(2).locator("xpath=..").boundingBox()).width <= 1,
    "the box shows",
  );

  // Held until it selects, then let go: the download stays closed.
  const name = await card(2).getByTestId("queue-entry-name").boundingBox();
  const pause = await card(2)
    .getByRole("button", { name: /^Pause / })
    .boundingBox();
  await page.mouse.move(name.x + 4, name.y + name.height / 2);
  await page.mouse.down();
  await checked(2);
  await page.mouse.up();
  assert.ok(!page.url().includes("/jobs/"), "the hold opened the download");
  await page
    .getByRole("heading", { name: "1 selected", exact: true })
    .waitFor();

  // The box takes the pause button's place, and the name does not move.
  assert.equal(
    await card(2)
      .getByRole("button", { name: /^Pause / })
      .count(),
    0,
    "a selecting card keeps its pause button",
  );
  const picked = await box(2).boundingBox();
  const centre = (rect) => [rect.x + rect.width / 2, rect.y + rect.height / 2];
  const [boxX, boxY] = centre(picked);
  const [pauseX, pauseY] = centre(pause);
  assert.ok(
    Math.abs(boxX - pauseX) <= 2 && Math.abs(boxY - pauseY) <= 2,
    `the box sits at ${boxX},${boxY}, the pause button sat at ${pauseX},${pauseY}`,
  );
  assert.deepEqual(
    await card(2).getByTestId("queue-entry-name").boundingBox(),
    name,
    "the name moved when selection started",
  );

  // While selecting, a tap picks rather than opens.
  await card(3).getByTestId("queue-entry-name").tap();
  await checked(3);
  await page
    .getByRole("heading", { name: "2 selected", exact: true })
    .waitFor();
  assert.ok(!page.url().includes("/jobs/"), "the tap opened the download");

  // The box is reachable from the keyboard as well.
  await box(4).focus();
  await page.keyboard.press("Space");
  await checked(4);
  await page
    .getByRole("heading", { name: "3 selected", exact: true })
    .waitFor();
  assert.deepEqual(errors, []);
  await context.close();
});

test("on a phone the selection count is never cut, and a repeated report shows again", async () => {
  const { page, context, errors } = await open({
    form: "phone",
    viewport: { width: 320, height: 700 },
  });
  const card = (id) => page.getByTestId(`queue-row-${id}`);
  await card(2).waitFor();
  const name = await card(2).getByTestId("queue-entry-name").boundingBox();
  await page.mouse.move(name.x + 4, name.y + name.height / 2);
  await page.mouse.down();
  await card(2)
    .getByRole("checkbox")
    .and(page.locator('[aria-checked="true"]'))
    .waitFor();
  await page.mouse.up();
  await card(3).getByTestId("queue-entry-name").tap();

  // Too narrow for the words: the number alone, with the words as its name.
  const heading = page.getByRole("heading", {
    name: "2 selected",
    exact: true,
  });
  await heading.waitFor();
  assert.equal((await heading.innerText()).trim(), "2");
  await page.setViewportSize({ width: 412, height: 700 });
  await heading.getByText("2 selected", { exact: true }).waitFor();

  // The fixture refuses the pause; the same refusal twice is two reports.
  const snackbar = page.getByTestId("shell-snackbar");
  const pause = page.getByRole("button", { name: "Pause", exact: true });
  await pause.click();
  await snackbar.waitFor();
  const first = await snackbar.innerText();
  await snackbar.getByRole("button", { name: "Close" }).click();
  await snackbar.waitFor({ state: "detached" });
  await pause.click();
  await snackbar.waitFor();
  assert.equal(await snackbar.innerText(), first);
  assert.deepEqual(errors, []);
  await context.close();
});

/**
 * The visible controls on the page that a finger cannot hit: under 44px tall,
 * counting the band a small control takes taps from. A name inside a queue
 * card is reached by tapping the card, and a field by its frame, so those are
 * what is measured.
 */
const smallTargets = (page) =>
  page.evaluate(() => {
    const controls = document.querySelectorAll(
      'button, a[href], select, input:not([type="hidden"]):not([type="file"]), [role="switch"], [role="radio"], [role="tab"], [role="menuitem"], [role="checkbox"]',
    );
    const small = [];
    for (const control of controls) {
      if (control.closest(".sr-only")) continue;
      // A field's frame takes the tap, not only the text inside it.
      const target =
        control.closest(
          '[data-testid^="queue-row-"], [data-testid^="history-row-"]',
        ) ??
        (control.tagName === "INPUT" ? control.closest("label") : null) ??
        control;
      const rect = target.getBoundingClientRect();
      if (rect.width === 0 || rect.height === 0) continue;
      if (getComputedStyle(target).visibility === "hidden") continue;
      const band = getComputedStyle(target, "::after");
      const reach =
        band.content !== "none" && band.position === "absolute"
          ? -Math.min(0, parseFloat(band.top) || 0) -
            Math.min(0, parseFloat(band.bottom) || 0)
          : 0;
      if (rect.height + reach < 43.5)
        small.push(
          `${Math.round(rect.height + reach)}px ${control.dataset.testid ?? ""} "${(control.getAttribute("aria-label") ?? control.textContent ?? "").trim().slice(0, 40)}"`,
        );
    }
    return small;
  });

test("on a phone every control on the main screens is at least 44px tall", async () => {
  const { page, context, errors } = await open({
    form: "phone",
    viewport: { width: 360, height: 740 },
  });
  const check = async (screen) =>
    assert.deepEqual(await smallTargets(page), [], `${screen}: too small`);
  const card = (id) => page.getByTestId(`queue-row-${id}`);
  await card(2).waitFor();
  await check("Downloads");

  await page.getByRole("button", { name: /^Sort by / }).click();
  await page.getByRole("menu").waitFor();
  await check("the sort menu");
  await page.keyboard.press("Escape");
  await page.getByRole("menu").waitFor({ state: "detached" });

  const name = await card(2).getByTestId("queue-entry-name").boundingBox();
  await page.mouse.move(name.x + 4, name.y + name.height / 2);
  await page.mouse.down();
  await card(2)
    .getByRole("checkbox")
    .and(page.locator('[aria-checked="true"]'))
    .waitFor();
  await page.mouse.up();
  await check("Downloads while selecting");
  await page.getByRole("button", { name: "Clear", exact: true }).click();
  await page.getByTestId("add-open").waitFor();

  await page.getByTestId("add-open").click();
  await page.getByTestId("dialog-add").waitFor();
  await check("the Add sheet");
  await page.keyboard.press("Escape");
  await page.getByTestId("dialog-add").waitFor({ state: "detached" });

  await page.getByTestId("bottom-nav-history").tap();
  await page.getByTestId("history-row-902").waitFor();
  await check("History");
  const entry = await page.getByTestId("history-row-902").boundingBox();
  await page.mouse.move(entry.x + 20, entry.y + 20);
  await page.mouse.down();
  await page
    .getByTestId("history-row-902")
    .getByRole("checkbox")
    .and(page.locator('[aria-checked="true"]'))
    .waitFor();
  await page.mouse.up();
  await check("History while selecting");
  await page.getByRole("button", { name: "More actions" }).click();
  await page.getByRole("dialog", { name: "1 selected" }).waitFor();
  await check("the History selection sheet");
  // An action in the sheet runs, and the sheet closes behind it.
  await page
    .getByRole("dialog", { name: "1 selected" })
    .getByRole("button", { name: "Select every entry on this page" })
    .click();
  await page.getByRole("dialog").waitFor({ state: "detached" });
  await page
    .getByTestId("history-row-901")
    .getByRole("checkbox")
    .and(page.locator('[aria-checked="true"]'))
    .waitFor();
  await page.getByRole("button", { name: "Clear", exact: true }).click();

  await page.getByTestId("bottom-nav-monitoring").tap();
  await page
    .getByRole("img", { name: "Download speed over the last minute" })
    .waitFor();
  await check("Monitoring");
  const dashboard = async (id, ready, screen) => {
    await page.getByTestId(`monitoring-tab-${id}`).click();
    await page
      .getByTestId(`monitoring-tab-${id}`)
      .and(page.locator('[aria-pressed="true"]'))
      .waitFor();
    await ready.waitFor();
    await check(screen);
  };
  await dashboard(
    "providers",
    page.getByText("Average speed per day", { exact: true }),
    "Monitoring providers",
  );
  await dashboard(
    "integrity",
    page.getByTestId("integrity-no-repairs"),
    "Monitoring integrity",
  );
  await dashboard(
    "engine",
    page.getByTestId("monitoring-providers"),
    "the pipeline dashboard",
  );

  await page.getByTestId("bottom-nav-more").tap();
  await page.getByTestId("more-general").waitFor();
  await check("More");

  await page.evaluate(() => window.androidFixture.navigate("/settings"));
  await page.getByTestId("shell-back").waitFor();
  await check("Settings");
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/general"),
  );
  await page.getByTestId("field-row-maxRetries").waitFor();
  await check("General settings");
  await page.getByTestId("field-row-maxRetries").click();
  await page.getByRole("dialog", { name: "Article retries" }).waitFor();
  await check("a settings sheet");
  assert.deepEqual(errors, []);
  await context.close();
});

test("a phone held sideways keeps two whole rows of Downloads in view", async () => {
  const { page, context, errors } = await open({
    form: "phone",
    viewport: { width: 800, height: 360 },
  });
  // Sideways a phone is wide enough for the touch layout's rail and cards.
  const second = page.getByRole("checkbox", {
    name: "Select Fixture Release 2 1080p",
  });
  await second.waitFor();
  const [list, rows] = await page.evaluate(() => {
    const first = document.querySelector(
      '[aria-label="Select Fixture Release 1 1080p"]',
    );
    const scroller = first.closest(".overflow-y-auto").getBoundingClientRect();
    const whole = ["1", "2"].map((n) => {
      const box = document
        .querySelector(`[aria-label="Select Fixture Release ${n} 1080p"]`)
        .closest("[data-testid]")
        .getBoundingClientRect();
      return [box.top, box.bottom];
    });
    return [[scroller.top, scroller.bottom], whole];
  });
  for (const [top, bottom] of rows) {
    assert.ok(
      top >= list[0] && bottom <= list[1],
      `a row at ${top}-${bottom} is cut by the list at ${list[0]}-${list[1]}`,
    );
  }
  // As cards, one page of jobs draws no pager, as on a phone held upright.
  assert.equal(
    await page.getByTestId("pagination-page-size-option-50").count(),
    0,
  );
  assert.deepEqual(errors, []);
  await context.close();
});

/** Walks the first-run setup to its provider step, skipping what comes before. */
async function toProvider(page) {
  await page.getByTestId("first-run-interests-continue").click();
  await page.getByTestId("first-run-import-skip").click();
  await page.getByTestId("first-run-network-skip").click();
}

test("on a TV a field reached with the arrows calls up the keyboard only on OK", async () => {
  const { page, context, errors } = await open({ query: "screen=first-run" });
  await toProvider(page);
  const host = page.getByLabel("Host");
  await host.waitFor();
  await page.keyboard.press("ArrowRight");
  const port = page.getByLabel("Port", { exact: true });
  await page.waitForFunction(
    () => document.activeElement?.getAttribute("aria-label") === "Port",
  );
  const readOnly = (field) => field.evaluate((element) => element.readOnly);
  assert.equal(await readOnly(port), true);
  await page.keyboard.press("Enter");
  // OK makes the field one to type in and keeps focus there.
  assert.equal(await readOnly(port), false);
  assert.equal(
    await page.evaluate(() =>
      document.activeElement?.getAttribute("aria-label"),
    ),
    "Port",
  );
  await page.keyboard.press("ArrowLeft");
  await page.waitForFunction(
    () => document.activeElement?.getAttribute("aria-label") === "Host",
  );
  // Only the field that has focus is held.
  assert.equal(await readOnly(port), false);
  assert.equal(await readOnly(host), true);
  assert.deepEqual(errors, []);
  await context.close();
});

test("the TLS switch keeps a port that was typed and swaps only the defaults", async () => {
  const { page, context, errors } = await open({
    form: null,
    query: "screen=first-run",
  });
  await toProvider(page);
  const port = page.getByLabel("Port", { exact: true });
  const tls = page.getByRole("switch", { name: "Encrypted connection (TLS)" });
  await port.waitFor();
  assert.equal(await port.inputValue(), "563");
  await tls.click();
  await page.waitForFunction(
    () => document.querySelector('[aria-label="Port"]').value === "119",
  );
  await tls.click();
  await page.waitForFunction(
    () => document.querySelector('[aria-label="Port"]').value === "563",
  );
  await port.fill("11119");
  await tls.click();
  assert.equal(await tls.getAttribute("aria-checked"), "false");
  assert.equal(await port.inputValue(), "11119");
  assert.deepEqual(errors, []);
  await context.close();
});

test("the setup's scripts step saves on Continue, every interpreter at once, and nothing on Skip", async () => {
  const { page, context, errors } = await open({
    form: null,
    query: "screen=first-run",
  });
  const saves = () =>
    page.evaluate(() =>
      window.androidFixture.sent
        .filter((entry) => entry.name === "SetPostProcessingSettings")
        .map((entry) => entry.variables),
    );
  await toProvider(page);
  await page.getByRole("button", { name: "Skip", exact: true }).click();
  await page.getByTestId("first-run-trackers-skip").click();
  await page.getByRole("heading", { name: "Setup folders" }).waitFor();
  await page.getByRole("button", { name: "Continue" }).click();
  await page.getByTestId("first-run-torrent-import-skip").click();
  await page.getByRole("heading", { name: "Performance" }).waitFor();
  await page.getByRole("button", { name: "Continue" }).click();

  const powershell = page.getByTestId("field-first-run-powershellInterpreter");
  await powershell.fill("/opt/pwsh");
  await page.getByTestId("first-run-scripts-skip").click();
  await page.getByRole("button", { name: "Open Weaver" }).waitFor();
  assert.deepEqual(await saves(), []);

  await page.getByRole("button", { name: "Back" }).click();
  await powershell.fill("/opt/pwsh");
  await page.getByTestId("first-run-scripts-continue").click();
  await page.getByRole("button", { name: "Open Weaver" }).waitFor();
  assert.deepEqual(await saves(), [
    {
      input: {
        executionEnabled: false,
        concurrency: 32,
        terminationGraceSeconds: 10,
        pythonInterpreter: "/usr/bin/python3",
        powershellInterpreter: "/opt/pwsh",
        batchInterpreter: null,
        goInterpreter: null,
      },
    },
  ]);
  assert.deepEqual(errors, []);
  await context.close();
});
