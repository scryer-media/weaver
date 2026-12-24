// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer } from "vite";
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);

// Devices and apps in the TV app, worked with the arrows, OK and Back alone,
// and the page another device pairs on.
let server, browser, baseUrl;
before(async () => {
  server = await createServer({
    cacheDir: "node_modules/.vite/browser-devices",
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
  tv = true,
  query = "",
  hash = "",
  viewport = { width: 1280, height: 720 },
  api = {},
} = {}) {
  const context = await browser.newContext({
    viewport,
    userAgent: tv ? `${WEBVIEW} WeaverAndroid/1 (tv)` : WEBVIEW,
  });
  const page = await context.newPage();
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  // Nothing leaves the page: not the daemon, not any other host.
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    // The page's address, and so its API's, follows what the router opens.
    const answer = Object.entries(api).find(([path]) =>
      url.pathname.endsWith(path),
    )?.[1];
    if (answer) return route.fulfill(answer(route.request()));
    return url.origin === baseUrl &&
      !url.pathname.startsWith("/graphql") &&
      !url.pathname.startsWith("/api")
      ? route.continue()
      : route.abort();
  });
  await page.goto(
    `${baseUrl}/tests/browser/android.html?${tv ? "" : "browser&"}${query}${hash}`,
  );
  return { page, context, errors };
}
async function openDevices(query) {
  const opened = await open({ query: `device&${query}` });
  await opened.page.getByTestId("queue-row-1").waitFor();
  await opened.page.evaluate(() =>
    window.androidFixture.navigate("/settings/devices"),
  );
  await focusOn(opened.page, "devices-allow");
  return opened;
}
const sentCount = (page, name, count) =>
  page.waitForFunction(
    ([name, count]) =>
      window.androidFixture.sent.filter((entry) => entry.name === name)
        .length >= count,
    [name, count],
  );
const sent = (page, name) =>
  page.evaluate(
    (name) =>
      window.androidFixture.sent
        .filter((entry) => entry.name === name)
        .map((entry) => entry.variables),
    name,
  );
const focusOn = (page, what) =>
  page.waitForFunction((what) => {
    const element = document.activeElement;
    return (
      element?.getAttribute("data-testid") === what ||
      (element?.tagName === "BUTTON" && element.textContent.trim() === what)
    );
  }, what);
async function walk(page, steps) {
  for (const [key, where] of steps) {
    await page.keyboard.press(key);
    await focusOn(page, where);
  }
}

test("the screen shows the address and the code, and every control is an arrow away", async () => {
  const { page, context, errors } = await openDevices(
    "allowed&lan=192.168.1.52",
  );
  const code = page.getByTestId("devices-code");
  await code.waitFor();
  assert.equal(await code.getAttribute("aria-label"), "K7P-2XQ");
  assert.equal(
    await page.getByTestId("devices-address").innerText(),
    `http://192.168.1.52:${new URL(baseUrl).port}`,
  );
  await page.getByTestId("devices-qr").waitFor();
  // The time left runs under the code and ends where it does.
  const end = (box) => Math.round(box.x + box.width);
  assert.equal(
    end(await page.getByRole("progressbar").boundingBox()),
    end(await code.locator("span").last().boundingBox()),
  );
  assert.match(
    await page.getByTestId("devices-device-7").innerText(),
    /^Android phone\n\d{2}:\d{2}$/,
  );
  // The day is in front of the time for any day but today.
  assert.match(
    await page.getByTestId("devices-device-8").innerText(),
    /^Mac\n.*\D \d{2}:\d{2}$/,
  );
  assert.equal(
    await page.getByTestId("devices-app-3").innerText(),
    "Scryer\nApp · Control",
  );
  if (process.env.DEVICES_SHOT)
    await page.screenshot({ path: `${process.env.DEVICES_SHOT}-open.png` });
  await walk(page, [
    ["ArrowDown", "devices-device-7"],
    ["ArrowDown", "devices-device-8"],
    ["ArrowDown", "devices-app-3"],
    ["ArrowDown", "devices-remove"],
    ["ArrowRight", "Back"],
    ["ArrowLeft", "devices-remove"],
  ]);
  // Back leaves, and leaving takes the code away.
  assert.equal((await sent(page, "ClosePairing")).length, 0);
  await walk(page, [["ArrowRight", "Back"]]);
  await page.keyboard.press("Enter");
  await sentCount(page, "ClosePairing", 1);
  await code.waitFor({ state: "detached" });
  assert.deepEqual(errors, []);
  await context.close();
});

test("Remove acts on the row that was focused, a device or an app", async () => {
  const { page, context, errors } = await openDevices(
    "allowed&lan=192.168.1.52",
  );
  assert.equal(await page.getByTestId("devices-remove").isDisabled(), true);
  await walk(page, [["ArrowDown", "devices-device-7"]]);
  await walk(page, [["Enter", "devices-remove"]]);
  await page.keyboard.press("Enter");
  const dialog = page.getByTestId("dialog-device-remove");
  await dialog.waitFor();
  assert.match(await dialog.innerText(), /Android phone loses access/);
  await dialog.getByTestId("confirm-accept").click();
  await page.getByTestId("devices-device-7").waitFor({ state: "detached" });
  assert.deepEqual(await sent(page, "RemovePairedDevice"), [{ id: 7 }]);
  await focusOn(page, "devices-allow");

  await walk(page, [
    ["ArrowDown", "devices-device-8"],
    ["ArrowDown", "devices-app-3"],
    ["Enter", "devices-remove"],
  ]);
  await page.keyboard.press("Enter");
  await dialog.getByTestId("confirm-accept").click();
  await page.getByTestId("devices-app-3").waitFor({ state: "detached" });
  assert.deepEqual(await sent(page, "RevokeOauthApp"), [{ grantId: 3 }]);
  assert.deepEqual(errors, []);
  await context.close();
});

test("too many wrong codes show a pause, and a used code brings the new device in", async () => {
  const { page, context, errors } = await openDevices(
    "allowed&lan=192.168.1.52",
  );
  await page.getByTestId("devices-code").waitFor();
  await page.evaluate(() => {
    const { devices } = window.androidFixture;
    devices.paired = [
      { id: 9, platform: "IPHONE", lastSeenAt: Date.now() },
      ...devices.paired,
    ];
    devices.pairing = { ...devices.pairing, code: "ABC234" };
  });
  await page.getByTestId("devices-device-9").waitFor();
  assert.equal(
    await page.getByTestId("devices-code").getAttribute("aria-label"),
    "ABC-234",
  );
  await page.evaluate(() => {
    window.androidFixture.devices.pairing = {
      code: null,
      expiresAt: null,
      pausedUntil: Date.now() + 48_000,
    };
  });
  await page.getByText(/^Pairing paused · 0:\d\d$/).waitFor();
  if (process.env.DEVICES_SHOT)
    await page.screenshot({ path: `${process.env.DEVICES_SHOT}-paused.png` });
  assert.equal(await page.getByTestId("devices-code").count(), 0);
  assert.equal(await page.getByTestId("devices-qr").count(), 0);
  assert.equal(await page.getByTestId("devices-address").count(), 1);
  assert.deepEqual(errors, []);
  await context.close();
});

test("with no network, or not allowed, no code is asked for", async () => {
  const offline = await openDevices("allowed&lan=");
  await offline.page.getByText("No network", { exact: true }).waitFor();
  assert.deepEqual(await sent(offline.page, "OpenPairing"), []);
  // The network coming back brings the code.
  await offline.page.evaluate(() => {
    window.androidHost.lan = "192.168.1.52";
  });
  await offline.page.getByTestId("devices-code").waitFor();
  assert.deepEqual(offline.errors, []);
  await offline.context.close();

  const off = await openDevices("lan=192.168.1.52");
  await off.page.getByTestId("devices-device-7").waitFor();
  assert.equal(
    await off.page.getByTestId("devices-allow").getAttribute("aria-checked"),
    "false",
  );
  assert.deepEqual(await sent(off.page, "OpenPairing"), []);
  assert.equal(await off.page.getByTestId("devices-address").count(), 0);
  assert.deepEqual(off.errors, []);
  await off.context.close();
});

test("the switch is saved, then Weaver restarts", async () => {
  const restarts = [];
  const opened = await open({
    query: "device&lan=192.168.1.52",
    api: {
      "/api/system/restart": (request) => {
        restarts.push(request.method());
        return { status: 500, json: { error: "refused" } };
      },
    },
  });
  const { page, context, errors } = opened;
  await page.getByTestId("queue-row-1").waitFor();
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/devices"),
  );
  await focusOn(page, "devices-allow");
  await page.getByTestId("devices-device-7").waitFor();
  await page.keyboard.press("Enter");
  await page.getByText("Weaver did not restart.", { exact: false }).waitFor();
  assert.deepEqual(await sent(page, "SetOtherDevices"), [{ enabled: true }]);
  assert.deepEqual(restarts, ["POST"]);
  assert.deepEqual(errors, []);
  await context.close();
});

test("no other browser has the screen", async () => {
  const { page, context } = await open({ tv: false, query: "device" });
  await page.getByTestId("queue-row-1").waitFor();
  await page.evaluate(() =>
    window.androidFixture.navigate("/settings/devices"),
  );
  await page.getByText("No such settings panel").waitFor();
  assert.equal(await page.getByTestId("devices-allow").count(), 0);
  await context.close();
});

test("the app's window records the setup as skipped and never shows its steps", async () => {
  const { page, context, errors } = await open({
    query: "device&screen=first-run",
  });
  await page.getByTestId("fixture-app").waitFor({ state: "attached" });
  assert.deepEqual(await sent(page, "FinishFirstRunSetup"), [{}]);
  assert.deepEqual(await sent(page, "BeginFirstRunSetup"), []);
  assert.deepEqual(errors, []);
  await context.close();
});

test("the pair page takes the code from the address, and says what a refusal was", async () => {
  const bodies = [];
  let answer = { status: 401, json: { code: "PAIR_CODE_WRONG" } };
  const { page, context, errors } = await open({
    tv: false,
    query: "screen=pair&login",
    hash: "#pair=K7P2XQ",
    viewport: { width: 390, height: 844 },
    api: {
      "/api/pair": (request) => {
        bodies.push(request.postDataJSON());
        return answer;
      },
    },
  });
  const field = page.getByLabel("Code");
  await field.waitFor();
  assert.equal(await field.inputValue(), "K7P-2XQ");
  assert.equal(await page.evaluate(() => location.hash), "");
  assert.equal(await page.getByText(new URL(baseUrl).host).count(), 1);
  if (process.env.DEVICES_SHOT)
    await page.screenshot({ path: `${process.env.DEVICES_SHOT}-pair.png` });
  const problem = (kind) => page.locator(`[data-problem="${kind}"]`);
  const pair = page.getByTestId("pair-submit");
  await pair.click();
  await problem("wrong").waitFor();
  for (const [code, kind] of [
    ["PAIRING_CLOSED", "closed"],
    ["OTHER_DEVICES_OFF", "off"],
    ["PAIRED_DEVICES_FULL", "full"],
    ["INTERNAL", "failed"],
  ]) {
    answer = { status: 409, json: { code } };
    await pair.click();
    await problem(kind).waitFor();
  }
  answer = {
    status: 429,
    json: { code: "PAIRING_PAUSED", retryAfterSeconds: 48 },
  };
  await pair.click();
  await problem("paused").waitFor();
  assert.match(await problem("paused").innerText(), /^Pairing paused · 0:4\d$/);
  assert.equal(await pair.isDisabled(), true);
  assert.deepEqual(
    new Set(bodies.map((body) => body.code)),
    new Set(["K7P2XQ"]),
  );
  await page.getByTestId("pair-sign-in").click();
  await page.waitForFunction(() => window.androidFixture.signingIn === true);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a right code goes to the app, and a server with no login offers no sign-in", async () => {
  const { page, context } = await open({
    tv: false,
    query: "screen=pair",
    api: {
      "/api/pair": () => ({ status: 200, json: { ok: true } }),
      "/tests/browser/": () => ({
        status: 200,
        contentType: "text/html",
        body: "<title>app</title>",
      }),
    },
  });
  const field = page.getByLabel("Code");
  await field.waitFor();
  assert.equal(await page.getByTestId("pair-sign-in").count(), 0);
  assert.equal(await page.getByTestId("pair-submit").isDisabled(), true);
  await field.pressSequentially("k7p2xq");
  assert.equal(await field.inputValue(), "K7P-2XQ");
  await page.keyboard.press("Enter");
  await page.waitForFunction(() => document.title === "app");
  await context.close();
});

test("a browser that may pair opens the pair page, and its sign-in only where there is a login", async () => {
  const visit = async (status) => {
    const context = await browser.newContext({
      viewport: { width: 390, height: 844 },
    });
    const page = await context.newPage();
    page.setDefaultTimeout(0);
    await page.route("**/*", (route) => {
      const url = new URL(route.request().url());
      if (url.pathname === "/api/auth/status")
        return route.fulfill({ json: status });
      return url.origin === baseUrl &&
        !url.pathname.startsWith("/graphql") &&
        !url.pathname.startsWith("/api")
        ? route.continue()
        : route.abort();
    });
    await page.goto(`${baseUrl}/pair#pair=K7P2XQ`);
    const field = page.getByLabel("Code");
    await field.waitFor();
    assert.equal(await field.inputValue(), "K7P-2XQ");
    assert.equal(new URL(page.url()).hash, "");
    return { page, context };
  };
  const open = { authenticated: false, pairing: true };

  const noLogin = await visit({ ...open, enabled: false, setupRequired: true });
  assert.equal(await noLogin.page.getByTestId("pair-sign-in").count(), 0);
  await noLogin.context.close();

  const login = await visit({ ...open, enabled: true, passwordLogin: true });
  await login.page.getByTestId("pair-sign-in").click();
  await login.page.locator('input[type="password"]').waitFor();
  assert.equal(await login.page.getByTestId("pair-submit").count(), 0);
  await login.context.close();
});
