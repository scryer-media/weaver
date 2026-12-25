// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer } from "vite";
import { insetFaults } from "./tv-inset.mjs";
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);

// The TV app's SMB share screens, worked with the arrows, OK and Back alone.
let server, browser, baseUrl;
before(async () => {
  server = await createServer({
    cacheDir: "node_modules/.vite/browser-tv-shares",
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
  viewport = { width: 960, height: 540 },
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
    return url.origin === baseUrl &&
      !url.pathname.startsWith("/graphql") &&
      !url.pathname.startsWith("/api")
      ? route.continue()
      : route.abort();
  });
  await page.goto(
    `${baseUrl}/tests/browser/android.html${tv ? "" : "?browser"}`,
  );
  await page.waitForFunction(() => window.androidFixture?.navigate);
  await page.getByTestId("queue-row-1").waitFor();
  return { page, context, errors };
}

const go = (page, path) =>
  page.evaluate((path) => window.androidFixture.navigate(path), path);
const answer = (page, name, data) =>
  page.evaluate(
    ([name, data]) => window.androidFixture.answer(name, data),
    [name, data],
  );
const refuse = (page, name, code) =>
  page.evaluate(
    ([name, code]) => window.androidFixture.refuse(name, code),
    [name, code],
  );
const sent = (page, name) =>
  page.evaluate(
    (name) =>
      window.androidFixture.sent
        .filter((entry) => entry.name === name)
        .map((entry) => entry.variables),
    name,
  );
/** Waits for focus on a control by its test id, or by its text. */
const focusOn = (page, what) =>
  page.waitForFunction((what) => {
    const element = document.activeElement;
    return (
      element?.getAttribute("data-testid") === what ||
      (element?.tagName === "BUTTON" && element.textContent.trim() === what)
    );
  }, what);
/** Presses each key and waits for focus where it should then be. */
async function walk(page, steps) {
  for (const [key, where] of steps) {
    await page.keyboard.press(key);
    await focusOn(page, where);
  }
}
/** OK on the focused field, then what is typed, after what it already holds. */
async function type(page, field, text) {
  await focusOn(page, field);
  await page.keyboard.press("Enter");
  await page.waitForFunction(() => !document.activeElement.readOnly);
  const held = await page.getByTestId(field).inputValue();
  await page.keyboard.press("End");
  await page.keyboard.type(text);
  await page.waitForFunction(
    ([field, text]) =>
      document.querySelector(`[data-testid="${field}"]`).value === text,
    [field, held + text],
  );
}
const back = (page) => page.evaluate(() => history.back());

async function openShares(options) {
  const opened = await open(options);
  await go(opened.page, "/settings/shares");
  await focusOn(opened.page, "share-server-1");
  return opened;
}
/** On the screen of the first server found, signed in. */
async function signIn(page) {
  await page.keyboard.press("Enter");
  await type(page, "field-shareUsername", "media");
  await walk(page, [["ArrowDown", "field-sharePassword"]]);
  await type(page, "field-sharePassword", "typed");
  await walk(page, [["ArrowDown", "Sign in"]]);
  await page.keyboard.press("Enter");
}

test("the shares screen searches as it opens, and every control on it is an arrow away", async () => {
  const { page, context, errors } = await openShares();
  assert.equal((await sent(page, "FindSmbServers")).length, 1);
  const mark = page.getByText("Searching", { exact: true });
  await mark.waitFor();
  assert.equal(
    await page.getByTestId("row-shares-4").innerText(),
    "Tower media\ntower.lan · media",
  );
  await walk(page, [
    ["ArrowUp", "row-shares-4"],
    ["ArrowDown", "share-server-1"],
    ["ArrowDown", "share-server-2"],
    ["ArrowDown", "share-server-3"],
    ["ArrowDown", "Enter address"],
    ["ArrowRight", "Back"],
    ["ArrowLeft", "Enter address"],
    ["ArrowUp", "share-server-3"],
  ]);
  // The end of the search takes its mark away and leaves focus where it is.
  await page.evaluate(() => window.androidFixture.finishSmbSearch());
  await mark.waitFor({ state: "detached" });
  await focusOn(page, "share-server-3");
  // No share is asked about for being listed.
  assert.deepEqual(await sent(page, "TestSmbShare"), []);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a server found while the arrows are in use does not take focus", async () => {
  const { page, context, errors } = await open();
  await answer(page, "FindSmbServers", {
    findSmbServers: {
      state: "RUNNING",
      outcome: null,
      dropped: 0,
      servers: [],
    },
  });
  await answer(page, "SmbServerSearch", {
    smbServerSearch: {
      state: "RUNNING",
      outcome: null,
      dropped: 0,
      servers: [],
    },
  });
  await go(page, "/settings/shares");
  await focusOn(page, "row-shares-4");
  await walk(page, [["ArrowDown", "Enter address"]]);
  await page.evaluate(() =>
    window.androidFixture.answer("SmbServerSearch", {
      smbServerSearch: {
        state: "DONE",
        outcome: "OK",
        dropped: 0,
        servers: [
          {
            id: 1,
            addresses: ["192.0.2.20"],
            port: 445,
            name: "NAS",
            workgroup: null,
            domain: null,
            via: ["MDNS"],
          },
        ],
      },
    }),
  );
  await page.getByTestId("share-server-1").waitFor();
  await focusOn(page, "Enter address");
  await walk(page, [["ArrowUp", "share-server-1"]]);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a found server opens on its username, and no share is asked for before a sign-in", async () => {
  const { page, context, errors } = await openShares();
  await page.keyboard.press("Enter");
  await focusOn(page, "field-shareUsername");
  const screen = page.getByTestId("dialog-share");
  assert.equal(await screen.getAttribute("aria-label"), "NAS");
  assert.equal(
    await page.getByTestId("field-shareHost").inputValue(),
    "192.0.2.20",
  );
  assert.equal(await screen.getByRole("alert").count(), 0);
  assert.equal(await screen.getByText("Shares", { exact: true }).count(), 0);
  await walk(page, [
    ["ArrowRight", "field-shareDomain"],
    ["ArrowUp", "field-shareHost"],
    ["ArrowDown", "field-shareUsername"],
    ["ArrowDown", "field-sharePassword"],
    ["ArrowDown", "Sign in"],
  ]);
  // Without an account, Sign in goes to what it still needs.
  await page.keyboard.press("Enter");
  await focusOn(page, "field-shareUsername");
  assert.deepEqual(await sent(page, "SmbHostShares"), []);
  // Back returns one screen, to the server it was opened from.
  await back(page);
  await focusOn(page, "share-server-1");
  assert.equal(await screen.count(), 0);
  assert.ok(page.url().endsWith("/settings/shares"));
  assert.deepEqual(errors, []);
  await context.close();
});

test("a share picked after a sign-in is saved at once and has focus in the list", async () => {
  const { page, context, errors } = await openShares();
  await signIn(page);
  await focusOn(page, "share-listed-media");
  await page.getByText("Signed in", { exact: true }).waitFor();
  assert.deepEqual(await sent(page, "SmbHostShares"), [
    {
      input: {
        host: "192.0.2.20",
        port: 445,
        username: "media",
        domain: "",
        password: "typed",
      },
    },
  ]);
  await walk(page, [
    ["ArrowLeft", "field-shareHost"],
    ["ArrowRight", "share-listed-media"],
    ["ArrowDown", "share-listed-downloads"],
  ]);
  await page.keyboard.press("Enter");
  await focusOn(page, "row-shares-9");
  const input = {
    name: "NAS downloads",
    host: "192.0.2.20",
    port: 445,
    share: "downloads",
    username: "media",
    domain: "",
    password: "typed",
    requireEncryption: true,
    verifyUploads: true,
  };
  // It was tested as it was picked, and then saved the same.
  assert.deepEqual(await sent(page, "AddSmbShare"), [{ input }, { input }]);
  assert.deepEqual(await sent(page, "TestSmbShare"), [{ id: 9 }]);
  assert.deepEqual(await sent(page, "DeleteSmbShare"), [{ id: 9 }]);
  assert.equal(await page.getByTestId("dialog-share").count(), 0);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a picked share that fails its test is not saved until its answer has been on the screen", async () => {
  const { page, context, errors } = await openShares();
  const tested = (outcome) => ({
    testSmbShare: { outcome, freeBytes: null, totalBytes: null },
  });
  await answer(page, "TestSmbShare", tested("ENCRYPTION_UNAVAILABLE"));
  await signIn(page);
  await focusOn(page, "share-listed-media");
  await page.keyboard.press("Enter");
  // Its form opens with the answer, and the share is not kept meanwhile.
  await focusOn(page, "field-shareHost");
  const alert = page.getByRole("alert");
  await alert
    .getByText("The server does not offer encryption", { exact: false })
    .waitFor();
  assert.equal((await sent(page, "AddSmbShare")).length, 1);
  assert.deepEqual(await sent(page, "DeleteSmbShare"), [{ id: 9 }]);
  const encryption = page.getByTestId("field-shareRequireEncryption");
  assert.equal(await encryption.getAttribute("aria-checked"), "true");
  assert.deepEqual(await insetFaults(page), []);
  // Back is to the shares, on the one picked, which can be picked again.
  await back(page);
  await focusOn(page, "share-listed-media");
  await page.keyboard.press("Enter");
  await focusOn(page, "field-shareHost");
  await alert.waitFor();
  // Without encryption it is another share to test, and it passes.
  await answer(page, "TestSmbShare", tested("OK"));
  await encryption.focus();
  await page.keyboard.press("Enter");
  await alert.waitFor({ state: "detached" });
  await page.getByTestId("editor-save").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "row-shares-9");
  const added = await sent(page, "AddSmbShare");
  assert.deepEqual(
    added.map(({ input }) => input.requireEncryption),
    [true, true, false, false],
  );
  assert.equal((await sent(page, "DeleteSmbShare")).length, 3);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a share whose failed test has been seen is saved as it is", async () => {
  const { page, context, errors } = await openShares();
  await answer(page, "TestSmbShare", {
    testSmbShare: {
      outcome: "ENCRYPTION_UNAVAILABLE",
      freeBytes: null,
      totalBytes: null,
    },
  });
  await signIn(page);
  await focusOn(page, "share-listed-media");
  await page.keyboard.press("Enter");
  await focusOn(page, "field-shareHost");
  await page.getByRole("alert").waitFor();
  await page.getByTestId("editor-save").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "row-shares-9");
  assert.equal((await sent(page, "TestSmbShare")).length, 1);
  const added = await sent(page, "AddSmbShare");
  assert.equal(added.at(-1).input.requireEncryption, true);
  assert.deepEqual(errors, []);
  await context.close();
});

test("text sent to a field the arrows came to goes in whole, and OK is not needed first", async () => {
  const { page, context, errors } = await openShares();
  await page.keyboard.press("Enter");
  await focusOn(page, "field-shareUsername");
  const field = page.getByTestId("field-shareUsername");
  assert.equal(await field.evaluate((field) => field.readOnly), true);
  await page.keyboard.type("media user");
  assert.equal(await field.inputValue(), "media user");
  // The arrows leave it as before, and the next field waits as this one did.
  await walk(page, [["ArrowDown", "field-sharePassword"]]);
  assert.equal(
    await page
      .getByTestId("field-sharePassword")
      .evaluate((field) => field.readOnly),
    true,
  );
  assert.deepEqual(errors, []);
  await context.close();
});

test("a refused sign-in says so, returns to the password, and can be tried again", async () => {
  const { page, context, errors } = await openShares();
  await answer(page, "SmbHostShares", {
    smbHostShares: { outcome: "SIGN_IN_REFUSED", shares: [] },
  });
  await signIn(page);
  await focusOn(page, "field-sharePassword");
  const alert = page.getByRole("alert");
  assert.equal(await alert.innerText(), "Sign-in refused");
  await answer(page, "SmbHostShares", {
    smbHostShares: { outcome: "OK", shares: ["media"] },
  });
  await walk(page, [["ArrowDown", "Sign in"]]);
  await page.keyboard.press("Enter");
  await focusOn(page, "share-listed-media");
  assert.equal(await alert.count(), 0);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a pick the server refuses to save is told above the shares, which stay to be picked", async () => {
  const { page, context, errors } = await openShares();
  await refuse(page, "AddSmbShare", "NAME_TAKEN");
  await signIn(page);
  await focusOn(page, "share-listed-media");
  await page.keyboard.press("Enter");
  const alert = page.getByRole("alert");
  await alert.waitFor();
  await focusOn(page, "share-listed-media");
  const above = await alert.boundingBox();
  const first = await page.getByTestId("share-listed-media").boundingBox();
  assert.ok(above.y + above.height <= first.y, "the refusal is above the list");
  await answer(page, "AddSmbShare", { addSmbShare: { id: 9 } });
  await walk(page, [["ArrowDown", "share-listed-downloads"]]);
  await page.keyboard.press("Enter");
  await focusOn(page, "row-shares-9");
  assert.deepEqual(errors, []);
  await context.close();
});

test("an address is typed on the same screen, which takes its name from it", async () => {
  const { page, context, errors } = await openShares();
  await page.getByRole("button", { name: "Enter address" }).focus();
  await page.keyboard.press("Enter");
  await type(page, "field-shareHost", "nas.lan");
  assert.equal(
    await page.getByTestId("dialog-share").getAttribute("aria-label"),
    "nas.lan",
  );
  await back(page);
  await focusOn(page, "confirm-dismiss");
  await walk(page, [["ArrowLeft", "confirm-accept"]]);
  await page.keyboard.press("Enter");
  await focusOn(page, "Enter address");
  assert.deepEqual(errors, []);
  await context.close();
});

test("a typed address takes a port, and one that is no address is refused before anything is asked", async () => {
  const { page, context, errors } = await openShares();
  await page.getByRole("button", { name: "Enter address" }).focus();
  await page.keyboard.press("Enter");
  await type(page, "field-shareHost", "192.0.2.50:0");
  await walk(page, [["ArrowDown", "field-shareUsername"]]);
  await type(page, "field-shareUsername", "media");
  await walk(page, [["ArrowDown", "field-sharePassword"]]);
  await type(page, "field-sharePassword", "typed");
  await walk(page, [["ArrowDown", "Sign in"]]);
  await page.keyboard.press("Enter");
  // It says what is wrong and goes to the field it is wrong in.
  await focusOn(page, "field-shareHost");
  const alert = page.getByRole("alert");
  assert.equal(await alert.innerText(), "A port is 1 to 65535.");
  assert.equal(
    await page.getByTestId("field-shareHost").getAttribute("aria-invalid"),
    "true",
  );
  assert.deepEqual(await sent(page, "SmbHostShares"), []);
  await page.keyboard.press("Enter");
  await page.waitForFunction(() => !document.activeElement.readOnly);
  await page.keyboard.press("End");
  await page.keyboard.press("Backspace");
  await page.keyboard.type("1445");
  await alert.waitFor({ state: "detached" });
  await page.getByRole("button", { name: "Sign in" }).focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "share-listed-media");
  const [asked] = await sent(page, "SmbHostShares");
  assert.equal(asked.input.host, "192.0.2.50");
  assert.equal(asked.input.port, 1445);
  await page.keyboard.press("Enter");
  await focusOn(page, "row-shares-9");
  const [added] = await sent(page, "AddSmbShare");
  assert.equal(added.input.host, "192.0.2.50");
  assert.equal(added.input.port, 1445);
  // The list says the port, since it is not the usual one.
  assert.equal(
    await page.getByTestId("row-shares-9").innerText(),
    "192.0.2.50:1445 media\n192.0.2.50:1445 · media",
  );
  // The saved share's address opens as it was typed.
  await page.keyboard.press("Enter");
  await focusOn(page, "field-shareHost");
  assert.equal(
    await page.getByTestId("field-shareHost").inputValue(),
    "192.0.2.50:1445",
  );
  assert.equal(await page.getByTestId("field-sharePort").count(), 0);
  assert.deepEqual(errors, []);
  await context.close();
});

test("a server found on another port is listed and opened with it", async () => {
  const { page, context, errors } = await open();
  const search = {
    state: "DONE",
    outcome: "OK",
    dropped: 0,
    servers: [
      {
        id: 1,
        addresses: ["2001:db8::4"],
        port: 1445,
        name: "NAS",
        workgroup: null,
        domain: null,
        via: ["MDNS"],
      },
    ],
  };
  await answer(page, "FindSmbServers", { findSmbServers: search });
  await go(page, "/settings/shares");
  await focusOn(page, "share-server-1");
  assert.equal(
    await page.getByTestId("share-server-1").innerText(),
    "NAS\n[2001:db8::4]:1445",
  );
  await page.keyboard.press("Enter");
  await focusOn(page, "field-shareUsername");
  assert.equal(
    await page.getByTestId("field-shareHost").inputValue(),
    "[2001:db8::4]:1445",
  );
  assert.equal(
    await page.getByTestId("dialog-share").getAttribute("aria-label"),
    "NAS",
  );
  assert.deepEqual(errors, []);
  await context.close();
});

test("a saved share is tested, changed and removed with the arrows, and focus stays in the list", async () => {
  const { page, context, errors } = await openShares();
  await walk(page, [["ArrowUp", "row-shares-4"]]);
  await page.keyboard.press("Enter");
  await focusOn(page, "field-shareHost");
  await walk(page, [
    ["ArrowRight", "field-shareName"],
    ["ArrowDown", "field-shareShare"],
    ["ArrowDown", "field-shareRequireEncryption"],
    ["ArrowDown", "field-shareVerifyUploads"],
    ["ArrowDown", "editor-save"],
    ["ArrowRight", "share-test"],
  ]);
  await page.keyboard.press("Enter");
  await page.getByTestId("share-test-result").waitFor();
  assert.equal(
    await page.getByTestId("share-test-result").innerText(),
    "3.0 TB free of 8.0 TB",
  );
  // The result comes after the fields, and is brought into view above the bar.
  await page.waitForFunction(() => {
    const at = (id) =>
      document.querySelector(`[data-testid="${id}"]`).getBoundingClientRect();
    const result = at("share-test-result");
    return (
      result.top >= at("field-shareVerifyUploads").bottom &&
      result.bottom <= at("share-test").top
    );
  });
  await focusOn(page, "share-test");
  // A changed name is saved as typed, with the kept password left alone.
  await page.getByTestId("field-shareName").focus();
  await type(page, "field-shareName", " 2");
  await page.getByTestId("editor-save").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "row-shares-4");
  assert.deepEqual(await sent(page, "UpdateSmbShare"), [
    {
      id: 4,
      input: {
        name: "Tower media 2",
        host: "tower.lan",
        port: 445,
        share: "media",
        username: "weaver",
        domain: "",
        requireEncryption: true,
        verifyUploads: true,
      },
    },
  ]);
  await page.keyboard.press("Enter");
  await focusOn(page, "field-shareHost");
  // It is drawn as what removes a record is everywhere.
  const color = (id) =>
    page.getByTestId(id).evaluate((button) => getComputedStyle(button).color);
  const removes = page.getByTestId("editor-delete");
  assert.equal(await removes.locator("svg").count(), 1);
  const drawn = await color("editor-delete");
  await removes.focus();
  await page.keyboard.press("Enter");
  await walk(page, [["ArrowLeft", "confirm-accept"]]);
  assert.equal(drawn, await color("confirm-accept"));
  await page.keyboard.press("Enter");
  await page.getByTestId("row-shares-4").waitFor({ state: "detached" });
  assert.deepEqual(await sent(page, "DeleteSmbShare"), [{ id: 4 }]);
  await focusOn(page, "share-server-1");
  assert.deepEqual(errors, []);
  await context.close();
});

test("a share added on another device is listed while the page is open", async () => {
  const { page, context, errors } = await openShares();
  await page.getByTestId("row-shares-4").waitFor();
  await page.evaluate(() => window.androidFixture.shareAdded("Attic media"));
  await page.getByTestId("row-shares-12").waitFor();
  await focusOn(page, "share-server-1");
  assert.deepEqual(errors, []);
  await context.close();
});

test("a category is sent to this device or to one share, chosen with the arrows", async () => {
  const { page, context, errors } = await open();
  await page.evaluate(() => window.androidFixture.setTorrents("on"));
  await go(page, "/settings/categories");
  await page.getByTestId("row-categories-7").waitFor();
  await page.getByTestId("row-categories-7").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "row-shareDest-4");
  const share = page.getByTestId("row-shareDest-4");
  assert.equal(await share.getAttribute("aria-checked"), "true");
  assert.equal(await share.innerText(), "Tower media\ntower.lan · media");
  await walk(page, [["ArrowDown", "field-shareFolder"]]);
  // Its folder is one on the share, told from the folder on this device.
  assert.equal(
    await page.getByTestId("field-shareFolder").getAttribute("aria-label"),
    "Tower media · Folder",
  );
  await walk(page, [
    ["ArrowUp", "row-shareDest-4"],
    ["ArrowUp", "row-shareDest-device"],
    ["ArrowUp", "field-name"],
    ["ArrowDown", "row-shareDest-device"],
  ]);
  await page.keyboard.press("Enter");
  await page.getByTestId("field-shareFolder").waitFor({ state: "detached" });
  await focusOn(page, "row-shareDest-device");
  // The category's other settings follow on the same screen, edge to edge.
  assert.deepEqual(await insetFaults(page), []);
  await walk(page, [
    ["ArrowDown", "row-shareDest-4"],
    ["ArrowDown", "field-destDir"],
    ["ArrowDown", "field-aliases"],
    ["ArrowDown", "field-torrentRoute"],
    ["ArrowDown", "field-unpack-option-inherit"],
    ["ArrowDown", "field-contentLayout"],
    ["ArrowDown", "field-incompleteChoice"],
    ["ArrowDown", "field-categorySeeding-ratioGoal-option-OFF"],
    ["ArrowDown", "field-categorySeeding-seedTimeGoalMinutes-option-INHERIT"],
    ["ArrowDown", "field-categorySeeding-inactiveGoalMinutes-option-INHERIT"],
    ["ArrowDown", "field-categorySeeding-mode-option-ANY"],
    ["ArrowDown", "field-categorySeeding-action"],
    ["ArrowDown", "Unlimited"],
    ["ArrowDown", "editor-save"],
  ]);
  await page.keyboard.press("Enter");
  await page.getByTestId("dialog-category").waitFor({ state: "detached" });
  assert.deepEqual(await sent(page, "UpdateCategory"), [
    {
      id: 7,
      input: { name: "tv", destDir: null, aliases: "series", shareDest: null },
    },
  ]);
  assert.deepEqual(errors, []);
  await context.close();
});

test("Back leaves the shares screen for the page before it, by the button and by the key", async () => {
  const { page, context, errors } = await openShares();
  await page.getByRole("button", { name: "Back", exact: true }).focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("queue-row-1").waitFor();
  await go(page, "/settings/shares");
  await focusOn(page, "share-server-1");
  await back(page);
  await page.getByTestId("queue-row-1").waitFor();
  assert.deepEqual(errors, []);
  await context.close();
});

test("any other browser keeps the table, its editor and its pickers", async () => {
  const { page, context, errors } = await open({
    tv: false,
    viewport: { width: 1280, height: 800 },
  });
  await go(page, "/settings/shares");
  await page.getByTestId("row-shares-4").click();
  const editor = page.getByTestId("dialog-share");
  await editor.waitFor();
  assert.deepEqual(await sent(page, "FindSmbServers"), []);
  await page.getByTestId("share-find-servers").click();
  await page.getByTestId("share-server-2").click();
  assert.equal(
    await page.getByTestId("field-shareHost").inputValue(),
    "192.0.2.31",
  );
  await page.getByTestId("field-shareRequireEncryption").click();
  await page.getByTestId("field-sharePassword").fill("typed");
  await page.getByTestId("share-choose").click();
  await page.getByTestId("share-listed-public").click();
  assert.equal(
    await page.getByTestId("field-shareShare").inputValue(),
    "public",
  );
  // One field takes the address with its port, and says when it is none.
  assert.equal(await page.getByTestId("field-sharePort").count(), 0);
  await page.getByTestId("field-shareHost").fill("nas lan:1445");
  await page.getByTestId("editor-save").click();
  await editor.getByText("Enter a valid host and port.").waitFor();
  assert.deepEqual(await sent(page, "UpdateSmbShare"), []);
  await page.getByTestId("field-shareHost").fill("nas.lan:1445");
  await page.getByTestId("editor-save").click();
  await editor.waitFor({ state: "detached" });
  const [change] = await sent(page, "UpdateSmbShare");
  assert.equal(change.input.share, "public");
  assert.equal(change.input.host, "nas.lan");
  assert.equal(change.input.port, 1445);
  await go(page, "/settings/categories");
  await page.getByTestId("row-categories-7").click();
  await page.getByTestId("dialog-category").waitFor();
  await page.getByTestId("field-shareDest").waitFor();
  await page.getByText("Tower media · Folder", { exact: true }).waitFor();
  assert.equal(
    await page.getByRole("radiogroup", { name: "Send to" }).count(),
    0,
  );
  assert.deepEqual(errors, []);
  await context.close();
});

test("a full-screen form that was edited is left only after it is asked about", async () => {
  const { page, context, errors } = await open();
  await go(page, "/settings/categories");
  await page.getByTestId("row-categories-7").waitFor();
  await page.getByTestId("row-categories-7").focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "row-shareDest-4");
  const form = page.getByTestId("dialog-category");
  await walk(page, [["ArrowUp", "row-shareDest-device"]]);
  await page.keyboard.press("Enter");
  await page.getByTestId("field-shareFolder").waitFor({ state: "detached" });
  // The remote's Back and the screen's own are the same way out.
  await back(page);
  await focusOn(page, "confirm-dismiss");
  await page.keyboard.press("Enter");
  await focusOn(page, "row-shareDest-device");
  await form.getByRole("button", { name: "Back", exact: true }).focus();
  await page.keyboard.press("Enter");
  await focusOn(page, "confirm-dismiss");
  await walk(page, [["ArrowLeft", "confirm-accept"]]);
  await page.keyboard.press("Enter");
  await form.waitFor({ state: "detached" });
  assert.deepEqual(await sent(page, "UpdateCategory"), []);
  // As it was, one press leaves it.
  await focusOn(page, "row-categories-7");
  await page.keyboard.press("Enter");
  await focusOn(page, "row-shareDest-4");
  await back(page);
  await form.waitFor({ state: "detached" });
  assert.deepEqual(errors, []);
  await context.close();
});

test("a share being added in any other browser can be picked from its server, and requires encryption", async () => {
  const { page, context, errors } = await open({
    tv: false,
    viewport: { width: 1280, height: 800 },
  });
  await go(page, "/settings/shares");
  await page.getByTestId("add-shares").click();
  const editor = page.getByTestId("dialog-share");
  await editor.waitFor();
  await page.getByTestId("field-shareName").fill("Attic");
  await page.getByTestId("field-shareHost").fill("nas.lan");
  await page.getByTestId("field-shareUsername").fill("media");
  await page.getByTestId("field-sharePassword").fill("typed");
  const encryption = page.getByTestId("field-shareRequireEncryption");
  const choose = page.getByTestId("share-choose");
  assert.equal(await encryption.getAttribute("aria-checked"), "true");
  assert.equal(await choose.isDisabled(), false);
  // The one picked requires encryption, whatever the form held before it.
  await encryption.click();
  assert.equal(await encryption.getAttribute("aria-checked"), "false");
  await choose.click();
  await page.getByTestId("share-listed-public").click();
  assert.equal(
    await page.getByTestId("field-shareShare").inputValue(),
    "public",
  );
  assert.equal(await encryption.getAttribute("aria-checked"), "true");
  assert.equal(await page.getByTestId("field-shareName").inputValue(), "Attic");
  assert.deepEqual(
    (await sent(page, "SmbHostShares")).map(({ input }) => input.host),
    ["nas.lan"],
  );
  assert.deepEqual(errors, []);
  await context.close();
});

test("a share being added in any other browser can be tested before it is saved", async () => {
  const { page, context, errors } = await open({
    tv: false,
    viewport: { width: 1280, height: 800 },
  });
  await go(page, "/settings/shares");
  await page.getByTestId("add-shares").click();
  const editor = page.getByTestId("dialog-share");
  await editor.waitFor();
  // Its connection is held to encryption until that is switched off.
  assert.equal(
    await page
      .getByTestId("field-shareRequireEncryption")
      .getAttribute("aria-checked"),
    "true",
  );
  const test = page.getByTestId("share-test");
  assert.equal(await test.isDisabled(), true);
  await page.getByTestId("field-shareName").fill("Attic");
  await page.getByTestId("field-shareHost").fill("nas.lan");
  await page.getByTestId("field-shareUsername").fill("media");
  await page.getByTestId("field-sharePassword").fill("typed");
  await page.getByTestId("field-shareShare").fill("public");
  assert.equal(await test.isDisabled(), false);
  await answer(page, "TestSmbShare", {
    testSmbShare: {
      outcome: "SIGN_IN_REFUSED",
      freeBytes: null,
      totalBytes: null,
    },
  });
  await test.click();
  const result = page.getByTestId("share-test-result");
  await result.waitFor();
  assert.equal(await result.getAttribute("data-outcome"), "SIGN_IN_REFUSED");
  // The server had it for the test alone, and the form is still open.
  assert.deepEqual(await sent(page, "DeleteSmbShare"), [{ id: 9 }]);
  assert.equal(await page.getByTestId("row-shares-9").count(), 0);
  assert.equal(
    await page.getByTestId("field-sharePassword").inputValue(),
    "typed",
  );
  // An edit takes the answer away, and a save tests before it closes the form.
  await answer(page, "TestSmbShare", {
    testSmbShare: { outcome: "OK", freeBytes: null, totalBytes: null },
  });
  await page.getByTestId("field-sharePassword").fill("typed again");
  await result.waitFor({ state: "detached" });
  await page.getByTestId("editor-save").click();
  await editor.waitFor({ state: "detached" });
  await page.getByTestId("row-shares-9").waitFor();
  assert.equal((await sent(page, "TestSmbShare")).length, 2);
  assert.equal((await sent(page, "DeleteSmbShare")).length, 2);
  assert.deepEqual(errors, []);
  await context.close();
});
