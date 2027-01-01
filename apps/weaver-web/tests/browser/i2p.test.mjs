// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { dirname, join } from "node:path";
import { buildSchema, graphql } from "graphql";
import { createServer } from "vite";
import { nextEn } from "../../src/next/i18n/en.ts";
import { testIds } from "../../src/next/testids/settings.ts";

const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);
const { expect } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH
    ? join(dirname(process.env.PLAYWRIGHT_MODULE_PATH), "test.mjs")
    : "playwright/test"
);
const schema = buildSchema(
  await readFile(
    new URL("../../../../api/graphql/schema.graphql", import.meta.url),
    "utf8",
  ),
);

const BUILT_IN = {
  autoUpdate: false,
  autoUpdateOffered: true,
  builtInDisabled: false,
  builtInRelease: 2,
  release: 2,
  updateFailure: null,
  ownList: false,
};

async function open(t, state = {}) {
  const server = await createServer({
    cacheDir: "node_modules/.vite/browser-i2p",
    server: { host: "127.0.0.1", port: 0 },
  });
  t.after(() => server.close());
  await server.listen();
  const root = `http://127.0.0.1:${server.httpServer.address().port}`;
  const browser = await chromium.launch({
    headless: true,
    executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH,
  });
  t.after(() => browser.close());
  const page = await browser.newPage();
  const calls = [];
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  let list = { ...BUILT_IN, ...state };
  // What the router reports after a change; a test moves it on.
  const router = { changePending: false, reason: null, refuse: null };
  await page.route("**/*", (route) => {
    const req = route.request();
    const url = new URL(req.url());
    if (url.origin !== root) {
      errors.push("Unexpected network request");
      return route.abort();
    }
    if (url.pathname !== "/graphql") return route.continue();
    const { query, operationName, variables } = req.postDataJSON();
    calls.push({ operationName, variables });
    // Exercise production selection sets against the checked-in schema.
    // The lists themselves are covered by the daemon's tests.
    const reply = async (rootValue) => {
      const result = await graphql({
        schema,
        rootValue,
        source: query,
        operationName,
        variableValues: variables,
      });
      if (result.errors) errors.push(...result.errors.map((e) => e.message));
      return route.fulfill({ json: result });
    };
    switch (operationName) {
      case "I2pStarterList":
        return reply({ i2pStarterList: list });
      case "I2pStatus":
        return reply({
          i2pRouterStatus: {
            state: router.reason ? "BLOCKED" : "READY",
            reason: router.reason,
            supported: true,
            changePending: router.changePending,
            outboundOnly: false,
            sourceIssues: [],
            counters: null,
          },
        });
      case "SaveI2pListSettings":
        list = { ...list, ...variables.input };
        list = {
          ...list,
          release: list.builtInDisabled ? null : list.builtInRelease,
        };
        return reply({ saveI2pListSettings: true });
      case "SetI2pOwnList": {
        if (router.refuse)
          return route.fulfill({
            json: {
              errors: [
                {
                  message: "daemon words",
                  extensions: { code: "INVALID_INPUT", reason: router.refuse },
                },
              ],
            },
          });
        list = { ...list, ownList: true };
        return reply({ setI2pOwnList: true });
      }
      case "RemoveI2pOwnList":
        list = { ...list, ownList: false };
        return reply({ removeI2pOwnList: true });
      default:
        errors.push(`Unexpected operation ${operationName}`);
        return route.abort();
    }
  });
  await page.goto(root + "/tests/browser/i2p.html");
  const action = (name) => page.getByTestId(testIds.tableAction("i2p-" + name));
  const field = (name) => page.getByTestId(testIds.field("i2p-" + name));
  const empty = page.getByTestId(testIds.tableEmpty("i2p-sources"));
  await field("built-in-release").waitFor();
  return { page, action, field, empty, calls, router };
}

const file = (urls) => ({
  name: "own.json",
  mimeType: "application/json",
  buffer: Buffer.from(
    JSON.stringify({ version: 1, sources: urls, signers: [], names: [] }),
  ),
});

test("a fresh page shows the built-in list in use, with no action", async (t) => {
  const { action, field, empty, calls } = await open(t);
  await expect(field("built-in-release")).toHaveText("v2");
  await expect(field("updated-release")).toHaveCount(0);
  await expect(field("auto-update")).not.toBeChecked();
  await expect(field("enable-built-in")).toBeChecked();
  await expect(action("own-list-remove")).toHaveCount(0);
  await expect(empty).toHaveCount(0);
  assert.deepEqual(
    calls.map((c) => c.operationName),
    ["I2pStarterList"],
  );
});

test("an updated list shows its release beside the built-in one", async (t) => {
  const { field } = await open(t, { autoUpdate: true, release: 3 });
  await expect(field("built-in-release")).toHaveText("v2");
  await expect(field("updated-release")).toHaveText("v3");
  await expect(field("auto-update")).toBeChecked();
});

test("a failed update is told while updates are on", async (t) => {
  const { field } = await open(t, {
    autoUpdate: true,
    updateFailure: "SIGNATURE",
  });
  await expect(field("update-failure")).toHaveText(
    nextEn["next.i2p.fetch.signature"],
  );
});

test("an instance that never checks for releases offers no update", async (t) => {
  const { field } = await open(t, { autoUpdateOffered: false });
  await expect(field("enable-built-in")).toBeVisible();
  await expect(field("auto-update")).toHaveCount(0);
});

test("each setting is saved alone", async (t) => {
  const { field, empty, calls } = await open(t);
  await field("auto-update").click();
  await expect(field("auto-update")).toBeChecked();
  await expect(field("list-saved")).toBeVisible();
  await field("enable-built-in").click();
  await expect(field("enable-built-in")).not.toBeChecked();
  await expect(empty, "no list is in use").toBeVisible();
  await field("enable-built-in").click();
  await expect(field("enable-built-in")).toBeChecked();
  await expect(empty, "the built-in list is back in use").toHaveCount(0);
  // Secondary evidence: a setting left out stays as it is.
  assert.deepEqual(
    calls
      .filter((c) => c.operationName === "SaveI2pListSettings")
      .map((c) => c.variables.input),
    [
      { autoUpdate: true },
      { builtInDisabled: true },
      { builtInDisabled: false },
    ],
  );
});

test("the operator's file is enough on its own, and can be removed", async (t) => {
  const { page, action, field, empty, calls } = await open(t, {
    builtInDisabled: true,
    release: null,
  });
  await expect(empty).toBeVisible();
  const own = file(["https://own.invalid/"]);
  await field("own-list").setInputFiles(own);
  await expect(action("own-list-remove")).toBeVisible();
  await expect(empty).toHaveCount(0);
  // Secondary evidence: the file's exact text was sent.
  assert.equal(
    calls.find((c) => c.operationName === "SetI2pOwnList").variables.json,
    own.buffer.toString(),
  );
  await action("own-list-remove").click();
  await page
    .getByTestId(testIds.dialog("i2p-own-list-remove"))
    .getByTestId(testIds.confirmAccept)
    .click();
  await expect(action("own-list-remove")).toHaveCount(0);
  await expect(empty).toBeVisible();
});

test("a refused file is named by its fault and changes nothing", async (t) => {
  const { action, field, router } = await open(t);
  router.refuse = "I2P_LIST_SOURCE_INVALID";
  await field("own-list").setInputFiles(file(["http://plain.invalid/"]));
  await expect(field("list-error")).toHaveText(
    nextEn["next.i2p.listFault.source"],
  );
  await expect(action("own-list-remove")).toHaveCount(0);
});

test("a file that is not text is refused before it is sent", async (t) => {
  const { field, calls } = await open(t);
  await field("own-list").setInputFiles({
    name: "own.json",
    mimeType: "application/json",
    buffer: Buffer.from([255]),
  });
  await expect(field("list-error")).toHaveText(nextEn["next.i2p.invalid"]);
  assert.equal(
    calls.some((c) => c.operationName === "SetI2pOwnList"),
    false,
  );
});

async function changeWhilePending(t) {
  const opened = await open(t);
  const { field, calls, router } = opened;
  router.changePending = true;
  await field("own-list").setInputFiles(file(["https://own.invalid/"]));
  // The router has answered at least once that the change is still applying.
  await expect
    .poll(() => calls.filter((c) => c.operationName === "I2pStatus").length)
    .toBeGreaterThan(0);
  await expect(
    field("list-saved"),
    "nothing is saved while the router still applies the change",
  ).toHaveCount(0);
  return opened;
}

test("a changed list reads saved only once the router has applied it", async (t) => {
  const { page, field, router } = await changeWhilePending(t);
  router.changePending = false;
  await expect(page.getByTestId("i2p-settled")).toHaveText("1");
  await expect(
    field("list-saved"),
    "the applied change reads saved",
  ).toHaveCount(1);
});

test("a change that leaves the router blocked never reads saved", async (t) => {
  const { page, field, router } = await changeWhilePending(t);
  router.changePending = false;
  router.reason = "NEEDS_DNS";
  await expect(page.getByTestId("i2p-settled")).toHaveText("1");
  await expect(
    field("list-saved"),
    "a blocked change is not reported saved",
  ).toHaveCount(0);
});
