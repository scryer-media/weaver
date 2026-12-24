// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { createHash } from "node:crypto";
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
const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");
const schema = buildSchema(
  await readFile(
    new URL("../../../../api/graphql/schema.graphql", import.meta.url),
    "utf8",
  ),
);

async function open(t, dns) {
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
  const destination = Buffer.alloc(391, 7);
  destination.set([5, 0, 4, 0, 7, 0, 0], 384);
  const proposal = {
    version: 1,
    sources: ["https://seed.invalid/"],
    names: [
      { name: "TEST.i2p", addressBase64: destination.toString("base64") },
    ],
    signers: [
      {
        name: "fixture",
        modulusBase64: Buffer.alloc(512, 129).toString("base64"),
      },
    ],
  };
  let saved = { sources: [], signers: [], su3Sha256: null };
  // What the router reports after a change; a test moves it on.
  const router = { changePending: false, reason: null };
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
    // Verification and storage are covered separately by the daemon tests.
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
    if (operationName === "I2pBootstrap") return reply({ i2pBootstrap: saved });
    if (operationName === "I2pStatus")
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
    if (operationName === "ProposedI2pList")
      return reply({ proposedI2pList: JSON.stringify(proposal) });
    if (operationName === "I2pSignedList")
      return reply({ i2pSignedList: null });
    const doc = JSON.parse(variables.json);
    const view = {
      version: doc.version,
      sources: doc.sources,
      names: doc.names.map(({ name }) => name.toLowerCase()),
      // The saved table holds an edit of each name the list carries.
      nameChanges: doc.names.map(({ name }) => ({
        name: name.toLowerCase(),
        change: "KEPT_EDITED",
      })),
      signers: doc.signers.map(({ name, modulusBase64 }) => ({
        name,
        fingerprintSha256: digest(Buffer.from(modulusBase64, "base64")),
      })),
      sha256: digest(variables.json),
      su3Sha256: doc.su3Base64
        ? digest(Buffer.from(doc.su3Base64, "base64"))
        : null,
    };
    if (operationName === "PreviewI2pList")
      return reply({ previewI2pList: view });
    assert.equal(operationName, "AcceptI2pList");
    assert.equal(variables.sha256, view.sha256);
    assert.equal(variables.trusted, true);
    saved = view;
    return reply({ acceptI2pList: true });
  });
  await page.goto(root + "/tests/browser/i2p.html" + (dns ? "?dns" : ""));
  const action = (name) => page.getByTestId(testIds.tableAction("i2p-" + name));
  const field = (name) => page.getByTestId(testIds.field("i2p-" + name));
  await page.getByTestId(testIds.tableEmpty("i2p-sources")).waitFor();
  assert.deepEqual(calls.map((c) => c.operationName).sort(), [
    "I2pBootstrap",
    "I2pSignedList",
  ]);
  await action("proposed-list").click();
  // The proposed list shows its one source.
  await page.getByTestId(testIds.row("i2p-proposal-sources", "1")).waitFor();
  await field("trust").click();
  await action("edit-sources").click();
  return { page, action, field, calls, proposal, router };
}

test("a changed proposal requires a fresh review before replacing trust", async (t) => {
  const { page, action, field, calls, proposal } = await open(t, true);
  await field("https-sources").fill(
    "https://other.invalid/\nhttps://second.invalid/",
  );
  await action("preview-edits").click();
  // The preview now lists both edited sources.
  await page.getByTestId(testIds.row("i2p-proposal-sources", "2")).waitFor();
  await expect(
    action("accept"),
    "a new source set needs fresh consent",
  ).toBeDisabled();
  assert.equal(
    calls.some((c) => c.operationName === "AcceptI2pList"),
    false,
  );
  await field("trust").click();
  await action("accept").click();
  await action("sources").waitFor();
  // Secondary evidence: editing the sources preserved all destination bindings.
  const accepted = calls.find((c) => c.operationName === "AcceptI2pList");
  assert.deepEqual(JSON.parse(accepted.variables.json).names, proposal.names);
  assert.deepEqual(
    JSON.parse(accepted.variables.json).signers,
    proposal.signers,
  );
  assert.deepEqual(JSON.parse(accepted.variables.json).sources, [
    "https://other.invalid/",
    "https://second.invalid/",
  ]);
});

test("a local SU3 replaces HTTPS and can be accepted without DNS", async (t) => {
  const { action, field, calls } = await open(t, false);
  const buffer = Buffer.from([0, 1, 2, 255]);
  await field("su3").setInputFiles({
    name: "file.su3",
    mimeType: "application/octet-stream",
    buffer,
  });
  await action("edit-sources").waitFor();
  await field("trust").click();
  await action("accept").click();
  await action("sources").waitFor();
  // Secondary evidence: the exact bytes replaced every remote source.
  const accepted = calls.find((c) => c.operationName === "AcceptI2pList");
  const doc = JSON.parse(accepted.variables.json);
  assert.equal(doc.su3Base64, buffer.toString("base64"));
  assert.deepEqual(doc.sources, []);
});

async function acceptWhilePending(t) {
  const { page, action, field, calls, router } = await open(t, true);
  await field("https-sources").fill("https://other.invalid/");
  await action("preview-edits").click();
  await action("edit-sources").waitFor();
  await field("trust").click();
  router.changePending = true;
  await action("accept").click();
  await action("sources").waitFor();
  // The router has answered at least once that the change is still applying.
  await expect
    .poll(() => calls.filter((c) => c.operationName === "I2pStatus").length)
    .toBeGreaterThan(0);
  await expect(
    page.getByRole("status").filter({ hasText: "Saved" }),
    "nothing is saved while the router still applies the change",
  ).toHaveCount(0);
  return { page, router };
}

test("an accepted list reads saved only once the router has applied it", async (t) => {
  const { page, router } = await acceptWhilePending(t);
  router.changePending = false;
  await expect(page.getByTestId("i2p-settled")).toHaveText("1");
  await expect(
    page.getByRole("status").filter({ hasText: "Saved" }),
    "the applied change reads saved",
  ).toHaveCount(1);
});

test("a change that leaves the router blocked never reads saved", async (t) => {
  const { page, router } = await acceptWhilePending(t);
  router.changePending = false;
  router.reason = "STORAGE";
  await expect(page.getByTestId("i2p-settled")).toHaveText("1");
  await expect(
    page.getByRole("status").filter({ hasText: "Saved" }),
    "a blocked change is not reported saved",
  ).toHaveCount(0);
});

test("a reviewed list shows its labels, counts and values only", async (t) => {
  const { page } = await open(t, true);
  // One source and one name: the case that once carried notes.
  const block = page
    .getByTestId(testIds.row("i2p-proposal-sources", "1"))
    .locator("xpath=../..");
  const lines = await block.locator("xpath=./p").allInnerTexts();
  assert.deepEqual(lines, [
    "HTTPS · 1",
    `${nextEn["next.i2p.signers"]} · 1`,
    `${nextEn["next.i2p.names"]} · 1`,
  ]);
});

test("a reviewed list says which names stay the operator's", async (t) => {
  const { page } = await open(t, true);
  // The reply is executed against the schema, so the label shows only
  // when the review selects the field.
  await expect(
    page.getByTestId(testIds.row("i2p-proposal-names", "test.i2p")),
  ).toContainText(`test.i2p · ${nextEn["next.i2p.nameKeptEdited"]}`);
});
