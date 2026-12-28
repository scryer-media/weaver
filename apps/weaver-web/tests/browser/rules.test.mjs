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
    cacheDir: "node_modules/.vite/browser-rules",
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
async function open(query = "") {
  const page = await browser.newPage({
    viewport: { width: 1600, height: 1000 },
  });
  page.setDefaultTimeout(0);
  page.on("pageerror", (error) => console.error(error));
  await page.route("**/*", (route) =>
    new URL(route.request().url()).origin === baseUrl
      ? route.continue()
      : route.abort(),
  );
  await page.goto(`${baseUrl}/tests/browser/rules.html${query}`);
  return page;
}
const status = (page, text) =>
  page.getByRole("contentinfo").getByText(text, { exact: true });
const action = (scope, name) =>
  scope.getByRole("button", { name, exact: true });
/** What the page asked the server under one operation name. */
const sent = (page, name) =>
  page.evaluate(
    (wanted) =>
      window.rulesFixture.requests
        .filter((request) => request.name === wanted)
        .map((request) => request.variables),
    name,
  );
const address = (page) => page.evaluate(() => window.rulesFixture.address);
const save = (page) => page.locator("#save").click();
const mode = (page, name) => page.getByRole("radio", { name, exact: true });

test("a rule made from a template is saved in dry run, tried, and enabled once its matches are confirmed", async () => {
  const page = await open();
  try {
    await action(page, "Templates").click();
    await page
      .getByRole("menuitem", { name: "Tag private torrents", exact: true })
      .click();
    const name = page.getByRole("textbox", { name: "Name", exact: true });
    assert.equal(await name.inputValue(), "Tag private torrents");
    const limit = page.getByRole("spinbutton", {
      name: "Actions per run",
      exact: true,
    });
    assert.equal(await limit.inputValue(), "50");

    await name.fill("Private");
    await save(page);
    await action(page, "Revisions").waitFor();
    assert.equal(await address(page), "/settings/rules?rule=3");
    const [created] = (await sent(page, "CreateRule")).map(
      (variables) => variables.input,
    );
    assert.equal(created.name, "Private");
    assert.equal(created.maxActionsPerRun, 50);
    assert.equal(created.graceSeconds, 0);
    assert.deepEqual(created.source.model.outputs, [
      { name: "ADD_TAGS", value: "", values: ["private"] },
    ]);
    assert.equal(
      await mode(page, "Dry run").getAttribute("aria-checked"),
      "true",
    );

    await page.getByRole("textbox", { name: "Download ID" }).fill("1");
    await action(page, "Try").click();
    await page
      .getByTestId("row-rule-try-ADD_TAG-private")
      .getByText("Add tag", { exact: true })
      .waitFor();
    await page.getByRole("textbox", { name: "Download ID" }).fill("9");
    await action(page, "Try").click();
    await page.getByText("No such download", { exact: true }).waitFor();

    await mode(page, "On").click();
    const dialog = page.getByRole("dialog");
    const matches = dialog.getByTestId(/rule-enable-matches/);
    await matches.waitFor();
    assert.equal(await matches.textContent(), "5");
    // The matches move between the counts and the confirmation.
    await page.evaluate(() => window.rulesFixture.setMatches(3, 8));
    await action(dialog, "Turn on").click();
    await dialog
      .getByText("The number of matches changed from 5 to 8.", { exact: true })
      .waitFor();
    assert.equal(await matches.textContent(), "8");
    await action(dialog, "Turn on").click();
    await dialog.waitFor({ state: "detached" });
    assert.equal(await mode(page, "On").getAttribute("aria-checked"), "true");
    assert.deepEqual(
      (await sent(page, "ConfirmEnableRule")).map(({ revision, matches }) => [
        revision,
        matches,
      ]),
      [
        [1, 5],
        [1, 8],
      ],
    );

    await action(page, "Rules").click();
    await page
      .getByTestId("row-rules-3")
      .getByText("Private", { exact: true })
      .waitFor();
    assert.equal(await address(page), "/settings/rules");
  } finally {
    await page.close();
  }
});

test("a refused save marks what is wrong where it is, and keeps the edits", async () => {
  const page = await open("?rule=2");
  try {
    const editor = page.getByRole("textbox", { name: "Rego", exact: true });
    await editor.waitFor();
    // Written as text, so there is no form to go to.
    await page
      .getByTestId(/rule-no-form/)
      .getByText("Written as Rego", { exact: true })
      .waitFor();
    assert.ok(await action(page, "Builder").isDisabled());

    await editor.fill("package rule\n\nbroken\n");
    await save(page);
    await status(page, "The rule has errors.").waitFor();
    await page.getByText("unexpected word").waitFor();
    assert.match(await editor.innerText(), /broken/);
    assert.ok(await page.locator("#save").isEnabled());

    await editor.fill("package rule\n\npause if input.subject.private\n\n");
    await save(page);
    await page.locator("#save[disabled]").waitFor();
    assert.equal(await page.getByText("unexpected word").count(), 0);
    // An enabled rule that is edited goes back to dry run.
    await page.getByText("Edited", { exact: true }).waitFor();
    assert.deepEqual(
      (await sent(page, "SaveRule")).map((save) => save.expectedRevision),
      [2, 2],
    );
  } finally {
    await page.close();
  }
});

test("a rule saved elsewhere is not overwritten, and can be loaded again", async () => {
  const page = await open("?rule=1");
  try {
    await action(page, "Add condition").waitFor();
    await page.evaluate(() => window.rulesFixture.saveElsewhere(1));
    await page.getByRole("radio", { name: "Any condition" }).click();
    await save(page);
    await action(page, "Reload").click();
    await page.locator("#save[disabled]").waitFor();
    assert.equal(await action(page, "Reload").count(), 0);
    // The form the other page saved.
    await page.getByText("is true", { exact: true }).waitFor();
    assert.equal((await sent(page, "SaveRule")).length, 1);
  } finally {
    await page.close();
  }
});

test("the form shows the text it stands for, and an unfinished one is not sent", async () => {
  const page = await open("?rule=new&template=");
  try {
    await action(page, "Add condition").click();
    await page.locator("#controls").getByText("Check", { exact: true }).click();
    await status(page, "The form has errors.").waitFor();
    await page.getByText("Incomplete", { exact: true }).first().waitFor();
    await save(page);
    await page.getByText("Needs a value", { exact: true }).first().waitFor();
    assert.deepEqual(await sent(page, "CheckRule"), []);
    assert.deepEqual(await sent(page, "CreateRule"), []);
  } finally {
    await page.close();
  }

  const stored = await open("?rule=1");
  try {
    await stored.getByRole("radio", { name: "Any condition" }).click();
    await action(stored, "Rego").click();
    await stored.getByRole("textbox", { name: "Rego", exact: true }).waitFor();
    const [check] = await sent(stored, "CheckRule");
    assert.equal(check.source.model.join, "ANY");
  } finally {
    await stored.close();
  }
});

test("matches and actions are read a page at a time, with their downloads by name", async () => {
  const page = await open("?rule=1&view=matches");
  try {
    await page.getByText("Second download", { exact: true }).waitFor();
    await page.getByRole("button", { name: /show more/i }).click();
    await page.getByText("60", { exact: true }).nth(1).waitFor();
    assert.deepEqual(
      [...new Set((await sent(page, "RuleCandidates")).map((v) => v.after))],
      [null, 50],
    );
  } finally {
    await page.close();
  }
  const log = await open("?view=actions");
  try {
    await log.getByText("Notify", { exact: true }).waitFor();
    await log.getByText("No limit", { exact: true }).waitFor();
    await log.getByRole("button", { name: /show more/i }).click();
    await log.getByRole("button", { name: /show more/i }).waitFor({
      state: "detached",
    });
    assert.deepEqual(
      [...new Set((await sent(log, "RuleActions")).map((v) => v.before))],
      [null, "6"],
    );
  } finally {
    await log.close();
  }
});

test("the list moves, turns off and deletes a rule from what the server answers", async () => {
  const page = await open();
  try {
    const row = (id) => page.getByTestId(new RegExp(`rules-${id}$`));
    await row(1).waitFor();
    const reads = (await sent(page, "Rules")).length;
    await page.getByTestId(/rule-1-moveDown/).click();
    await page
      .getByTestId(/rule-1-moveDown/)
      .and(page.locator(":disabled"))
      .waitFor();
    assert.deepEqual(await sent(page, "MoveRule"), [{ id: 1, position: 1 }]);
    const off = row(1).getByRole("radio", { name: "Off", exact: true });
    await off.click();
    await row(1)
      .locator('[role="radio"][aria-checked="true"]')
      .getByText("Off", { exact: true })
      .waitFor();
    // Choosing a mode does not open the rule.
    assert.equal(await address(page), "/settings/rules");
    await page.getByTestId(/rule-1-delete/).click();
    const dialog = page.getByRole("dialog");
    await dialog.getByText("Pause stalled downloads").waitFor();
    await action(dialog, "Delete").click();
    await row(1).waitFor({ state: "detached" });
    assert.equal((await sent(page, "Rules")).length, reads);
  } finally {
    await page.close();
  }
});
