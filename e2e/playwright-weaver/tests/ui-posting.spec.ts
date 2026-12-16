// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import fs from "node:fs";
import path from "node:path";
import type { Page } from "@playwright/test";
import { expect, test } from "./helpers";
import { operationResponse } from "./support/graphql-operations";
import { choose } from "./support/settings-locators";
import { postingIds, testIds } from "./support/testids";

// The Usenet posting gate's browser cases. The gate's Go rig places the
// inputs, arms the NNTP fixture, runs one stage of one case here, and judges
// the servers' stores and the NZB itself from the job id a stage leaves in
// the artifacts folder. Each test is one case, titled by its case id, which
// the rig passes as the grep that selects it.
const artifactsDir = "/artifacts";
const caseId = process.env.E2E_POSTING_CASE ?? "";
const stage = process.env.E2E_POSTING_STAGE ?? "";

function required(name: string): string {
  const value = process.env[name]?.trim();
  if (!value) throw new Error(`${name} is required`);
  return value;
}

/** Leave the job id for the rig: it judges the job from there. */
function leaveJobId(id: number) {
  fs.mkdirSync(artifactsDir, { recursive: true });
  fs.writeFileSync(
    path.join(artifactsDir, `posting-${caseId}-${stage}.json`),
    JSON.stringify({ jobId: id }),
  );
}

/** Choose a server folder through the directory dialog that is open. */
async function pickFolder(page: Page, folder: string) {
  const dialog = page.getByTestId(testIds.dialog("picker"));
  // The dialog opens on a listing of its own; typing before it lands would be
  // overwritten by it.
  const useFolder = dialog.getByTestId(testIds.pickerUse);
  await expect(useFolder).toBeEnabled();
  await dialog.getByTestId(testIds.pickerPathInput).fill(folder);
  await dialog.getByTestId(testIds.pickerGo).click();
  // It chooses the folder it is showing, so let the browse land first.
  await expect(dialog.getByTestId(testIds.pickerPath)).toHaveAttribute(
    "title",
    folder,
  );
  await useFolder.click();
  await expect(dialog).toBeHidden();
}

/**
 * Make a job from the Upload form: its name, base folder, one input folder
 * and server 1, then Start. Answers the job's id, read from the create
 * operation's own answer, once the job's page is open.
 */
async function createFromForm(page: Page): Promise<number> {
  const name = required("E2E_POSTING_NAME");
  const base = required("E2E_POSTING_BASE");
  const input = path.posix.join(base, required("E2E_POSTING_INPUT"));

  await page.goto("/");
  await page.getByTestId(testIds.navLink("post")).click();
  await page.getByTestId(postingIds.addOpen).click();
  await page.getByTestId(postingIds.addKind("usenet")).click();

  await page.getByTestId(testIds.field("posting-name")).fill(name);
  await page.getByTestId(testIds.browse(testIds.field("posting-base"))).click();
  await pickFolder(page, base);
  await expect(page.getByTestId(testIds.field("posting-base"))).toHaveValue(
    base,
  );

  await page.getByTestId(postingIds.addFolder).click();
  await pickFolder(page, input);
  await expect(page.getByTestId(postingIds.input(input))).toBeVisible();

  await choose(page, page, postingIds.serverAdd, "1");
  await expect(page.getByTestId(postingIds.server(1))).toBeVisible();

  const created = operationResponse(page, "CreatePostingJob");
  await page.getByTestId(postingIds.start).click();
  const answer = (await (await created).json()) as {
    data?: { createPostingJob?: { id: number } | null };
  };
  const id = answer.data?.createPostingJob?.id;
  if (typeof id !== "number")
    throw new Error(`CreatePostingJob made no job: ${JSON.stringify(answer)}`);
  await expect(page).toHaveURL(new RegExp(`/upload/${id}$`));
  return id;
}

test("web-create-and-watch: a job made from the Upload form posts every article and shows POSTED", async ({
  cleanPage: page,
}) => {
  const articles = required("E2E_POSTING_ARTICLES");

  const id = await createFromForm(page);
  leaveJobId(id);

  // The job's own page follows it until it posts.
  await expect(page.getByTestId(postingIds.jobStatus("POSTED"))).toBeVisible();
  // copy-is-claim: every article the plan counted is posted
  await expect(page.getByTestId(postingIds.field("posted"))).toHaveText(
    `${articles} / ${articles}`,
  );

  // Its row in the list says the same.
  await page.getByTestId(testIds.navLink("post")).click();
  const row = page.getByTestId(postingIds.row(id));
  await expect(row.getByTestId(postingIds.rowStatus("POSTED"))).toBeVisible();
  // copy-is-claim: every article the plan counted is posted
  await expect(row.getByTestId(postingIds.rowPosted)).toHaveText(
    `${articles} / ${articles}`,
  );
});

test("web-held-shows-code: a held job's page shows why, and resumes from the page", async ({
  cleanPage: page,
}) => {
  // The gate waits for the job to be held between the two stages: a job is
  // held only after the refusal cooldown, which the gate's clock owns.
  if (stage === "held") {
    leaveJobId(await createFromForm(page));
    return;
  }

  expect(stage).toBe("resume");
  const id = Number(required("E2E_POSTING_JOB_ID"));
  await page.goto(`/upload/${id}`);
  await expect(page.getByTestId(postingIds.jobStatus("HELD"))).toBeVisible();
  await expect(
    page.getByTestId(postingIds.errorCode("POSTING_SERVER_REFUSED")),
  ).toBeVisible();
  await expect(
    page.getByTestId(postingIds.lastTryStage("LOGIN")),
  ).toBeVisible();
  // copy-is-claim: the server's reply code is what the page reports
  await expect(page.getByTestId(postingIds.lastTry("reply"))).toHaveText(
    /^481(\s|$)/,
  );
  const resumed = operationResponse(page, "ResumeUploadJob");
  await page.getByTestId(postingIds.jobResume).click();
  const answer = await (await resumed).json();
  expect(answer.errors).toBeUndefined();
  // The job is queued again at once; when it posts waits on the server's
  // set-aside time, so the gate waits for POSTED and judges the store.
  await expect(page.getByTestId(postingIds.jobStatus("HELD"))).toHaveCount(0);
  leaveJobId(id);
});
