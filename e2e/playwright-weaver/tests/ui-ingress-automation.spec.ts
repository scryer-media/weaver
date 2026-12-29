// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import fs from "node:fs";
import type { Locator, Page } from "@playwright/test";
import { expect, test } from "./helpers";
import { operationResponse } from "./support/graphql-operations";
import { cancelArchiveJobs } from "./support/setup/archive-jobs";
import { confirmDialog, saveSettings, tableRow } from "./support/settings-locators";
import { settingsIds, testIds, torrentIds } from "./support/testids";

const field = testIds.field;

/** Open Downloads and leave the queue paused. */
async function ensureDownloadsPaused(page: Page): Promise<void> {
  const pauseAll = page.getByTestId(testIds.queuePauseAll);
  const resumeAll = page.getByTestId(testIds.queueResumeAll);

  // The control shows "pause" until the live queue state lands, so the
  // state the page loads decides which way to flip it, not what it shows first.
  const live = operationResponse(page, "LiveMetrics");
  await page.goto("/");
  const loaded = (await (await live).json()) as { data: { globalState: { isPaused: boolean } } };
  if (!loaded.data.globalState.isPaused) {
    await pauseAll.click();
  }
  await expect(resumeAll).toBeVisible();
}

async function addFeed(page: Page, name: string, url: string): Promise<Locator> {
  await page.getByTestId(testIds.tableAdd("feeds")).click();
  const form = page.getByTestId(testIds.dialog("feed"));
  await form.getByTestId(field("name")).fill(name);
  await form.getByTestId(field("url")).fill(url);
  await form.getByTestId(testIds.editorSave).click();
  await expect(form).toBeHidden();
  const row = tableRow(page, "feeds", name);
  await expect(row).toHaveCount(1);
  return row;
}

async function pollFeed(page: Page, row: Locator) {
  const sync = operationResponse(page, "RunRssSync");
  await row.getByTestId(settingsIds.rssFeedPoll).click();
  await sync;
}

async function removeFeed(page: Page, name: string) {
  await tableRow(page, "feeds", name).click();
  const editor = page.getByTestId(testIds.dialog("feed"));
  await expect(editor).toContainText(name);
  await editor.getByTestId(testIds.editorDelete).click();
  await confirmDialog(page, "feed-remove");
  await expect(tableRow(page, "feeds", name)).toHaveCount(0);
}

test("watch-folder injection reports queued/error marker renames without pipeline assertions", async ({ cleanPage: page }) => {
  const inbox = "/watch-folder";
  const validSource = `${inbox}/e2e-watch-valid.nzb`;
  const invalidSource = `${inbox}/e2e-watch-invalid.nzb`;
  fs.mkdirSync(inbox, { recursive: true });
  for (const candidate of [
    validSource,
    `${validSource}.queued`,
    `${validSource}.error`,
    invalidSource,
    `${invalidSource}.queued`,
    `${invalidSource}.error`,
  ]) {
    fs.rmSync(candidate, { force: true });
  }
  await ensureDownloadsPaused(page);

  await page.goto("/settings/watch-folder");
  const section = page.getByTestId(testIds.section("folder"));
  await section.getByTestId(testIds.browse(field("path"))).click();
  const directoryDialog = page.getByTestId(testIds.dialog("picker"));
  // The dialog opens on a listing of its own; typing before it lands would be
  // overwritten by it.
  const useFolder = directoryDialog.getByTestId(testIds.pickerUse);
  await expect(useFolder).toBeEnabled();
  await directoryDialog.getByTestId(testIds.pickerPathInput).fill(inbox);
  await directoryDialog.getByTestId(testIds.pickerGo).click();
  // The dialog chooses the folder it is showing, so let the browse land first.
  await expect(directoryDialog.getByTestId(testIds.pickerPath)).toHaveAttribute("title", inbox);
  await useFolder.click();
  await expect(directoryDialog).toBeHidden();
  const pathInput = section.getByTestId(field("path"));
  await expect(pathInput).toHaveValue(inbox);
  await section.getByTestId(testIds.option(field("mode"), "polling")).click();
  const pollInterval = section.getByTestId(field("pollIntervalSecs"));
  await pollInterval.fill("45");
  await pollInterval.press("Tab");
  await saveSettings(page);

  const scanNow = page.getByTestId(settingsIds.watchScanNow);
  const scanReport = page.getByTestId(testIds.section("report"));
  const scanFound = scanReport.getByTestId(settingsIds.watchFound);
  const scanQueued = scanReport.getByTestId(settingsIds.watchQueued);
  // Saving polling mode starts the poller, and its first pass runs at once.
  // Scan the still-empty inbox so the files below are left for the scan the
  // test drives; the poller's next pass is a full interval away.
  const emptyScan = operationResponse(page, "ScanWatchFolder");
  await scanNow.click();
  await emptyScan;
  await expect(scanQueued).toHaveText("0");
  await expect(scanFound).toHaveText("0");

  fs.writeFileSync(
    validSource,
    `<?xml version="1.0" encoding="UTF-8"?>
      <nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
        <file poster="weaver-e2e" date="1700000000" subject="watch-folder-behavior.bin">
          <groups><group>alt.binaries.test</group></groups>
          <segments><segment bytes="1" number="1">watch-folder-behavior@e2e.invalid</segment></segments>
        </file>
      </nzb>`,
  );
  fs.writeFileSync(invalidSource, "this is intentionally not an NZB");

  const firstScan = operationResponse(page, "ScanWatchFolder");
  await expect(scanNow).toBeEnabled();
  await scanNow.click();
  await firstScan;
  await expect(scanQueued).toHaveText("1");
  await expect(scanFound).toHaveText("2");
  await expect(scanReport.getByTestId(settingsIds.watchProblem("error"))).toContainText("e2e-watch-invalid.nzb");
  await expect.poll(() => fs.existsSync(`${validSource}.queued`)).toBeTruthy();
  await expect.poll(() => fs.existsSync(`${invalidSource}.error`)).toBeTruthy();

  const secondScan = operationResponse(page, "ScanWatchFolder");
  await expect(scanNow).toBeEnabled();
  await scanNow.click();
  await secondScan;
  await expect(scanQueued).toHaveText("0");
  expect(fs.readdirSync(inbox).filter((name) => name.startsWith("e2e-watch-valid"))).toEqual([
    "e2e-watch-valid.nzb.queued",
  ]);
  expect(fs.readdirSync(inbox).filter((name) => name.startsWith("e2e-watch-invalid"))).toEqual([
    "e2e-watch-invalid.nzb.error",
  ]);

  await page.reload();
  await expect(pathInput).toHaveValue(inbox);
  await expect(pollInterval).toHaveValue("45");
});

test("RSS payload ingestion, seen deduplication, and seen controls are visible behavior", async ({ cleanPage: page }) => {
  const feedName = "E2E Controlled Feed";
  const releaseTitle = "Weaver E2E RSS Behavior Probe";

  await ensureDownloadsPaused(page);

  await page.goto("/settings/rss");
  const added = operationResponse(page, "AddRssFeed");
  const feedRow = await addFeed(page, feedName, "http://rss-fixture:8089/feed.xml");
  const { data } = (await (await added).json()) as { data: { addRssFeed: { id: number } } };
  const feedId = String(data.addRssFeed.id);

  await page.getByTestId(testIds.tableAdd("rules")).click();
  const ruleForm = page.getByTestId(testIds.dialog("rss-rule"));
  await expect(ruleForm.getByTestId(testIds.selected(field("feedId"), feedId))).toHaveText(feedName);
  await ruleForm.getByTestId(field("titleRegex")).fill(releaseTitle);
  await ruleForm.getByTestId(testIds.editorSave).click();
  await expect(ruleForm).toBeHidden();
  await expect(tableRow(page, "rules", releaseTitle).getByTestId(settingsIds.rssRuleAction("ACCEPT"))).toBeVisible();

  // The report line's counts are what the poll did.
  const status = page.getByTestId(testIds.shellStatus);
  const seenEntry = tableRow(page, "seen", releaseTitle);

  const reportCount = (count: "polled" | "new" | "queued") => status.getByTestId(settingsIds.rssReportCount(count));
  const expectReport = async (polled: number, fresh: number, queued: number) => {
    await expect(reportCount("polled")).toHaveText(String(polled));
    await expect(reportCount("new")).toHaveText(String(fresh));
    await expect(reportCount("queued")).toHaveText(String(queued));
  };

  await pollFeed(page, feedRow);
  await expectReport(1, 1, 1);
  await expect(seenEntry).toBeVisible();

  await pollFeed(page, feedRow);
  await expectReport(1, 0, 0);
  await expect(seenEntry).toHaveCount(1);

  await seenEntry.click();
  await expect(page.getByTestId(testIds.dialog("rss-seen-forget"))).toContainText(releaseTitle);
  await confirmDialog(page, "rss-seen-forget");
  await expect(seenEntry).toHaveCount(0);

  await pollFeed(page, feedRow);
  await expect(reportCount("new")).toHaveText("1");
  await expect(seenEntry).toBeVisible();

  await page.getByTestId(testIds.section("seen")).getByTestId(settingsIds.rssSeenClear).click();
  await confirmDialog(page, "rss-seen-clear");
  await expect(page.getByTestId(testIds.tableEmpty("seen"))).toBeVisible();

  await removeFeed(page, feedName);
  await expect(tableRow(page, "rules", releaseTitle)).toHaveCount(0);
});

test("RSS feed CRUD and classified sync errors are visible behavior", async ({ cleanPage: page }) => {
  const feedName = "E2E Unreachable Feed";
  const feedUrl = "http://127.0.0.1:1/feed.xml";
  await page.goto("/settings/rss");
  const feedRow = await addFeed(page, feedName, feedUrl);
  await expect(feedRow.getByText(feedUrl, { exact: true })).toBeVisible();
  // No assertion on "not polled yet": the daemon polls a feed as soon as it
  // is added, so the row may already carry the first failure.

  await pollFeed(page, feedRow);
  // The report line carries the first classified error after the counts,
  // named for its feed; the feed's row says why by code.
  const report = page.getByTestId(testIds.shellStatus);
  await expect(report.getByTestId(settingsIds.rssReportCount("polled"))).toHaveText("1");
  await expect(report.getByTestId(settingsIds.rssReportCount("new"))).toHaveText("0");
  await expect(report.getByTestId(settingsIds.rssReportCount("queued"))).toHaveText("0");
  const reportError = report.getByTestId(settingsIds.rssReportError);
  await expect(reportError).toHaveText(/\S/);
  const reportText = (await reportError.textContent()) ?? "";
  const prefix = `${feedName}: `;
  expect(reportText.startsWith(prefix), reportText).toBe(true);
  expect(reportText.slice(prefix.length)).not.toBe("");
  // Nothing listens on the feed's port.
  await expect(feedRow.getByTestId(settingsIds.rssFeedState)).toHaveAttribute("data-fault", "CONNECTION_FAILED");

  await removeFeed(page, feedName);
});

// Built by the harness before the run: one archive of each type the Add
// dialog opens, each holding NZBs (one in a folder) beside loose files.
const archiveFixturesRoot = "/work/fixtures/nzb-archives";
type ArchiveFixture = { archive: string; nzbs: string[]; loose: string[] };

test("the Add dialog lists the NZBs inside zip, tar and 7z archives and adds each as its own job", async ({ cleanPage: page, request }) => {
  const { archives } = JSON.parse(fs.readFileSync(`${archiveFixturesRoot}/manifest.json`, "utf8")) as { archives: ArchiveFixture[] };
  const nzbCount = archives.reduce((sum, fixture) => sum + fixture.nzbs.length, 0);
  await page.goto("/");
  await page.getByTestId(torrentIds.addOpen).click();
  const dialog = page.getByTestId(testIds.dialog("add"));
  const chooser = page.waitForEvent("filechooser");
  await dialog.getByTestId(torrentIds.addDrop).click();
  await (await chooser).setFiles(archives.map((fixture) => `${archiveFixturesRoot}/${fixture.archive}`));

  // Every NZB in every archive is a staged row of its own; the archives and
  // the files beside the NZBs are not rows.
  for (const fixture of archives) {
    for (const nzb of fixture.nzbs) {
      await expect(dialog.getByTestId(torrentIds.addEntry(nzb)), `${nzb} from ${fixture.archive} should be staged`)
        .toHaveAttribute("data-state", "staged");
    }
  }
  for (const fixture of archives) {
    await expect(dialog.getByTestId(torrentIds.addEntry(fixture.archive)), `${fixture.archive} should not be a row`).toHaveCount(0);
    for (const loose of fixture.loose) {
      await expect(dialog.getByTestId(torrentIds.addEntry(loose)), `${loose} from ${fixture.archive} should not be a row`).toHaveCount(0);
    }
  }

  // Added paused: no server holds their articles.
  const paused = dialog.getByTestId(torrentIds.addPaused);
  await paused.click();
  await expect(paused).toHaveAttribute("aria-checked", "true");
  const submitted = operationResponse(page, "SubmitStagedNzbs");
  await dialog.getByTestId(torrentIds.addSubmit).click();
  const answer = (await (await submitted).json()) as {
    data: { submitStagedNzbs: { acceptedCount: number; results: Array<{ accepted: boolean; item: { id: number } | null }> } };
  };
  await expect(dialog).toBeHidden();

  // Secondary evidence: one accepted job per NZB, which the test then cancels.
  const ids = answer.data.submitStagedNzbs.results.flatMap((result) => (result.item ? [result.item.id] : []));
  try {
    expect(answer.data.submitStagedNzbs.acceptedCount, JSON.stringify(answer)).toBe(nzbCount);
    expect(ids, JSON.stringify(answer)).toHaveLength(nzbCount);
  } finally {
    await cancelArchiveJobs(request, ids);
  }
});
