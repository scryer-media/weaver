// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { refusalKey, refusalMessage } from "../src/lib/refusal.ts";
import {
  CLIENT_CONFIG_ERROR_CODES,
  CONFIG_FILE_MAX,
  CONFIG_INVALID_REASONS,
  IMPORT_REFUSAL_CODES,
  clientConfigInput,
  clientOffered,
  configRefusal,
  importRefusalText,
  offeredFiles,
  readConfigFile,
  scheduleActionLabelKey,
  scheduleDetail,
  scheduleLines,
  scheduleStateMark,
  selectedSections,
  sectionHasItems,
  sectionOffered,
  sectionSelectable,
  torrentSettingValue,
  withOutcomes,
  type ClientConfigPreview,
  type HeldImport,
  type ImportSchedule,
  type ImportScheduleAction,
  type ImportScheduleState,
} from "../src/next/data/client-import.ts";
import type { Interests } from "../src/next/data/first-run-steps.ts";
import { formatRate } from "../src/next/data/format.ts";
import { nextEn } from "../src/next/i18n/en.ts";
import { englishTranslate } from "./english-translate.ts";

const EMPTY: ClientConfigPreview = {
  client: "NZBGET",
  servers: [],
  folders: [],
  categories: [],
  limits: { downloadBytesPerSecond: null, uploadBytesPerSecond: null },
  schedules: [],
  scripts: [],
  torrentSettings: [],
  skipped: [],
};

const FULL: ClientConfigPreview = {
  ...EMPTY,
  servers: [{ host: "news.example.com", port: 563, alreadySaved: false }],
  folders: [
    { kind: "COMPLETE", path: "/data/done", state: "USABLE" },
    { kind: "WATCH", path: "/data/watch", state: "MISSING" },
  ],
  categories: [{ name: "linux", alreadySaved: true }],
  limits: { downloadBytesPerSecond: 1024, uploadBytesPerSecond: null },
  schedules: [
    {
      days: ["mon"],
      time: "08:30",
      enabled: true,
      action: "PAUSE_DOWNLOAD",
      detail: null,
      state: "CAN_ADD",
    },
  ],
  scripts: [{ fileName: "notify.py", state: "FOUND" }],
  torrentSettings: [{ setting: "DHT", value: "true" }],
};

const HELD: HeldImport = {
  config: { name: "nzbget.conf", base64: "YQ==" },
  categories: null,
  preview: FULL,
  unchecked: [],
  outcomes: [],
};

const BOTH = { usenet: true, torrents: true };
const USENET = { usenet: true, torrents: false };
const TORRENTS = { usenet: false, torrents: true };

test("each interest takes its own clients' files", () => {
  const offered = (interests: Interests) =>
    (["SABNZBD", "NZBGET", "QBITTORRENT"] as const).filter((client) =>
      clientOffered(client, interests),
    );
  assert.deepEqual(offered(BOTH), ["SABNZBD", "NZBGET", "QBITTORRENT"]);
  assert.deepEqual(offered(USENET), ["SABNZBD", "NZBGET"]);
  assert.deepEqual(offered(TORRENTS), ["QBITTORRENT"]);
  assert.deepEqual(offeredFiles(BOTH), {
    names: ["sabnzbd.ini", "nzbget.conf", "qBittorrent.conf"],
    accept: ".ini,.conf,text/plain",
  });
  assert.deepEqual(offeredFiles(USENET), {
    names: ["sabnzbd.ini", "nzbget.conf"],
    accept: ".ini,.conf,text/plain",
  });
  assert.deepEqual(offeredFiles(TORRENTS), {
    names: ["qBittorrent.conf"],
    accept: ".conf,text/plain",
  });
});

test("a section of an interest that is off is neither shown nor sent", () => {
  assert.equal(sectionOffered("SERVERS", TORRENTS), false);
  assert.equal(sectionOffered("TORRENT_SETTINGS", USENET), false);
  assert.equal(sectionOffered("SCRIPTS", TORRENTS), true);
  assert.deepEqual(selectedSections(HELD, TORRENTS), [
    "FOLDERS",
    "CATEGORIES",
    "LIMITS",
    "SCHEDULES",
    "TORRENT_SETTINGS",
  ]);
  assert.deepEqual(selectedSections(HELD, USENET), [
    "SERVERS",
    "FOLDERS",
    "CATEGORIES",
    "LIMITS",
    "SCHEDULES",
  ]);
});

test("every section found is sent, but never the scripts", () => {
  assert.deepEqual(selectedSections(HELD, BOTH), [
    "SERVERS",
    "FOLDERS",
    "CATEGORIES",
    "LIMITS",
    "SCHEDULES",
    "TORRENT_SETTINGS",
  ]);
  assert.deepEqual(
    selectedSections({ preview: EMPTY, unchecked: [] }, BOTH),
    [],
  );
});

test("an unchecked section is left out", () => {
  assert.deepEqual(
    selectedSections(
      { preview: FULL, unchecked: ["FOLDERS", "TORRENT_SETTINGS"] },
      BOTH,
    ),
    ["SERVERS", "CATEGORIES", "LIMITS", "SCHEDULES"],
  );
});

test("folders that cannot be used show but are not sent", () => {
  const preview: ClientConfigPreview = {
    ...EMPTY,
    folders: [
      { kind: "COMPLETE", path: "/gone", state: "MISSING" },
      { kind: "INCOMPLETE", path: "/file", state: "NOT_A_FOLDER" },
    ],
  };
  assert.equal(sectionHasItems(preview, "FOLDERS"), true);
  assert.deepEqual(selectedSections({ preview, unchecked: [] }, BOTH), []);
});

test("schedules show, and are sent only when one of them can be added", () => {
  const holding = (...states: ImportScheduleState[]): ClientConfigPreview => ({
    ...EMPTY,
    schedules: states.map((state) => ({ ...FULL.schedules[0]!, state })),
  });
  const none = holding(
    "ALREADY_SAVED",
    "NO_WEAVER_ACTION",
    "SERVER_NOT_SAVED",
    "SCRIPT_MISSING",
  );
  assert.equal(sectionHasItems(EMPTY, "SCHEDULES"), false);
  assert.equal(sectionHasItems(none, "SCHEDULES"), true);
  assert.equal(sectionSelectable(none, "SCHEDULES"), false);
  assert.deepEqual(
    selectedSections({ preview: none, unchecked: [] }, BOTH),
    [],
  );
  const one = holding("SCRIPT_MISSING", "CAN_ADD");
  assert.equal(sectionSelectable(one, "SCHEDULES"), true);
  assert.deepEqual(selectedSections({ preview: one, unchecked: [] }, BOTH), [
    "SCHEDULES",
  ]);
});

test("a schedule's limit reads as a rate, and a name as it was sent", () => {
  const shown = (
    action: ImportScheduleAction,
    detail: ImportSchedule["detail"],
  ) => scheduleDetail(englishTranslate, { action, detail });
  for (const action of ["DOWNLOAD_LIMIT", "UPLOAD_LIMIT"] as const) {
    assert.equal(shown(action, "5242880"), formatRate(5_242_880));
    assert.equal(shown(action, "0"), formatRate(0));
    assert.equal(shown(action, null), "Unlimited");
    assert.equal(shown(action, "half"), "half");
  }
  assert.equal(shown("SERVER_OFF", "news.example.com"), "news.example.com");
  assert.equal(shown("RUN_SCRIPT", "7200"), "7200");
  assert.equal(shown("PAUSE_DOWNLOAD", null), null);
});

test("a schedule for every hour of the day is one line, and anything less is not", () => {
  const hourly = (over: Partial<ImportSchedule> = {}, minute = "05") =>
    Array.from({ length: 24 }, (_, hour): ImportSchedule => ({
      ...FULL.schedules[0]!,
      time: `${String(hour).padStart(2, "0")}:${minute}`,
      ...over,
    }));
  const shown = (schedules: ImportSchedule[]) =>
    scheduleLines(schedules).map(({ schedule, everyHourAt }) =>
      everyHourAt === null ? schedule.time : `*:${everyHourAt}`,
    );
  const single = { ...FULL.schedules[0]!, time: "08:30" };
  assert.deepEqual(shown([]), []);
  assert.deepEqual(
    shown([
      single,
      ...hourly(),
      ...hourly({ action: "FETCH_FEEDS" }, "30"),
      single,
    ]),
    ["08:30", "*:05", "*:30", "08:30"],
  );
  assert.equal(shown(hourly().slice(1)).length, 23);
  for (const other of [
    { time: "07:06" },
    { time: "08:05" },
    { days: ["tue"] },
    { enabled: false },
    { detail: "x" },
    { action: "FETCH_FEEDS" },
    { state: "ALREADY_SAVED" },
  ] satisfies Partial<ImportSchedule>[]) {
    const rows = hourly();
    rows[7] = { ...rows[7]!, ...other };
    assert.equal(shown(rows).length, 24, JSON.stringify(other));
  }
});

test("a schedule action or state this build has no name for shows as sent", () => {
  const action = "NOT_KNOWN_HERE" as ImportScheduleAction;
  assert.equal(
    englishTranslate(scheduleActionLabelKey(action)),
    "NOT_KNOWN_HERE",
  );
  assert.equal(scheduleDetail(englishTranslate, { action, detail: "5" }), "5");
  assert.deepEqual(scheduleStateMark("NOT_KNOWN_HERE" as ImportScheduleState), {
    labelKey: "NOT_KNOWN_HERE",
    tone: "bad",
  });
});

test("one speed limit is enough for the section to show", () => {
  const limits = { downloadBytesPerSecond: null, uploadBytesPerSecond: 512 };
  assert.equal(sectionHasItems({ ...EMPTY, limits }, "LIMITS"), true);
  assert.equal(sectionHasItems(EMPTY, "LIMITS"), false);
});

test("an applied section is unchecked, and its newest outcome is the one kept", () => {
  const first = {
    section: "SERVERS" as const,
    applied: 0,
    alreadySaved: 0,
    refused: [{ name: "news.example.com", code: "SERVER_NOT_VALID" as const }],
  };
  const second = { ...first, applied: 1, refused: [] };
  const once = withOutcomes(HELD, [first]);
  assert.equal(selectedSections(once, BOTH).includes("SERVERS"), false);
  assert.equal(selectedSections(once, BOTH).includes("FOLDERS"), true);
  assert.deepEqual(withOutcomes(once, [second]).outcomes, [second]);
});

test("a file over 4 MiB is refused before it is read", async () => {
  const file = (size: number) => ({
    name: "sabnzbd.ini",
    size,
    arrayBuffer: () =>
      size > CONFIG_FILE_MAX
        ? assert.fail("read")
        : Promise.resolve(new TextEncoder().encode("[misc]").buffer),
  });
  assert.deepEqual(await readConfigFile(file(CONFIG_FILE_MAX + 1)), {
    kind: "refused",
    code: "CLIENT_CONFIG_TOO_LARGE",
  });
  assert.deepEqual(await readConfigFile(file(CONFIG_FILE_MAX)), {
    kind: "read",
    file: { name: "sabnzbd.ini", base64: btoa("[misc]") },
  });
});

test("a file that cannot be read is said to be so", async () => {
  assert.deepEqual(
    await readConfigFile({
      name: "nzbget.conf",
      size: 1,
      arrayBuffer: () => Promise.reject(new Error("gone")),
    }),
    { kind: "unreadable" },
  );
});

test("the client and the categories file are sent only when there is one", () => {
  const categories = { name: "categories.json", base64: "e30=" };
  assert.deepEqual(clientConfigInput(HELD.config, null), {
    configBase64: "YQ==",
  });
  assert.deepEqual(clientConfigInput(HELD.config, categories, "QBITTORRENT"), {
    client: "QBITTORRENT",
    configBase64: "YQ==",
    categoriesBase64: "e30=",
  });
});

test("each config refusal reads as its own sentence, found by code", () => {
  const dictionary: Record<string, string | undefined> = nextEn;
  const t = (key: string) => dictionary[key] ?? key;
  for (const code of CLIENT_CONFIG_ERROR_CODES) {
    const sentence = dictionary[refusalKey(code)];
    assert.ok(sentence, code);
    assert.equal(
      refusalMessage(t, {
        message: "ignored",
        graphQLErrors: [{ message: "ignored", extensions: { code } }],
      }),
      sentence,
    );
  }
});

test("a file that cannot be read says what is wrong, and where when that is known", () => {
  const refused = (extensions: Record<string, unknown>) =>
    configRefusal(englishTranslate, {
      message: "ignored",
      graphQLErrors: [
        {
          message: "ignored",
          extensions: { code: "CLIENT_CONFIG_INVALID", ...extensions },
        },
      ],
    });
  for (const reason of CONFIG_INVALID_REASONS) {
    const sentence = nextEn[`next.firstRun.import.invalid.${reason}`];
    assert.ok(sentence, reason);
    assert.equal(refused({ reason }), sentence);
    assert.equal(refused({ reason, line: 12 }), `Line 12: ${sentence}`);
  }
  assert.equal(
    refused({ reason: "NOT_KNOWN_HERE" }),
    nextEn[refusalKey("CLIENT_CONFIG_INVALID")],
  );
});

test("each refused item has a sentence for its code", () => {
  for (const code of IMPORT_REFUSAL_CODES) {
    assert.notEqual(importRefusalText(englishTranslate, code), code);
  }
});

test("a torrent setting's known words are translated, and other values are not", () => {
  const shown = (
    setting: Parameters<typeof torrentSettingValue>[1],
    value: string,
  ) => torrentSettingValue(englishTranslate, setting, value);
  assert.equal(shown("DHT", "true"), "On");
  assert.equal(shown("RATIO_LIMIT", "unlimited"), "Unlimited");
  assert.equal(shown("RATIO_LIMIT", "1.5"), "1.5");
  assert.equal(shown("LIMIT_ACTION", "remove with files"), "Remove with data");
  assert.equal(shown("LIMIT_MATCH", "any"), "Any");
  assert.equal(shown("ENCRYPTION", "disabled"), "Off");
  assert.equal(shown("TEMP_PATH", "any"), "any");
  assert.equal(shown("LIMIT_ACTION", "constructor"), "constructor");
});
