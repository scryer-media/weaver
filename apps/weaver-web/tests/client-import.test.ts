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
  clientSlot,
  configRefusal,
  folderLines,
  heldAfterPick,
  heldForInterests,
  heldPathMap,
  heldSavePaths,
  importRefusalText,
  offeredFiles,
  pathMapProblemKey,
  pickedConfig,
  readConfigFile,
  samePairs,
  scheduleActionLabelKey,
  scheduleDetail,
  scheduleLines,
  scheduleStateMark,
  scriptStateLabelKey,
  selectedSections,
  shownSlots,
  slotToReread,
  takeConfig,
  sectionHasItems,
  sectionOffered,
  sectionSelectable,
  torrentSettingValue,
  withOutcomes,
  type ClientConfigPreview,
  type HeldImport,
  type HeldImports,
  type ImportSchedule,
  type ImportScheduleAction,
  type ImportScheduleState,
} from "../src/next/data/client-import.ts";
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
    {
      kind: "COMPLETE",
      path: "/data/done",
      mappedPath: null,
      state: "USABLE",
    },
    {
      kind: "WATCH",
      path: "/data/watch",
      mappedPath: null,
      state: "MISSING",
    },
  ],
  categories: [
    {
      name: "linux",
      folder: null,
      mappedFolder: null,
      folderState: null,
      alreadySaved: true,
    },
  ],
  limits: { downloadBytesPerSecond: 1024, uploadBytesPerSecond: null },
  schedules: [
    {
      days: ["MON"],
      time: "08:30",
      enabled: true,
      action: "PAUSE_DOWNLOAD",
      limitBytesPerSec: null,
      serverName: null,
      scriptName: null,
      state: "CAN_ADD",
    },
  ],
  scripts: [{ fileName: "notify.py", state: "FOUND" }],
  torrentSettings: [{ setting: "DHT", value: "true", mappedPath: null }],
};

const HELD: HeldImport = {
  config: { name: "nzbget.conf", base64: "YQ==" },
  categories: null,
  pathMap: [],
  preview: FULL,
  unchecked: [],
  outcomes: [],
};

test("each slot takes its own clients' files", () => {
  assert.equal(clientSlot("SABNZBD"), "usenet");
  assert.equal(clientSlot("NZBGET"), "usenet");
  assert.equal(clientSlot("QBITTORRENT"), "torrents");
  assert.deepEqual(offeredFiles("usenet"), {
    names: ["sabnzbd.ini", "nzbget.conf"],
    accept: ".ini,.conf,text/plain",
  });
  assert.deepEqual(offeredFiles("torrents"), {
    names: ["qBittorrent.conf"],
    accept: ".conf,text/plain",
  });
});

test("there is a slot for each interest that is on", () => {
  assert.deepEqual(shownSlots({ usenet: true, torrents: true }), [
    "usenet",
    "torrents",
  ]);
  assert.deepEqual(shownSlots({ usenet: true, torrents: false }), ["usenet"]);
  assert.deepEqual(shownSlots({ usenet: false, torrents: true }), ["torrents"]);
});

test("an interest turned off lets go of its own file only", () => {
  const held: HeldImports = {
    usenet: HELD,
    torrents: { ...HELD, preview: { ...FULL, client: "QBITTORRENT" } },
  };
  assert.deepEqual(
    heldForInterests(held, { usenet: true, torrents: true }),
    held,
  );
  assert.deepEqual(heldForInterests(held, { usenet: false, torrents: true }), {
    usenet: null,
    torrents: held.torrents,
  });
  assert.deepEqual(heldForInterests(held, { usenet: true, torrents: false }), {
    usenet: held.usenet,
    torrents: null,
  });
});

test("the save paths are those of the torrents' slot's config", () => {
  const torrents = (over: Partial<ClientConfigPreview>): HeldImports => ({
    usenet: HELD,
    torrents: {
      ...HELD,
      preview: { ...EMPTY, client: "QBITTORRENT", ...over },
    },
  });
  assert.equal(heldSavePaths({ usenet: HELD, torrents: null }), null);
  assert.deepEqual(heldSavePaths(torrents({})), {
    defaultSavePath: null,
    categories: [],
  });
  assert.deepEqual(
    heldSavePaths(
      torrents({
        folders: [
          {
            kind: "INCOMPLETE",
            path: "/data/part",
            mappedPath: null,
            state: "USABLE",
          },
          // The torrents' own files name the folders as qBittorrent had them.
          {
            kind: "COMPLETE",
            path: "/data/done",
            mappedPath: "/srv/done",
            state: "USABLE",
          },
        ],
        categories: [
          {
            name: "linux",
            folder: "/data/linux",
            mappedFolder: "/srv/linux",
            folderState: "USABLE",
            alreadySaved: false,
          },
          {
            name: "other",
            folder: null,
            mappedFolder: null,
            folderState: null,
            alreadySaved: true,
          },
        ],
      }),
    ),
    {
      defaultSavePath: "/data/done",
      categories: [
        { name: "linux", savePath: "/data/linux" },
        { name: "other", savePath: null },
      ],
    },
  );
});

test("a pick's config is told from its categories by name", () => {
  const config = { name: "qBittorrent.conf" };
  const categories = { name: "Categories.JSON" };
  assert.deepEqual(pickedConfig([categories, config]), { config, categories });
  assert.deepEqual(pickedConfig([config]), { config, categories: null });
  assert.deepEqual(pickedConfig([categories]), { config: null, categories });
});

test("another file for a slot starts it over", () => {
  const config = { name: "sabnzbd.ini", base64: "Yg==" };
  const preview: ClientConfigPreview = { ...EMPTY, client: "SABNZBD" };
  assert.deepEqual(takeConfig("usenet", config, preview), {
    kind: "held",
    held: {
      config,
      categories: null,
      pathMap: [],
      preview,
      unchecked: [],
      outcomes: [],
    },
  });
});

test("a file for the other slot is refused by its code", () => {
  const refused = { kind: "refused", code: "CLIENT_CONFIG_WRONG_CLIENT" };
  for (const client of ["SABNZBD", "NZBGET"] as const) {
    assert.deepEqual(
      takeConfig("torrents", HELD.config, { ...EMPTY, client }),
      refused,
    );
  }
  assert.deepEqual(
    takeConfig("usenet", HELD.config, { ...EMPTY, client: "QBITTORRENT" }),
    refused,
  );
});

test("only a file the slot took replaces what it holds", () => {
  const used: HeldImport = {
    ...HELD,
    categories: { name: "categories.json", base64: "e30=" },
    unchecked: ["SERVERS"],
    outcomes: [
      { section: "SERVERS", applied: 1, alreadySaved: 0, refused: [] },
    ],
  };
  const config = { name: "qBittorrent.conf", base64: "Yg==" };
  const take = (client: ClientConfigPreview["client"]) =>
    takeConfig("usenet", config, { ...EMPTY, client });
  assert.equal(heldAfterPick(used, take("QBITTORRENT")), used);
  // A file that could not be read never gets as far as the slot.
  assert.equal(heldAfterPick(used, null), used);
  assert.equal(heldAfterPick(null, null), null);
  assert.deepEqual(heldAfterPick(used, take("SABNZBD")), {
    config,
    categories: null,
    pathMap: [],
    preview: { ...EMPTY, client: "SABNZBD" },
    unchecked: [],
    outcomes: [],
  });
});

test("each slot keeps its own path mapping, over another file too", () => {
  const usenet = [{ from: "/data", to: "/srv/usenet" }];
  const torrents = [{ from: "/downloads", to: "/srv/torrents" }];
  const held: HeldImports = {
    usenet: { ...HELD, pathMap: usenet },
    torrents: { ...HELD, pathMap: torrents },
  };
  // The torrents' own import starts with the torrents' slot's.
  assert.equal(heldPathMap(held), torrents);
  assert.deepEqual(heldPathMap({ ...held, torrents: null }), []);
  const taken = takeConfig(
    "usenet",
    { name: "sabnzbd.ini", base64: "Yg==" },
    { ...EMPTY, client: "SABNZBD" },
    usenet,
  );
  assert.equal(heldAfterPick(held.usenet, taken)?.pathMap, usenet);
  assert.equal(samePairs(usenet, [{ ...usenet[0]! }]), true);
  assert.equal(samePairs(usenet, torrents), false);
  assert.equal(samePairs(usenet, []), false);
});

test("a mapped folder shows where it is, with the config's path under it", () => {
  assert.deepEqual(folderLines("/data/done", "/srv/done"), {
    path: "/srv/done",
    written: "/data/done",
  });
  assert.deepEqual(folderLines("/data/done", null), {
    path: "/data/done",
    written: null,
  });
});

test("a pair that is no pair of folders is told of without naming one client", () => {
  assert.match(
    englishTranslate(pathMapProblemKey("FROM")),
    /^Enter the client's folder/,
  );
  assert.match(
    englishTranslate(pathMapProblemKey("TO")),
    /^Enter the folder on this server/,
  );
});

test("the other slot is read again after an import only when it holds a file", () => {
  assert.equal(
    slotToReread("usenet", { usenet: HELD, torrents: HELD }),
    "torrents",
  );
  assert.equal(
    slotToReread("torrents", { usenet: HELD, torrents: HELD }),
    "usenet",
  );
  assert.equal(slotToReread("usenet", { usenet: HELD, torrents: null }), null);
  assert.equal(
    slotToReread("torrents", { usenet: null, torrents: HELD }),
    null,
  );
});

test("a section of the other slot is neither shown nor sent", () => {
  assert.equal(sectionOffered("SERVERS", "torrents"), false);
  assert.equal(sectionOffered("TORRENT_SETTINGS", "usenet"), false);
  assert.equal(sectionOffered("SCRIPTS", "torrents"), true);
  assert.deepEqual(selectedSections(HELD, "torrents"), [
    "FOLDERS",
    "CATEGORIES",
    "LIMITS",
    "SCHEDULES",
    "TORRENT_SETTINGS",
  ]);
});

test("every section found is sent, but never the scripts", () => {
  assert.deepEqual(selectedSections(HELD, "usenet"), [
    "SERVERS",
    "FOLDERS",
    "CATEGORIES",
    "LIMITS",
    "SCHEDULES",
  ]);
  assert.deepEqual(
    selectedSections({ preview: EMPTY, unchecked: [] }, "usenet"),
    [],
  );
});

test("an unchecked section is left out", () => {
  assert.deepEqual(
    selectedSections(
      { preview: FULL, unchecked: ["FOLDERS", "TORRENT_SETTINGS"] },
      "usenet",
    ),
    ["SERVERS", "CATEGORIES", "LIMITS", "SCHEDULES"],
  );
});

test("folders that cannot be used show but are not sent", () => {
  const preview: ClientConfigPreview = {
    ...EMPTY,
    folders: [
      {
        kind: "COMPLETE",
        path: "/gone",
        mappedPath: null,
        state: "MISSING",
      },
      {
        kind: "INCOMPLETE",
        path: "/file",
        mappedPath: null,
        state: "NOT_A_FOLDER",
      },
    ],
  };
  assert.equal(sectionHasItems(preview, "FOLDERS"), true);
  assert.deepEqual(selectedSections({ preview, unchecked: [] }, "usenet"), []);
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
    "SCRIPT_NOT_VALID",
    "SCRIPT_AMBIGUOUS",
    "SCRIPT_MISSING",
  );
  assert.equal(sectionHasItems(EMPTY, "SCHEDULES"), false);
  assert.equal(sectionHasItems(none, "SCHEDULES"), true);
  assert.equal(sectionSelectable(none, "SCHEDULES"), false);
  assert.deepEqual(
    selectedSections({ preview: none, unchecked: [] }, "usenet"),
    [],
  );
  const one = holding("SCRIPT_MISSING", "CAN_ADD");
  assert.equal(sectionSelectable(one, "SCHEDULES"), true);
  assert.deepEqual(
    selectedSections({ preview: one, unchecked: [] }, "usenet"),
    ["SCHEDULES"],
  );
});

test("a schedule shows what its own action takes: a rate, a server or a script", () => {
  const shown = (
    action: ImportScheduleAction,
    takes: Partial<ImportSchedule> = {},
  ) =>
    scheduleDetail(englishTranslate, {
      limitBytesPerSec: null,
      serverName: null,
      scriptName: null,
      ...takes,
      action,
    });
  for (const action of ["DOWNLOAD_LIMIT", "UPLOAD_LIMIT"] as const) {
    assert.equal(
      shown(action, { limitBytesPerSec: 5_242_880 }),
      formatRate(5_242_880),
    );
    assert.equal(shown(action, { limitBytesPerSec: 0 }), formatRate(0));
    assert.equal(shown(action), "Unlimited");
  }
  for (const action of ["SERVER_ON", "SERVER_OFF"] as const) {
    assert.equal(
      shown(action, { serverName: "news.example.com" }),
      "news.example.com",
    );
  }
  assert.equal(shown("RUN_SCRIPT", { scriptName: "7200" }), "7200");
  assert.equal(shown("PAUSE_DOWNLOAD"), null);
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
    { days: ["TUE"] },
    { enabled: false },
    { limitBytesPerSec: 1 },
    { serverName: "x" },
    { scriptName: "x" },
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
    refused: [
      {
        name: "news.example.com",
        code: "SERVER_NOT_VALID" as const,
        candidates: null,
      },
    ],
  };
  const second = { ...first, applied: 1, refused: [] };
  const once = withOutcomes(HELD, [first]);
  assert.equal(selectedSections(once, "usenet").includes("SERVERS"), false);
  assert.equal(selectedSections(once, "usenet").includes("FOLDERS"), true);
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
  const pathMap = [{ from: "/data", to: "/srv" }];
  assert.deepEqual(clientConfigInput(HELD.config, null, "SABNZBD", pathMap), {
    client: "SABNZBD",
    configBase64: "YQ==",
    pathMap,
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
    assert.notEqual(
      importRefusalText(englishTranslate, { code, candidates: null }),
      code,
    );
  }
  assert.equal(
    importRefusalText(englishTranslate, {
      code: "SCRIPT_AMBIGUOUS",
      candidates: 2,
    }),
    "2 scripts in the scripts folder have this name.",
  );
});

test("each script state has a label", () => {
  for (const [state, label] of [
    ["FOUND", "Found"],
    ["MISSING", "Missing"],
    ["NOT_VALID", "Not valid"],
    ["AMBIGUOUS", "Several scripts"],
    ["ALREADY_ADDED", "Added"],
  ] as const) {
    assert.equal(englishTranslate(scriptStateLabelKey(state)), label);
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
