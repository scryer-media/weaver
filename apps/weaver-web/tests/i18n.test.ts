// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import test from "node:test";
import {
  AVAILABLE_LANGUAGES,
  DEFAULT_LANGUAGE,
  type LocaleCode,
  localeLoaders,
  normalizeLocale,
  translateDictionary,
} from "../src/lib/i18n/index.ts";
import type { LocaleDictionary } from "../src/lib/i18n/types.ts";

const SRC = new URL("../src/", import.meta.url).pathname;

/** The dictionary folders: one file per language in each. */
const DICTIONARY_FOLDERS = ["lib/i18n/locales", "next/i18n"];
const DICTIONARY_FILE = /^[a-z]{2}(_[A-Z]{2})?\.ts$/;

/** Every language as its own file gives it, with no English filled in. */
const dictionaries = new Map<LocaleCode, LocaleDictionary>();
for (const code of Object.keys(localeLoaders) as LocaleCode[]) {
  dictionaries.set(code, (await localeLoaders[code]()).default);
}
const english = dictionaries.get(DEFAULT_LANGUAGE)!;
const translated = [...dictionaries].filter(
  ([code]) => code !== DEFAULT_LANGUAGE,
);

/** The plural forms a language may add to an English `.other` phrase. */
const EXTRA_FORM = /\.(zero|two|few|many)$/;

/** The English phrase a key translates: itself, or `.other` for an added plural form. */
function englishFor(key: string): string | undefined {
  return key in english
    ? english[key]
    : EXTRA_FORM.test(key)
      ? english[key.replace(EXTRA_FORM, ".other")]
      : undefined;
}

function placeholders(text: string): string[] {
  return [...text.matchAll(/\{\{(\w+)\}\}/g)].map((match) => match[1]!).sort();
}

function sourceFiles(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) {
      return sourceFiles(path);
    }
    return /\.tsx?$/.test(name) ? [path] : [];
  });
}

function dictionaryFiles(folder: string): string[] {
  return readdirSync(join(SRC, folder))
    .filter((name) => DICTIONARY_FILE.test(name))
    .sort();
}

test("every language offered has a dictionary, and every dictionary is offered", () => {
  assert.deepEqual(
    AVAILABLE_LANGUAGES.map((language) => language.code).sort(),
    Object.keys(localeLoaders).sort(),
  );
  const index = readFileSync(join(SRC, "lib/i18n/index.ts"), "utf8");
  const loaded = [...index.matchAll(/import\("\.\/locales\/(\w+\.ts)"\)/g)]
    .map((match) => match[1]!)
    .sort();
  for (const folder of DICTIONARY_FOLDERS) {
    assert.deepEqual(dictionaryFiles(folder), loaded, folder);
  }
  for (const { code } of AVAILABLE_LANGUAGES) {
    assert.equal(normalizeLocale(code), code);
  }
});

test("every language translates every English key", () => {
  for (const [code, dictionary] of translated) {
    const missing = Object.keys(english).filter(
      (key) => !dictionary[key]?.trim(),
    );
    assert.deepEqual(missing, [], `${code} lacks ${missing.length} keys`);
  }
});

test("no language carries a key English does not have", () => {
  for (const [code, dictionary] of translated) {
    const stale = Object.keys(dictionary).filter(
      (key) => englishFor(key) === undefined,
    );
    assert.deepEqual(stale, [], `${code} has ${stale.length} unknown keys`);
  }
});

test("translations keep every placeholder", () => {
  for (const [code, dictionary] of translated) {
    const wrong = Object.keys(dictionary).filter((key) => {
      const source = englishFor(key);
      return (
        source !== undefined &&
        placeholders(dictionary[key]!).join() !== placeholders(source).join()
      );
    });
    assert.deepEqual(wrong, [], `${code} placeholders`);
  }
});

test("a counted phrase has both its English forms", () => {
  const lone = Object.keys(english).filter(
    (key) =>
      key.endsWith(".one") && !(key.replace(/\.one$/, ".other") in english),
  );
  assert.deepEqual(lone, []);
});

// Nothing on screen draws code apart from the words around it.
test("no text writes a backtick", () => {
  for (const [code, dictionary] of dictionaries) {
    for (const [key, text] of Object.entries(dictionary)) {
      assert.ok(!text.includes("`"), `${code} ${key}`);
    }
  }
});

// The translator fills `{{name}}` only; `{name}` would show as typed.
test("no text writes a placeholder in single braces", () => {
  for (const [code, dictionary] of dictionaries) {
    for (const [key, text] of Object.entries(dictionary)) {
      assert.doesNotMatch(
        text.replace(/\{\{\w+\}\}/g, ""),
        /\{\w+\}/,
        `${code} ${key}`,
      );
    }
  }
});

test("a count takes the plural form its language has for it", () => {
  const phrases: LocaleDictionary = {
    "files.one": "{{count}} файл",
    "files.few": "{{count}} файла",
    "files.many": "{{count}} файлов",
    "files.other": "{{count}} файла",
    "every.one": "Каждый час",
    "every.many": "Каждые {{count}} часов",
    "every.other": "Каждые {{count}} часа",
  };
  const say = (key: string, count: number, locale: LocaleCode) =>
    translateDictionary(
      phrases,
      `${key}.${count === 1 ? "one" : "other"}`,
      { count },
      locale,
    );
  assert.equal(say("files", 1, "rus"), "1 файл");
  assert.equal(say("files", 3, "rus"), "3 файла");
  assert.equal(say("files", 5, "rus"), "5 файлов");
  assert.equal(say("files", 21, "rus"), "21 файл");
  // A singular text that does not show the count is for exactly one.
  assert.equal(say("every", 1, "rus"), "Каждый час");
  assert.equal(say("every", 21, "rus"), "Каждые 21 часа");
  assert.equal(say("every", 5, "rus"), "Каждые 5 часов");
  // English has two forms, and a language's extra forms are not read for it.
  assert.equal(say("files", 5, "eng"), "5 файла");
  assert.equal(say("files", 0, "eng"), "0 файла");
});

test("a browser's language finds its closest dictionary", () => {
  const cases: [string, LocaleCode][] = [
    ["en-GB", "eng"],
    ["pt-BR", "por"],
    ["zh", "zho"],
    ["zh-CN", "zho"],
    ["zh-SG", "zho"],
    ["zh-TW", "zh-TW"],
    ["zh-Hant", "zh-TW"],
    ["zh-Hant-HK", "zh-HK"],
    ["zh_HK", "zh-HK"],
    ["ru-RU", "rus"],
    ["nl-BE", "nld"],
    ["cs-CZ", "ces"],
    ["sv-SE", "swe"],
    ["nb-NO", "nor"],
    ["no", "nor"],
    ["sr-Cyrl-RS", "srp"],
    ["el-GR", "ell"],
    ["uk-UA", "ukr"],
    ["he-IL", "eng"],
    ["", "eng"],
  ];
  for (const [given, expected] of cases) {
    assert.equal(normalizeLocale(given), expected, given);
  }
});

test("every key the screens name exists", () => {
  const missing: string[] = [];
  const dictionaryFolder = DICTIONARY_FOLDERS.map((folder) =>
    join(SRC, folder),
  );
  for (const file of sourceFiles(SRC)) {
    if (
      dictionaryFolder.some((folder) => file.startsWith(folder)) &&
      DICTIONARY_FILE.test(file.slice(file.lastIndexOf("/") + 1))
    ) {
      continue;
    }
    const text = readFileSync(file, "utf8");
    for (const match of text.matchAll(/\bt\(\s*"([^"]+)"/g)) {
      if (!(match[1]! in english)) missing.push(`${file}: ${match[1]}`);
    }
    for (const match of text.matchAll(/countLabel\(\s*t,\s*"([^"]+)"/g)) {
      for (const form of ["one", "other"]) {
        if (!(`${match[1]}.${form}` in english))
          missing.push(`${file}: ${match[1]}.${form}`);
      }
    }
    for (const match of text.matchAll(/"(next\.[\w.]+)"/g)) {
      const key = match[1]!;
      if (
        !(key in english) &&
        !(`${key}.one` in english && `${key}.other` in english)
      ) {
        missing.push(`${file}: ${key}`);
      }
    }
  }
  assert.deepEqual(missing, []);
});
