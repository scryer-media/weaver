// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "./types.ts";
import { DEFAULT_LANGUAGE, interpolate } from "./types.ts";

export { DEFAULT_LANGUAGE } from "./types.ts";

export type LocaleCode =
  | "eng"
  | "spa"
  | "zho"
  | "zh-HK"
  | "zh-TW"
  | "fra"
  | "por"
  | "jpn"
  | "deu"
  | "ita"
  | "kor"
  | "rus"
  | "nld"
  | "ces"
  | "dan"
  | "ell"
  | "fin"
  | "hun"
  | "nor"
  | "pol"
  | "ron"
  | "srp"
  | "swe"
  | "tur"
  | "ukr";

export type LanguageOption = {
  code: LocaleCode;
  label: string;
};

type LocaleLoader = () => Promise<{ default: LocaleDictionary }>;

const LOCALE_ALIASES: Record<string, LocaleCode> = {
  en: "eng",
  es: "spa",
  zh: "zho",
  "zh-cn": "zho",
  "zh-hans": "zho",
  "zh-hant": "zh-TW",
  "zh-hk": "zh-HK",
  "zh-mo": "zh-HK",
  "zh-tw": "zh-TW",
  "zh-hant-hk": "zh-HK",
  "zh-hant-mo": "zh-HK",
  "zh-hant-tw": "zh-TW",
  fr: "fra",
  pt: "por",
  de: "deu",
  ja: "jpn",
  it: "ita",
  ko: "kor",
  ru: "rus",
  nl: "nld",
  cs: "ces",
  da: "dan",
  el: "ell",
  fi: "fin",
  hu: "hun",
  nb: "nor",
  pl: "pol",
  ro: "ron",
  sr: "srp",
  sv: "swe",
  tr: "tur",
  uk: "ukr",
  no: "nor",
};

export const localeLoaders: Record<LocaleCode, LocaleLoader> = {
  eng: () => import("./locales/en.ts"),
  spa: () => import("./locales/es.ts"),
  zho: () => import("./locales/zh.ts"),
  "zh-HK": () => import("./locales/zh_HK.ts"),
  "zh-TW": () => import("./locales/zh_TW.ts"),
  fra: () => import("./locales/fr.ts"),
  por: () => import("./locales/pt.ts"),
  jpn: () => import("./locales/ja.ts"),
  deu: () => import("./locales/de.ts"),
  ita: () => import("./locales/it.ts"),
  kor: () => import("./locales/ko.ts"),
  rus: () => import("./locales/ru.ts"),
  nld: () => import("./locales/nl.ts"),
  ces: () => import("./locales/cs.ts"),
  dan: () => import("./locales/da.ts"),
  ell: () => import("./locales/el.ts"),
  fin: () => import("./locales/fi.ts"),
  hun: () => import("./locales/hu.ts"),
  nor: () => import("./locales/nb.ts"),
  pol: () => import("./locales/pl.ts"),
  ron: () => import("./locales/ro.ts"),
  srp: () => import("./locales/sr.ts"),
  swe: () => import("./locales/sv.ts"),
  tur: () => import("./locales/tr.ts"),
  ukr: () => import("./locales/uk.ts"),
};

/** The tag `Intl` knows each language by; it decides the plural form of a count. */
const INTL_TAGS: Record<LocaleCode, string> = {
  eng: "en",
  spa: "es",
  zho: "zh-CN",
  "zh-HK": "zh-HK",
  "zh-TW": "zh-TW",
  fra: "fr",
  por: "pt",
  jpn: "ja",
  deu: "de",
  ita: "it",
  kor: "ko",
  rus: "ru",
  nld: "nl",
  ces: "cs",
  dan: "da",
  ell: "el",
  fin: "fi",
  hun: "hu",
  nor: "nb",
  pol: "pl",
  ron: "ro",
  srp: "sr",
  swe: "sv",
  tur: "tr",
  ukr: "uk",
};

const localeDictionaryCache = new Map<LocaleCode, Promise<LocaleDictionary>>();

export const AVAILABLE_LANGUAGES: LanguageOption[] = [
  { code: "eng", label: "English" },
  { code: "ces", label: "Čeština" },
  { code: "dan", label: "Dansk" },
  { code: "deu", label: "Deutsch" },
  { code: "spa", label: "Español" },
  { code: "fra", label: "Français" },
  { code: "ita", label: "Italiano" },
  { code: "hun", label: "Magyar" },
  { code: "nld", label: "Nederlands" },
  { code: "nor", label: "Norsk bokmål" },
  { code: "pol", label: "Polski" },
  { code: "por", label: "Português" },
  { code: "ron", label: "Română" },
  { code: "fin", label: "Suomi" },
  { code: "swe", label: "Svenska" },
  { code: "tur", label: "Türkçe" },
  { code: "ell", label: "Ελληνικά" },
  { code: "rus", label: "Русский" },
  { code: "srp", label: "Српски" },
  { code: "ukr", label: "Українська" },
  { code: "jpn", label: "日本語" },
  { code: "kor", label: "한국어" },
  { code: "zho", label: "简体中文" },
  { code: "zh-HK", label: "繁體中文（香港）" },
  { code: "zh-TW", label: "繁體中文（台灣）" },
];

function cachedLocaleDictionary(code: LocaleCode): Promise<LocaleDictionary> {
  const existing = localeDictionaryCache.get(code);
  if (existing) {
    return existing;
  }

  const next = localeLoaders[code]().then((module) => module.default);
  localeDictionaryCache.set(code, next);
  return next;
}

export function getLanguageLabel(code: string): string {
  const normalized = normalizeLocale(code);
  return (
    AVAILABLE_LANGUAGES.find((language) => language.code === normalized)
      ?.label ?? normalized
  );
}

export async function loadLocaleDictionary(
  code: string | null | undefined,
): Promise<LocaleDictionary> {
  const key = normalizeLocale(code);
  if (key === DEFAULT_LANGUAGE) {
    try {
      return await cachedLocaleDictionary(key);
    } catch {
      return {};
    }
  }

  try {
    const [fallback, selected] = await Promise.all([
      cachedLocaleDictionary(DEFAULT_LANGUAGE),
      cachedLocaleDictionary(key),
    ]);
    return { ...fallback, ...selected };
  } catch {
    try {
      return await cachedLocaleDictionary(DEFAULT_LANGUAGE);
    } catch {
      return {};
    }
  }
}

export function normalizeLocale(code?: string | null): LocaleCode {
  const normalized = code?.toLowerCase().trim().replaceAll("_", "-");
  if (!normalized) {
    return DEFAULT_LANGUAGE;
  }

  // The whole tag first, so a regional choice such as zh-TW is not read as zh.
  let tag = normalized;
  for (;;) {
    const exact = AVAILABLE_LANGUAGES.find(
      (language) => language.code.toLowerCase() === tag,
    );
    if (exact) {
      return exact.code;
    }
    const alias = LOCALE_ALIASES[tag];
    if (alias) {
      return alias;
    }
    const cut = tag.lastIndexOf("-");
    if (cut < 0) {
      return DEFAULT_LANGUAGE;
    }
    tag = tag.slice(0, cut);
  }
}

const COUNT_FORM = /\.other$/;
const pluralRules = new Map<LocaleCode, Intl.PluralRules>();

function pluralCategory(locale: LocaleCode, count: number): string {
  let rules = pluralRules.get(locale);
  if (!rules) {
    rules = new Intl.PluralRules(INTL_TAGS[locale]);
    pluralRules.set(locale, rules);
  }
  return rules.select(count);
}

/**
 * The key for a counted phrase in a language with more plural forms than
 * English. A caller picks `<key>.one` for exactly one and `<key>.other` for
 * any other count. For that other count a language may also carry
 * `<key>.zero`, `<key>.two`, `<key>.few` or `<key>.many`, named as `Intl`
 * names them, and the one that fits the count is used. A count the language
 * treats as singular, such as 21 in Russian, takes `<key>.one` when that text
 * shows the count.
 */
function countFormKey(
  dictionary: LocaleDictionary,
  locale: LocaleCode,
  key: string,
  count: unknown,
): string {
  if (
    typeof count !== "number" ||
    !Number.isFinite(count) ||
    count === 1 ||
    !COUNT_FORM.test(key)
  ) {
    return key;
  }
  const category = pluralCategory(locale, count);
  if (category === "other") {
    return key;
  }
  const form = key.replace(COUNT_FORM, `.${category}`);
  const text = dictionary[form];
  if (text === undefined) {
    return key;
  }
  return category === "one" && !text.includes("{{count}}") ? key : form;
}

export function translateDictionary(
  dictionary: LocaleDictionary | null | undefined,
  key: string,
  values?: Record<string, string | number | boolean | null | undefined>,
  locale: LocaleCode = DEFAULT_LANGUAGE,
): string {
  const form = dictionary
    ? countFormKey(dictionary, locale, key, values?.count)
    : key;
  const template = dictionary?.[form] ?? key;
  return interpolate(template, values);
}
