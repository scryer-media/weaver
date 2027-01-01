// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router";
import { NextDataContext, type NextData } from "@/next/data/next-data";
import { Client, CombinedError, Provider } from "urql";
import { fromPromise, fromValue, mergeMap, pipe } from "wonka";
import {
  applyAppearance,
  readEntryAppearance,
  type Appearance,
} from "@/lib/appearance";
import { TranslateContext } from "@/lib/context/translate-context";
import en from "@/lib/i18n/locales/en";
import { PhaseBars } from "@/next/components/PhaseBars";
import { nextEn } from "@/next/i18n/en";
import {
  SettingsShellProvider,
  type PanelFlags,
} from "@/next/pages/settings/framework";
import { SearchRegistry } from "@/next/pages/settings/search";
import { GeneralPanel } from "@/next/pages/settings/panels/GeneralPanel";
import "@/next/fonts.css";
import "@/next/theme.css";

let settings = {
  dataDir: "/data",
  intermediateDir: "",
  completeDir: "",
  cleanupAfterExtract: true,
  deleteFailedJobFiles: true,
  historyRetentionDays: 90,
  maxRetries: 3,
  propagationDelaySecs: 0,
  maxConcurrentNzbs: 10,
  enableSrrdbLookup: false,
  duplicatePolicy: {
    strictActiveOrSuccess: "BLOCK",
    strictFailedOrCancelled: "WARN",
    articleLayoutActiveOrSuccess: "PAUSE",
    articleLayoutFailedOrCancelled: "WARN",
    articleSet: "WARN",
    normalizedName: "WARN",
  },
};
// A list is stored: the daemon says so, and never sends the list itself.
let archive: { hasPasswords: boolean; passwordFile: string | null } = {
  hasPasswords: true,
  passwordFile: "/data/archive-passwords.txt",
};
// The unwanted extension list, saved apart from the rest and normalized as the daemon does.
let extensions = [
  "bat",
  "cmd",
  "com",
  "exe",
  "js",
  "lnk",
  "msi",
  "ps1",
  "scr",
  "vbs",
];
let extensionAction = "FAIL_JOB";
// Keep the fixture daemon's stored appearance across a reload of this tab.
const appearanceKey = "general-panel-fixture-appearance";
const savedAppearance = sessionStorage.getItem(appearanceKey);
let appearance = savedAppearance
  ? (JSON.parse(savedAppearance) as Appearance)
  : readEntryAppearance();
applyAppearance(appearance);

// A machine that can run more than one hardware profile, so the panel offers the choice.
const option = (profile: string, threads: number) => ({
  profile,
  sevenzDecodeMemoryBytes: threads * 256 * 1024 ** 2,
  decodeThreads: threads,
  extractThreads: threads,
  maxConcurrentDownloads: null,
});
const hardwareProfile = {
  selected: "PERFORMANCE",
  active: "PERFORMANCE",
  scheduled: null,
  recommended: "BALANCED",
  available: ["EFFICIENT", "BALANCED", "PERFORMANCE"],
  options: [
    option("EFFICIENT", 2),
    option("BALANCED", 4),
    option("PERFORMANCE", 8),
  ],
  detected: { memoryBytes: 32 * 1024 ** 3, cores: 10 },
};

const sent: { name: string; variables: Record<string, unknown> }[] = [];
// Every state the panel gave the top bar, in order.
const flags: PanelFlags[] = [];
// A mutation named here is refused with that message instead of stored.
const refuse: Record<string, string> = {};
const appearanceSave = {
  pending: Promise.resolve(),
  resume: () => {},
  pause() {
    this.pending = new Promise<void>((resolve) => {
      this.resume = resolve;
    });
  },
};
const actionsRef: { current: { save: () => void; revert: () => void } | null } =
  { current: null };
Object.assign(window, {
  generalPanelFixture: {
    sent,
    flags,
    refuse,
    appearanceSave,
    actions: actionsRef,
  },
});

// What each save stores, applied as the daemon applies it, and what it answers with.
function store(name: string, variables: Record<string, unknown>): unknown {
  if (name === "UpdateSettings") {
    const input = variables.input as Record<string, unknown>;
    const { duplicatePolicy, ...rest } = input;
    settings = {
      ...settings,
      ...rest,
      duplicatePolicy: {
        ...settings.duplicatePolicy,
        ...(duplicatePolicy as object | undefined),
      },
    };
    return { updateSettings: settings };
  }
  if (name === "UpdateArchivePasswordSettings") {
    const { passwords, passwordFile } = variables as {
      passwords?: string[];
      passwordFile?: string | null;
    };
    archive = {
      hasPasswords:
        passwords === undefined
          ? archive.hasPasswords
          : passwords.some((entry) => entry.trim() !== ""),
      passwordFile:
        passwordFile === undefined ? archive.passwordFile : passwordFile,
    };
    return { updateArchivePasswordSettings: archive };
  }
  if (name === "SetUnacceptableExtensions") {
    extensions = [
      ...new Set(
        (variables as { extensions: string[] }).extensions.map((entry) =>
          entry.toLowerCase(),
        ),
      ),
    ].sort();
    return { setUnacceptableExtensions: extensions };
  }
  if (name === "SetUnwantedExtensionAction") {
    extensionAction = (variables as { action: string }).action;
    return { setUnwantedExtensionAction: extensionAction };
  }
  if (name === "UpdateWebAppearance") {
    const { input } = variables as { input: Partial<Appearance> };
    appearance = { ...appearance, ...input };
    sessionStorage.setItem(appearanceKey, JSON.stringify(appearance));
    return { updateWebAppearance: appearance };
  }
  return {};
}

// Appearance saves can wait for the test to release the fixture's answer.
const client = new Client({
  url: "http://fixture.invalid/graphql",
  exchanges: [
    () => (operations) =>
      pipe(
        operations,
        mergeMap((operation) => {
          const definition = operation.query.definitions.find(
            (entry) => entry.kind === "OperationDefinition",
          );
          const name =
            definition?.kind === "OperationDefinition"
              ? (definition.name?.value ?? "")
              : "";
          if (operation.kind === "mutation") {
            const variables = operation.variables as Record<string, unknown>;
            sent.push({ name, variables });
            const argumentsForStore = { ...variables };
            if (
              name === "UpdateArchivePasswordSettings" &&
              definition?.kind === "OperationDefinition"
            ) {
              const field = definition.selectionSet.selections.find(
                (entry) =>
                  entry.kind === "Field" &&
                  entry.name.value === "updateArchivePasswordSettings",
              );
              // Match the daemon: a referenced, absent file variable resolves to
              // null; only omitting the argument itself leaves the stored file alone.
              if (
                field?.kind === "Field" &&
                field.arguments?.some(
                  (argument) => argument.name.value === "passwordFile",
                ) &&
                !("passwordFile" in variables)
              ) {
                argumentsForStore.passwordFile = null;
              }
            }
            const answer = () => {
              const refusal = refuse[name];
              return {
                operation,
                data:
                  refusal === undefined
                    ? store(name, argumentsForStore)
                    : undefined,
                error:
                  refusal === undefined
                    ? undefined
                    : new CombinedError({
                        graphQLErrors: [{ message: refusal }],
                      }),
                stale: false,
                hasNext: false,
              };
            };
            return name === "UpdateWebAppearance"
              ? fromPromise(appearanceSave.pending.then(answer))
              : fromValue(answer());
          }
          const answer =
            name === "Settings"
              ? { settings, globalState: null }
              : name === "ArchivePasswordSettings"
                ? { archivePasswordSettings: archive }
                : name === "HardwareProfile"
                  ? { hardwareProfile }
                  : name === "UnacceptableExtensions"
                    ? {
                        postProcessingSettings: {
                          unacceptableExtensions: extensions,
                          unwantedExtensionAction: extensionAction,
                        },
                      }
                    : {};
          return fromValue({
            operation,
            data: answer,
            stale: false,
            hasNext: false,
          });
        }),
      ),
  ],
});

const dictionary = { ...en, ...nextEn } as Record<string, string>;
const status = document.getElementById("status")!;
const shell = {
  search: "",
  actionsRef,
  controlsHost: document.getElementById("controls"),
  registry: new SearchRegistry(),
  setFlags: (next: PanelFlags) => {
    flags.push(next);
    status.textContent =
      `${next.dirty ? "dirty" : "clean"} ${typeof next.status === "string" ? next.status : ""}`.trim();
  },
};

createRoot(document.getElementById("root")!).render(
  <Provider value={client}>
    <TranslateContext.Provider
      value={{
        t: (key, values) =>
          Object.entries(values ?? {}).reduce(
            (text, [name, value]) =>
              text.replaceAll(`{{${name}}}`, String(value)),
            dictionary[key] ?? key,
          ),
        uiLanguage: "eng",
        selectedLanguage: { code: "eng", label: "English" },
        setLanguagePreference: () => {},
      }}
    >
      <MemoryRouter>
        <SettingsShellProvider {...shell}>
          <main className="mx-auto max-w-[1400px] p-8">
            <NextDataContext.Provider value={{ torrents: "on" } as NextData}>
              <GeneralPanel />
            </NextDataContext.Provider>
            <div
              data-testid="appearance-list-sample"
              className="bg-wv-list text-wv-fg"
            >
              <PhaseBars
                job={{ progress: 1 }}
                view={{ status: "DOWNLOADING", bars: [] }}
                height={11}
                barClassName="w-24"
              />
            </div>
          </main>
        </SettingsShellProvider>
      </MemoryRouter>
    </TranslateContext.Provider>
  </Provider>,
);
