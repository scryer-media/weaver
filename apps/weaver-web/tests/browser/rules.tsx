// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter, useLocation } from "react-router";
import { Client, Provider, fetchExchange } from "urql";
import { TranslateContext } from "@/lib/context/translate-context";
import en from "@/lib/i18n/locales/en";
import { interpolate } from "@/lib/i18n/types";
import { PasswordManagersKeptOut } from "@/lib/password-manager";
import { nextEn } from "@/next/i18n/en";
import { NextDataContext, type NextData } from "@/next/data/next-data";
import { RulesPanel } from "@/next/pages/settings/panels/RulesPanel";
import {
  SettingsShellProvider,
  type PanelFlags,
} from "@/next/pages/settings/framework";
import { SearchRegistry } from "@/next/pages/settings/search";
import "@/next/fonts.css";
import "@/next/theme.css";
import { graphql, requests, rules, store, tagPrivate } from "./rules-api";

const fixture = {
  requests,
  /** Another page changes what a rule matches. */
  setMatches(id: number, matches: number) {
    const rule = rules.find((entry) => entry.row.id === id)!;
    rule.counts.matches = matches;
    rule.row.matches = matches;
  },
  /** Another page saves the rule. */
  saveElsewhere(id: number) {
    const rule = rules.find((entry) => entry.row.id === id)!;
    rule.row.revision += 1;
    store(rule, { model: tagPrivate }, rule.row.revision);
  },
  address: "",
};
Object.assign(window, { rulesFixture: fixture });

const client = new Client({
  url: "/graphql",
  exchanges: [fetchExchange],
  preferGetMethod: false,
});
const originalFetch = window.fetch.bind(window);
window.fetch = async (request, init) => {
  const url = new URL(String(request), document.baseURI);
  if (url.pathname !== "/graphql") return originalFetch(request, init);
  const body = JSON.parse(String(init?.body));
  return Response.json(
    structuredClone(graphql(body.operationName, body.variables)),
  );
};

/* ------------------------------------------------------------------ shell */

function Address() {
  const { pathname, search } = useLocation();
  fixture.address = `${pathname}${search}`;
  return null;
}
const dictionary: Record<string, string> = { ...en, ...nextEn };
const status = document.getElementById("status")!;
const shellActions = {
  current: null as { save: () => void; revert: () => void } | null,
};
const save = document.getElementById("save") as HTMLButtonElement;
save.addEventListener("click", () => shellActions.current?.save());
const shell = {
  search: "",
  actionsRef: shellActions,
  setFlags: (flags: PanelFlags) => {
    status.textContent = typeof flags.status === "string" ? flags.status : "";
    save.disabled = !flags.dirty || flags.busy;
  },
  controlsHost: document.getElementById("controls"),
  registry: new SearchRegistry(),
};
createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <Provider value={client}>
      <TranslateContext.Provider
        value={{
          t: (key, values) => interpolate(dictionary[key] ?? key, values),
          uiLanguage: "eng",
          selectedLanguage: { code: "eng", label: "English" },
          setLanguagePreference: () => {},
        }}
      >
        <MemoryRouter initialEntries={[`/settings/rules${location.search}`]}>
          <Address />
          <SettingsShellProvider {...shell}>
            <main className="mx-auto flex max-w-[1400px] flex-col p-8">
              <NextDataContext.Provider value={{ torrents: "on" } as NextData}>
                <PasswordManagersKeptOut value>
                  <RulesPanel />
                </PasswordManagersKeptOut>
              </NextDataContext.Provider>
            </main>
          </SettingsShellProvider>
        </MemoryRouter>
      </TranslateContext.Provider>
    </Provider>
  </StrictMode>,
);
