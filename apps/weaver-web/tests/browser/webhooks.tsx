// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter, Route, Routes } from "react-router";
import { Client, Provider, fetchExchange } from "urql";
import { TranslateContext } from "@/lib/context/translate-context";
import en from "@/lib/i18n/locales/en";
import { PasswordManagersKeptOut } from "@/lib/password-manager";
import { nextEn } from "@/next/i18n/en";
import { NextDataContext, type NextData } from "@/next/data/next-data";
import { WebhookDeliveriesPanel } from "@/next/pages/settings/panels/WebhookDeliveriesPanel";
import { WebhooksPanel } from "@/next/pages/settings/panels/WebhooksPanel";
import {
  SettingsShellProvider,
  type PanelFlags,
} from "@/next/pages/settings/framework";
import { SearchRegistry } from "@/next/pages/settings/search";
import "@/next/fonts.css";
import "@/next/theme.css";

// The webhooks screens over the server the test answers /graphql with; `?deliveries=ID` opens on what one webhook sent.
const query = new URLSearchParams(location.search);

const dictionary: Record<string, string> = { ...en, ...nextEn };
const translate = {
  t: (key: string, values?: Record<string, unknown>) =>
    Object.entries(values ?? {}).reduce(
      (text, [name, value]) => text.replaceAll(`{{${name}}}`, String(value)),
      dictionary[key] ?? key,
    ),
  uiLanguage: "eng" as const,
  selectedLanguage: { code: "eng" as const, label: "English" },
  setLanguagePreference: () => {},
};
const client = new Client({
  url: "/graphql",
  exchanges: [fetchExchange],
  preferGetMethod: false,
  requestPolicy: "network-only",
});
const status = document.getElementById("status")!;
const shell = {
  search: "",
  actionsRef: { current: null },
  setFlags: (flags: PanelFlags) => {
    status.textContent = typeof flags.status === "string" ? flags.status : "";
  },
  controlsHost: document.getElementById("controls"),
  registry: new SearchRegistry(),
};
const start = query.has("deliveries")
  ? `/settings/webhooks/deliveries?webhook=${query.get("deliveries")}`
  : "/settings/webhooks/configuration";
createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <Provider value={client}>
      <TranslateContext.Provider value={translate}>
        <MemoryRouter initialEntries={[start]}>
          <SettingsShellProvider {...shell}>
            <main className="mx-auto flex max-w-[1400px] flex-col sm:p-8">
              <NextDataContext.Provider value={{ torrents: "on" } as NextData}>
                <PasswordManagersKeptOut value>
                  <Routes>
                    <Route
                      path="/settings/webhooks/configuration"
                      element={<WebhooksPanel />}
                    />
                    <Route
                      path="/settings/webhooks/deliveries"
                      element={<WebhookDeliveriesPanel />}
                    />
                  </Routes>
                </PasswordManagersKeptOut>
              </NextDataContext.Provider>
            </main>
          </SettingsShellProvider>
        </MemoryRouter>
      </TranslateContext.Provider>
    </Provider>
  </StrictMode>,
);
