// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { createRoot } from "react-dom/client";
import { Client, Provider, fetchExchange } from "urql";
import { TranslateContext } from "@/lib/context/translate-context";
import { nextEn } from "@/next/i18n/en";
import { I2pStarterList } from "@/next/pages/settings/panels/I2pStarterList";
import "@/next/theme.css";

const client = new Client({
  url: "/graphql",
  exchanges: [fetchExchange],
  preferGetMethod: false,
});
const dns = new URLSearchParams(location.search).has("dns") ? 1 : null;
createRoot(document.getElementById("root")!).render(
  <Provider value={client}>
    <TranslateContext.Provider
      value={{
        t: (key) => nextEn[key] ?? key,
        uiLanguage: "eng",
        selectedLanguage: { code: "eng", label: "English" },
        setLanguagePreference: () => {},
      }}
    >
      <I2pStarterList dnsProfileId={dns} onChanged={() => {}} />
    </TranslateContext.Provider>
  </Provider>,
);
