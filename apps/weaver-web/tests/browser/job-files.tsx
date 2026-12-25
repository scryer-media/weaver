// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { createRoot } from "react-dom/client";
import { startAndroidBridge } from "@/lib/android-bridge";
import { applyAppearance, readEntryAppearance } from "@/lib/appearance";
import { TranslateContext } from "@/lib/context/translate-context";
import { translateDictionary } from "@/lib/i18n";
import en from "@/lib/i18n/locales/en";
import { useTouchLayout } from "@/next/components/use-touch-layout";
import { nextEn } from "@/next/i18n/en";
import { JobOutputFiles, type OutputFile } from "@/next/pages/JobOutputFiles";
import "@/next/fonts.css";
import "@/next/theme.css";

/*
 * A finished job's output files on their own, as the job page shows them,
 * with the Android app's bridge started as the app starts it. `?archived`
 * makes them the record of an archived entry.
 */

const query = new URLSearchParams(location.search);
applyAppearance({ ...readEntryAppearance(), progressColors: [] });
startAndroidBridge();

const files: OutputFile[] = [
  {
    name: "Sintel 2160p.mkv",
    path: "/storage/Download/Weaver/Films/Sintel 2160p.mkv",
    sizeBytes: 4.6 * 1024 ** 3,
  },
  {
    name: "Tears of Steel 2160p.mkv",
    path: "/storage/Download/Weaver/Films/Extras/Tears of Steel 2160p.mkv",
    sizeBytes: 6.3 * 1024 ** 3,
  },
  {
    name: "Cosmos Laundromat 1080p.mkv",
    path: "/storage/Download/Weaver/Films/Cosmos Laundromat 1080p.mkv",
    sizeBytes: 2.1 * 1024 ** 3,
  },
];

const fetched: string[] = [];
Object.assign(window, { jobFilesFixture: { fetched } });

function Fixture() {
  const touch = useTouchLayout();
  const [report, setReport] = useState("");
  return (
    <main className="min-h-screen bg-wv-app py-4 text-wv-fg">
      <JobOutputFiles
        files={files}
        fileTotal={files.length}
        totalBytes={files.reduce((sum, file) => sum + file.sizeBytes, 0)}
        outputDir="/storage/Download/Weaver/Films"
        archived={query.has("archived")}
        touch={touch}
        more={null}
        onDownload={(file) => fetched.push(file.path)}
        onReport={setReport}
      />
      <output aria-label="Report">{report}</output>
    </main>
  );
}

createRoot(document.getElementById("root")!).render(
  <TranslateContext.Provider
    value={{
      t: (key, values) =>
        translateDictionary(
          { ...en, ...nextEn } as Record<string, string>,
          key,
          values,
        ),
      uiLanguage: "eng",
      selectedLanguage: { code: "eng", label: "English" },
      setLanguagePreference: () => {},
    }}
  >
    <Fixture />
  </TranslateContext.Provider>,
);
