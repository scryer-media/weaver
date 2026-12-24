// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// First: the setup code and the pairing code leave the address before any
// other module reads it.
import "./lib/setup-fragment";
import "./lib/pair-fragment";
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./App";
import { AppErrorBoundary } from "./lib/error-page";
import { watchForSignOut } from "./lib/login-required";
import { installShiftClickRange } from "./lib/shift-click-range";
import "./next/fonts.css";
import { androidApp, startAndroidBridge } from "./lib/android-bridge";
import { applyTvViewport } from "./next/shell/shell-layout";
import { applyIosViewport } from "./lib/ios-app";
import { startDesktopBridge } from "./lib/desktop-bridge";
import {
  holdKeyboardUntilEnter,
  keepFocusOnRemoval,
  returnToKeptFocus,
  steerRemoteArrows,
} from "./lib/android-focus";
import {
  applyAppearance,
  readEntryAppearance,
  syncBrowserThemeColor,
} from "./lib/appearance";

applyAppearance(readEntryAppearance());
startAndroidBridge();
applyTvViewport();
applyIosViewport();
startDesktopBridge();
if (androidApp() === "tv") {
  keepFocusOnRemoval();
  steerRemoteArrows();
  holdKeyboardUntilEnter();
  returnToKeptFocus();
}
window
  .matchMedia("(prefers-color-scheme: dark)")
  .addEventListener("change", syncBrowserThemeColor);

if (import.meta.env.DEV) {
  // React 19's dev builds emit a `performance.measure` per component per
  // commit for the DevTools performance tracks, and the browser retains User
  // Timing entries without limit — in renderer memory the JS heap profiler
  // never shows. On the queue page, which commits its whole tree several
  // times a second under load, that is megabytes per second: measured at
  // ~150 MB/min of renderer RSS with ~500k retained entries, crashing the
  // tab inside 15 minutes. The tracks stream to an attached profiler live,
  // so periodically dropping the retained buffer costs the tooling nothing.
  window.setInterval(() => {
    performance.clearMeasures();
    performance.clearMarks();
  }, 30_000);
}

watchForSignOut();
installShiftClickRange();

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <AppErrorBoundary>
      <App />
    </AppErrorBoundary>
  </StrictMode>,
);
