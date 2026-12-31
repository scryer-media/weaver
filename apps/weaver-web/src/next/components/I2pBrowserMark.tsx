// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { androidApp } from "@/lib/android-bridge";
import {
  browserExtensionKey,
  browserFamily,
  extensionSource,
  type BrowserExtension,
  type ExtensionSource,
} from "@/lib/browser-extension";
import { useTranslate } from "@/lib/context/translate-context";
import { i2pBrowserCheckKey, type I2pBrowserCheck } from "@/lib/i2p";
import {
  StatusMark,
  type NetworkTone,
} from "../features/networking/presentation";
import { useBrowserExtension } from "../data/use-browser-extension";
import { testIds } from "../testids";
import { SecondaryLink } from "./controls";

const TONE: Record<I2pBrowserCheck, NetworkTone> = {
  USING_PROXY: "ok",
  NOT_USING_PROXY: "warn",
  UNKNOWN: "idle",
};

const EXTENSION_TONE: Record<BrowserExtension["kind"], NetworkTone> = {
  LINKED: "ok",
  NOT_FOUND: "idle",
};

/** Whether this browser has the extension linked to this Weaver. */
export function BrowserExtensionMark({
  extension: { kind },
}: {
  extension: BrowserExtension;
}) {
  const t = useTranslate();
  return (
    <span role="status">
      <StatusMark
        state={kind}
        tone={EXTENSION_TONE[kind]}
        label={t(browserExtensionKey[kind])}
        testId={testIds.field("i2p-browsing-extension")}
      />
    </span>
  );
}

/** Whether this browser uses the browser proxy; null until that is found. */
export function I2pBrowserMark({ check }: { check: I2pBrowserCheck | null }) {
  const t = useTranslate();
  return (
    <span role="status">
      <StatusMark
        state={check ?? "CHECKING"}
        tone={check === null ? "busy" : TONE[check]}
        label={t(
          check === null ? "next.common.loading" : i2pBrowserCheckKey[check],
        )}
        testId={testIds.field("i2p-browsing-this-browser")}
      />
    </span>
  );
}

/** Where this browser gets the extension; null when it has it or cannot. */
export function useExtensionSource(): {
  extension: BrowserExtension;
  source: ExtensionSource | null;
} {
  const extension = useBrowserExtension();
  // The Android app's own window takes no extension.
  const source =
    androidApp() === null
      ? extensionSource(extension, browserFamily(navigator.userAgent))
      : null;
  return { extension, source };
}

/** The way to the extension, for a browser that can get it and has not. */
export function ExtensionInstallLink({
  source,
  testId,
}: {
  source: ExtensionSource | null;
  testId: string;
}) {
  const t = useTranslate();
  if (source === null) return null;
  return (
    <SecondaryLink {...extensionLink(source)} testId={testId}>
      {t("next.i2p.browsing.getExtension")}
    </SecondaryLink>
  );
}

// A store opens beside Weaver; the file is installed from this page.
function extensionLink(from: ExtensionSource): {
  href: string;
  newTab: boolean;
} {
  switch (from.kind) {
    case "STORE":
      return { href: from.href, newTab: true };
    case "FILE":
      return {
        href: new URL(from.path, document.baseURI).href,
        newTab: false,
      };
  }
}
