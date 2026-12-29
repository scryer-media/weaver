// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  browserExtensionKey,
  type BrowserExtension,
} from "@/lib/browser-extension";
import { useTranslate } from "@/lib/context/translate-context";
import { i2pBrowserCheckKey, type I2pBrowserCheck } from "@/lib/i2p";
import {
  StatusMark,
  type NetworkTone,
} from "../features/networking/presentation";
import { testIds } from "../testids";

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
