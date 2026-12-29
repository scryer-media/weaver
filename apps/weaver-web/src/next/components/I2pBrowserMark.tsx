// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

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
