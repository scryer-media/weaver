// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useLayoutEffect, useRef } from "react";
import { Navigate, useNavigate } from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { onTv, STRIP } from "../components/tv-frame";
import { TvAction } from "../components/tv-page";
import { NextShell } from "../shell/NextShell";
import { tvIds } from "../testids";
import { LinkPairing } from "./settings/panels/LinkPairing";
import { useLinkPairing } from "./settings/panels/use-link-pairing";

/** The TV app's screen that lets another device in; no other browser has it. */
export function LinkPage() {
  return onTv() ? <TvLink /> : <Navigate to="/" replace />;
}

function TvLink() {
  const t = useTranslate();
  const navigate = useNavigate();
  const pairing = useLinkPairing(true);
  const first = useRef<HTMLButtonElement>(null);
  // Once it is known which button that is, which the page opens without.
  const known = pairing.access !== "unknown";
  useLayoutEffect(() => {
    if (known) first.current?.focus({ preventScroll: true });
  }, [known]);
  return (
    <NextShell title={t("next.nav.linkDevice")}>
      <div
        className={`flex min-h-0 flex-1 bg-wv-list pb-[var(--wv-safe-y)] ${STRIP}`}
      >
        <LinkPairing pairing={pairing} arrangement="beside" firstRef={first}>
          <TvAction
            testId={tvIds.linkedDevices}
            onClick={() => navigate("/settings/devices")}
          >
            {t("next.devices.linked")}
          </TvAction>
        </LinkPairing>
      </div>
    </NextShell>
  );
}
