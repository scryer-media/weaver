// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef } from "react";
import { Navigate, useNavigate } from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { pairLink, type PairingView } from "@/lib/pairing";
import { onTv, TvAlert } from "../components/tv";
import { STRIP, TvAction, useTvPageFocus } from "../components/tv-page";
import { NextShell } from "../shell/NextShell";
import { tvIds } from "../testids";
import {
  Address,
  BlankTile,
  Code,
  Paused,
  QrTile,
} from "./settings/panels/TvPairing";
import { AllowOtherDevices } from "./settings/panels/AllowOtherDevices";
import { useLinkPairing } from "./settings/panels/use-link-pairing";

const TILE = "size-85 rounded-[calc(var(--spacing)*5)] p-5.5";

/** The TV app's screen that lets another device in; no other browser has it. */
export function LinkPage() {
  return onTv() ? <TvLink /> : <Navigate to="/" replace />;
}

function TvLink() {
  const t = useTranslate();
  const navigate = useNavigate();
  const { view, access, allow, renew } = useLinkPairing(true);
  const devices = useRef<HTMLButtonElement>(null);
  const first = useRef<HTMLButtonElement>(null);
  useTvPageFocus(view === null ? devices : first);
  return (
    <NextShell title={t("next.nav.linkDevice")}>
      <div
        className={`flex min-h-0 flex-1 items-center gap-14 bg-wv-list pb-4.5 ${STRIP}`}
      >
        <div className="flex-none rounded-[calc(var(--spacing)*7.5)] border border-wv-card-line bg-wv-card p-4.5">
          {view?.kind === "open" ? (
            <QrTile link={pairLink(view.address, view.code)} className={TILE} />
          ) : (
            <BlankTile className={TILE} />
          )}
        </div>
        <div className="flex min-w-0 flex-1 flex-col items-start gap-7.5">
          {view === null ? null : <LinkFacts view={view} />}
          <AllowOtherDevices access={access} allow={allow} />
          <div className="flex gap-3.5">
            {view === null ? null : (
              <TvAction ref={first} testId={tvIds.newCode} onClick={renew}>
                {t("next.devices.renew")}
              </TvAction>
            )}
            <TvAction
              ref={devices}
              testId={tvIds.linkedDevices}
              onClick={() => navigate("/settings/devices")}
            >
              {t("next.devices.linked")}
            </TvAction>
          </div>
        </div>
      </div>
    </NextShell>
  );
}

function LinkFacts({ view }: { view: PairingView }) {
  const t = useTranslate();
  switch (view.kind) {
    case "waiting":
      return null;
    case "noNetwork":
      return <TvAlert>{t("next.devices.noNetwork")}</TvAlert>;
    case "failed":
      return <TvAlert>{t("next.devices.failed")}</TvAlert>;
    case "paused":
      return (
        <>
          <Address address={view.address} />
          <Paused until={view.until} />
        </>
      );
    case "open":
      return (
        <>
          <Address address={view.address} />
          <Code code={view.code} expiresAt={view.expiresAt} countdown />
        </>
      );
  }
}
