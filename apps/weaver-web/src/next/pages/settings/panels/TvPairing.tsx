// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import {
  formatCountdown,
  formatPairCode,
  PAIR_CODE_CHARACTERS,
  PAIR_CODE_LIFETIME_MS,
  pairLink,
  secondsLeft,
  type PairingView,
} from "@/lib/pairing";
import { qrModules, qrPath } from "@/lib/qr";
import { cn } from "@/lib/utils";
import { TvAlert } from "../../../components/tv";
import { useNow } from "../../../data/clock";
import { settingsIds } from "../../../testids";

/** The address and code another device is let in with, as the TV app shows them. */

const ROUND_TILE = "rounded-[calc(var(--spacing)*4.5)]";

/** Where another device goes, and the code it needs there. */
export function PairingColumn({ view }: { view: PairingView }) {
  const t = useTranslate();
  switch (view.kind) {
    case "waiting":
      return <BlankTile />;
    case "noNetwork":
      return (
        <>
          <BlankTile />
          <TvAlert>{t("next.devices.noNetwork")}</TvAlert>
        </>
      );
    case "failed":
      return (
        <>
          <BlankTile />
          <TvAlert>{t("next.devices.failed")}</TvAlert>
        </>
      );
    case "paused":
      return (
        <>
          <BlankTile />
          <Address address={view.address} />
          <Paused until={view.until} />
        </>
      );
    case "open":
      return (
        <>
          <QrTile link={pairLink(view.address, view.code)} />
          <Address address={view.address} />
          <Code code={view.code} expiresAt={view.expiresAt} />
        </>
      );
  }
}

/** Where the QR code goes while there is none. */
export function BlankTile({ className }: { className?: string }) {
  return (
    <div
      className={cn("size-54 flex-none bg-wv-card", ROUND_TILE, className)}
    />
  );
}

export function QrTile({
  link,
  className,
}: {
  link: string;
  /** Another size for the tile. */
  className?: string;
}) {
  const t = useTranslate();
  const modules = qrModules(link);
  if (modules === null) return <BlankTile className={className} />;
  // White with near-black modules in either appearance, which cameras expect.
  return (
    <div
      className={cn("size-54 flex-none bg-white p-4.5", ROUND_TILE, className)}
    >
      <svg
        role="img"
        aria-label={t("next.devices.qr")}
        data-testid={settingsIds.devicesQr}
        viewBox={`0 0 ${modules.length} ${modules.length}`}
        shapeRendering="crispEdges"
        className="size-full"
      >
        <path d={qrPath(modules)} fill="#10201c" />
      </svg>
    </div>
  );
}

function Labelled({
  label,
  mark,
  children,
}: {
  label: string;
  mark?: string;
  children: ReactNode;
}) {
  return (
    <div className="flex flex-none flex-col gap-2">
      <div className="flex items-center justify-between text-[length:calc(var(--spacing)*4)] text-wv-muted">
        <span>{label}</span>
        {mark === undefined ? null : <span>{mark}</span>}
      </div>
      {children}
    </div>
  );
}

export function Address({ address }: { address: string }) {
  const t = useTranslate();
  return (
    <Labelled label={t("next.devices.address")}>
      <div
        data-testid={settingsIds.devicesAddress}
        className="text-[length:calc(var(--spacing)*6.5)] break-all text-wv-strong"
      >
        {address}
      </div>
    </Labelled>
  );
}

export function Paused({ until }: { until: number }) {
  const t = useTranslate();
  const left = secondsLeft(until, useNow(1000));
  return (
    <TvAlert>{t("next.pair.paused", { time: formatCountdown(left) })}</TvAlert>
  );
}

export function Code({
  code,
  expiresAt,
  countdown = false,
}: {
  code: string;
  expiresAt: number;
  /** Says how long the code has as a bare time, with no bar under it. */
  countdown?: boolean;
}) {
  const t = useTranslate();
  const now = useNow(1000);
  const left = secondsLeft(expiresAt, now);
  const share = Math.min(
    100,
    Math.round((left * 1000 * 100) / PAIR_CODE_LIFETIME_MS),
  );
  return (
    <Labelled
      label={t("next.pair.code")}
      mark={
        countdown
          ? formatCountdown(left)
          : t("next.devices.newCode", { time: formatCountdown(left) })
      }
    >
      <div
        role="img"
        aria-label={formatPairCode(code)}
        data-testid={settingsIds.devicesCode}
        className="flex gap-2"
      >
        {Array.from(code, (character, index) => (
          <span
            key={index}
            className={cn(
              "flex h-17 w-13.5 items-center justify-center rounded-[calc(var(--spacing)*3)] bg-wv-card text-[length:calc(var(--spacing)*9)] font-semibold text-wv-strong",
              index === PAIR_CODE_CHARACTERS / 2 && "ml-5",
            )}
          >
            {character}
          </span>
        ))}
      </div>
      {countdown ? null : (
        <div
          role="progressbar"
          aria-label={t("next.devices.timeLeft")}
          aria-valuemin={0}
          aria-valuemax={100}
          aria-valuenow={share}
          className="h-2 overflow-hidden rounded-full bg-wv-button-hover"
        >
          <div
            style={{ width: `${share}%` }}
            className="h-full rounded-full bg-wv-accent"
          />
        </div>
      )}
    </Labelled>
  );
}
