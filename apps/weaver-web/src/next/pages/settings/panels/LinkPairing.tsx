// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode, Ref } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { pairLink, type PairingView } from "@/lib/pairing";
import { cn } from "@/lib/utils";
import { TvAlert } from "../../../components/tv";
import { TvAction } from "../../../components/tv-page";
import { tvIds } from "../../../testids/tv";
import { AllowOtherDevices } from "./AllowOtherDevices";
import { Address, BlankTile, Code, Paused, QrTile } from "./TvPairing";
import type { useLinkPairing } from "./use-link-pairing";

/** How the tile and the facts stand: side by side over a page, one over the other beside a list. */
export type LinkArrangement = "beside" | "stacked";

const ARRANGED: Record<
  LinkArrangement,
  { body: string; tile: string; facts: string }
> = {
  beside: {
    body: "min-h-0 flex-1 items-center gap-14",
    tile: "size-85 rounded-[calc(var(--spacing)*5)] p-5.5",
    facts: "flex-1 gap-7.5",
  },
  stacked: {
    body: "flex-none flex-col items-start gap-6",
    tile: "size-58 rounded-[calc(var(--spacing)*5)] p-4.5",
    facts: "gap-6",
  },
};

/** The live way to let another device in: its QR code, its address and its code. */
export function LinkPairing({
  pairing: { view, access, allow, renew },
  arrangement,
  firstRef,
  children,
}: {
  pairing: ReturnType<typeof useLinkPairing>;
  arrangement: LinkArrangement;
  /** On the button that comes first: New code, or the way to turn codes on. */
  firstRef?: Ref<HTMLButtonElement>;
  /** The buttons after New code. */
  children?: ReactNode;
}) {
  const t = useTranslate();
  const { body, tile, facts } = ARRANGED[arrangement];
  return (
    <div className={cn("flex", body)}>
      <div className="flex-none rounded-[calc(var(--spacing)*7.5)] border border-wv-card-line bg-wv-card p-4.5">
        {view?.kind === "open" ? (
          <QrTile link={pairLink(view.address, view.code)} className={tile} />
        ) : (
          <BlankTile className={tile} />
        )}
      </div>
      <div className={cn("flex min-w-0 flex-col items-start", facts)}>
        {view === null ? null : <LinkFacts view={view} />}
        <AllowOtherDevices
          ref={view === null ? firstRef : undefined}
          access={access}
          allow={allow}
        />
        <div className="flex gap-3.5 empty:hidden">
          {view === null ? null : (
            <TvAction ref={firstRef} testId={tvIds.newCode} onClick={renew}>
              {t("next.devices.renew")}
            </TvAction>
          )}
          {children}
        </div>
      </div>
    </div>
  );
}

/** Where another device goes and the code it needs there, or why there is none. */
export function LinkFacts({ view }: { view: PairingView }) {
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
          <Code code={view.code} expiresAt={view.expiresAt} />
        </>
      );
  }
}
