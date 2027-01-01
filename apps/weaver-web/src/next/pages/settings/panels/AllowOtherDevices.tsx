// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Ref } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { TvAlert, TvNote } from "../../../components/tv";
import { TvAction } from "../../../components/tv-page";
import { tvIds } from "../../../testids/tv";
import type { LinkAccess } from "./use-link-pairing";

/** The way to let other devices in, where a code would otherwise show. */
export function AllowOtherDevices({
  access,
  allow,
  ref,
}: {
  access: LinkAccess;
  allow: () => void;
  ref?: Ref<HTMLButtonElement>;
}) {
  const t = useTranslate();
  switch (access) {
    case "unknown":
    case "on":
      return null;
    case "turningOn":
      return <TvNote>{t("applicationUpgrade.phase.restarting")}</TvNote>;
    case "off":
    case "refused":
    case "restartFailed":
      return (
        <>
          {access === "off" ? null : (
            <TvAlert>
              {t(
                access === "refused"
                  ? "next.devices.failed"
                  : "next.devices.restartFailed",
              )}
            </TvAlert>
          )}
          <TvAction
            ref={ref}
            icon="linkDevice"
            testId={tvIds.allowDevices}
            onClick={allow}
          >
            {t("next.devices.allow")}
          </TvAction>
        </>
      );
  }
}
