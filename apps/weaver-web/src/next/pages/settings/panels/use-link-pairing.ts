// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback, useEffect, useState } from "react";
import { useMutation, useQuery } from "urql";
import {
  OTHER_DEVICES_QUERY,
  SET_OTHER_DEVICES_MUTATION,
} from "@/graphql/queries";
import { useBackDismiss } from "@/lib/android-back";
import { useRestartAction } from "@/lib/setup-flow";
import { useDeviceSession } from "@/lib/login-required";
import type { PairingView } from "@/lib/pairing";
import { usePairing } from "./use-pairing";

const unheard = () => undefined;

/** Whether other devices may be let in, and how far turning that on has got. */
export type LinkAccess =
  "unknown" | "off" | "turningOn" | "refused" | "restartFailed" | "on";

/**
 * The code that lets another device in, for a screen that only shows it. There
 * is none, as null, while other devices are not allowed or this window is not
 * the app's own.
 */
export function useLinkPairing(shown: boolean): {
  view: PairingView | null;
  access: LinkAccess;
  /** Lets other devices in; Weaver restarts to start listening for them. */
  allow: () => void;
  /** Ends the code on show and asks for another. */
  renew: () => void;
} {
  const own = useDeviceSession();
  const [{ data }] = useQuery<{ otherDevices: { enabled: boolean } }>({
    query: OTHER_DEVICES_QUERY,
    requestPolicy: "cache-and-network",
    pause: !shown || !own,
  });
  const allowed = shown && own && data?.otherDevices.enabled === true;
  const [renewing, setRenewing] = useState(false);
  useEffect(() => {
    if (renewing) setRenewing(false);
  }, [renewing]);
  const view = usePairing(allowed && !renewing, unheard);
  const renew = useCallback(() => setRenewing(true), []);

  const [{ fetching: switching }, setOtherDevices] = useMutation(
    SET_OTHER_DEVICES_MUTATION,
  );
  const restart = useRestartAction();
  const [refused, setRefused] = useState(false);
  const off = shown && own && data?.otherDevices.enabled === false;
  const idle = restart.phase === "idle" && !switching;
  const allow = useCallback(() => {
    if (!off || !idle) return;
    setRefused(false);
    void (async () => {
      const result = await setOtherDevices({ enabled: true });
      if (result.error) {
        setRefused(true);
        return;
      }
      await restart.restart();
    })();
  }, [off, idle, setOtherDevices, restart]);

  let access: LinkAccess = "unknown";
  if (allowed) access = "on";
  else if (off) {
    if (restart.phase === "unreachable" || restart.error !== null)
      access = "restartFailed";
    else if (!idle) access = "turningOn";
    else access = refused ? "refused" : "off";
  }
  // There is nothing to go back to until Weaver answers again.
  useBackDismiss(access === "turningOn", () => "stays");
  return { view: allowed ? view : null, access, allow, renew };
}
