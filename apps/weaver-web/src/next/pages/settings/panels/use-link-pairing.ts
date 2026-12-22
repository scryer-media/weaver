// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback, useEffect, useState } from "react";
import { useQuery } from "urql";
import { OTHER_DEVICES_QUERY } from "@/graphql/queries";
import { useDeviceSession } from "@/lib/login-required";
import type { PairingView } from "@/lib/pairing";
import { usePairing } from "./use-pairing";

const unheard = () => undefined;

/**
 * The code that lets another device in, for a screen that only shows it. There
 * is none, as null, while other devices are not allowed or this window is not
 * the app's own.
 */
export function useLinkPairing(shown: boolean): {
  view: PairingView | null;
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
  return { view: allowed ? view : null, renew };
}
