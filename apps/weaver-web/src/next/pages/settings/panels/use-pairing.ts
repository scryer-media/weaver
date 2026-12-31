// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useState } from "react";
import { useClient } from "urql";
import {
  CLOSE_PAIRING_MUTATION,
  OPEN_PAIRING_MUTATION,
} from "@/graphql/queries";
import { lanAddress } from "@/lib/android-bridge";
import { usePageVisible } from "@/lib/page-visible";
import {
  pairingView,
  serverAddress,
  type PairingAnswer,
  type PairingView,
} from "@/lib/pairing";

/** How often an open screen asks whether its code was used, refused or replaced. */
const FOLLOW_MS = 3_000;

/**
 * Holds pairing open while `enabled` and the page is shown, and closes it
 * after. `onUsed` hears that the code on show was used up.
 */
export function usePairing(enabled: boolean, onUsed: () => void): PairingView {
  const client = useClient();
  const visible = usePageVisible();
  const [address, setAddress] = useState<string | null>();
  const [answer, setAnswer] = useState<PairingAnswer | null>(null);
  const [failed, setFailed] = useState(false);
  const held = enabled && visible;

  useEffect(() => {
    if (!held) return;
    let ended = false;
    let timer: number | undefined;
    let shown: PairingAnswer | null = null;
    const close = () =>
      void client.mutation(CLOSE_PAIRING_MUTATION, {}).toPromise();

    const follow = async () => {
      const lan = await lanAddress();
      if (ended) return;
      setAddress(
        lan === null ? null : serverAddress(lan, window.location.port),
      );
      if (lan === null) {
        // Nothing could reach the code, so there is none.
        if (shown !== null) close();
        shown = null;
        setAnswer(null);
      } else {
        const result = await client
          .mutation<{
            openPairing: PairingAnswer;
          }>(OPEN_PAIRING_MUTATION, {})
          .toPromise();
        if (ended) {
          // It may have opened after the close that ended this.
          close();
          return;
        }
        const next = result.data?.openPairing ?? null;
        const used =
          shown?.code != null &&
          next?.code != null &&
          next.code !== shown.code &&
          shown.expiresAt !== null &&
          Date.now() < shown.expiresAt;
        shown = next;
        setAnswer(next);
        setFailed(next === null);
        if (used) onUsed();
      }
      const left = (shown?.expiresAt ?? Infinity) - Date.now();
      timer = window.setTimeout(
        () => void follow(),
        Math.max(250, Math.min(FOLLOW_MS, left)),
      );
    };
    void follow();

    return () => {
      ended = true;
      window.clearTimeout(timer);
      setAnswer(null);
      close();
    };
  }, [client, held, onUsed]);

  return pairingView(address, answer, failed);
}
