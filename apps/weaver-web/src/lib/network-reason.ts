// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import {
  i2pBlockedKey,
  i2pStateKey,
  type I2pBlockedReason,
  type I2pState,
} from "./i2p.ts";
import { proxyFaultSentence, type CodedOutcome } from "./proxy-fault.ts";

/** Which reason a leg or an egress reads as it does for. */
export type NetworkReasonCode =
  | "EGRESS_DISABLED"
  | "INTERFACE_MISSING"
  | "INTERFACE_DOWN"
  | "NO_USABLE_ADDRESS"
  | "SOURCE_ADDRESS_GONE"
  | "EGRESS_UNKNOWN"
  | "QUOTA_REACHED"
  | "EGRESS_MISSING"
  | "RESTORED_EGRESS_MISSING"
  | "DNS_UNUSABLE"
  | "TUNNEL_OVER_BUDGET"
  | "PROXY_MISSING"
  | "PROXY_DISABLED"
  | "POOL_MISSING"
  | "POOL_DISABLED"
  | "POOL_EMPTY"
  | "DIAL_FAILED"
  | "MEMBER_BLOCKED"
  | "POOL_GONE"
  | "MEMBER_REMOVED"
  | "MEMBER_REPLACED"
  | "MEMBER_LOST"
  | "MEMBER_FAILING"
  | "PROXY_FAILING"
  | "POOL_FAILING"
  | "TAKEN_DOWN"
  | "EGRESS_TAKEN_DOWN"
  | "RUNGS_TAKEN_DOWN"
  | "INTERFACES_UNREADABLE"
  | "EVERY_RUNG_FAILING"
  | "RUNGS_COOLING"
  | "I2P_ROUTER";

/** One reason a leg or an egress reads as it does: its code, what it names, and the daemon's English. */
export type NetworkReason = {
  code: NetworkReasonCode;
  message: string;
  proxyId?: number | null;
  member?: string | null;
  fault?: CodedOutcome | null;
  router?: {
    state: I2pState;
    blockedReason: I2pBlockedReason | null;
    outboundOnly: boolean;
  } | null;
};

/** One reason in our own words where its code has some, else the daemon's. */
function reasonSentence(t: Translate, reason: NetworkReason): string {
  const { fault, router, member, proxyId } = reason;
  switch (reason.code) {
    case "PROXY_FAILING":
      return fault ? proxyFaultSentence(t, fault) : reason.message;
    case "POOL_FAILING":
      return fault && member
        ? `${member}: ${proxyFaultSentence(t, fault)}`
        : reason.message;
    case "EVERY_RUNG_FAILING":
      return fault && typeof proxyId === "number"
        ? `${t("next.networking.proxyNumber", { id: proxyId })}: ${proxyFaultSentence(t, fault)}`
        : reason.message;
    case "I2P_ROUTER":
      return router
        ? [
            `${t("next.i2p.shared")}: ${t(
              router.blockedReason
                ? i2pBlockedKey[router.blockedReason]
                : i2pStateKey[router.state],
            )}`,
            ...(router.outboundOnly ? [t("next.i2p.outboundOnly")] : []),
          ].join(" · ")
        : reason.message;
    default:
      return reason.message;
  }
}

/** Why a leg or an egress reads as it does, in one line; null when there is nothing to say. */
export function reasonText(
  t: Translate,
  reasons: readonly NetworkReason[],
): string | null {
  return reasons.length === 0
    ? null
    : reasons.map((reason) => reasonSentence(t, reason)).join(" · ");
}
