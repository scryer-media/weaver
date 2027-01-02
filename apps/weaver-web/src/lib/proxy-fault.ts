// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { codedSentence } from "./refusal.ts";

/**
 * A proxy's failure, or a proxy test's outcome, as the daemon reports it: a
 * code, the values the sentence for it names, and the daemon's English.
 */
export type CodedOutcome = {
  code: ProxyFaultCode;
  params?: unknown;
  message: string;
};

/** Which failure a proxy came to. */
export type ProxyFaultCode =
  | "NAME_NOT_RESOLVED"
  | "CONNECTION_REFUSED"
  | "HOST_UNREACHABLE"
  | "NETWORK_UNREACHABLE"
  | "NO_ROUTE_VIA"
  | "CONNECTION_CLOSED"
  | "TIMED_OUT"
  | "UDP_TIMED_OUT"
  | "EGRESS_UNUSABLE"
  | "NOT_A_PROXY"
  | "AUTH_REQUIRED"
  | "AUTH_UNSUPPORTED"
  | "CREDENTIALS_REJECTED"
  | "CREDENTIALS_INVALID"
  | "CLOSED_DURING_SIGN_IN"
  | "CONNECT_REFUSED"
  | "DESTINATION_REFUSED"
  | "DESTINATION_UNREACHABLE"
  | "DESTINATION_TIMED_OUT"
  | "DESTINATION_FORBIDDEN"
  | "SSH_KEY_MISSING"
  | "SSH_KEY_PASSPHRASE"
  | "SSH_KEY_NOT_ED25519"
  | "SSH_KEY_UNREADABLE"
  | "SSH_HOST_KEY_CHANGED"
  | "SSH_KEY_REJECTED"
  | "SSH_HANDSHAKE_FAILED"
  | "SSH_FORWARDING_REFUSED"
  | "WIREGUARD_KEY_INVALID"
  | "WIREGUARD_PEER_IS_SELF"
  | "WIREGUARD_NO_DNS"
  | "WIREGUARD_NO_HANDSHAKE"
  | "WIREGUARD_FAILED"
  | "HTTP3_TLS"
  | "HTTP3_HANDSHAKE_FAILED"
  | "HTTP3_FAILED"
  | "I2P_BRIDGE_UNREACHABLE"
  | "I2P_SESSION_CREATING"
  | "I2P_SESSION_FAILED"
  | "I2P_BUILTIN_UNAVAILABLE"
  | "PROXY_UNAVAILABLE"
  | "STREAM_FAILED"
  | "TEST_NEEDS_DNS"
  | "OTHER";

/** How far a proxy test that passed got. */
export type ProxyPassCode = "CONNECTED" | "FORWARDED" | "REACHABLE";

/** What a proxy test came to: how far a passed one got, or its failure. */
export type PathTestCode = ProxyPassCode | ProxyFaultCode;

/** Where the sentence for a proxy failure's code lives in the dictionary. */
export const proxyFaultKey = (code: PathTestCode) => `next.proxyFault.${code}`;

/** Where the sentence for a passed proxy test's code lives in the dictionary. */
export const proxyTestKey = (code: PathTestCode) => `next.proxyTest.${code}`;

/** What to show for a proxy's failure: our sentence for its code, or the daemon's words. */
export function proxyFaultSentence(t: Translate, fault: CodedOutcome): string {
  return codedSentence(
    t,
    proxyFaultKey(fault.code),
    fault.params,
    fault.message,
  );
}

/** What to show for a proxy test, passed or failed. */
export function proxyTestSentence(
  t: Translate,
  test: Omit<CodedOutcome, "code"> & { success: boolean; code: PathTestCode },
): string {
  return codedSentence(
    t,
    (test.success ? proxyTestKey : proxyFaultKey)(test.code),
    test.params,
    test.message,
  );
}
