// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "./context/translate-context";
import { codedSentence, refusalKey, type FailedRequest } from "./refusal.ts";
import {
  I2P_BOUNDS,
  type I2pMode,
  type I2pTunnels,
  type ProxyProfile,
} from "./proxies.ts";

/** Preserve a restored local route until the operator explicitly switches to SAM. */
export function i2pModeChoices(mode: I2pMode, supported: boolean | undefined) {
  const choices = [{ value: "EXTERNAL" as I2pMode, disabled: false }];
  if (supported || mode === "BUILT_IN") {
    choices.push({ value: "BUILT_IN", disabled: !supported });
  }
  return choices;
}

/** Only the external mode has a SAM endpoint. */
export function i2pProxyInput(
  mode: I2pMode,
  host: string,
  port: number,
  tunnels: I2pTunnels,
) {
  const {
    inboundQuantity,
    outboundQuantity,
    inboundLength,
    outboundLength,
    inboundLengthVariance,
    outboundLengthVariance,
  } = tunnels;
  return {
    host: mode === "BUILT_IN" ? "" : host.trim(),
    port: mode === "BUILT_IN" ? 0 : port,
    i2pMode: mode,
    i2p: {
      inboundQuantity,
      outboundQuantity,
      inboundLength,
      outboundLength,
      inboundLengthVariance,
      outboundLengthVariance,
    },
  };
}

// The local tunnel builder reserves a hop for the inbound endpoint.
export function tunnelRanges(mode: I2pMode, tunnels: I2pTunnels) {
  const { quantity, length, variance } = I2P_BOUNDS;
  const builtIn = mode === "BUILT_IN";
  const hops = builtIn ? { min: 1, max: length.max } : length;
  const spread = (remaining: number) => {
    const max = Math.min(variance.max, Math.max(0, remaining));
    return builtIn ? { min: max ? -max : 0, max } : variance;
  };
  return {
    inboundQuantity: quantity,
    outboundQuantity: quantity,
    inboundLength: hops,
    outboundLength: hops,
    inboundLengthVariance: spread(7 - tunnels.inboundLength),
    outboundLengthVariance: spread(8 - tunnels.outboundLength),
  };
}

/** A router DNS choice must match every active built-in proxy. */
export function compatibleDns(
  profiles: readonly Pick<
    ProxyProfile,
    "i2pMode" | "enabled" | "dnsProfileId"
  >[],
  id: number | null,
) {
  return (
    id === null ||
    (id > 0 &&
      profiles.every(
        (profile) =>
          !profile.enabled ||
          profile.i2pMode !== "BUILT_IN" ||
          profile.dnsProfileId === id,
      ))
  );
}

export interface I2pRelay {
  family: "IPV4" | "IPV6";
  sharePercent: number;
  maxTunnels: number;
  stopAfterMs: number;
}

export const i2pResourceMode = {
  memoryMib: "autoMemory",
  tcpMaxLinks: "autoTcp",
  udpMaxLinks: "autoUdp",
  maxAddresses: "autoAddresses",
} as const;
export type I2pResource = keyof typeof i2pResourceMode;

export interface I2pSettings {
  autoMemory: boolean;
  autoTcp: boolean;
  autoUdp: boolean;
  autoAddresses: boolean;
  maxMemoryMib: number;
  profile: Record<I2pResource, number> & { workers: number };
  inheritInbound: boolean;
  inheritOutbound: boolean;
  inboundKib: number | null;
  outboundKib: number | null;
  memoryMib: number;
  tcpMaxLinks: number;
  udpMaxLinks: number;
  maxAddresses: number;
  socketCeiling: number;
  ipv4: boolean;
  ipv6: boolean;
  listenPort: number | null;
  publicEndpoint: string | null;
  reachability: "AUTO" | "PUBLISHED" | "FIREWALLED";
  relay: I2pRelay | null;
  dnsProfileId: number | null;
}

/** What the built-in router is doing. */
export type I2pState =
  | "OFF"
  | "IDLE"
  | "BOOTSTRAPPING"
  | "CONNECTING"
  | "BUILDING"
  | "READY"
  | "DEGRADED"
  | "ROUTE_DOWN"
  | "BLOCKED"
  | "STOPPING";

/** The dictionary key that words each state. */
export const i2pStateKey: Record<I2pState, string> = {
  OFF: "next.common.off",
  IDLE: "next.networking.state.idle",
  BOOTSTRAPPING: "next.i2p.state.bootstrapping",
  CONNECTING: "next.i2p.state.connecting",
  BUILDING: "next.i2p.state.building",
  READY: "next.networking.state.ready",
  DEGRADED: "next.i2p.state.degraded",
  ROUTE_DOWN: "next.i2p.issue.routeDown",
  BLOCKED: "next.networking.state.blocked",
  STOPPING: "next.i2p.state.stopping",
};

/** Why the router is blocked. */
export type I2pBlockedReason =
  | "NEEDS_SOURCES"
  | "INVALID_SOURCES"
  | "BOOTSTRAP_FAILED"
  | "UNREADABLE_IDENTITY"
  | "NO_TRANSPORT"
  | "STORAGE"
  | "RANDOM_UNAVAILABLE"
  | "LOCAL_RECORD";

/** The dictionary key that words each blocked reason. */
export const i2pBlockedKey: Record<I2pBlockedReason, string> = {
  NEEDS_SOURCES: "next.i2p.blocked.needsSources",
  INVALID_SOURCES: "next.i2p.blocked.invalidSources",
  BOOTSTRAP_FAILED: "next.i2p.blocked.bootstrapFailed",
  UNREADABLE_IDENTITY: "next.i2p.blocked.unreadableIdentity",
  NO_TRANSPORT: "next.i2p.blocked.noTransport",
  STORAGE: "next.i2p.blocked.storage",
  RANDOM_UNAVAILABLE: "next.i2p.blocked.randomUnavailable",
  LOCAL_RECORD: "next.i2p.blocked.localRecord",
};

/** Why one accepted bootstrap source failed its last pass. */
export type I2pSourceIssueReason =
  | "UNKNOWN_SOURCE"
  | "ROUTE_DOWN"
  | "NAME"
  | "NO_SUCH_NAME"
  | "NO_ADDRESS"
  | "LOOKUP_TIMED_OUT"
  | "NOT_VALIDATED"
  | "ADDRESS_REFUSED"
  | "ADDRESS_FAMILY"
  | "CONNECT"
  | "CERTIFICATE"
  | "STATUS"
  | "REDIRECTED"
  | "TOO_LARGE"
  | "READ"
  | "EXPIRED"
  | "STALE"
  | "WRONG_SIGNER"
  | "INVALID_ENVELOPE"
  | "INVALID_ARCHIVE"
  | "LIMIT"
  | "EMPTY"
  | "DUPLICATE";

/** The dictionary key that words each source issue reason. */
export const i2pIssueKey: Record<I2pSourceIssueReason, string> = {
  UNKNOWN_SOURCE: "next.i2p.issue.unknownSource",
  ROUTE_DOWN: "next.i2p.issue.routeDown",
  NAME: "next.i2p.issue.name",
  NO_SUCH_NAME: "next.i2p.issue.noSuchName",
  NO_ADDRESS: "next.i2p.issue.noAddress",
  LOOKUP_TIMED_OUT: "next.i2p.issue.lookupTimedOut",
  NOT_VALIDATED: "next.i2p.issue.notValidated",
  ADDRESS_REFUSED: "next.i2p.issue.addressRefused",
  ADDRESS_FAMILY: "next.i2p.issue.addressFamily",
  CONNECT: "next.i2p.issue.connect",
  CERTIFICATE: "next.i2p.issue.certificate",
  STATUS: "next.i2p.issue.status",
  REDIRECTED: "next.i2p.issue.redirected",
  TOO_LARGE: "next.i2p.issue.tooLarge",
  READ: "next.i2p.issue.read",
  EXPIRED: "next.i2p.issue.expired",
  STALE: "next.i2p.issue.stale",
  WRONG_SIGNER: "next.i2p.issue.wrongSigner",
  INVALID_ENVELOPE: "next.i2p.issue.invalidEnvelope",
  INVALID_ARCHIVE: "next.i2p.issue.invalidArchive",
  LIMIT: "next.i2p.issue.limit",
  EMPTY: "next.i2p.issue.empty",
  DUPLICATE: "next.i2p.issue.duplicate",
};

/** Where a change stands, read from a status taken after it answered. */
export type I2pChangeOutcome = "pending" | "done" | "blocked";

/**
 * A change is done once the router reports nothing left to apply and no
 * blocked reason; a reason it then reports is the change's outcome.
 */
export function i2pChangeOutcome(
  status: Pick<I2pStatus, "changePending" | "reason">,
): I2pChangeOutcome {
  if (status.changePending) return "pending";
  return status.reason ? "blocked" : "done";
}

/** Why a router change is refused with `CONFLICT`. */
export type I2pConflictReason = "I2P_CHANGE_IN_PROGRESS" | "I2P_STOPPING";

/** The dictionary key for each reason a router change is refused with `CONFLICT`. */
export const i2pConflictKey: Record<I2pConflictReason, string> = {
  I2P_CHANGE_IN_PROGRESS: "next.i2p.conflict.changeInProgress",
  I2P_STOPPING: "next.i2p.conflict.stopping",
};

/** Why the built-in router's path does not fit. */
export type I2pRouteReason =
  | "I2P_ROUTE_NO_PATH"
  | "I2P_ROUTE_PATHS_DIFFER"
  | "I2P_ROUTE_DISCOVERY_NEEDS_DIRECT_PATH"
  | "I2P_ROUTE_LISTEN_PORT_DIFFERS"
  | "I2P_ROUTE_ENDPOINT_NOT_PUBLIC"
  | "I2P_ROUTE_PATH_DISABLED"
  | "I2P_ROUTE_EXIT_UNFIT"
  | "I2P_ROUTE_DNS_PROFILE_UNFIT"
  | "I2P_ROUTE_ENDPOINT_MISSING"
  | "I2P_ROUTE_ENDPOINT_STALE"
  | "I2P_ROUTE_FAMILY_DIFFERS"
  | "I2P_ROUTE_FIREWALLED";

/**
 * The dictionary key for each reason a router change is refused with
 * `INVALID_INPUT` because the built-in router's path does not fit.
 */
export const i2pRouteKey: Record<I2pRouteReason, string> = {
  I2P_ROUTE_NO_PATH: "next.i2p.route.noPath",
  I2P_ROUTE_PATHS_DIFFER: "next.i2p.route.pathsDiffer",
  I2P_ROUTE_DISCOVERY_NEEDS_DIRECT_PATH:
    "next.i2p.route.discoveryNeedsDirectPath",
  I2P_ROUTE_LISTEN_PORT_DIFFERS: "next.i2p.route.listenPortDiffers",
  I2P_ROUTE_ENDPOINT_NOT_PUBLIC: "next.i2p.route.endpointNotPublic",
  I2P_ROUTE_PATH_DISABLED: "next.i2p.route.pathDisabled",
  I2P_ROUTE_EXIT_UNFIT: "next.i2p.route.exitUnfit",
  I2P_ROUTE_DNS_PROFILE_UNFIT: "next.i2p.route.dnsProfileUnfit",
  I2P_ROUTE_ENDPOINT_MISSING: "next.i2p.route.endpointMissing",
  I2P_ROUTE_ENDPOINT_STALE: "next.i2p.route.endpointStale",
  I2P_ROUTE_FAMILY_DIFFERS: "next.i2p.route.familyDiffers",
  I2P_ROUTE_FIREWALLED: "next.i2p.route.firewalled",
};

/** The signed starter list, as the daemon holds or fetches it. */
export interface I2pFetchedList {
  release: number;
  json: string;
}

/** The codes a signed starter list is refused with. */
export type I2pFetchCode =
  | "I2P_LIST_FETCH"
  | "I2P_LIST_NOT_PUBLISHED"
  | "I2P_LIST_STATUS"
  | "I2P_LIST_SIGNATURE"
  | "I2P_LIST_OLDER";

/** Why the signed starter list was not fetched, by the refusal's code. */
export const i2pFetchKey: Record<I2pFetchCode, string> = {
  I2P_LIST_FETCH: "next.i2p.fetch.unreachable",
  I2P_LIST_NOT_PUBLISHED: "next.i2p.fetch.notPublished",
  I2P_LIST_STATUS: "next.i2p.fetch.status",
  I2P_LIST_SIGNATURE: "next.i2p.fetch.signature",
  I2P_LIST_OLDER: "next.i2p.fetch.older",
};

// The key `keys` holds for a value off the wire, when it is one it names.
function keyFor<K extends string>(
  keys: Record<K, string>,
  value: unknown,
): string | undefined {
  return typeof value === "string" && Object.hasOwn(keys, value)
    ? keys[value as K]
    : undefined;
}

/**
 * What to show for a signed list that was not fetched, by the refusal's
 * code, never by the daemon's wording.
 */
export function i2pFetchFailure(
  t: Translate,
  error: FailedRequest | undefined,
  fallback: string,
): string {
  const code = error?.graphQLErrors[0]?.extensions?.code;
  const key = keyFor(i2pFetchKey, code);
  return key ? t(key) : fallback;
}

/**
 * What to show for a router change the daemon refused or failed. A busy
 * router or a path that does not fit is named by its code and reason, and
 * any other refusal by its code, never by the daemon's wording.
 */
export function i2pChangeFailure(
  t: Translate,
  error: FailedRequest | undefined,
  fallback: string,
): string {
  const refusal = error?.graphQLErrors[0];
  const { code, reason } = refusal?.extensions ?? {};
  const key =
    code === "CONFLICT"
      ? keyFor(i2pConflictKey, reason)
      : code === "INVALID_INPUT"
        ? keyFor(i2pRouteKey, reason)
        : undefined;
  if (key) return t(key);
  if (!refusal) return fallback;
  return typeof code === "string"
    ? codedSentence(t, refusalKey(code), undefined, refusal.message)
    : refusal.message;
}

export interface I2pStatus {
  state: I2pState;
  reason: I2pBlockedReason | null;
  supported: boolean;
  changePending: boolean;
  outboundOnly: boolean | null;
  sourceIssues: { position: number; reason: I2pSourceIssueReason }[];
  counters: {
    knownRouters: number;
    tcpLinks: number;
    udpLinks: number;
    inboundTunnels: number;
    outboundTunnels: number;
    relayedTunnels: number;
    memoryMib: number;
    memoryUsedBytes: number;
  } | null;
}

export interface I2pBootstrap {
  sources: string[];
  su3Sha256: string | null;
  signers: { name: string }[];
}

export interface I2pPreview {
  version: number;
  sha256: string;
  sources: string[];
  su3Sha256: string | null;
  signers: { name: string; fingerprintSha256: string }[];
  names: string[];
  nameChanges: { name: string; change: I2pListNameChangeKind }[];
}

export type I2pListNameChangeKind =
  "ADD" | "UPDATE" | "SAME" | "KEPT_EDITED" | "KEPT_REMOVED";

// What accepting the list does to a name, as the review labels it.
export const i2pNameChangeKey: Record<I2pListNameChangeKind, string> = {
  ADD: "next.i2p.nameAdd",
  UPDATE: "next.i2p.nameUpdate",
  SAME: "next.i2p.nameSame",
  KEPT_EDITED: "next.i2p.nameKeptEdited",
  KEPT_REMOVED: "next.i2p.nameKeptRemoved",
};

export interface I2pName {
  name: string;
  addressBase64: string;
}

const scalarFields = [
  "inheritInbound",
  "inheritOutbound",
  "inboundKib",
  "outboundKib",
  "ipv4",
  "ipv6",
  "listenPort",
  "reachability",
  "dnsProfileId",
] as const;

// The server recalculates the automatic limits and worker count together.
// Keep only edits made after submission, including a pin at the old value.
export function draftAfterSave(
  submitted: I2pSettings,
  current: I2pSettings,
  saved: I2pSettings,
): I2pSettings {
  if (current === submitted) return saved;
  const next = { ...saved };
  const keepEdit = <K extends keyof I2pSettings>(key: K) => {
    if (current[key] !== submitted[key]) next[key] = current[key];
  };
  scalarFields.forEach(keepEdit);
  keepEdit("publicEndpoint");
  keepEdit("relay");
  for (const key of Object.keys(i2pResourceMode) as I2pResource[]) {
    const mode = i2pResourceMode[key];
    if (current[mode] !== submitted[mode] || current[key] !== submitted[key]) {
      next[mode] = current[mode];
      next[key] = current[mode] ? saved.profile[key] : current[key];
    }
  }
  return next;
}

// Sending an endpoint, even an unchanged one, binds it to the current
// route. Keep that decision separate from ordinary edits to the limits.
export function settingsPatch(
  saved: I2pSettings,
  draft: I2pSettings,
  rebind: boolean,
) {
  const changes: Partial<
    Pick<
      I2pSettings,
      (typeof scalarFields)[number] | "publicEndpoint" | "relay"
    > &
      Record<I2pResource, number | null>
  > = Object.fromEntries(
    scalarFields
      .filter((key) => saved[key] !== draft[key])
      .map((key) => [key, draft[key]]),
  );
  // Sending the current number pins it, even when it equals the
  // recommendation. Null returns just this field to the active profile.
  for (const key of Object.keys(i2pResourceMode) as I2pResource[]) {
    const mode = i2pResourceMode[key];
    if (
      draft[mode] !== saved[mode] ||
      (!draft[mode] && draft[key] !== saved[key])
    ) {
      changes[key] = draft[mode] ? null : draft[key];
    }
  }
  const endpoint = draft.publicEndpoint?.trim() || null;
  if (endpoint !== saved.publicEndpoint || (endpoint && rebind)) {
    changes.publicEndpoint = endpoint;
  }
  if (
    draft.relay?.family !== saved.relay?.family ||
    draft.relay?.sharePercent !== saved.relay?.sharePercent ||
    draft.relay?.maxTunnels !== saved.relay?.maxTunnels ||
    draft.relay?.stopAfterMs !== saved.relay?.stopAfterMs
  ) {
    if (draft.relay) {
      // Drop GraphQL metadata before sending an input object.
      const { family, sharePercent, maxTunnels, stopAfterMs } = draft.relay;
      changes.relay = { family, sharePercent, maxTunnels, stopAfterMs };
    } else {
      changes.relay = null;
    }
  }
  return changes;
}

export async function readI2pList(file: Blob): Promise<string> {
  if (!file.size || file.size > 1024 * 1024) throw new RangeError();
  const bytes = await file.arrayBuffer();
  // A digest must cover exactly the uploaded bytes, including any BOM.
  return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(
    bytes,
  );
}

export interface ReviewedList {
  json: string;
  preview: I2pPreview;
}

// Keep the exact submitted destinations available for the admin's review.
// The server validates the records and returns canonical names in input order.
export function reviewedList(json: string, preview: I2pPreview) {
  const { names } = JSON.parse(json) as { names: I2pName[] };
  if (!Array.isArray(names) || names.length !== preview.names.length)
    throw new TypeError();
  const destinations = names.map(({ name, addressBase64 }, index) => {
    if (
      name.toLowerCase() !== preview.names[index] ||
      typeof addressBase64 !== "string" ||
      !addressBase64
    )
      throw new TypeError();
    return addressBase64;
  });
  return { json, preview, destinations };
}

// Editing is only offered for an already parsed proposal. Keep the signer
// keys and tracker destinations, then submit new bytes for a fresh review.
export async function editI2pSources(
  review: ReviewedList,
  sources: string,
  upload?: Blob,
) {
  const document = JSON.parse(review.json);
  if (upload) {
    if (!upload.size || upload.size > 512 * 1024) throw new RangeError();
    const bytes = new Uint8Array(await upload.arrayBuffer());
    let text = "";
    for (let i = 0; i < bytes.length; i += 8192) {
      text += String.fromCharCode(...bytes.subarray(i, i + 8192));
    }
    document.sources = [];
    document.su3Base64 = btoa(text);
  } else {
    delete document.su3Base64;
    document.sources = sources
      .split("\n")
      .map((s) => s.trim())
      .filter(Boolean);
    if (!document.sources.length || document.sources.length > 32)
      throw new RangeError();
  }
  const json = JSON.stringify(document);
  if (new TextEncoder().encode(json).length > 1024 * 1024)
    throw new RangeError();
  return json;
}

export function listConfirmation(
  review: ReviewedList | null,
  trustedDigest: string | null,
  dnsProfileId: number | null,
) {
  if (
    !review ||
    (!review.preview.su3Sha256 &&
      (dnsProfileId === null || dnsProfileId <= 0)) ||
    !trustedDigest ||
    trustedDigest !== review.preview.sha256
  )
    return null;
  return { json: review.json, sha256: trustedDigest, trusted: true };
}
