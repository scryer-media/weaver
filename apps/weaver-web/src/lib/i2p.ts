// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "./context/translate-context";
import { SYSTEM_DNS_PROFILE_ID } from "./dns.ts";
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
    profiles.every(
      (profile) =>
        !profile.enabled ||
        profile.i2pMode !== "BUILT_IN" ||
        profile.dnsProfileId === id,
    )
  );
}

/** What the daemon answers when the built-in router is first enabled with no route and DNS confirmed. */
const I2P_UNCONFIRMED = "I2P_ROUTE_AND_DNS_UNCONFIRMED";

/** Whether a proxy was refused because its route and DNS are still to be confirmed. */
export function needsI2pFirstEnable(error: FailedRequest): boolean {
  return error.graphQLErrors[0]?.extensions?.code === I2P_UNCONFIRMED;
}

/** The route and DNS profile confirmed when the built-in router is first enabled. */
export interface I2pFirstEnable {
  egressId: number;
  /** The proxies the router is reached through, outermost first. */
  proxyIds: number[];
  dnsProfileId: number;
}

/** The same while it is being chosen: null is not chosen yet. */
export type I2pFirstEnableDraft = {
  [Field in keyof I2pFirstEnable]: I2pFirstEnable[Field] | null;
};

export const EMPTY_FIRST_ENABLE: I2pFirstEnableDraft = {
  egressId: null,
  proxyIds: null,
  dnsProfileId: null,
};

/**
 * `draft` with each part not chosen yet set to what is offered first: the
 * first egress, a direct path, and the System DNS profile where it is offered.
 */
export function i2pFirstEnableFilled(
  draft: I2pFirstEnableDraft,
  egressIds: readonly number[],
  dnsProfileIds: readonly number[],
): I2pFirstEnableDraft {
  return {
    egressId: draft.egressId ?? egressIds[0] ?? null,
    proxyIds: draft.proxyIds ?? [],
    dnsProfileId:
      draft.dnsProfileId ??
      (dnsProfileIds.includes(SYSTEM_DNS_PROFILE_ID)
        ? SYSTEM_DNS_PROFILE_ID
        : (dnsProfileIds[0] ?? null)),
  };
}

/** The choice to send, or null while any part of it is still open. */
export function i2pFirstEnableInput({
  egressId,
  proxyIds,
  dnsProfileId,
}: I2pFirstEnableDraft): I2pFirstEnable | null {
  return egressId === null || proxyIds === null || dnsProfileId === null
    ? null
    : { egressId, proxyIds, dnsProfileId };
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
  /** The port the running router has bound; null while it has none. */
  boundPort: number | null;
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
  | "NEEDS_DNS"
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
  NEEDS_DNS: "next.i2p.blocked.needsDns",
  INVALID_SOURCES: "next.i2p.blocked.invalidSources",
  BOOTSTRAP_FAILED: "next.i2p.blocked.bootstrapFailed",
  UNREADABLE_IDENTITY: "next.i2p.blocked.unreadableIdentity",
  NO_TRANSPORT: "next.i2p.blocked.noTransport",
  STORAGE: "next.i2p.blocked.storage",
  RANDOM_UNAVAILABLE: "next.i2p.blocked.randomUnavailable",
  LOCAL_RECORD: "next.i2p.blocked.localRecord",
};

/** Why one bootstrap source failed its last pass. */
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
export type I2pConflictReason =
  "I2P_CHANGE_IN_PROGRESS" | "I2P_STOPPING" | "I2P_BROWSING_OFF";

/** The dictionary key for each reason a router change is refused with `CONFLICT`. */
export const i2pConflictKey: Record<I2pConflictReason, string> = {
  I2P_CHANGE_IN_PROGRESS: "next.i2p.conflict.changeInProgress",
  I2P_STOPPING: "next.i2p.conflict.stopping",
  I2P_BROWSING_OFF: "next.i2p.conflict.browsingOff",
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

/** Why the last update of the signed starter list gave no list. */
export type I2pListUpdateFailure =
  | "UNREACHABLE"
  | "NOT_PUBLISHED"
  | "STATUS"
  | "SIGNATURE"
  | "MALFORMED"
  | "UNKNOWN_VERSION"
  | "OLDER"
  | "STORAGE";

/** The dictionary key that words each update failure. */
export const i2pUpdateFailureKey: Record<I2pListUpdateFailure, string> = {
  UNREACHABLE: "next.i2p.fetch.unreachable",
  NOT_PUBLISHED: "next.i2p.fetch.notPublished",
  STATUS: "next.i2p.fetch.status",
  SIGNATURE: "next.i2p.fetch.signature",
  MALFORMED: "next.i2p.fetch.malformed",
  UNKNOWN_VERSION: "next.i2p.fetch.unknownVersion",
  OLDER: "next.i2p.fetch.older",
  STORAGE: "next.i2p.blocked.storage",
};

/** Why there is no route to browse I2P sites on. */
export type I2pBrowsingUnrouted = "NO_PATH" | "PATHS_DIFFER";

/** The dictionary key that words each cause of browsing having no route. */
export const i2pBrowsingUnroutedKey: Record<I2pBrowsingUnrouted, string> = {
  NO_PATH: "next.i2p.route.noPath",
  PATHS_DIFFER: "next.i2p.route.pathsDiffer",
};

/** Why the I2P browsing proxy could not listen on its port. */
export type I2pBrowsingBindFault = "PORT_IN_USE" | "NOT_PERMITTED" | "OTHER";

/** The dictionary key that words each fault of the browsing proxy's port. */
export const i2pBrowsingBindFaultKey: Record<I2pBrowsingBindFault, string> = {
  PORT_IN_USE: "next.i2p.browsing.portInUse",
  NOT_PERMITTED: "next.i2p.browsing.notPermitted",
  OTHER: "next.i2p.browsing.portFailed",
};

/** The interfaces the browser proxy listens on. */
export type I2pBrowsingBind = "LOOPBACK" | "ALL_INTERFACES";

/** The dictionary key that words what each choice of interfaces reaches. */
export const i2pBrowsingBindKey: Record<I2pBrowsingBind, string> = {
  LOOPBACK: "next.i2p.browsing.thisDevice",
  ALL_INTERFACES: "next.i2p.browsing.otherDevices",
};

/** The interfaces to choose among: none where the install offers only one. */
export function i2pBrowsingReaches(
  choices: readonly I2pBrowsingBind[],
): readonly I2pBrowsingBind[] {
  return choices.length > 1 ? choices : [];
}

/** Why a change to browsing I2P sites is refused with `INVALID_INPUT`. */
export type I2pBrowsingRefusal =
  "I2P_BROWSING_BIND_NOT_OFFERED" | "I2P_FAVORITES_FULL";

/** The dictionary key that words each of those refusals. */
export const i2pBrowsingRefusalKey: Record<I2pBrowsingRefusal, string> = {
  I2P_BROWSING_BIND_NOT_OFFERED: "next.i2p.browsing.reachNotOffered",
  I2P_FAVORITES_FULL: "next.i2p.browsing.favoritesFull",
};

/** What was chosen for a site's scripts, as the daemon has it. */
export type I2pScriptsChoice = "NOT_CHOSEN" | "ON" | "OFF";

const I2P_SCRIPTS_CHOICES: Record<I2pScriptsChoice, true> = {
  NOT_CHOSEN: true,
  ON: true,
  OFF: true,
};

/** `value` as one of the choices, or null if it is none of them. */
export function i2pScriptsChoice(value: unknown): I2pScriptsChoice | null {
  return typeof value === "string" && Object.hasOwn(I2P_SCRIPTS_CHOICES, value)
    ? (value as I2pScriptsChoice)
    : null;
}

/** Why the daemon opens no site before its scripts are chosen. */
const I2P_SCRIPTS_NOT_CHOSEN = "I2P_SITE_SCRIPTS_NOT_CHOSEN";

/** Whether a site was not opened because its scripts are still to be chosen. */
export function needsI2pScriptsChoice(error: FailedRequest): boolean {
  const { code, reason } = error.graphQLErrors[0]?.extensions ?? {};
  return code === "CONFLICT" && reason === I2P_SCRIPTS_NOT_CHOSEN;
}

/** What the browser proxy's port is doing. */
export type I2pBrowsingListener = "OFF" | "LISTENING" | "FAILED";

/** The dictionary key that words each state of the browser proxy's port. */
export const i2pBrowsingListenerKey: Record<I2pBrowsingListener, string> = {
  OFF: "next.common.off",
  LISTENING: "next.i2p.browsing.listening",
  FAILED: "next.i2p.browsing.notListening",
};

/** Browsing I2P sites, as the settings page reads it. */
export interface I2pBrowsing extends I2pBrowsingSettings {
  /** What `bind` can be on this install. */
  bindChoices: I2pBrowsingBind[];
  /** Null until browsing is first enabled. */
  username: string | null;
  listener: I2pBrowsingListener;
  bindFault: I2pBrowsingBindFault | null;
  unrouted: I2pBrowsingUnrouted | null;
  checkHost: string;
}

/** What a browser signs in with; the daemon gives the password this once. */
export interface I2pBrowsingLogin {
  username: string;
  password: string;
}

/** The address book held, without its names. */
export interface I2pAddressBookState {
  release: number | null;
  fetchedAt: string | null;
  updating: boolean;
  updateFailure: I2pListUpdateFailure | null;
}

/**
 * One site of the address book; `b32` is what precedes `.b32.i2p`, null where
 * it is not known.
 */
export interface I2pAddressBookName {
  name: string;
  b32: string | null;
  favorite: boolean;
  /** Where its saved icon is, beneath Weaver's base URL. Null without one. */
  icon: string | null;
}

/** What the operator last made of a site, shown before the list says so. */
export interface I2pFavoriteMark {
  favorite: boolean;
  /**
   * The names shown when the daemon took it, which it stands over until they
   * are read again. Null while there is no answer.
   */
  over: readonly I2pAddressBookName[] | null;
}

export type I2pFavoriteMarks = ReadonlyMap<string, I2pFavoriteMark>;

const markHolds = (
  mark: I2pFavoriteMark,
  items: readonly I2pAddressBookName[] | null,
) => mark.over === null || mark.over === items;

/** The names of a page, each favourite or not as last marked. */
export function i2pFavoritesShown(
  items: readonly I2pAddressBookName[],
  marks: I2pFavoriteMarks,
): I2pAddressBookName[] {
  return items.map((item) => {
    const mark = marks.get(item.name);
    return mark !== undefined && markHolds(mark, items)
      ? { ...item, favorite: mark.favorite }
      : item;
  });
}

/**
 * The marks with that of `name` set, or dropped when null, and without those
 * that `items`, the names now shown, have caught up with.
 */
export function i2pFavoriteMarked(
  marks: I2pFavoriteMarks,
  items: readonly I2pAddressBookName[] | null,
  name: string,
  mark: I2pFavoriteMark | null,
): I2pFavoriteMarks {
  const next = new Map(
    [...marks].filter(
      ([marked, held]) => marked !== name && markHolds(held, items),
    ),
  );
  if (mark !== null) next.set(name, mark);
  return next;
}

/**
 * What a site's favourite toggle shows: `read` as the daemon has it, unless it
 * took or is asked for `marked` since. Off while neither is known.
 */
export function i2pFavoriteToggle(
  read: boolean | undefined,
  marked: { favorite: boolean; taken: boolean } | null,
): { pressed: boolean; disabled: boolean } {
  const pressed = marked?.favorite ?? read;
  return {
    pressed: pressed === true,
    disabled: pressed === undefined || marked?.taken === false,
  };
}

/** The dictionary keys that word the browser proxy's port, and what is wrong. */
export function i2pBrowsingStatusKeys({
  listener,
  bindFault,
  unrouted,
}: Pick<I2pBrowsing, "listener" | "bindFault" | "unrouted">): string[] {
  return [
    i2pBrowsingListenerKey[listener],
    ...(bindFault === null ? [] : [i2pBrowsingBindFaultKey[bindFault]]),
    ...(unrouted === null ? [] : [i2pBrowsingUnroutedKey[unrouted]]),
  ];
}

/** The address of a page of an I2P site, its front page if none is given. */
export function i2pSiteHref(name: string, path = "/"): string {
  return `http://${name}${path}`;
}

const B32_ENDING = ".b32.i2p";
const B32_SHOWN = 8;

/** A site's whole b32 name. */
export function i2pB32Name(b32: string): string {
  return b32 + B32_ENDING;
}

/** A site's b32 name with its middle left out. */
export function i2pB32Short(b32: string): string {
  const short =
    b32.length <= 2 * B32_SHOWN
      ? b32
      : `${b32.slice(0, B32_SHOWN)}…${b32.slice(-B32_SHOWN)}`;
  return short + B32_ENDING;
}

/** A site's host as a title has it: a b32 name with its middle left out. */
export function i2pHostShort(host: string): string {
  return host.endsWith(B32_ENDING)
    ? i2pB32Short(host.slice(0, -B32_ENDING.length))
    : host;
}

/** The browser proxy's configuration file, beneath the address Weaver is served at. */
export function i2pProxyConfigUrl(baseUri: string): string {
  return new URL("i2p/proxy.pac", baseUri).href;
}

const I2P_NAME = /^(?:[a-z0-9_-]{1,63}\.)+i2p$/;
const I2P_NAME_MAX = 253;

/** `value` as an I2P site's host, or null if it is none, as the daemon tells one. */
export function i2pSiteName(value: unknown): string | null {
  if (typeof value !== "string" || value.length > I2P_NAME_MAX) return null;
  const name = value.toLowerCase();
  return I2P_NAME.test(name) ? name : null;
}

/**
 * The page of an I2P site that `text`, an address with or without its `http`,
 * leads to. Null if it leads to none, or by anything but `http`.
 */
export function i2pAddress(text: string): I2pSiteLeave | null {
  const given = text.trim();
  const whole = /^[a-z][a-z0-9+.-]*:\/\//i.test(given)
    ? given
    : `http://${given}`;
  if (!/^http:/i.test(whole) || !URL.canParse(whole)) return null;
  const { hostname, port, username, password, pathname, search } = new URL(
    whole,
  );
  const host = i2pSiteName(hostname);
  if (host === null || port !== "" || username !== "" || password !== "") {
    return null;
  }
  return { host, path: pathname + search };
}

/**
 * Where a site's page is shown through Weaver under `pass`. A path that leads
 * out of the site is its front page.
 */
export function i2pSiteFrameUrl(
  baseUri: string,
  pass: string,
  host: string,
  path: string,
): string {
  const root = new URL(`i2p/site/${pass}/${host}/`, baseUri).href;
  const page = `${root}${path.replace(/^\//, "")}`;
  return URL.canParse(page) && new URL(page).href.startsWith(root)
    ? new URL(page).href
    : root;
}

/**
 * The address of a site's saved icon. Null where it has none, or where the one
 * at `failed` could not be shown: another stands for it.
 */
export function i2pSavedIcon(
  icon: string | null,
  baseUri: string,
  failed: string | null,
): string | null {
  if (icon === null) return null;
  const address = new URL(icon.replace(/^\//, ""), baseUri).href;
  return address === failed ? null : address;
}

/** Another site that a page shown here leads to. */
export interface I2pSiteLeave {
  host: string;
  path: string;
}

/** The daemon's codes for a page of a site that failed. */
const SITE_FAILURES = {
  other_device: "OTHER_DEVICE",
  login: "LOGIN",
  too_many_failures: "TOO_MANY_FAILURES",
  full: "FULL",
  malformed: "MALFORMED",
  not_proxied: "NOT_PROXIED",
  scheme: "SCHEME",
  off_i2p: "OFF_I2P",
  unknown_name: "UNKNOWN_NAME",
  unreachable: "UNREACHABLE",
  route_down: "ROUTE_DOWN",
  timed_out: "TIMED_OUT",
  bad_answer: "BAD_ANSWER",
  ended: "ENDED",
  torrent_too_large: "TORRENT_TOO_LARGE",
  not_a_torrent: "NOT_A_TORRENT",
} as const;

/** Why a page of a site failed; `OTHER` for what this page has no code of. */
export type I2pSiteFailure =
  (typeof SITE_FAILURES)[keyof typeof SITE_FAILURES] | "OTHER";

function isSiteFailureCode(code: string): code is keyof typeof SITE_FAILURES {
  return Object.hasOwn(SITE_FAILURES, code);
}

/** What the daemon's `code` for a page that failed is. */
export function i2pSiteFailure(code: unknown): I2pSiteFailure {
  return typeof code === "string" && isSiteFailureCode(code)
    ? SITE_FAILURES[code]
    : "OTHER";
}

/** The dictionary key that heads what a tab shows of `reason`. */
export function i2pSiteFailureKey(reason: I2pSiteFailure): string {
  switch (reason) {
    case "TIMED_OUT":
      return "next.i2p.browsing.siteTimedOut";
    case "UNREACHABLE":
      return "next.i2p.browsing.siteUnreachable";
    case "UNKNOWN_NAME":
      return "next.i2p.browsing.siteUnknown";
    case "ROUTE_DOWN":
      return "next.i2p.browsing.routeDown";
    case "BAD_ANSWER":
      return "next.i2p.browsing.siteUnreadable";
    case "FULL":
    case "TOO_MANY_FAILURES":
      return "next.i2p.browsing.browsingBusy";
    case "TORRENT_TOO_LARGE":
      return "next.i2p.browsing.torrentTooLarge";
    case "NOT_A_TORRENT":
      return "next.i2p.browsing.torrentUnreadable";
    case "OTHER_DEVICE":
    case "LOGIN":
    case "MALFORMED":
    case "NOT_PROXIED":
    case "SCHEME":
    case "OFF_I2P":
    case "ENDED":
    case "OTHER":
      return "next.i2p.browsing.siteFailed";
  }
}

/** The messages of the daemon's own pages in a site's frame. */
type I2pFrameMessage = "HELD" | "LEAVE" | "FAILED";

/** What `kind` of message it is, or null if it is none that is known. */
function i2pFrameMessage(kind: unknown): I2pFrameMessage | null {
  switch (kind) {
    case "held":
      return "HELD";
    case "leave":
      return "LEAVE";
    case "failed":
      return "FAILED";
    default:
      return null;
  }
}

/**
 * What the frame of a site told this page. The frame shows nothing of the
 * site then, so each is to be followed or the frame taken back.
 */
export type I2pSiteSaid =
  /** Null if it leads to no I2P site. */
  | { kind: "LEAVE"; to: I2pSiteLeave | null }
  /** That a torrent may be held for it. It is asked for, never told of here. */
  | { kind: "HELD" }
  /** Why the page it was to show failed. */
  | { kind: "FAILED"; reason: I2pSiteFailure };

/**
 * What `message` from `source` says, or null if it says nothing known or
 * `source` is not the site's own `frame`. A site can say any of it unasked.
 */
export function i2pSiteSaid(
  source: unknown,
  frame: unknown,
  message: unknown,
): I2pSiteSaid | null {
  if (source === null || source === undefined || source !== frame) return null;
  if (typeof message !== "object" || message === null) return null;
  const kind = i2pFrameMessage("kind" in message ? message.kind : undefined);
  switch (kind) {
    case "HELD":
      return { kind };
    case "LEAVE":
      return { kind, to: i2pSiteLeave(message) };
    case "FAILED":
      return {
        kind,
        reason: i2pSiteFailure("reason" in message ? message.reason : null),
      };
    case null:
      return null;
  }
}

/**
 * As `i2pSiteSaid`, for the one of the tabs' `frames` that `message` is from,
 * whichever is shown.
 */
export function i2pSiteSaidBy(
  source: unknown,
  frames: readonly (readonly [tab: number, frame: unknown])[],
  message: unknown,
): { tab: number; said: I2pSiteSaid } | null {
  for (const [tab, frame] of frames) {
    const said = i2pSiteSaid(source, frame, message);
    if (said !== null) return { tab, said };
  }
  return null;
}

/** A torrent held until the operator adds it or not. */
export interface I2pSiteHeld {
  id: string;
  name: string;
  sizeBytes: number | null;
}

/**
 * The torrents to ask about, in turn: `held` as the daemon has them now,
 * without those `answered`. The one asked about, the first of `asking`,
 * stays, so that no other takes its place under a click.
 */
export function i2pHeldQueue(
  asking: readonly I2pSiteHeld[],
  held: readonly I2pSiteHeld[],
  answered: ReadonlySet<string>,
): I2pSiteHeld[] {
  const first = asking.slice(0, 1);
  const rest = held.filter(
    ({ id }) => id !== first[0]?.id && !answered.has(id),
  );
  return [...first, ...rest];
}

/** Why a held torrent was not added. */
export type I2pHeldFailure =
  /** It is held no longer. */
  | "GONE"
  /** Anything else, which `refusalMessage` words. */
  | "OTHER";

export function i2pHeldFailure(error: FailedRequest): I2pHeldFailure {
  switch (error.graphQLErrors[0]?.extensions?.code) {
    case "NOT_FOUND":
      return "GONE";
    default:
      return "OTHER";
  }
}

/** What a page shown here says it leads to, or null if it says anything else. */
export function i2pSiteLeave(message: unknown): I2pSiteLeave | null {
  if (typeof message !== "object" || message === null) return null;
  if (!("host" in message) || !("path" in message)) return null;
  const host = i2pSiteName(message.host);
  const { path } = message;
  return host !== null && typeof path === "string" && path.startsWith("/")
    ? { host, path }
    : null;
}

/** The page here that shows `path` of the site at `host`. */
export function i2pSiteRoute(host: string, path = "/"): string {
  const query = path === "/" ? "" : `?${new URLSearchParams({ path })}`;
  return `/i2p-browsing/site/${host}${query}`;
}

/** Whether this browser sends what it asks of I2P to the browser proxy. */
export type I2pBrowserCheck = "USING_PROXY" | "NOT_USING_PROXY" | "UNKNOWN";

/** The dictionary key that words each outcome of the check. */
export const i2pBrowserCheckKey: Record<I2pBrowserCheck, string> = {
  USING_PROXY: "next.i2p.browsing.usingProxy",
  NOT_USING_PROXY: "next.i2p.browsing.notUsingProxy",
  UNKNOWN: "next.i2p.browsing.notChecked",
};

/**
 * Asks for the host that only the browser proxy answers. A page not served
 * over plain `http` may not ask it, so nothing is asked and nothing is known.
 */
export async function i2pBrowserCheck(
  checkHost: string,
  protocol: string,
  ask: (
    url: string,
    init: RequestInit,
  ) => Promise<Pick<Response, "status">> = fetch,
): Promise<I2pBrowserCheck> {
  if (protocol !== "http:") return "UNKNOWN";
  try {
    const { status } = await ask(`http://${checkHost}/`, {
      mode: "cors",
      cache: "no-store",
    });
    return status === 204 ? "USING_PROXY" : "NOT_USING_PROXY";
  } catch {
    return "NOT_USING_PROXY";
  }
}

/** The systems whose proxy settings a link can open, and every other. */
export type BrowserPlatform = "WINDOWS" | "MACOS" | "OTHER";

/** The address that opens each system's proxy settings; null where none does. */
export const proxySettingsHref: Record<BrowserPlatform, string | null> = {
  WINDOWS: "ms-settings:network-proxy",
  // No address opens the Proxies sheet of a connection there.
  MACOS: null,
  OTHER: null,
};

/** What a browser says of the system it runs on. */
export interface PlatformHints {
  userAgentData?: { platform?: string };
  platform: string;
  maxTouchPoints: number;
}

/** The system a browser runs on, by the names browsers give each. */
export function browserPlatform(hints: PlatformHints): BrowserPlatform {
  switch (hints.userAgentData?.platform ?? hints.platform) {
    case "Windows":
    case "Win32":
      return "WINDOWS";
    case "macOS":
    case "MacIntel":
      // An iPad says it is a Mac, but has a touch screen, as no Mac does.
      return hints.maxTouchPoints > 1 ? "OTHER" : "MACOS";
    default:
      return "OTHER";
  }
}

/** Why the operator's own list file is refused with `INVALID_INPUT`. */
export type I2pListFault =
  | "I2P_LIST_TOO_LARGE"
  | "I2P_LIST_MALFORMED"
  | "I2P_LIST_VERSION_UNSUPPORTED"
  | "I2P_LIST_INCOMPLETE"
  | "I2P_LIST_SIGNER_INVALID"
  | "I2P_LIST_SOURCE_INVALID"
  | "I2P_LIST_UPLOAD_INVALID"
  | "I2P_LIST_UPLOAD_UNSIGNED"
  | "I2P_LIST_NAME_REPEATED"
  | "I2P_LIST_NAMES_FULL"
  | "I2P_NAME_INVALID"
  | "I2P_DESTINATION_INVALID";

/** The dictionary key that words each fault of the operator's own list. */
export const i2pListFaultKey: Record<I2pListFault, string> = {
  I2P_LIST_TOO_LARGE: "next.i2p.invalid",
  I2P_LIST_MALFORMED: "next.i2p.invalid",
  I2P_LIST_VERSION_UNSUPPORTED: "next.i2p.listFault.version",
  I2P_LIST_INCOMPLETE: "next.i2p.listFault.incomplete",
  I2P_LIST_SIGNER_INVALID: "next.i2p.listFault.signer",
  I2P_LIST_SOURCE_INVALID: "next.i2p.listFault.source",
  I2P_LIST_UPLOAD_INVALID: "next.i2p.listFault.upload",
  I2P_LIST_UPLOAD_UNSIGNED: "next.i2p.listFault.unsigned",
  I2P_LIST_NAME_REPEATED: "next.i2p.listFault.repeated",
  I2P_LIST_NAMES_FULL: "next.i2p.listFault.full",
  I2P_NAME_INVALID: "next.torrent.trackerI2pCause.nameInvalid",
  I2P_DESTINATION_INVALID: "next.i2p.listFault.destination",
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
 * What to show for a router change the daemon refused or failed. A busy
 * router, a path that does not fit or a list with a fault is named by its
 * code and reason, and any other refusal by its code, never by the daemon's wording.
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
        ? (keyFor(i2pRouteKey, reason) ??
          keyFor(i2pListFaultKey, reason) ??
          keyFor(i2pBrowsingRefusalKey, reason))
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

/**
 * Whether the router is off for want of an enabled built-in proxy, the one
 * thing enabling it changes.
 */
export function i2pEnableOffered(
  status: Pick<I2pStatus, "state" | "reason" | "supported"> | undefined,
): boolean {
  return (
    status !== undefined &&
    status.supported &&
    status.state === "OFF" &&
    status.reason === null
  );
}

/** What enabling the built-in router takes, given the saved proxies. */
export type I2pEnableStep<Proxy> =
  | { kind: "create" }
  | { kind: "enable"; proxy: Proxy }
  /** One is on already. */
  | { kind: "none" };

export function i2pEnableStep<
  Proxy extends Pick<ProxyProfile, "i2pMode" | "enabled">,
>(proxies: readonly Proxy[]): I2pEnableStep<Proxy> {
  const builtIn = proxies.filter(({ i2pMode }) => i2pMode === "BUILT_IN");
  if (builtIn.some(({ enabled }) => enabled)) return { kind: "none" };
  const proxy = builtIn[0];
  return proxy === undefined ? { kind: "create" } : { kind: "enable", proxy };
}

/** The starter list in effect, and the choices that make it. */
export interface I2pStarterListState {
  autoUpdate: boolean;
  /** False where this instance never checks for releases. */
  autoUpdateOffered: boolean;
  builtInDisabled: boolean;
  builtInRelease: number;
  /** The signed release in use. Null while the built-in list is disabled. */
  release: number | null;
  updateFailure: I2pListUpdateFailure | null;
  ownList: boolean;
}

/** The updated signed release in use in place of the built-in one, if any. */
export function i2pUpdatedRelease(
  list: Pick<I2pStarterListState, "release" | "builtInRelease">,
): number | null {
  return list.release === list.builtInRelease ? null : list.release;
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

/** The settings held as a number, and the relay's own. */
export type I2pNumber =
  | "inboundKib"
  | "outboundKib"
  | I2pResource
  | "listenPort"
  | "sharePercent"
  | "maxTunnels"
  | "stopAfterMs";

/** What each number may be. */
export function i2pRanges(
  settings: Pick<I2pSettings, "maxMemoryMib">,
): Record<I2pNumber, { min: number; max: number }> {
  const rate = { min: 5, max: 10_000_000 };
  return {
    inboundKib: rate,
    outboundKib: rate,
    memoryMib: { min: 64, max: settings.maxMemoryMib },
    tcpMaxLinks: { min: 8, max: 2000 },
    udpMaxLinks: { min: 8, max: 4000 },
    maxAddresses: { min: 1, max: 64 },
    listenPort: { min: 1024, max: 65535 },
    sharePercent: { min: 10, max: 90 },
    maxTunnels: { min: 0, max: 25_000 },
    stopAfterMs: { min: 0, max: 600_000 },
  };
}

/** Why settings as they stand are not sent. */
export type I2pUnsavable =
  | { kind: "noFamily" }
  | { kind: "dnsMismatch" }
  | { kind: "range"; field: I2pNumber; min: number; max: number };

/** Whether the DNS profile chosen fits the proxies the router runs for. */
export type I2pDnsFits = (id: number | null) => boolean;

/** Why `draft` cannot replace `saved`, or null when it can. */
export function i2pUnsavable(
  saved: I2pSettings,
  draft: I2pSettings,
  dnsFits: I2pDnsFits,
): I2pUnsavable | null {
  if (!draft.ipv4 && !draft.ipv6) return { kind: "noFamily" };
  if (!dnsFits(draft.dnsProfileId)) return { kind: "dnsMismatch" };
  const { relay, ...rest } = settingsPatch(saved, draft, false);
  const sent: Partial<Record<I2pNumber, unknown>> = { ...rest, ...relay };
  const ranges = i2pRanges(draft);
  for (const field of Object.keys(ranges) as I2pNumber[]) {
    const value = sent[field];
    const { min, max } = ranges[field];
    if (typeof value === "number" && !(value >= min && value <= max)) {
      return { kind: "range", field, min, max };
    }
  }
  return null;
}

/** Why the last save did not finish. */
export type I2pSaveFailure =
  /** Nothing was written: the daemon refused it, or did not answer. */
  | { kind: "refused"; error: FailedRequest | undefined }
  /** It was written, and the settings could not be read back. */
  | { kind: "unread" };

/** What a saver asks of the daemon for settings `S`, written as changes `W`. */
export interface SaveCalls<S, W> {
  write: (
    input: W,
  ) => Promise<{ ok: true } | { ok: false; error: FailedRequest | undefined }>;
  /** The settings as the daemon holds them, or null when they cannot be read. */
  read: () => Promise<S | null>;
  /** How the router took the last change, once it has. */
  applied: () => Promise<I2pChangeOutcome>;
}

export interface SaveState<S> {
  saved: S;
  draft: S;
  /** A value bound by being sent is to be sent again with the next save. */
  rebind: boolean;
  /** What was written and not read back yet; it is never written again. */
  written: S | null;
  saving: boolean;
  failure: I2pSaveFailure | null;
  /** The router has applied the last save. */
  done: boolean;
}

export type I2pSaveCalls = SaveCalls<
  I2pSettings,
  ReturnType<typeof settingsPatch>
>;
export type I2pSaveState = SaveState<I2pSettings>;

/** What is still to be written. */
export function i2pUnsent({
  saved,
  draft,
  rebind,
  written,
}: Pick<I2pSaveState, "saved" | "draft" | "rebind" | "written">) {
  return settingsPatch(written ?? saved, draft, rebind);
}

const isEmpty = (patch: object) => Object.keys(patch).length === 0;

/**
 * Writes settings as each is committed, one save at a time. An edit committed
 * during a save is written once that save has finished, with every other edit
 * not written yet.
 */
abstract class SettingsSaver<S extends object, W extends object> {
  #state: SaveState<S>;
  #calls: SaveCalls<S, W>;
  #again = false;
  #listeners = new Set<() => void>();

  constructor(saved: S, calls: SaveCalls<S, W>) {
    this.#calls = calls;
    this.#state = {
      saved,
      draft: saved,
      rebind: false,
      written: null,
      saving: false,
      failure: null,
      done: false,
    };
  }

  /** What takes `saved` to `draft`. */
  protected abstract patch(saved: S, draft: S, rebind: boolean): W;
  /** `saved` with the edits made since `submitted`. */
  protected abstract merge(submitted: S, current: S, saved: S): S;
  /** Whether `draft` can replace `saved`. */
  protected abstract savable(saved: S, draft: S): boolean;

  readonly state = (): SaveState<S> => this.#state;

  readonly subscribe = (listener: () => void): (() => void) => {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  };

  /** Settings read elsewhere take the place of the saved ones, under the edits. */
  adopt(next: S): void {
    const { saved, draft, written } = this.#state;
    if (next === saved) return;
    this.#set({
      saved: next,
      draft: this.merge(written ?? saved, draft, next),
      written: null,
    });
  }

  /** Take an edit and write it. A bound value is bound again only with `rebind`. */
  commit(edit: Partial<S>, rebind = this.#state.rebind): void {
    this.#set({ draft: { ...this.#state.draft, ...edit }, rebind });
    if (this.#state.saving) {
      this.#again = true;
      return;
    }
    const { saved, draft, written } = this.#state;
    if (written === null && isEmpty(this.patch(saved, draft, rebind))) {
      this.#set({ failure: null });
      return;
    }
    void this.#run();
  }

  /** Drop the edits not written. One being written is past dropping. */
  revert(): void {
    const { saved, written, saving, failure } = this.#state;
    if (saving) return;
    this.#set({
      draft: written ?? saved,
      rebind: false,
      failure: written === null ? null : failure,
    });
  }

  #set(change: Partial<SaveState<S>>): void {
    this.#state = { ...this.#state, ...change };
    for (const listener of this.#listeners) listener();
  }

  async #run(): Promise<void> {
    this.#set({ saving: true, failure: null, done: false });
    try {
      do {
        this.#again = false;
        const failure = await this.#save();
        this.#set({ failure });
      } while (this.#again);
    } finally {
      this.#set({ saving: false });
    }
  }

  async #save(): Promise<I2pSaveFailure | null> {
    // A failed read must never replay a successful rebind.
    if (this.#state.written !== null) {
      const unread = await this.#readBack();
      if (unread) return unread;
    }
    const { saved, draft, rebind } = this.#state;
    const input = this.patch(saved, draft, rebind);
    if (isEmpty(input) || !this.savable(saved, draft)) {
      return null;
    }
    this.#set({ done: false });
    const answer = await this.#calls.write(input);
    if (!answer.ok) return { kind: "refused", error: answer.error };
    this.#set({
      written: draft,
      // One asked for since this save was sent is still to be written.
      rebind: !rebind && this.#state.rebind,
    });
    return this.#readBack();
  }

  async #readBack(): Promise<I2pSaveFailure | null> {
    const applied = this.#calls.applied();
    const next = await this.#calls.read();
    if (next === null) return { kind: "unread" };
    this.adopt(next);
    // The router refuses a change while it still applies the last one.
    this.#set({ done: (await applied) === "done" });
    return null;
  }
}

/** Writes the router's settings. */
export class I2pSettingsSaver extends SettingsSaver<
  I2pSettings,
  ReturnType<typeof settingsPatch>
> {
  #dnsFits: I2pDnsFits = () => true;

  judgeDns(fits: I2pDnsFits): void {
    this.#dnsFits = fits;
  }

  protected patch(saved: I2pSettings, draft: I2pSettings, rebind: boolean) {
    return settingsPatch(saved, draft, rebind);
  }

  protected merge(
    submitted: I2pSettings,
    current: I2pSettings,
    saved: I2pSettings,
  ) {
    return draftAfterSave(submitted, current, saved);
  }

  protected savable(saved: I2pSettings, draft: I2pSettings) {
    return i2pUnsavable(saved, draft, this.#dnsFits) === null;
  }
}

/** The settings of browsing I2P sites. */
export interface I2pBrowsingSettings {
  enabled: boolean;
  port: number;
  bind: I2pBrowsingBind;
}

/** The port the browser proxy has until another is chosen. */
export const I2P_BROWSING_DEFAULT_PORT = 4444;

/** What the browser proxy's port may be. */
export const I2P_BROWSING_PORTS = { min: 1, max: 65535 };

/** The browsing settings `draft` changes. */
export function i2pBrowsingPatch(
  saved: I2pBrowsingSettings,
  draft: I2pBrowsingSettings,
): Partial<I2pBrowsingSettings> {
  return {
    ...(draft.enabled !== saved.enabled && { enabled: draft.enabled }),
    ...(draft.port !== saved.port && { port: draft.port }),
    ...(draft.bind !== saved.bind && { bind: draft.bind }),
  };
}

/** Whether the browser proxy can have this port. */
export function i2pBrowsingPortFits(port: number): boolean {
  const { min, max } = I2P_BROWSING_PORTS;
  return Number.isInteger(port) && port >= min && port <= max;
}

/** Writes the settings of browsing I2P sites. */
export class I2pBrowsingSaver extends SettingsSaver<
  I2pBrowsingSettings,
  Partial<I2pBrowsingSettings>
> {
  protected patch(saved: I2pBrowsingSettings, draft: I2pBrowsingSettings) {
    return i2pBrowsingPatch(saved, draft);
  }

  protected merge(
    submitted: I2pBrowsingSettings,
    current: I2pBrowsingSettings,
    saved: I2pBrowsingSettings,
  ) {
    return { ...saved, ...i2pBrowsingPatch(submitted, current) };
  }

  protected savable(_: I2pBrowsingSettings, draft: I2pBrowsingSettings) {
    return i2pBrowsingPortFits(draft.port);
  }
}

export async function readI2pList(file: Blob): Promise<string> {
  if (!file.size || file.size > 1024 * 1024) throw new RangeError();
  const bytes = await file.arrayBuffer();
  // The daemon judges exactly the bytes of the file, including any BOM.
  return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(
    bytes,
  );
}
