// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  CHECK_HOST,
  usableProxy,
  type ProxyAddress,
  type ProxyConfig,
} from "./hosts.ts";
import type { Browsing } from "./operations.ts";
import type { LocalItems, SessionItems, Store } from "./store.ts";
import type { Answer } from "./weaver.ts";

/** What browsing I2P sites through Weaver is doing in this browser. */
export type BrowsingState =
  | { kind: "notConfigured" }
  | { kind: "off" }
  /** Only a linked Weaver says so. */
  | { kind: "browsingOff" }
  /** Only for a linked Weaver, which may be not answering at all. */
  | { kind: "notListening" }
  | { kind: "on" }
  | { kind: "loginRefused" }
  | { kind: "controlledElsewhere" };

export type Probe = "reached" | "loginRefused" | "unreachable";

/** What the proxy says to the check host's address. */
export function readProbe(status: number): Probe {
  switch (status) {
    case 204:
      return "reached";
    case 407:
    // Too many failed logins from this browser.
    case 429:
      return "loginRefused";
    default:
      return "unreachable";
  }
}

export interface ProxyControl {
  /** False when something else holds the browser's proxy setting. */
  set(config: ProxyConfig): Promise<boolean>;
  clear(): Promise<void>;
}

export interface BrowsingParts {
  local: Store<LocalItems>;
  session: Store<SessionItems>;
  proxy: ProxyControl;
  /** Whether the browser allows the extension on `.i2p` sites. */
  hasAccess: () => Promise<boolean>;
  read: () => Promise<Answer<Browsing>>;
  probe: (checkHost: string) => Promise<Probe>;
}

type Source =
  | { kind: "none" }
  | { kind: "browsingOff" }
  | { kind: "proxy"; config: ProxyConfig | null; listening: boolean };

function manualSource(manual: ProxyAddress | null): Source {
  return manual === null
    ? { kind: "none" }
    : {
        kind: "proxy",
        config: { ...manual, checkHost: CHECK_HOST },
        listening: true,
      };
}

/** The linked Weaver's proxy, or the one typed in when there is no link. */
async function findProxy({ local, read }: BrowsingParts): Promise<Source> {
  const link = await local.get("link");
  if (link === null) return manualSource(await local.get("manual"));
  const host = new URL(link.base).hostname;
  const answer = await read();
  switch (answer.kind) {
    case "notLinked":
    case "linkEnded":
      return manualSource(await local.get("manual"));
    // The proxy stays set: an I2P name must not be looked up on the internet
    // because Weaver is restarting.
    case "refused":
    case "noAnswer": {
      const held = await local.get("weaverProxy");
      const config = held?.host === host ? held : null;
      return { kind: "proxy", config, listening: false };
    }
    case "ok": {
      const { enabled, port, listener, checkHost } = answer.data;
      const config = { host, port, checkHost };
      await local.set({ weaverProxy: config });
      if (!enabled) return { kind: "browsingOff" };
      switch (listener) {
        case "LISTENING":
          return { kind: "proxy", config, listening: true };
        case "OFF":
        case "FAILED":
          return { kind: "proxy", config, listening: false };
      }
    }
  }
}

/**
 * Bring the browser's proxy in line with where it is and the operator's
 * switch. A login the proxy turned down is tried again only on `retryLogin`.
 */
export async function applyBrowsing(
  parts: BrowsingParts,
  retryLogin: boolean,
): Promise<BrowsingState> {
  const { local, session, proxy } = parts;
  const on =
    (await local.get("switchedOn")) !== false && (await parts.hasAccess());
  if (!on) await proxy.clear();
  if (retryLogin) await session.remove("loginRefused");

  const source = await findProxy(parts);
  switch (source.kind) {
    case "none":
      await proxy.clear();
      return { kind: "notConfigured" };
    case "browsingOff":
      await proxy.clear();
      return on ? { kind: "browsingOff" } : { kind: "off" };
    case "proxy":
      break;
  }
  if (!on) return { kind: "off" };
  const { config, listening } = source;
  if (config === null || !usableProxy(config)) return { kind: "notListening" };
  if (!(await proxy.set(config))) return { kind: "controlledElsewhere" };
  if (!listening) return { kind: "notListening" };
  if ((await session.get("loginRefused")) === true) {
    return { kind: "loginRefused" };
  }
  switch (await parts.probe(config.checkHost)) {
    case "reached":
      return { kind: "on" };
    case "loginRefused":
      await session.set({ loginRefused: true });
      return { kind: "loginRefused" };
    case "unreachable":
      return (await local.get("link")) === null
        ? { kind: "on" }
        : { kind: "notListening" };
  }
}
