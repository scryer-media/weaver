// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { AnsweredRequests } from "./answered.ts";
import { api, local, session, TARGET } from "./api.ts";
import { readProbe, type Probe, type ProxyControl } from "./browsing.ts";
import {
  answerChallenge,
  basicAuthorization,
  I2P_ORIGINS,
  proxiedHost,
  proxyPac,
} from "./hosts.ts";

/** The browser's proxy setting, and the login its proxy asks for. */

const scope = "regular";

function heldElsewhere(
  level: `${chrome.types.LevelOfControl}` | undefined,
): boolean {
  switch (level) {
    case "controlled_by_other_extensions":
    case "not_controllable":
      return true;
    case "controllable_by_this_extension":
    case "controlled_by_this_extension":
    case undefined:
      return false;
  }
}

const pacControl: ProxyControl = {
  async set(config) {
    // Kept first: the login is given only to the proxy that is kept.
    await local.set({ proxy: config });
    await api.proxy.settings.set({
      scope,
      value: {
        mode: "pac_script",
        pacScript: { data: proxyPac(config), mandatory: true },
      },
    });
    const { levelOfControl } = await api.proxy.settings.get({});
    return !heldElsewhere(levelOfControl);
  },
  async clear() {
    await api.proxy.settings.clear({ scope });
    await local.remove("proxy");
  },
};

/** Firefox asks `onRequest` each time, which reads what is kept here. */
const listenerControl: ProxyControl = {
  async set(config) {
    await local.set({ proxy: config });
    return true;
  },
  clear: () => local.remove("proxy"),
};

export const proxyControl: ProxyControl =
  TARGET === "chrome" ? pacControl : listenerControl;

const PROBE_TIMEOUT_MS = 10_000;

/** Ask the proxy for the address that only it answers. */
export async function probeProxy(checkHost: string): Promise<Probe> {
  try {
    const { status } = await fetch(`http://${checkHost}/`, {
      cache: "no-store",
      signal: AbortSignal.timeout(PROBE_TIMEOUT_MS),
    });
    return readProbe(status);
  } catch {
    return (await session.get("loginRefused")) === true
      ? "loginRefused"
      : "unreachable";
  }
}

async function loginTurnedDown(): Promise<void> {
  await session.set({ loginRefused: true });
  if ((await session.get("state"))?.kind === "on") {
    await session.set({ state: { kind: "loginRefused" } });
  }
}

const answered = new AnsweredRequests();

async function answerAuth(
  details: chrome.webRequest.OnAuthRequiredDetails,
): Promise<chrome.webRequest.BlockingResponse> {
  const { isProxy, challenger, requestId } = details;
  // Taken before anything is awaited, so no request is answered twice.
  const asked = answered.has(requestId);
  if (isProxy) answered.add(requestId);
  const answer = answerChallenge(
    { isProxy, host: challenger.host, port: challenger.port },
    await local.get("proxy"),
    await local.get("login"),
    asked || (await session.get("loginRefused")) === true,
  );
  switch (answer.kind) {
    case "notOurs":
      return {};
    case "login":
      return { authCredentials: answer.login };
    case "refused":
      await loginTurnedDown();
      return { cancel: true };
  }
}

interface FirefoxProxy {
  type: "http" | "direct";
  host?: string;
  port?: number;
  proxyAuthorizationHeader?: string;
}

interface FirefoxOnRequest {
  addListener(
    listener: (details: { url: string }) => Promise<FirefoxProxy>,
    filter: { urls: string[] },
  ): void;
}

async function firefoxProxy({ url }: { url: string }): Promise<FirefoxProxy> {
  const proxy = await local.get("proxy");
  if (proxy === null || !proxiedHost(new URL(url).hostname, proxy.checkHost)) {
    return { type: "direct" };
  }
  const login =
    (await session.get("loginRefused")) === true
      ? null
      : await local.get("login");
  return {
    type: "http",
    host: proxy.host.replace(/^\[|\]$/g, ""),
    port: proxy.port,
    ...(login === null
      ? {}
      : { proxyAuthorizationHeader: basicAuthorization(login) }),
  };
}

/**
 * Listen for what the proxy needs. Called while the background starts, or the
 * browser would not wake it for these. `changed` is that another extension
 * let go of the proxy setting, or took it.
 */
export function listenForProxy(changed: (elsewhere: boolean) => void): void {
  const filter = { urls: I2P_ORIGINS };
  const forget = ({ requestId }: { requestId: string }) => {
    answered.forget(requestId);
  };
  api.webRequest.onCompleted.addListener(forget, filter);
  api.webRequest.onErrorOccurred.addListener(forget, filter);
  // Sent on to another site, its end is not told of here.
  api.webRequest.onBeforeRedirect.addListener(forget, filter);

  switch (TARGET) {
    case "chrome":
      api.webRequest.onAuthRequired.addListener(
        (details, respond) => {
          void answerAuth(details).then(
            (answer) => respond?.(answer),
            () => respond?.({ cancel: true }),
          );
          return undefined;
        },
        filter,
        ["asyncBlocking"],
      );
      api.proxy.settings.onChange.addListener(({ levelOfControl }) =>
        changed(heldElsewhere(levelOfControl)),
      );
      return;
    case "firefox": {
      // Firefox takes the answer as a promise, which these types do not know.
      const onAuth = api.webRequest.onAuthRequired as unknown as {
        addListener(
          listener: typeof answerAuth,
          filter: { urls: string[] },
          extra: string[],
        ): void;
      };
      onAuth.addListener(answerAuth, filter, ["blocking"]);
      const { onRequest } = api.proxy as unknown as {
        onRequest: FirefoxOnRequest;
      };
      onRequest.addListener(firefoxProxy, filter);
      return;
    }
  }
}
