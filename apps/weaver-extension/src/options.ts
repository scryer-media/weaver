// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { requestSites } from "./access.ts";
import { parseAddress, sitePattern } from "./address.ts";
import { api, local, session } from "./api.ts";
import { catchingWanted } from "./catching.ts";
import { linkWeaver } from "./linking.ts";
import { call } from "./messages.ts";
import {
  checkProxyFields,
  DEFAULT_PORT,
  LOCAL_PROXY,
  parsePrefill,
  type ProxyField,
} from "./proxy-form.ts";
import { linkTurn } from "./store.ts";
import {
  failureText,
  faultText,
  linkRefusalText,
  stateText,
  text,
} from "./texts.ts";
import { trackingWanted } from "./tracking.ts";
import { busy, byId, fill, show } from "./ui.ts";

fill();

const host = byId("linked-host", HTMLElement);
const browsing = byId("browsing-state", HTMLElement);
const proxyFields = byId("proxy-fields", HTMLFieldSetElement);
const notifyEnds = byId("notify-ends", HTMLInputElement);

const linkForm = byId("link-form", HTMLFormElement);
const address = byId("address", HTMLInputElement);
const link = byId("link", HTMLButtonElement);
const unlink = byId("unlink", HTMLButtonElement);
const linkState = byId("link-state", HTMLElement);
const proxyForm = byId("proxy-form", HTMLFormElement);
const save = byId("save", HTMLButtonElement);
const newPassword = byId("new-password", HTMLButtonElement);
const proxyState = byId("proxy-state", HTMLElement);
const askFirst = byId("ask-first", HTMLInputElement);
const catchClicks = byId("catch-clicks", HTMLInputElement);

const fields: Record<ProxyField, HTMLInputElement> = {
  host: byId("host", HTMLInputElement),
  port: byId("port", HTMLInputElement),
  username: byId("username", HTMLInputElement),
  password: byId("password", HTMLInputElement),
};
const FIELD_NAMES = ["host", "port", "username", "password"] as const;

function say(where: HTMLElement, words: string, bad = false): void {
  where.textContent = words;
  where.dataset.bad = String(bad);
}

// ── The link ──

/** Weaver was not told of the unlinking. */
let hereOnly = false;

async function showLink(): Promise<void> {
  const held = await local.get("link");
  const linked = held !== null;
  address.readOnly = linked;
  if (linked) address.value = held.base;
  show(host, linked ? new URL(held.base).host : "");
  link.hidden = linked;
  unlink.hidden = !linked;
  newPassword.hidden = !linked;
  if (linked) say(linkState, text("linked"));
  else if ((await local.get("linkEnded")) === true) {
    say(linkState, text("linkEnded"), true);
  } else if (hereOnly) say(linkState, text("unlinkedHereOnly"), true);
  else say(linkState, text("notLinked"));
}

/** The browser's sign-in window. Null when it was closed. */
async function authorize(url: string): Promise<string | null> {
  try {
    const ended = await api.identity.launchWebAuthFlow({
      url,
      interactive: true,
    });
    return ended ?? null;
  } catch {
    return null;
  }
}

linkForm.addEventListener("submit", (event) => {
  event.preventDefault();
  if (link.hidden) return;
  const typed = parseAddress(address.value);
  const site = typed === null ? null : sitePattern(typed.origin);
  if (typed === null || site === null) {
    say(
      linkState,
      text(address.value.trim() === "" ? "required" : "invalid"),
      true,
    );
    address.focus();
    return;
  }
  // Asked from the click itself.
  const asked = requestSites([site]);
  void busy(link, async () => {
    say(linkState, text("loading"));
    if ((await asked) !== true) {
      say(linkState, text("permissionDenied"), true);
      return;
    }
    const answer = await linkWeaver(typed, {
      fetch: (url, init) => fetch(url, init),
      now: Date.now,
      clientName: "Weaver extension",
      redirectUri: api.identity.getRedirectURL(),
      authorize,
    });
    if (answer.kind === "no") {
      say(linkState, linkRefusalText(answer.why), true);
      return;
    }
    hereOnly = false;
    await local.set({ link: answer.link, linkEnded: false });
    await showLink();
    await call("refresh", { retryLogin: true });
    await showProxy();
  });
});

unlink.addEventListener(
  "click",
  () =>
    void busy(unlink, async () => {
      hereOnly = (await call("unlink", null)) === false;
      await showLink();
      await showProxy();
    }),
);

// ── The proxy ──

const HELD_PASSWORD = "••••••••";

async function showBrowsing(): Promise<void> {
  const held = await session.get("state");
  browsing.textContent = held === null ? text("loading") : stateText(held);
  browsing.dataset.state = held?.kind ?? "";
}

async function showProxy(): Promise<void> {
  const linked = (await local.get("link")) !== null;
  const at = await local.get(linked ? "weaverProxy" : "manual");
  const login = await local.get("login");
  fields.host.readOnly = linked;
  fields.port.readOnly = linked;
  fields.host.placeholder = linked ? "" : LOCAL_PROXY.host;
  fields.port.placeholder = linked ? "" : String(DEFAULT_PORT);
  fields.host.value = at?.host ?? "";
  fields.port.value = at === null ? "" : String(at.port);
  fields.username.value = login?.username ?? "";
  // Never shown again: only that there is one.
  fields.password.value = "";
  fields.password.placeholder = login === null ? "" : HELD_PASSWORD;
  showFaults({});
}

function showFaults(
  faults: ReturnType<typeof checkProxyFields> extends infer C
    ? C extends { faults: infer F }
      ? F
      : never
    : never,
): void {
  for (const name of FIELD_NAMES) {
    const fault = faults[name];
    fields[name].setAttribute("aria-invalid", String(fault !== undefined));
    byId(`${name}-fault`, HTMLElement).textContent =
      fault === undefined ? "" : faultText(fault);
  }
}

proxyForm.addEventListener("submit", (event) => {
  event.preventDefault();
  void busy(save, async () => {
    const linked = (await local.get("link")) !== null;
    const checked = checkProxyFields(
      {
        host: fields.host.value,
        port: fields.port.value,
        username: fields.username.value,
        password: fields.password.value,
      },
      {
        address: await local.get("manual"),
        login: await local.get("login"),
      },
      linked,
    );
    if (checked.kind === "faults") {
      say(proxyState, "");
      showFaults(checked.faults);
      const first = FIELD_NAMES.find((name) => name in checked.faults);
      if (first !== undefined) fields[first].focus();
      return;
    }
    if (checked.address !== null) await local.set({ manual: checked.address });
    if (checked.login !== null) await local.set({ login: checked.login });
    else await local.remove("login");
    await showProxy();
    say(proxyState, text("saved"));
    await call("refresh", { retryLogin: true });
  });
});

newPassword.addEventListener("click", () => {
  if (!window.confirm(text("newPasswordConfirm"))) return;
  void busy(newPassword, async () => {
    const answer = await call("newPassword", null);
    await showProxy();
    if (answer === null) say(proxyState, text("noAnswer"), true);
    else if (answer.kind === "ok") say(proxyState, text("saved"));
    else say(proxyState, failureText(answer), true);
  });
});

/** Fill in what the page's address holds, then take it out of there. */
async function prefill(): Promise<void> {
  const held = parsePrefill(location.hash);
  if (location.hash !== "") {
    history.replaceState(null, "", location.pathname);
  }
  if (held === null) return;
  const linked = (await local.get("link")) !== null;
  if (!linked && held.host !== null) fields.host.value = held.host;
  if (!linked && held.port !== null) fields.port.value = held.port;
  if (held.username !== null) fields.username.value = held.username;
}

// ── Sending ──

askFirst.addEventListener("change", () => {
  void local.set({ askFirst: askFirst.checked });
});

catchClicks.addEventListener("change", () => {
  void local.set({ catchClicks: catchClicks.checked });
});

notifyEnds.addEventListener("change", () => {
  void local.set({ notifyEnds: notifyEnds.checked });
});

async function showSwitches(): Promise<void> {
  askFirst.checked = (await local.get("askFirst")) === true;
  catchClicks.checked = catchingWanted(await local.get("catchClicks"));
  notifyEnds.checked = trackingWanted(await local.get("notifyEnds"));
}

// ── Start ──

api.storage.local.onChanged.addListener((changes) => {
  if (linkTurn(changes.link) !== "same") {
    void showLink().then(showProxy);
  }
  if (
    "askFirst" in changes ||
    "catchClicks" in changes ||
    "notifyEnds" in changes
  ) {
    void showSwitches();
  }
});
api.storage.session.onChanged.addListener((changes) => {
  if ("state" in changes) void showBrowsing();
});

async function start(): Promise<void> {
  say(linkState, text("loading"));
  await Promise.all([showLink(), showProxy(), showBrowsing(), showSwitches()]);
  proxyFields.disabled = false;
  await prefill();
  await call("refresh", { retryLogin: false });
}

window.addEventListener("hashchange", () => void prefill());
void start();
