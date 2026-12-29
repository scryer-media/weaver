// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { requestSites, sitesOf } from "./access.ts";
import { api, local, session } from "./api.ts";
import type { BrowsingState } from "./browsing.ts";
import { catchingState } from "./catching.ts";
import { I2P_ORIGINS } from "./hosts.ts";
import { linkName, pageLinks, type PageLink } from "./links.ts";
import { LOCAL_PROXY } from "./proxy-form.ts";
import { call } from "./messages.ts";
import { collectLinks } from "./page.ts";
import type { SendItem, SendResult } from "./send.ts";
import {
  catchingText,
  failureText,
  outcomeText,
  stateText,
  text,
} from "./texts.ts";
import { busy, byId, translate } from "./ui.ts";

translate();

const state = byId("state", HTMLElement);
const toggle = byId("toggle", HTMLInputElement);
const catchingOn = byId("catching-on", HTMLElement);
const catchingOff = byId("catching-off", HTMLButtonElement);
const queue = byId("queue", HTMLElement);
const active = byId("active", HTMLElement);
const queued = byId("queued", HTMLElement);
const rate = byId("rate", HTMLElement);
const queueFault = byId("queue-fault", HTMLElement);
const pause = byId("pause", HTMLButtonElement);
const resume = byId("resume", HTMLButtonElement);
const sending = byId("sending", HTMLElement);
const sendTab = byId("send-tab", HTMLButtonElement);
const openLinks = byId("open-links", HTMLButtonElement);
const results = byId("results", HTMLElement);
const recent = byId("recent", HTMLUListElement);
const home = byId("home", HTMLElement);
const linksView = byId("links-view", HTMLElement);
const back = byId("back", HTMLButtonElement);
const links = byId("links", HTMLUListElement);
const linksState = byId("links-state", HTMLElement);
const sendAll = byId("send-all", HTMLButtonElement);

// ── Browsing ──

function showState(held: BrowsingState | null): void {
  state.textContent = held === null ? text("loading") : stateText(held);
  state.dataset.state = held?.kind ?? "";
  if (held !== null) {
    toggle.checked = held.kind !== "off" && held.kind !== "notConfigured";
  }
}

toggle.addEventListener("change", () => {
  const on = toggle.checked;
  // Asked from the click itself. Nothing is asked when it is allowed already.
  const allowed = on ? requestSites(I2P_ORIGINS) : Promise.resolve(true);
  // With no proxy typed and no Weaver linked, it starts on one on this machine.
  const start =
    on && state.dataset.state === "notConfigured"
      ? { manual: { ...LOCAL_PROXY } }
      : {};
  void local
    .set({ ...start, switchedOn: on })
    .then(() => allowed)
    .then(() => call("refresh", { retryLogin: true }))
    .then(async () => showState(await session.get("state")));
});

// ── Clicks on I2P sites ──

async function showCatching(): Promise<void> {
  const [link, held] = await Promise.all([
    local.get("link"),
    local.get("catchClicks"),
  ]);
  const catching = catchingState(link !== null, held);
  const on = catching.kind === "on";
  catchingOn.hidden = !on;
  catchingOff.hidden = on;
  (on ? catchingOn : catchingOff).textContent = catchingText(catching);
}

// ── The queue ──

const POLL_MS = 3000;

function rateText(bytesPerSecond: number): string {
  const units = ["B/s", "KB/s", "MB/s", "GB/s"];
  let value = bytesPerSecond;
  let unit = 0;
  while (value >= 1000 && unit < units.length - 1) {
    value /= 1000;
    unit += 1;
  }
  const digits = unit === 0 || value >= 100 ? 0 : 1;
  return `${value.toFixed(digits)} ${units[unit] ?? ""}`;
}

async function showQueue(): Promise<void> {
  const answer = await call("queue", null);
  const ok = answer.kind === "ok";
  queueFault.hidden = ok;
  pause.hidden = !ok || answer.data.paused;
  resume.hidden = !ok || !answer.data.paused;
  if (!ok) {
    queueFault.textContent = failureText(answer);
    return;
  }
  active.textContent = String(answer.data.active);
  queued.textContent = String(answer.data.queued);
  rate.textContent = rateText(answer.data.bytesPerSecond);
}

/** Asks again once the last answer is in. The popup's end is its end. */
async function poll(): Promise<void> {
  await showQueue().catch(() => undefined);
  setTimeout(() => void poll(), POLL_MS);
}

for (const [button, paused] of [
  [pause, true],
  [resume, false],
] as const) {
  button.addEventListener(
    "click",
    () =>
      void busy(button, async () => {
        const answer = await call("setPaused", { paused });
        await showQueue();
        if (answer.kind !== "ok") {
          queueFault.hidden = false;
          queueFault.textContent = failureText(answer);
        }
      }),
  );
}

// ── Sending ──

const openTab = api.tabs
  .query({ active: true, currentWindow: true })
  .then(([tab]) => tab ?? null);
let tab: chrome.tabs.Tab | null = null;

function send(items: SendItem[]): void {
  // Held first and asked in the same click: the question can close the popup.
  const held = call("hold", { batch: { items, tabId: tab?.id ?? null } });
  void requestSites(sitesOf(items)).then(async (allowed) => {
    await held;
    await call("release", { allowed: allowed === true });
  });
}

sendTab.addEventListener("click", () => {
  const url = tab?.url;
  if (url !== undefined) send([{ url, name: linkName(url) }]);
});

function showResults(held: SendResult[]): void {
  results.hidden = held.length === 0;
  recent.replaceChildren(
    ...held.map(({ name, outcome }) => {
      const row = document.createElement("li");
      const title = document.createElement("span");
      title.className = "name";
      title.textContent = name;
      title.title = name;
      const said = document.createElement("span");
      said.className = "outcome";
      said.dataset.outcome = outcome.kind;
      said.textContent = outcomeText(outcome);
      row.append(title, said);
      return row;
    }),
  );
}

// ── Links on this page ──

/** The most addresses looked at in a page. */
const MAX_LOOKED_AT = 20_000;

function showLinks(found: PageLink[]): void {
  linksState.hidden = found.length > 0;
  linksState.textContent = text("noLinks");
  sendAll.hidden = found.length === 0;
  sendAll.onclick = () => send(found);
  links.replaceChildren(
    ...found.map((link) => {
      const row = document.createElement("li");
      const title = document.createElement("span");
      title.className = "name";
      title.textContent = link.name;
      title.title = link.name;
      const button = document.createElement("button");
      button.type = "button";
      button.textContent = text("send");
      button.setAttribute("aria-label", `${text("send")}: ${link.name}`);
      button.addEventListener("click", () => send([link]));
      row.append(title, button);
      return row;
    }),
  );
}

async function findLinks(): Promise<PageLink[]> {
  if (tab?.id === undefined) return [];
  try {
    const [ran] = await api.scripting.executeScript({
      target: { tabId: tab.id },
      func: collectLinks,
      args: [MAX_LOOKED_AT],
    });
    return pageLinks(ran?.result);
  } catch {
    // The browser lets nothing into its own pages.
    return [];
  }
}

function showView(view: "home" | "links"): void {
  home.hidden = view !== "home";
  linksView.hidden = view !== "links";
  (view === "links" ? back : openLinks).focus();
}

openLinks.addEventListener("click", () => {
  links.replaceChildren();
  sendAll.hidden = true;
  linksState.hidden = false;
  linksState.textContent = text("loading");
  showView("links");
  void findLinks().then(showLinks);
});
back.addEventListener("click", () => showView("home"));

function openOptions(): void {
  void api.runtime.openOptionsPage().then(() => window.close());
}

byId("options", HTMLButtonElement).addEventListener("click", openOptions);
catchingOff.title = text("options");
catchingOff.addEventListener("click", openOptions);

// ── Start ──

api.storage.session.onChanged.addListener((changes) => {
  if ("state" in changes) void session.get("state").then(showState);
  if ("results" in changes) {
    void session.get("results").then((held) => showResults(held ?? []));
  }
});

api.storage.local.onChanged.addListener(({ link, catchClicks }) => {
  if (link !== undefined || catchClicks !== undefined) void showCatching();
});

async function start(): Promise<void> {
  void showCatching();
  tab = await openTab;
  sendTab.disabled = tab?.url === undefined;
  showState(await session.get("state"));
  showResults((await session.get("results")) ?? []);
  const linked = (await local.get("link")) !== null;
  queue.hidden = !linked;
  sending.hidden = !linked;
  if (linked) void poll();
  await call("refresh", { retryLogin: false });
  showState(await session.get("state"));
}

void start();
