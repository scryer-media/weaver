// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { requestSites, sitesOf } from "./access.ts";
import { api, local, session } from "./api.ts";
import { rateText, spanText, timeText } from "./format.ts";
import { I2P_ORIGINS } from "./hosts.ts";
import { icon, type IconName } from "./icons.ts";
import { checkLimit, limitField, type LimitEdit } from "./limit.ts";
import { linkName, pageLinks, type PageLink } from "./links.ts";
import { call } from "./messages.ts";
import type { PauseChange } from "./operations.ts";
import { collectLinks } from "./page.ts";
import {
  popupView,
  type PageLinks,
  type Panel,
  type PopupHeld,
  type QueueFault,
  type QueueView,
} from "./popup-view.ts";
import { LOCAL_PROXY } from "./proxy-form.ts";
import type { SendItem } from "./send.ts";
import { addressOf, underWay, type HeldSend, type SendLife } from "./sends.ts";
import {
  catchingText,
  failureText,
  lifeText,
  limitFaultText,
  limitText,
  stateText,
  text,
} from "./texts.ts";
import { byId, fill, name, show } from "./ui.ts";
import type { Answer, Failure } from "./weaver.ts";

fill();

const host = byId("host", HTMLElement);
const state = byId("state", HTMLElement);
const toggle = byId("toggle", HTMLInputElement);
const catchingOn = byId("catching-on", HTMLElement);
const catchingOff = byId("catching-off", HTMLButtonElement);
const notLinked = byId("not-linked", HTMLElement);
const notLinkedWhy = byId("not-linked-why", HTMLElement);
const queue = byId("queue", HTMLElement);
const active = byId("active", HTMLElement);
const queued = byId("queued", HTMLElement);
const rate = byId("rate", HTMLElement);
const limitRow = byId("limit-row", HTMLElement);
const limit = byId("limit", HTMLElement);
const limitEdit = byId("limit-edit", HTMLButtonElement);
const limitForm = byId("limit-form", HTMLFormElement);
const limitInput = byId("limit-input", HTMLInputElement);
const limitSave = byId("limit-save", HTMLButtonElement);
const limitNone = byId("limit-none", HTMLButtonElement);
const limitCancel = byId("limit-cancel", HTMLButtonElement);
const queueSaid = byId("queue-said", HTMLElement);
const pauseSplit = byId("pause-split", HTMLElement);
const pause = byId("pause", HTMLButtonElement);
const pauseMore = byId("pause-more", HTMLButtonElement);
const pauseMenu = byId("pause-menu", HTMLElement);
const resume = byId("resume", HTMLButtonElement);
const sending = byId("sending", HTMLElement);
const sendTab = byId("send-tab", HTMLButtonElement);
const openLinks = byId("open-links", HTMLButtonElement);
const recentState = byId("recent-state", HTMLElement);
const recent = byId("recent", HTMLUListElement);
const home = byId("home", HTMLElement);
const linksView = byId("links-view", HTMLElement);
const back = byId("back", HTMLButtonElement);
const links = byId("links", HTMLUListElement);
const linksState = byId("links-state", HTMLElement);
const linksActions = byId("links-actions", HTMLElement);
const sendAll = byId("send-all", HTMLButtonElement);

const language = api.i18n.getUILanguage();

/** The background itself failed: as good as no answer. */
const NO_ANSWER: Failure = { kind: "noAnswer", cause: "unreadable" };

// ── What is shown ──

let held: PopupHeld = {
  base: null,
  linkEnded: false,
  browsing: null,
  turning: null,
  catchClicks: null,
  sends: [],
  queue: null,
  fault: null,
  panel: "none",
  acting: false,
  links: null,
};
let ready = false;
let drawnSends: HeldSend[] | null = null;
let drawnLinks: PageLinks | null = null;
/** The send button of each link listed, by its address. */
let linkButtons = new Map<string, HTMLButtonElement>();

function update(change: Partial<PopupHeld>): void {
  held = { ...held, ...change };
  // Until what is stored is read there is nothing to say of it.
  if (ready) render();
}

function render(): void {
  const view = popupView(held);
  const { browsing, catching, weaver, sends } = view;

  state.textContent =
    browsing.state === null ? text("loading") : stateText(browsing.state);
  state.dataset.state = browsing.state?.kind ?? "";
  toggle.checked = browsing.on;

  const on = catching.kind === "on";
  catchingOn.hidden = !on;
  catchingOff.hidden = on;
  (on ? catchingOn : catchingOff).textContent = catchingText(catching);

  const linked = weaver.kind === "linked";
  notLinked.hidden = linked;
  queue.hidden = !linked;
  sending.hidden = !linked;
  switch (weaver.kind) {
    case "notLinked":
      show(host, "");
      notLinkedWhy.textContent = text(weaver.ended ? "linkEnded" : "notLinked");
      break;
    case "linked":
      show(host, weaver.host);
      renderQueue(weaver.queue);
      break;
  }

  if (sends !== drawnSends) {
    drawnSends = sends;
    recentState.hidden = sends.length > 0;
    recent.replaceChildren(...sends.map(sendRow));
  }

  home.hidden = view.links !== null;
  linksView.hidden = view.links === null;
  if (view.links !== drawnLinks) {
    drawnLinks = view.links;
    renderLinks(view.links);
  }
  const lives = new Map(sends.map(({ id, life }) => [id, life]));
  const going = underWay(sends);
  for (const [address, button] of linkButtons) {
    const life = lives.get(going.get(addressOf(address)) ?? "");
    button.textContent = life === undefined ? text("send") : lifeText(life);
  }
}

function faultWords(fault: QueueFault): string {
  switch (fault.kind) {
    case "call":
      return failureText(fault.why);
    case "limit":
      return limitFaultText(fault.fault);
  }
}

function pausedWords(resumeAt: number | null): string {
  if (resumeAt === null) return text("paused");
  const at = timeText(resumeAt, Date.now(), language);
  return `${text("paused")} · ${text("resumesAt")} ${at}`;
}

function sayOfQueue(words: string, bad: boolean): void {
  show(queueSaid, words);
  queueSaid.dataset.bad = String(bad);
}

function renderQueue(view: QueueView): void {
  const glance = view.kind === "ready" ? view.glance : null;
  const panel: Panel = view.kind === "ready" ? view.panel : "none";
  const still = view.kind !== "ready" || view.acting;
  active.textContent = glance === null ? "–" : String(glance.active);
  queued.textContent = glance === null ? "–" : String(glance.queued);
  rate.textContent = glance === null ? "–" : rateText(glance.bytesPerSecond);
  limit.textContent = glance === null ? "–" : limitText(glance.limitBps);
  limitEdit.disabled = still;
  limitRow.hidden = panel === "limit";
  limitForm.hidden = panel !== "limit";
  pauseMenu.hidden = panel !== "pause";
  pauseMore.setAttribute("aria-expanded", String(panel === "pause"));
  const paused = glance?.paused === true;
  pauseSplit.hidden = paused;
  resume.hidden = !paused;
  for (const button of [pause, pauseMore, resume, limitSave, limitNone]) {
    button.disabled = still;
  }
  limitInput.setAttribute("aria-invalid", "false");
  switch (view.kind) {
    case "loading":
      sayOfQueue(text("loading"), false);
      break;
    case "failed":
      sayOfQueue(failureText(view.why), true);
      break;
    case "ready":
      if (view.fault !== null) {
        const invalid = String(view.fault.kind === "limit");
        limitInput.setAttribute("aria-invalid", invalid);
        sayOfQueue(faultWords(view.fault), true);
      } else {
        const { paused, resumeAt } = view.glance;
        sayOfQueue(paused ? pausedWords(resumeAt) : "", false);
      }
      break;
  }
}

function lifeIcon(life: SendLife): IconName {
  switch (life.kind) {
    case "fetching":
    case "sending":
      return life.kind;
    case "done":
      return life.outcome.kind;
  }
}

function titled(words: string): HTMLElement {
  const title = document.createElement("span");
  title.className = "name";
  show(title, words);
  return title;
}

function sendRow({ name, life }: HeldSend): HTMLElement {
  const row = document.createElement("li");
  row.className = "send";
  const drawn = lifeIcon(life);
  row.dataset.life = drawn;
  const said = document.createElement("span");
  said.className = "outcome";
  show(said, lifeText(life));
  row.append(icon(drawn), titled(name), said);
  return row;
}

function linkRow(link: PageLink): HTMLElement {
  const row = document.createElement("li");
  const button = document.createElement("button");
  button.type = "button";
  button.className = "small";
  button.setAttribute("aria-label", `${text("send")}: ${link.name}`);
  button.addEventListener("click", () => send([link]));
  linkButtons.set(link.url, button);
  row.append(titled(link.name), button);
  return row;
}

function renderLinks(view: PageLinks | null): void {
  const found = view?.kind === "ready" ? view.links : [];
  linkButtons = new Map();
  links.replaceChildren(...found.map(linkRow));
  linksActions.hidden = found.length === 0;
  linksState.hidden = found.length > 0;
  linksState.dataset.bad = String(view?.kind === "failed");
  switch (view?.kind) {
    case undefined:
      return;
    case "loading":
      linksState.textContent = text("loading");
      return;
    case "failed":
      linksState.textContent = text("pageUnreadable");
      return;
    case "ready":
      linksState.textContent = text("noLinks");
  }
}

// ── Browsing ──

let turn = 0;

toggle.addEventListener("change", () => {
  const on = toggle.checked;
  const mine = ++turn;
  // Asked from the click itself. Nothing is asked when it is allowed already.
  const allowed = on ? requestSites(I2P_ORIGINS) : Promise.resolve(true);
  // With no proxy typed and no Weaver linked, it starts on one on this machine.
  const start =
    on && held.browsing?.kind === "notConfigured"
      ? { manual: { ...LOCAL_PROXY } }
      : {};
  update({ turning: on });
  void local
    .set({ ...start, switchedOn: on })
    .then(() => allowed)
    .then(() => call("refresh", { retryLogin: true }))
    .then(readSession)
    .finally(() => {
      if (mine === turn) update({ turning: null });
    });
});

// ── The queue ──

const POLL_MS = 3000;
let asked = 0;

async function readQueueNow(): Promise<void> {
  const mine = ++asked;
  const answer = (await call("queue", null).catch(() => null)) ?? NO_ANSWER;
  // A later question, or another Weaver, has the say.
  if (mine === asked) update({ queue: answer });
}

let polling = false;

/** Asks again once the last answer is in, while the popup is looked at. */
async function poll(): Promise<void> {
  if (polling) return;
  polling = true;
  while (held.base !== null && !document.hidden) {
    await readQueueNow();
    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }
  polling = false;
}

document.addEventListener("visibilitychange", () => void poll());

/** Ask for a change, then read what came of it. True when it was made. */
async function change(
  ask: () => Promise<Answer<null> | null>,
): Promise<boolean> {
  update({ fault: null, acting: true });
  const answer = (await ask().catch(() => null)) ?? NO_ANSWER;
  const made = answer.kind === "ok";
  await readQueueNow();
  update({
    fault: made ? null : { kind: "call", why: answer },
    acting: false,
  });
  return made;
}

async function setPaused(to: PauseChange): Promise<void> {
  await change(() => call("setPaused", to));
  // The one pressed gave its place to the other.
  if (held.queue?.kind === "ok") {
    (held.queue.data.paused ? resume : pause).focus();
  }
}

pause.addEventListener(
  "click",
  () => void setPaused({ kind: "pause", forSecs: null }),
);
resume.addEventListener("click", () => void setPaused({ kind: "resume" }));

const PAUSE_SECS = [15 * 60, 60 * 60, 8 * 60 * 60];

const pauseItems = PAUSE_SECS.map((forSecs) => {
  const item = document.createElement("button");
  item.type = "button";
  item.setAttribute("role", "menuitem");
  item.tabIndex = -1;
  item.textContent = spanText(forSecs, language);
  item.addEventListener("click", () => {
    update({ panel: "none" });
    void setPaused({ kind: "pause", forSecs });
  });
  return item;
});
pauseMenu.append(...pauseItems);

pauseMore.addEventListener("click", () => {
  const open = held.panel !== "pause";
  update({ panel: open ? "pause" : "none", fault: null });
  if (open) pauseItems[0]?.focus();
});

pauseMenu.addEventListener("keydown", (event) => {
  const last = pauseItems.length - 1;
  const at = pauseItems.findIndex((item) => item === document.activeElement);
  const to = (() => {
    switch (event.key) {
      case "ArrowDown":
        return at === last ? 0 : at + 1;
      case "ArrowUp":
        return at <= 0 ? last : at - 1;
      case "Home":
        return 0;
      case "End":
        return last;
      default:
        return null;
    }
  })();
  if (to === null) return;
  event.preventDefault();
  pauseItems[to]?.focus();
});

pauseSplit.addEventListener("focusout", ({ relatedTarget }) => {
  const within =
    relatedTarget instanceof Node && pauseSplit.contains(relatedTarget);
  if (held.panel === "pause" && !within) update({ panel: "none" });
});

// The focus stays where the keys are read, and a click is not a way out of it.
pauseSplit.addEventListener("mousedown", (event) => event.preventDefault());

function closePanel(): void {
  const closing = held.panel;
  update({ panel: "none", fault: null });
  switch (closing) {
    case "none":
      return;
    case "limit":
      limitEdit.focus();
      return;
    case "pause":
      pauseMore.focus();
  }
}

document.addEventListener("keydown", (event) => {
  if (event.key !== "Escape" || held.panel === "none") return;
  // Without this it closes the popup as well.
  event.preventDefault();
  closePanel();
});

limitEdit.addEventListener("click", () => {
  if (held.queue?.kind !== "ok") return;
  limitInput.value = limitField(held.queue.data.limitBps);
  update({ panel: "limit", fault: null });
  limitInput.focus();
  limitInput.select();
});
limitCancel.addEventListener("click", closePanel);

async function setLimit(
  button: HTMLButtonElement,
  edit: LimitEdit,
): Promise<void> {
  if (await change(() => call("setLimit", edit))) closePanel();
  else button.focus();
}

limitForm.addEventListener("submit", (event) => {
  event.preventDefault();
  const checked = checkLimit(limitInput.value);
  switch (checked.kind) {
    case "fault":
      update({ fault: { kind: "limit", fault: checked.fault } });
      limitInput.focus();
      return;
    case "limit":
    case "none":
      void setLimit(limitSave, checked);
  }
});
limitNone.addEventListener(
  "click",
  () => void setLimit(limitNone, { kind: "none" }),
);

// ── Sending ──

const openTab = api.tabs
  .query({ active: true, currentWindow: true })
  .then(([tab]) => tab ?? null);
let tab: chrome.tabs.Tab | null = null;

function send(items: SendItem[]): void {
  const page = tab?.id === undefined ? null : { tabId: tab.id, frameId: 0 };
  // Held first and asked in the same click: the question can close the popup.
  const kept = call("hold", { batch: { items, page } });
  void requestSites(sitesOf(items)).then(async (allowed) => {
    await kept;
    await call("release", { allowed: allowed === true });
  });
}

sendTab.addEventListener("click", () => {
  const url = tab?.url;
  if (url !== undefined) send([{ url, name: linkName(url) }]);
});

// ── Links on this page ──

/** The most addresses looked at in a page. */
const MAX_LOOKED_AT = 20_000;

async function findLinks(): Promise<PageLinks> {
  if (tab?.id === undefined) return { kind: "failed" };
  try {
    const [ran] = await api.scripting.executeScript({
      target: { tabId: tab.id },
      func: collectLinks,
      args: [MAX_LOOKED_AT],
    });
    return { kind: "ready", links: pageLinks(ran?.result) };
  } catch {
    // The browser lets nothing into its own pages.
    return { kind: "failed" };
  }
}

openLinks.addEventListener("click", () => {
  const loading: PageLinks = { kind: "loading" };
  update({ links: loading, panel: "none", fault: null });
  back.focus();
  void findLinks().then((found) => {
    // Gone back in the meantime.
    if (held.links === loading) update({ links: found });
  });
});
back.addEventListener("click", () => {
  update({ links: null });
  openLinks.focus();
});
sendAll.addEventListener("click", () => {
  if (held.links?.kind === "ready") send(held.links.links);
});

function openOptions(): void {
  void api.runtime.openOptionsPage().then(() => window.close());
}

byId("options", HTMLButtonElement).addEventListener("click", openOptions);
byId("make-link", HTMLButtonElement).addEventListener("click", openOptions);
catchingOff.addEventListener("click", openOptions);
name(pauseMore, text("pauseFor"));

// ── What is stored ──

async function readLocal(): Promise<void> {
  const [link, linkEnded, catchClicks] = await Promise.all([
    local.get("link"),
    local.get("linkEnded"),
    local.get("catchClicks"),
  ]);
  const base = link?.base ?? null;
  const stored = { base, linkEnded: linkEnded === true, catchClicks };
  if (base === held.base) {
    update(stored);
    return;
  }
  // Another Weaver: nothing said of the last one holds.
  asked += 1;
  update({ ...stored, queue: null, fault: null, panel: "none", links: null });
  if (polling && base !== null) await readQueueNow();
  else void poll();
}

async function readSession(): Promise<void> {
  const [browsing, sends] = await Promise.all([
    session.get("state"),
    session.get("sends"),
  ]);
  update({ browsing, sends: sends ?? [] });
}

api.storage.local.onChanged.addListener(() => void readLocal());
api.storage.session.onChanged.addListener((changes) => {
  if ("state" in changes || "sends" in changes) void readSession();
  // It is seen as it happens.
  if (changes.refusedUnseen?.newValue === true) {
    void session.remove("refusedUnseen");
  }
});

async function start(): Promise<void> {
  const opened = openTab.then((found) => {
    tab = found;
    sendTab.disabled = found?.url === undefined;
  });
  await Promise.all([readLocal(), readSession(), opened]);
  ready = true;
  render();
  document.body.dataset.ready = "true";
  void session.remove("refusedUnseen");
  void call("opened", null);
  await call("refresh", { retryLogin: false });
}

void start();
