// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { requestSites, sitesOf } from "./access.ts";
import { api, local, session } from "./api.ts";
import { freshCategories } from "./ask.ts";
import { applyBrowsing, type BrowsingState } from "./browsing.ts";
import {
  catchingInEffect,
  decideDownload,
  type CatchingChanged,
  type Download,
} from "./catching.ts";
import { fetchFile, fetchFromPage } from "./fetching.ts";
import { CHECK_HOST, I2P_ORIGINS, I2P_SITES } from "./hosts.ts";
import { classifyLink, linkName, pageLinks, parseTyped } from "./links.ts";
import { Marking } from "./marking.ts";
import {
  menuEntries,
  menuIdText,
  menuOf,
  parseMenuId,
  plainTitle,
  sameMenu,
  type MenuTitle,
} from "./menus.ts";
import { serve, type SiteHandlers } from "./messages.ts";
import {
  newBrowsingPassword,
  readBrowsing,
  readCategories,
  readItemStates,
  readQueue,
  setDownloadLimit,
  setPaused,
  submitNzb,
  submitTorrent,
} from "./operations.ts";
import { listenForProxy, probeProxy, proxyControl } from "./proxy.ts";
import {
  DEFAULT_OPTIONS,
  refused,
  sendItem,
  SendQueue,
  type Batch,
  type Page,
  type SendItem,
  type SendOptions,
  type SendOutcome,
  type SendParts,
  type SendRefusal,
  type SendResult,
} from "./send.ts";
import { badgeOf, SendBook } from "./sends.ts";
import { baseIn, linkTurn } from "./store.ts";
import { outcomeText, text } from "./texts.ts";
import {
  alarmWanted,
  itemPage,
  noticeId,
  noticeItem,
  TrackBook,
  trackingWanted,
  type Ended,
} from "./tracking.ts";
import { WeaverClient } from "./weaver.ts";

const weaver = new WeaverClient({
  fetch: (url, init) => fetch(url, init),
  now: Date.now,
  local,
});

// ── Browsing I2P sites ──

let applying: Promise<unknown> = Promise.resolve();

/** One at a time, so that the last asked for is what holds. */
function refresh(retryLogin: boolean): Promise<void> {
  const turn = applying.then(async () => {
    const state = await applyBrowsing(
      {
        local,
        session,
        proxy: proxyControl,
        hasAccess: () => api.permissions.contains({ origins: I2P_ORIGINS }),
        read: () => readBrowsing(weaver),
        probe: probeProxy,
      },
      retryLogin,
    );
    await session.set({ state });
  });
  applying = turn.catch(() => undefined);
  return turn;
}

listenForProxy((elsewhere) => void proxyMoved(elsewhere));

async function proxyMoved(elsewhere: boolean): Promise<void> {
  const held: BrowsingState["kind"] | undefined = (await session.get("state"))
    ?.kind;
  if (elsewhere && held === "on") {
    await session.set({ state: { kind: "controlledElsewhere" } });
  } else if (!elsewhere && held === "controlledElsewhere") {
    await refresh(false);
  }
}

const REREAD_MS = 60_000;
let rereadAt = 0;

// Weaver's browsing port may have moved, or browsing been switched off.
api.webRequest.onErrorOccurred.addListener(
  ({ url }) => {
    if (new URL(url).hostname === CHECK_HOST) return;
    if (Date.now() - rereadAt < REREAD_MS) return;
    rereadAt = Date.now();
    void local.get("link").then((link) => {
      if (link !== null) return refresh(false);
    });
  },
  { urls: I2P_ORIGINS },
);

api.permissions.onRemoved.addListener(() => void refresh(false));

// ── Sending to Weaver ──

const queue = new SendQueue();
const book = new SendBook(session, () => crypto.randomUUID());

const sendParts = (id: string): SendParts => ({
  fetchFile,
  fetchInPage: fetchFromPage,
  handOver: (name) => book.handOver(id, name),
  submitTorrent: (input) => submitTorrent(weaver, input),
  submitNzb: (input) => submitNzb(weaver, input),
});

/** The browser stops an idle background, and a long fetch counts as idle. */
async function awake<T>(work: Promise<T>): Promise<T> {
  const timer = setInterval(() => void api.runtime.getPlatformInfo(), 20_000);
  try {
    return await work;
  } finally {
    clearInterval(timer);
  }
}

function notify(results: SendResult[]): void {
  const [first] = results;
  if (first === undefined) return;
  const count = (kind: SendOutcome["kind"]) =>
    results.filter(({ outcome }) => outcome.kind === kind).length;
  const message =
    results.length === 1
      ? `${outcomeText(first.outcome)}: ${first.name}`
      : [
          `${text("added")}: ${count("added")}`,
          `${text("alreadyAdded")}: ${count("alreadyAdded")}`,
          `${text("refused")}: ${count("refused")}`,
        ].join("\n");
  void api.notifications.create({
    type: "basic",
    iconUrl: api.runtime.getURL("icons/128.png"),
    title: "Weaver",
    message,
  });
}

async function sendBegun(
  id: string,
  item: SendItem,
  page: Page | null,
  options: SendOptions,
): Promise<SendResult> {
  if ((await local.get("link")) === null) {
    return { name: item.name, outcome: refused({ reason: "notLinked" }) };
  }
  return sendItem(item, page, options, sendParts(id));
}

/** Every send goes through here, whichever way it was asked for. */
async function send(
  { items, page }: Batch,
  options: SendOptions,
): Promise<void> {
  const { going, ended } = await book.begin(items, null);
  const sent = await awake(
    queue.run(going, async ({ id, item }) => {
      const result = await sendBegun(id, item, page, options).catch(
        (): SendResult => ({
          name: item.name,
          outcome: refused({ reason: "interrupted" }),
        }),
      );
      await book.end(id, result);
      const { name, outcome } = result;
      if (outcome.kind === "added" && outcome.id !== null) {
        await tracks.add(outcome.id, name);
      }
      return result;
    }),
  );
  notify([...ended, ...sent]);
}

async function refuse({ items }: Batch, why: SendRefusal): Promise<void> {
  const { ended } = await book.begin(items, why);
  notify(ended);
}

async function showBadge(): Promise<void> {
  const badge = badgeOf(
    await session.get("sends"),
    await session.get("refusedUnseen"),
  );
  // As the pages' light accent and error: white on them reads on any toolbar.
  switch (badge.kind) {
    case "none":
      return api.action.setBadgeText({ text: "" });
    case "count":
      await api.action.setBadgeBackgroundColor({ color: "#005e4f" });
      return api.action.setBadgeText({ text: String(badge.count) });
    case "refused":
      await api.action.setBadgeBackgroundColor({ color: "#97302a" });
      return api.action.setBadgeText({ text: "!" });
  }
}

api.storage.session.onChanged.addListener((changes) => {
  if ("sends" in changes || "refusedUnseen" in changes) void showBadge();
});

const MAX_ASKING = 5;

async function openAsk(batch: Batch): Promise<void> {
  const id = crypto.randomUUID();
  const held = Object.entries((await session.get("asking")) ?? {});
  await session.set({
    asking: Object.fromEntries([...held.slice(1 - MAX_ASKING), [id, batch]]),
  });
  await api.windows.create({
    url: `${api.runtime.getURL("ask.html")}#${id}`,
    type: "popup",
    width: 380,
    height: 340,
  });
}

async function takeAsked(id: string): Promise<Batch | null> {
  const { [id]: batch, ...rest } = (await session.get("asking")) ?? {};
  await session.set({ asking: rest });
  return batch ?? null;
}

/** `allowed` null: the browser asks only from a click, which the view has. */
async function start(batch: Batch, allowed: boolean | null): Promise<void> {
  if (allowed === false) return refuse(batch, { reason: "permissionDenied" });
  if (allowed === null || (await local.get("askFirst")) === true) {
    return openAsk(batch);
  }
  return send(batch, DEFAULT_OPTIONS);
}

const PENDING_MS = 2 * 60_000;
let taking: Promise<unknown> = Promise.resolve();

/** The batch that waits, once: the popup and the browser both say go. */
function takePending(ready: (batch: Batch) => Promise<boolean>) {
  const turn = taking.then(async (): Promise<Batch | null> => {
    const held = await session.get("pending");
    if (held === null) return null;
    const stale = Date.now() - held.at > PENDING_MS;
    if (!stale && !(await ready(held.batch))) return null;
    await session.remove("pending");
    return stale ? null : held.batch;
  });
  taking = turn.catch(() => undefined);
  return turn;
}

// The browser's question can close the popup that waits for its answer.
api.permissions.onAdded.addListener(() => {
  void takePending((batch) =>
    api.permissions.contains({ origins: sitesOf(batch.items) }),
  ).then((batch) => {
    if (batch !== null) return start(batch, true);
  });
});

// ── The menu on a link ──

function menuTitle(title: Exclude<MenuTitle, { kind: "line" }>): string {
  switch (title.kind) {
    case "text":
      return text(title.key);
    case "name":
      return plainTitle(title.name);
  }
}

/** The names, held for a while unless `fresh`. Null when there is no answer. */
async function categoryNames(fresh: boolean): Promise<string[] | null> {
  const held = fresh
    ? null
    : freshCategories(await session.get("categories"), Date.now());
  if (held !== null) return held;
  const answer = await readCategories(weaver);
  if (answer.kind !== "ok") return null;
  await session.set({ categories: { at: Date.now(), names: answer.data } });
  return answer.data;
}

let menuTurn: Promise<unknown> = Promise.resolve();

/** `anew` makes it also when it is the same: the browser may have lost it. */
function bringMenu(ask: { fresh: boolean; anew: boolean }): Promise<void> {
  const turn = menuTurn.then(async () => {
    const linked = (await local.get("link")) !== null;
    const held = await local.get("menu");
    const last = held?.kind === "linked" ? held.categories : [];
    const names = linked ? await categoryNames(ask.fresh) : null;
    const menu = menuOf(linked, names ?? last);
    if (!ask.anew && sameMenu(held, menu)) return;
    await api.contextMenus.removeAll();
    for (const { id, under, title } of menuEntries(menu)) {
      api.contextMenus.create({
        id: menuIdText(id),
        ...(title.kind === "line"
          ? { type: "separator" as const }
          : { title: menuTitle(title) }),
        contexts: ["link"],
        ...(under === null ? {} : { parentId: menuIdText(under) }),
      });
    }
    await local.set({ menu });
  });
  menuTurn = turn.catch(() => undefined);
  return turn;
}

/** The choice itself says how to send, so the view does not ask as well. */
async function sendChosen(
  batch: Batch,
  options: SendOptions,
  allowed: boolean | null,
): Promise<void> {
  if (allowed === false) return refuse(batch, { reason: "permissionDenied" });
  // The browser would not ask from here: the view that asks can.
  return allowed === null ? openAsk(batch) : send(batch, options);
}

async function sendIn(
  batch: Batch,
  at: number,
  allowed: boolean | null,
): Promise<void> {
  const menu = await local.get("menu");
  const category = menu?.kind === "linked" ? menu.categories[at] : undefined;
  return category === undefined
    ? openAsk(batch)
    : sendChosen(batch, { ...DEFAULT_OPTIONS, category }, allowed);
}

api.contextMenus.onClicked.addListener(
  ({ menuItemId, linkUrl, frameId }, tab) => {
    const chosen = parseMenuId(menuItemId);
    if (linkUrl === undefined || chosen === null) return;
    const batch: Batch = {
      items: [{ url: linkUrl, name: linkName(linkUrl) }],
      page:
        tab?.id === undefined ? null : { tabId: tab.id, frameId: frameId ?? 0 },
    };
    if (classifyLink(linkUrl) === null) {
      void refuse(batch, { reason: "notALink" });
      return;
    }
    // Asked before anything is awaited: the click has to be the reason.
    const allowed = () => requestSites(sitesOf(batch.items));
    switch (chosen.kind) {
      case "parent":
      case "gap":
        return;
      // The menu is the choice: it sends at once, whatever "ask first" says.
      case "send":
        void allowed().then((may) => sendChosen(batch, DEFAULT_OPTIONS, may));
        return;
      case "paused":
        void allowed().then((may) =>
          sendChosen(batch, { ...DEFAULT_OPTIONS, paused: true }, may),
        );
        return;
      case "category":
        void allowed().then((may) => sendIn(batch, chosen.at, may));
        return;
      case "ask":
        void openAsk(batch);
    }
  },
);

// ── The end of what was sent ──

const tracks = new TrackBook(local, Date.now);
const ALARM = "tracked";

let alarmTurn: Promise<unknown> = Promise.resolve();

/** The alarm is there while there is something to ask about, and not else. */
function bringAlarm(): void {
  alarmTurn = alarmTurn
    .then(async () => {
      if (!alarmWanted(await local.get("tracked"))) {
        await api.alarms.clear(ALARM);
      } else if ((await api.alarms.get(ALARM)) === undefined) {
        await api.alarms.create(ALARM, { periodInMinutes: 1 });
      }
    })
    .catch(() => undefined);
}

function endTitle(how: Ended["how"]): string {
  switch (how) {
    case "done":
      return text("finished");
    case "failed":
      return text("failed");
  }
}

api.alarms.onAlarm.addListener(({ name }) => {
  if (name !== ALARM) return;
  void tracks
    .check((ids) => readItemStates(weaver, ids))
    .then((ended) => {
      for (const { id, name, how } of ended) {
        void api.notifications.create(noticeId(id), {
          type: "basic",
          iconUrl: api.runtime.getURL("icons/128.png"),
          title: endTitle(how),
          message: name,
        });
      }
    });
});

api.notifications.onClicked.addListener((notice) => {
  const id = noticeItem(notice);
  if (id === null) return;
  void api.notifications.clear(notice);
  void local.get("link").then((link) => {
    if (link !== null) return api.tabs.create({ url: itemPage(link.base, id) });
  });
});

/** Another Weaver has other items under the same ids. */
async function forgetItems(): Promise<void> {
  await tracks.clear();
  for (const notice of Object.keys(await api.notifications.getAll())) {
    if (noticeItem(notice) !== null) await api.notifications.clear(notice);
  }
}

// ── The mark on the linked Weaver's pages ──

const marking = new Marking({
  local,
  scripting: api.scripting,
  tabs: api.tabs,
  version: () => api.runtime.getManifest().version,
});

// ── Clicks on I2P sites ──

async function catching(): Promise<boolean> {
  const linked = (await local.get("link")) !== null;
  return catchingInEffect(linked, await local.get("catchClicks"));
}

async function tellSites(): Promise<void> {
  const changed: CatchingChanged = { inEffect: await catching() };
  for (const { id } of await api.tabs.query({ url: I2P_SITES })) {
    if (id === undefined) continue;
    // A page from before the extension has no script to hear it.
    api.tabs.sendMessage(id, changed).catch(() => undefined);
  }
}

api.storage.local.onChanged.addListener((changes) => {
  const turn = linkTurn(changes.link);
  void marking.linkTurned(turn, baseIn(changes.link?.oldValue));
  if (turn !== "same" || changes.catchClicks !== undefined) void tellSites();
  if (turn !== "same") {
    void session
      .remove("categories")
      .then(() => (turn === "made" ? forgetItems() : undefined))
      .then(() => bringMenu({ fresh: true, anew: false }));
  }
  if (changes.notifyEnds !== undefined) {
    void local.get("notifyEnds").then((held) => {
      if (!trackingWanted(held)) return tracks.clear();
    });
  }
  if (changes.tracked !== undefined) bringAlarm();
});

async function caught(found: unknown, page: Page | null): Promise<void> {
  const [link] = pageLinks([found]);
  if (link !== undefined) {
    await sendOne({ url: link.url, name: link.name }, page);
  }
}

async function sendOne(item: SendItem, page: Page | null): Promise<void> {
  const items = [item];
  const origins = sitesOf(items);
  // The browser would not ask from here: the view that asks can.
  const allowed =
    origins.length === 0 || (await api.permissions.contains({ origins }));
  await start({ items, page }, allowed || null);
}

// ── Downloads from I2P sites ──

// A link whose address names no file is known for a torrent only once the
// site answers. The browser's download is then ended and Weaver sent the link.
// True when it was taken: the browser's own is ended, and Weaver is sent it.
async function downloadBegan(id: number, download: Download): Promise<boolean> {
  const decision = decideDownload(download, await catching());
  if (decision.kind === "ignore") return false;
  await api.downloads.cancel(id).catch(() => undefined);
  await api.downloads.erase({ id }).catch(() => undefined);
  // The site said what it is, so its address need not.
  const name = decision.name || linkName(decision.url);
  void sendOne({ url: decision.url, name }, null);
  return true;
}

const began = (item: {
  id: number;
  url: string;
  finalUrl?: string;
  mime?: string;
  filename?: string;
}): Promise<boolean> =>
  downloadBegan(item.id, {
    url: item.finalUrl || item.url,
    mime: item.mime || null,
    filename: item.filename || null,
  });

// Looked at once each, whichever of the browser's events comes first. It
// holds the downloads under way, so it stays as small as they are few.
const looked = new Map<number, Promise<boolean>>();

function look(item: Parameters<typeof began>[0]): Promise<boolean> {
  const first = looked.get(item.id) ?? began(item);
  looked.set(item.id, first);
  return first;
}

// Chrome asks where to save only once this is answered, and it is not
// answered for one that is taken: that one is ended first, so nothing is
// asked. Not every download comes this way, so the next two look as well.
api.downloads.onDeterminingFilename?.addListener((item, suggest) => {
  void look(item).then(
    (taken) => taken || suggest(),
    () => suggest(),
  );
  return true;
});
api.downloads.onCreated.addListener((item) => void look(item));
api.downloads.onChanged.addListener(({ id, filename, state }) => {
  if (state?.current !== undefined && state.current !== "in_progress") {
    looked.delete(id);
    return;
  }
  // A site that names only the file is known once the browser has its name.
  if (filename?.current === undefined) return;
  void api.downloads.search({ id }).then(([item]) => {
    if (item === undefined || item.state !== "in_progress") return;
    looked.delete(id);
    void look(item);
  });
});
api.downloads.onErased.addListener((id) => void looked.delete(id));

const site: SiteHandlers = {
  catching,
  async caught(found, page) {
    void caught(found, page);
    return null;
  },
  mark: (_, __, from) => marking.answer(from),
};

// ── The address bar ──

/** The suggestion is read as XML. */
const suggestion = (words: string) =>
  words.replace(/[&<>]/g, (char) => `&#${char.charCodeAt(0)};`);

api.omnibox.onInputChanged.addListener((typed) => {
  const { kind } = parseTyped(typed);
  const words = kind === "notALink" ? text("notALink") : text("sendToWeaver");
  void api.omnibox.setDefaultSuggestion({ description: suggestion(words) });
});

api.omnibox.onInputEntered.addListener((typed) => {
  const link = parseTyped(typed);
  switch (link.kind) {
    case "empty":
      return;
    case "notALink":
      void refuse(
        { items: [{ url: "", name: "weaver" }], page: null },
        { reason: "notALink" },
      );
      return;
    case "link": {
      const items = [{ url: link.url, name: linkName(link.url) }];
      void requestSites(sitesOf(items)).then((allowed) =>
        start({ items, page: null }, allowed),
      );
    }
  }
});

// ── What the pages ask ──

serve(site, {
  async opened() {
    void bringMenu({ fresh: true, anew: false });
    return null;
  },
  async refresh({ retryLogin }) {
    await refresh(retryLogin);
    return null;
  },
  async unlink() {
    const told = await weaver.revoke();
    await local.remove("link", "linkEnded", "weaverProxy");
    await forgetItems();
    await refresh(true);
    return told;
  },
  async newPassword() {
    const answer = await newBrowsingPassword(weaver);
    if (answer.kind !== "ok") return answer;
    const { username, password } = answer.data;
    await local.set({ login: { username, password } });
    await refresh(true);
    return { kind: "ok", data: null };
  },
  queue: () => readQueue(weaver),
  setPaused: (change) => setPaused(weaver, change),
  setLimit: (edit) => setDownloadLimit(weaver, edit),
  categories: () => categoryNames(false),
  async hold({ batch }) {
    await session.set({ pending: { at: Date.now(), batch } });
    return null;
  },
  async release({ allowed }) {
    const batch = await takePending(() => Promise.resolve(true));
    // The popup does not wait for the sending.
    if (batch !== null) void start(batch, allowed);
    return null;
  },
  async sendAsked({ id, options, allowed }) {
    const batch = await takeAsked(id);
    if (batch !== null) {
      void (allowed
        ? send(batch, options)
        : refuse(batch, { reason: "permissionDenied" }));
    }
    return null;
  },
  async dropAsked({ id }) {
    await takeAsked(id);
    return null;
  },
});

api.runtime.onInstalled.addListener(() => {
  void bringMenu({ fresh: false, anew: true });
  void refresh(false);
});
api.runtime.onStartup.addListener(() => {
  void bringMenu({ fresh: false, anew: true });
  void refresh(false);
});
void marking.reconcile();
void bringMenu({ fresh: false, anew: false });
void api.action.setBadgeTextColor({ color: "#ffffff" });
void showBadge();
bringAlarm();
