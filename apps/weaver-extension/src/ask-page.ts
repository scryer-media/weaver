// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { requestSites, sitesOf } from "./access.ts";
import { session } from "./api.ts";
import {
  ASKING,
  canAddPaused,
  nextAsk,
  type AskEvent,
  type AskState,
} from "./ask.ts";
import { call } from "./messages.ts";
import type { Batch } from "./send.ts";
import { text } from "./texts.ts";
import { byId, fill, show as showWords } from "./ui.ts";

fill();

const id = location.hash.slice(1);
const names = byId("names", HTMLUListElement);
const category = byId("category", HTMLSelectElement);
const categoryState = byId("category-state", HTMLElement);
const pausedRow = byId("paused-row", HTMLElement);
const paused = byId("paused", HTMLInputElement);

let state: AskState = ASKING;

function show(next: AskState): void {
  if (next.kind !== "choosing") return;
  const { categories, options } = next;
  categoryState.dataset.bad = String(categories.kind === "failed");
  switch (categories.kind) {
    case "loading":
      categoryState.textContent = text("loading");
      break;
    case "failed":
      categoryState.textContent = text("noAnswer");
      break;
    case "ready":
      categoryState.textContent = "";
      break;
  }
  const offered = categories.kind === "ready" ? categories.names : [];
  category.disabled = categories.kind !== "ready";
  // Values are places in the list: a category may have any name.
  category.replaceChildren(
    new Option(text("none"), ""),
    ...offered.map((name, at) => new Option(name, String(at))),
  );
  category.value =
    options.category === null ? "" : String(offered.indexOf(options.category));
  paused.checked = options.paused;
}

function on(event: AskEvent): void {
  state = nextAsk(state, event);
  show(state);
}

category.addEventListener("change", () => {
  const offered =
    state.kind === "choosing" && state.categories.kind === "ready"
      ? state.categories.names
      : [];
  const name =
    category.value === "" ? null : (offered[Number(category.value)] ?? null);
  on({ kind: "category", name });
});
paused.addEventListener("change", () =>
  on({ kind: "paused", paused: paused.checked }),
);

function listen(batch: Batch): void {
  byId("ask-form", HTMLFormElement).addEventListener("submit", (event) => {
    event.preventDefault();
    on({ kind: "send" });
    if (state.kind !== "sent") return;
    const { options } = state;
    void requestSites(sitesOf(batch.items))
      .then((allowed) =>
        call("sendAsked", { id, options, allowed: allowed === true }),
      )
      .then(() => window.close());
  });
  byId("cancel", HTMLButtonElement).addEventListener("click", () => {
    on({ kind: "cancel" });
    void call("dropAsked", { id }).then(() => window.close());
  });
}

async function start(): Promise<void> {
  const batch = (await session.get("asking"))?.[id];
  if (batch === undefined) {
    window.close();
    return;
  }
  names.replaceChildren(
    ...batch.items.map(({ name }) => {
      const row = document.createElement("li");
      showWords(row, name);
      return row;
    }),
  );
  pausedRow.hidden = !canAddPaused(batch.items);
  listen(batch);
  show(state);
  const held = await call("categories", null);
  on({
    kind: "categories",
    categories:
      held === null ? { kind: "failed" } : { kind: "ready", names: held },
  });
}

void start();
