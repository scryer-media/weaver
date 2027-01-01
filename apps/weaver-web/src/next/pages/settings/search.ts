// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * The settings search: what a query matches, and which panels have results.
 *
 * Every panel describes itself as blocks — sections of labelled fields, tables
 * of records, and the odd custom surface — and this module decides which of
 * those survive a query. It knows nothing about React, so the node test runner
 * loads it directly.
 *
 * A query is split on whitespace and every term must appear, in any order and
 * case, somewhere in the item's text or in the title of the block that holds
 * it: "proxy timeout" finds the Timeout row of a proxy section. A block whose
 * title matches survives whole.
 */

export interface SearchableField {
  id: string;
  label: string;
  help?: string;
  /** Extra text the search box should match — a path, a host, a unit. */
  keywords?: string;
  /** A row behind another row's toggle; shut rows still match, and a match opens them. */
  collapsed?: boolean;
}

export interface SearchableRow {
  /** Everything about this record the search box should match. */
  searchText: string;
  /** How the touch layout draws the record; its name is what the search calls it. */
  touch?: { name: string };
}

export interface SearchableGroup {
  title: string;
  rows: readonly SearchableRow[];
}

export type SearchableBlock =
  | {
      kind: "section";
      id: string;
      title: string;
      fields: readonly SearchableField[];
    }
  | {
      kind: "table";
      id: string;
      title: string;
      rows: readonly SearchableRow[];
      groups?: readonly SearchableGroup[];
    }
  | { kind: "custom"; id: string; title: string; searchText: string };

/** The lower-cased terms of a query; none for a blank one. */
export function searchTerms(query: string): string[] {
  return query
    .trim()
    .toLowerCase()
    .split(/\s+/)
    .filter((term) => term !== "");
}

/** Whether every term occurs in `text`. No terms match everything. */
export function matchesTerms(text: string, terms: readonly string[]): boolean {
  const haystack = text.toLowerCase();
  return terms.every((term) => haystack.includes(term));
}

function fieldText(field: SearchableField): string {
  return `${field.label} ${field.help ?? ""} ${field.keywords ?? ""}`;
}

/**
 * Open the shut rows that match on their own text. A row is only shut because
 * the toggle above it is off; once the search found it, hiding it again would
 * leave a result that cannot be seen.
 */
function revealMatches<F extends SearchableField>(
  fields: readonly F[],
  terms: readonly string[],
): F[] {
  return fields.map((field) =>
    field.collapsed === true && matchesTerms(fieldText(field), terms)
      ? { ...field, collapsed: false }
      : field,
  );
}

/**
 * What survives of one block, or null when nothing in it matches.
 *
 * The block comes back as the same kind with fewer fields, rows or groups and
 * every other property untouched, so the renderer draws it unchanged.
 */
export function filterBlock<B extends SearchableBlock>(
  block: B,
  terms: readonly string[],
): B | null {
  if (terms.length === 0) {
    return block;
  }
  const titleMatches = matchesTerms(block.title, terms);
  switch (block.kind) {
    case "section": {
      if (titleMatches) {
        return { ...block, fields: revealMatches(block.fields, terms) };
      }
      const fields = block.fields
        .filter((field) =>
          matchesTerms(`${block.title} ${fieldText(field)}`, terms),
        )
        .map((field) =>
          field.collapsed === true ? { ...field, collapsed: false } : field,
        );
      return fields.length > 0 ? { ...block, fields } : null;
    }
    case "table": {
      if (titleMatches) {
        return block;
      }
      const rows = block.rows.filter((row) =>
        matchesTerms(`${block.title} ${row.searchText}`, terms),
      );
      // A group's heading answers for its rows, as a block's title does.
      const groups = (block.groups ?? []).map((group) =>
        matchesTerms(`${block.title} ${group.title}`, terms)
          ? group
          : {
              ...group,
              rows: group.rows.filter((row) =>
                matchesTerms(
                  `${block.title} ${group.title} ${row.searchText}`,
                  terms,
                ),
              ),
            },
      );
      return rows.length > 0 || groups.some((group) => group.rows.length > 0)
        ? { ...block, rows, groups }
        : null;
    }
    case "custom":
      return titleMatches ||
        matchesTerms(`${block.title} ${block.searchText}`, terms)
        ? block
        : null;
  }
}

/** The blocks a query leaves, in their order; all of them for a blank query. */
export function filterBlocks<B extends SearchableBlock>(
  blocks: readonly B[],
  query: string,
): B[] {
  const terms = searchTerms(query);
  return blocks.flatMap((block) => {
    const kept = filterBlock(block, terms);
    return kept === null ? [] : [kept];
  });
}

/* ------------------------------------------------------------------- items */

/** One thing a query matched: a setting, a record, or a whole block. */
export interface SearchItem {
  /** The id of the block that holds it. */
  block: string;
  blockTitle: string;
  /** The field's id; null for a record, a custom block, or a block matched by its title. */
  field: string | null;
  label: string;
}

/** An item and the panel it was found in. */
export interface PanelItem extends SearchItem {
  panel: string;
}

function itemsOf(
  block: SearchableBlock,
  terms: readonly string[],
): SearchItem[] {
  const item = (field: string | null, label: string): SearchItem => ({
    block: block.id,
    blockTitle: block.title,
    field,
    label,
  });
  const rowItem = (row: SearchableRow) =>
    item(null, row.touch?.name || row.searchText);
  const titleMatches = matchesTerms(block.title, terms);
  switch (block.kind) {
    case "section": {
      const fields = titleMatches
        ? block.fields
        : block.fields.filter((field) =>
            matchesTerms(`${block.title} ${fieldText(field)}`, terms),
          );
      const found = fields.map((field) => item(field.id, field.label));
      return titleMatches ? [item(null, block.title), ...found] : found;
    }
    case "table": {
      // A record's item leads to its table, so a table found by its title is
      // named once, beside the records that match on their own.
      const context = titleMatches ? "" : block.title;
      const rows = block.rows.filter((row) =>
        matchesTerms(`${context} ${row.searchText}`, terms),
      );
      const grouped = (block.groups ?? []).flatMap((group) =>
        group.rows.filter((row) =>
          matchesTerms(`${context} ${group.title} ${row.searchText}`, terms),
        ),
      );
      const found = [...rows, ...grouped].map(rowItem);
      return titleMatches ? [item(null, block.title), ...found] : found;
    }
    case "custom":
      return titleMatches ||
        matchesTerms(`${block.title} ${block.searchText}`, terms)
        ? [item(null, block.title)]
        : [];
  }
}

/**
 * What a query matches in a panel's blocks, in their order; nothing for a
 * blank query. There is an item exactly where `filterBlocks` keeps something.
 */
export function searchItems(
  blocks: readonly SearchableBlock[],
  query: string,
): SearchItem[] {
  const terms = searchTerms(query);
  return terms.length === 0
    ? []
    : blocks.flatMap((block) => itemsOf(block, terms));
}

const WORD_CHARACTER = /[\p{L}\p{M}\p{N}]/u;

/** Whether `term` starts a word of `text`; both are lower-cased. */
function startsWord(text: string, term: string): boolean {
  for (
    let at = text.indexOf(term);
    at !== -1;
    at = text.indexOf(term, at + 1)
  ) {
    if (at === 0 || !WORD_CHARACTER.test(text[at - 1]!)) {
      return true;
    }
  }
  return false;
}

/** How well a label answers a query, best first. */
function labelRank(label: string, terms: readonly string[]): 0 | 1 | 2 {
  const text = label.toLowerCase();
  if (terms.every((term) => startsWord(text, term))) {
    return 0;
  }
  return terms.every((term) => text.includes(term)) ? 1 : 2;
}

/**
 * Items best first: every term starting a word of the label, then every term
 * somewhere in it, then those that needed the block's title, the help or the
 * keywords. Equals keep the order they came in.
 */
export function rankItems<I extends SearchItem>(
  items: readonly I[],
  query: string,
): I[] {
  const terms = searchTerms(query);
  const ranks: [I[], I[], I[]] = [[], [], []];
  for (const item of items) {
    ranks[labelRank(item.label, terms)].push(item);
  }
  return ranks.flat();
}

/** A label in runs, each inside a matched term or outside them all. */
export function labelRuns(
  label: string,
  query: string,
): { text: string; matched: boolean }[] {
  const text = label.toLowerCase();
  const matched = new Array<boolean>(label.length).fill(false);
  // The few letters whose lower case is longer would put the marks off.
  if (text.length === label.length) {
    for (const term of searchTerms(query)) {
      for (
        let at = text.indexOf(term);
        at !== -1;
        at = text.indexOf(term, at + term.length)
      ) {
        matched.fill(true, at, at + term.length);
      }
    }
  }
  const runs: { text: string; matched: boolean }[] = [];
  let start = 0;
  for (let at = 1; at <= label.length; at += 1) {
    if (at === label.length || matched[at] !== matched[start]) {
      runs.push({ text: label.slice(start, at), matched: matched[start]! });
      start = at;
    }
  }
  return runs;
}

/* ----------------------------------------------------------------- targets */

/** A place in a panel that an address can name: a block, or a field of one. */
export interface SettingTarget {
  block: string;
  field: string | null;
}

/** An id as it stands in a hash, where a dot parts the block from the field. */
const encodeId = (id: string) => encodeURIComponent(id).replaceAll(".", "%2E");

/** The hash that names `target`: `#block`, or `#block.field`. */
export function formatTarget({ block, field }: SettingTarget): string {
  return field === null
    ? `#${encodeId(block)}`
    : `#${encodeId(block)}.${encodeId(field)}`;
}

/** The target a hash names, or null for one that is not made as `formatTarget` makes them. */
export function parseTarget(hash: string): SettingTarget | null {
  if (!hash.startsWith("#")) {
    return null;
  }
  const parts = hash.slice(1).split(".");
  if (parts.length > 2 || parts.includes("")) {
    return null;
  }
  try {
    const [block, field] = parts.map(decodeURIComponent);
    return { block: block!, field: field ?? null };
  } catch {
    return null;
  }
}

/** Whether the blocks hold what `target` names. */
export function holdsTarget(
  blocks: readonly SearchableBlock[],
  target: SettingTarget,
): boolean {
  return blocks.some((block) => {
    if (block.id !== target.block) {
      return false;
    }
    switch (block.kind) {
      case "section":
        return (
          target.field === null ||
          block.fields.some((field) => field.id === target.field)
        );
      case "table":
      case "custom":
        return target.field === null;
    }
  });
}

/** The blocks with the field `target` names open, if it was shut; the others as they were. */
export function revealTarget<B extends SearchableBlock>(
  blocks: readonly B[],
  target: SettingTarget,
): B[] {
  return blocks.map((block) =>
    block.kind === "section" &&
    block.id === target.block &&
    block.fields.some(
      (field) => field.id === target.field && field.collapsed === true,
    )
      ? {
          ...block,
          fields: block.fields.map((field) =>
            field.id === target.field ? { ...field, collapsed: false } : field,
          ),
        }
      : block,
  );
}

/* ------------------------------------------------------- across the panels */

/** What one rendered list of blocks found for the current query. */
export interface SearchReport {
  /** How many things the query matched. */
  count: number;
  /** Its settings are still loading, so it cannot answer yet. */
  loading: boolean;
}

const NOTHING: SearchReport = { count: 0, loading: false };

/** One list's report as the registry holds it. */
export interface PanelAnswer extends SearchReport {
  panel: string;
  items: readonly SearchItem[];
}

const NO_ITEMS: readonly SearchItem[] = [];

function sameItems(
  left: readonly SearchItem[],
  right: readonly SearchItem[],
): boolean {
  return (
    left === right ||
    (left.length === right.length &&
      left.every((item, index) => {
        const other = right[index]!;
        return (
          item.block === other.block &&
          item.field === other.field &&
          item.label === other.label &&
          item.blockTitle === other.blockTitle
        );
      }))
  );
}

/**
 * Collects what every mounted list of blocks found, per panel.
 *
 * A panel can draw several lists — Networking's proxies page draws its pools
 * and its proxies — so each list reports under its own key and a panel's
 * answer is the sum of its lists. The shell and each panel's heading subscribe
 * to it to decide what to show.
 */
export class SearchRegistry {
  private readonly entries = new Map<string, PanelAnswer>();
  private held: readonly PanelAnswer[] | null = null;
  private readonly listeners = new Set<() => void>();

  report(
    key: string,
    panel: string,
    report: SearchReport & { items?: readonly SearchItem[] },
  ): void {
    const items = report.items ?? NO_ITEMS;
    const previous = this.entries.get(key);
    if (
      previous !== undefined &&
      previous.panel === panel &&
      previous.count === report.count &&
      previous.loading === report.loading &&
      sameItems(previous.items, items)
    ) {
      return;
    }
    this.entries.set(key, {
      panel,
      count: report.count,
      loading: report.loading,
      items,
    });
    this.emit();
  }

  remove(key: string): void {
    if (this.entries.delete(key)) {
      this.emit();
    }
  }

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  /** One panel's answer: its lists' matches summed, loading while any list is. */
  panel(slug: string): SearchReport {
    let count = 0;
    let loading = false;
    for (const entry of this.entries.values()) {
      if (entry.panel === slug) {
        count += entry.count;
        loading ||= entry.loading;
      }
    }
    return count === 0 && !loading ? NOTHING : { count, loading };
  }

  /** Every list's report as it stands; the same array until one changes. */
  answers = (): readonly PanelAnswer[] => {
    this.held ??= [...this.entries.values()];
    return this.held;
  };

  private emit(): void {
    this.held = null;
    for (const listener of this.listeners) {
      listener();
    }
  }
}

/** What the panels in `slugs` found, best first, and whether one is still loading. */
export function foundItems(
  slugs: readonly string[],
  answers: readonly PanelAnswer[],
  query: string,
): { items: PanelItem[]; loading: boolean } {
  const byPanel = new Map<string, PanelItem[]>(slugs.map((slug) => [slug, []]));
  let loading = false;
  for (const answer of answers) {
    const items = byPanel.get(answer.panel);
    if (items === undefined) {
      continue;
    }
    loading ||= answer.loading;
    for (const item of answer.items) {
      items.push({ ...item, panel: answer.panel });
    }
  }
  return { items: rankItems([...byPanel.values()].flat(), query), loading };
}

/** What the settings area shows for a query across every panel. */
export type SearchOutcome =
  /** The panels with matches, in rail order. */
  | { state: "results"; panels: string[] }
  /** Nothing yet, and some panel is still loading its settings. */
  | { state: "loading" }
  | { state: "empty" };

/**
 * Assemble the cross-panel result from each panel's report, in rail order.
 *
 * Results show as soon as any panel has them, even while others still load:
 * a slow panel joins the list when it answers. Only an empty list waits.
 */
export function searchOutcome(
  slugs: readonly string[],
  report: (slug: string) => SearchReport,
): SearchOutcome {
  const panels: string[] = [];
  let loading = false;
  for (const slug of slugs) {
    const answer = report(slug);
    if (answer.count > 0) {
      panels.push(slug);
    }
    loading ||= answer.loading;
  }
  if (panels.length > 0) {
    return { state: "results", panels };
  }
  return loading ? { state: "loading" } : { state: "empty" };
}
