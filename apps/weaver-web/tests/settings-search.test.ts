// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  filterBlocks,
  formatTarget,
  foundItems,
  holdsTarget,
  labelRuns,
  matchesTerms,
  parseTarget,
  rankItems,
  revealTarget,
  searchItems,
  SearchRegistry,
  searchOutcome,
  searchTerms,
  type SearchableBlock,
  type SearchItem,
} from "../src/next/pages/settings/search.ts";

const section: SearchableBlock = {
  kind: "section",
  id: "downloads",
  title: "Downloads",
  fields: [
    {
      id: "speed",
      label: "Speed limit",
      help: "Caps every server together",
      keywords: "MiB/s bandwidth",
    },
    {
      id: "retries",
      label: "Retry count",
      help: "How often a failed article is asked for again",
    },
    {
      id: "timeout",
      label: "Proxy timeout",
      help: "Seconds to wait",
      collapsed: true,
    },
  ],
};

const table: SearchableBlock = {
  kind: "table",
  id: "servers",
  title: "Servers",
  rows: [{ searchText: "primary news.example.test 563 TLS" }],
  groups: [
    { title: "Backup", rows: [{ searchText: "fill block.example.test 119" }] },
    { title: "Disabled", rows: [{ searchText: "old.example.test" }] },
  ],
};

const custom: SearchableBlock = {
  kind: "custom",
  id: "flow",
  title: "Flow",
  searchText: "egress wan0 consumer feeds",
};

test("a query becomes lower-cased whitespace terms, and a blank one has none", () => {
  assert.deepEqual(searchTerms("  Speed   LIMIT "), ["speed", "limit"]);
  assert.deepEqual(searchTerms("   "), []);
  assert.ok(matchesTerms("Download speed limit", ["limit", "speed"]));
  assert.ok(!matchesTerms("Download speed", ["limit"]));
  assert.ok(matchesTerms("anything", []));
});

test("a blank query keeps every block untouched", () => {
  const blocks = [section, table, custom];
  const kept = filterBlocks(blocks, " ");
  assert.equal(kept.length, 3);
  assert.equal(kept[0], section);
});

test("fields match on label, help and keywords, in any case and order", () => {
  for (const query of ["SPEED", "caps server", "bandwidth", "limit speed"]) {
    const [kept] = filterBlocks([section], query);
    assert.ok(kept?.kind === "section", query);
    assert.deepEqual(
      kept.fields.map((field) => field.label),
      ["Speed limit"],
      query,
    );
  }
  assert.deepEqual(filterBlocks([section], "nothing like this"), []);
});

test("a term may come from the block's title", () => {
  const [kept] = filterBlocks([section], "downloads retry");
  assert.ok(kept?.kind === "section");
  assert.deepEqual(
    kept.fields.map((field) => field.label),
    ["Retry count"],
  );
});

test("a block whose title matches survives whole", () => {
  const [kept] = filterBlocks([section], "download");
  assert.ok(kept?.kind === "section");
  assert.equal(kept.fields.length, 3);
  const [tableKept] = filterBlocks([table], "servers");
  assert.equal(tableKept, table);
});

test("a shut row still matches, and comes back open", () => {
  const [kept] = filterBlocks([section], "timeout");
  assert.ok(kept?.kind === "section");
  assert.deepEqual(kept.fields, [
    {
      id: "timeout",
      label: "Proxy timeout",
      help: "Seconds to wait",
      collapsed: false,
    },
  ]);
  // The panel's own copy is left alone.
  assert.equal(
    section.kind === "section" && section.fields[2]!.collapsed,
    true,
  );
});

test("a title match opens only the shut rows that match on their own", () => {
  const block: SearchableBlock = {
    kind: "section",
    id: "proxy",
    title: "Proxy",
    fields: [
      { id: "on", label: "Enabled" },
      { id: "timeout", label: "Proxy timeout", collapsed: true },
      { id: "retries", label: "Retries", collapsed: true },
    ],
  };
  const [kept] = filterBlocks([block], "proxy");
  assert.ok(kept?.kind === "section");
  assert.deepEqual(
    kept.fields.map((field) => field.collapsed),
    [undefined, false, true],
  );
});

test("table rows and grouped rows filter by their search text; a group title keeps its rows", () => {
  const [byRow] = filterBlocks([table], "block.example");
  assert.ok(byRow?.kind === "table");
  assert.deepEqual(byRow.rows, []);
  assert.deepEqual(
    byRow.groups?.map((group) => group.rows.length),
    [1, 0],
  );

  const [byGroup] = filterBlocks([table], "disabled");
  assert.ok(byGroup?.kind === "table");
  assert.deepEqual(
    byGroup.groups?.map((group) => group.rows.length),
    [0, 1],
  );

  const [topLevel] = filterBlocks([table], "563");
  assert.ok(topLevel?.kind === "table");
  assert.equal(topLevel.rows.length, 1);

  assert.deepEqual(filterBlocks([table], "nowhere"), []);
});

test("custom blocks match their title or their search text", () => {
  assert.equal(filterBlocks([custom], "wan0")[0], custom);
  assert.equal(filterBlocks([custom], "flow")[0], custom);
  assert.deepEqual(filterBlocks([custom], "lan"), []);
});

test("other properties of a kept block pass through untouched", () => {
  const rich = { ...section, note: "a note" };
  const [kept] = filterBlocks([rich], "retry");
  assert.equal(kept?.id, "downloads");
  assert.equal(kept?.note, "a note");
});

test("the registry sums a panel's lists and forgets removed ones", () => {
  const registry = new SearchRegistry();
  let notified = 0;
  const unsubscribe = registry.subscribe(() => {
    notified += 1;
  });
  registry.report("a", "networking/proxies", { count: 1, loading: false });
  registry.report("b", "networking/proxies", { count: 2, loading: false });
  registry.report("c", "general", { count: 0, loading: true });
  assert.deepEqual(registry.panel("networking/proxies"), {
    count: 3,
    loading: false,
  });
  assert.deepEqual(registry.panel("general"), { count: 0, loading: true });
  assert.deepEqual(registry.panel("backup"), { count: 0, loading: false });
  assert.equal(notified, 3);

  // An unchanged report is not news.
  registry.report("a", "networking/proxies", { count: 1, loading: false });
  assert.equal(notified, 3);

  registry.remove("b");
  assert.deepEqual(registry.panel("networking/proxies"), {
    count: 1,
    loading: false,
  });
  registry.remove("b");
  assert.equal(notified, 4);

  unsubscribe();
  registry.remove("a");
  assert.equal(notified, 4);
});

test("the outcome lists matching panels in rail order", () => {
  const registry = new SearchRegistry();
  const rail = ["general", "servers", "networking/proxies", "backup"];
  registry.report("x", "backup", { count: 1, loading: false });
  registry.report("y", "general", { count: 2, loading: false });
  registry.report("z", "servers", { count: 0, loading: false });
  assert.deepEqual(
    searchOutcome(rail, (slug) => registry.panel(slug)),
    {
      state: "results",
      panels: ["general", "backup"],
    },
  );
});

test("results show while another panel still loads; an empty answer waits for it", () => {
  const registry = new SearchRegistry();
  const rail = ["general", "servers"];
  const outcome = () => searchOutcome(rail, (slug) => registry.panel(slug));

  assert.deepEqual(outcome(), { state: "empty" });

  registry.report("s", "servers", { count: 0, loading: true });
  assert.deepEqual(outcome(), { state: "loading" });

  registry.report("g", "general", { count: 1, loading: false });
  assert.deepEqual(outcome(), { state: "results", panels: ["general"] });

  registry.remove("g");
  registry.report("s", "servers", { count: 0, loading: false });
  assert.deepEqual(outcome(), { state: "empty" });
});

const places = (items: readonly SearchItem[]) =>
  items.map(({ block, field, label }) => [block, field, label]);

test("a query lists the settings, records and blocks it matches, in their order", () => {
  const blocks = [section, table, custom];
  assert.deepEqual(searchItems(blocks, "  "), []);
  assert.deepEqual(searchItems(blocks, "speed"), [
    {
      block: "downloads",
      blockTitle: "Downloads",
      field: "speed",
      label: "Speed limit",
    },
  ]);
  // A block found by its title is an item of its own, before its fields.
  assert.deepEqual(places(searchItems(blocks, "download")), [
    ["downloads", null, "Downloads"],
    ["downloads", "speed", "Speed limit"],
    ["downloads", "retries", "Retry count"],
    ["downloads", "timeout", "Proxy timeout"],
  ]);
  assert.deepEqual(places(searchItems(blocks, "servers")), [
    ["servers", null, "Servers"],
  ]);
  assert.deepEqual(places(searchItems(blocks, "wan0")), [
    ["flow", null, "Flow"],
  ]);
  // Records, those of a group found by its heading among them.
  assert.deepEqual(places(searchItems(blocks, "example")), [
    ["servers", null, "primary news.example.test 563 TLS"],
    ["servers", null, "fill block.example.test 119"],
    ["servers", null, "old.example.test"],
  ]);
  assert.deepEqual(places(searchItems(blocks, "disabled")), [
    ["servers", null, "old.example.test"],
  ]);
});

test("a record with a name of its own is called by it", () => {
  const named: SearchableBlock = {
    kind: "table",
    id: "shares",
    title: "Shares",
    rows: [{ searchText: "Tower tower.lan media", touch: { name: "Tower" } }],
  };
  assert.deepEqual(places(searchItems([named], "lan")), [
    ["shares", null, "Tower"],
  ]);
});

test("there are items exactly where the results keep a block", () => {
  for (const block of [section, table, custom]) {
    for (const query of [
      "speed",
      "downloads retry",
      "download",
      "servers",
      "servers fill",
      "backup",
      "disabled",
      "flow",
      "feeds",
      "nowhere",
    ]) {
      assert.equal(
        searchItems([block], query).length > 0,
        filterBlocks([block], query).length > 0,
        `${block.id}: ${query}`,
      );
    }
  }
});

test("items rank by word starts in the label, then the label, then the rest, and ties keep their order", () => {
  const item = (label: string, block = "b"): SearchItem => ({
    block,
    blockTitle: "Block",
    field: null,
    label,
  });
  const labels = (query: string, ...given: string[]) =>
    rankItems(
      given.map((label) => item(label)),
      query,
    ).map(({ label }) => label);
  assert.deepEqual(
    labels(
      "port",
      "Listener",
      "Transport",
      "Import",
      "Port",
      "Peer port",
      "Address",
      "(port)",
    ),
    [
      "Port",
      "Peer port",
      "(port)",
      "Transport",
      "Import",
      "Listener",
      "Address",
    ],
  );
  // Every term has to start a word for the first rank.
  assert.deepEqual(labels("limit sp", "Limit of asp", "Speed limit"), [
    "Speed limit",
    "Limit of asp",
  ]);
  const ties = rankItems([item("Port", "a"), item("Port", "c")], "port");
  assert.deepEqual(
    ties.map(({ block }) => block),
    ["a", "c"],
  );
});

test("the items of every panel come in rail order, and one still loading is told", () => {
  const registry = new SearchRegistry();
  const report = (key: string, panel: string, blocks: SearchableBlock[]) => {
    const items = searchItems(blocks, "limit");
    registry.report(key, panel, {
      count: items.length,
      loading: false,
      items,
    });
  };
  report("b", "backup", [section]);
  report("a", "general", [section]);
  registry.report("c", "servers", { count: 0, loading: true });
  const held = registry.answers();
  assert.equal(registry.answers(), held);
  // The same items again are not news.
  report("a", "general", [section]);
  assert.equal(registry.answers(), held);

  const rail = ["general", "servers", "backup"];
  const found = foundItems(rail, held, "limit");
  assert.deepEqual(
    found.items.map(({ panel }) => panel),
    ["general", "backup"],
  );
  assert.equal(found.loading, true);
  assert.equal(foundItems(["backup"], held, "limit").loading, false);
});

test("a label is told in runs, the matched terms apart", () => {
  assert.deepEqual(labelRuns("Speed limit", "LIM sp"), [
    { text: "Sp", matched: true },
    { text: "eed ", matched: false },
    { text: "lim", matched: true },
    { text: "it", matched: false },
  ]);
  assert.deepEqual(labelRuns("Speed", "caps"), [
    { text: "Speed", matched: false },
  ]);
  assert.deepEqual(labelRuns("", "caps"), []);
});

test("a target survives its hash, whatever its ids hold", () => {
  for (const target of [
    { block: "downloads", field: null },
    { block: "downloads", field: "max-retries" },
    { block: "a.b/c", field: "d.e #%" },
    { block: "größe", field: null },
  ]) {
    assert.deepEqual(parseTarget(formatTarget(target)), target);
  }
  assert.equal(
    formatTarget({ block: "downloads", field: "retries" }),
    "#downloads.retries",
  );
  assert.equal(formatTarget({ block: "a.b", field: null }), "#a%2Eb");
});

test("a hash that is not a target is none", () => {
  for (const hash of [
    "",
    "#",
    "#.",
    "#a.",
    "#.a",
    "#a.b.c",
    "#%",
    "a",
    "#a.%E0",
  ])
    assert.equal(parseTarget(hash), null, hash);
});

test("a target is found in its own block only, and opens the shut field it names", () => {
  const blocks = [section, table, custom];
  assert.ok(holdsTarget(blocks, { block: "downloads", field: "timeout" }));
  assert.ok(holdsTarget(blocks, { block: "servers", field: null }));
  assert.ok(!holdsTarget(blocks, { block: "servers", field: "timeout" }));
  assert.ok(!holdsTarget(blocks, { block: "downloads", field: "gone" }));
  assert.ok(!holdsTarget(blocks, { block: "gone", field: null }));

  const shown = revealTarget(blocks, { block: "downloads", field: "timeout" });
  assert.ok(shown[0]?.kind === "section");
  assert.deepEqual(
    shown[0].fields.map((field) => field.collapsed),
    [undefined, undefined, false],
  );
  assert.equal(shown[1], table);
  assert.equal(
    revealTarget(blocks, { block: "downloads", field: "speed" })[0],
    section,
  );
});
