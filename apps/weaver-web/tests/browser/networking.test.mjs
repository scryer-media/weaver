// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer } from "vite";
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);
let server, browser, baseUrl;
/** Every point a path's outline passes through, as [x, y]. */
const outline = (d) =>
  [...d.matchAll(/(-?[\d.]+) (-?[\d.]+)/g)].map(([, x, y]) => [
    Number(x),
    Number(y),
  ]);
before(async () => {
  server = await createServer({
    cacheDir: "node_modules/.vite/browser-networking",
    server: {
      host: "127.0.0.1",
      port: 0,
      ...(process.env.NETWORKING_FIXTURE_API
        ? {
            proxy: {
              "/graphql": {
                target: process.env.NETWORKING_FIXTURE_API,
                ws: true,
              },
            },
          }
        : {}),
    },
  });
  await server.listen();
  baseUrl = `http://127.0.0.1:${server.httpServer.address().port}`;
  browser = await chromium.launch({ headless: true });
});
after(async () => {
  await browser?.close();
  await server?.close();
});
test(
  "create an egress and two-leg route, then disable the egress through GraphQL",
  { skip: !process.env.NETWORKING_FIXTURE_API },
  async () => {
    const page = await browser.newPage({
      viewport: { width: 1440, height: 1100 },
    });
    page.setDefaultTimeout(0);
    const errors = [];
    page.on("pageerror", (error) => errors.push(error.message));
    await page.goto(`${baseUrl}/tests/browser/networking-api.html`);
    console.log("Networking fixture loaded");
    await page.getByRole("button", { name: "Add egress", exact: true }).click();
    await page.getByLabel("Name", { exact: true }).fill("Fixture WAN");
    await page.getByRole("button", { name: "Binding", exact: true }).click();
    await page
      .getByRole("menuitemradio", { name: "Source address", exact: true })
      .click();
    await page
      .getByRole("combobox", { name: "Source address", exact: true })
      .fill("127.0.0.1");
    await page
      .getByRole("button", { name: "Save egress", exact: true })
      .click();
    await page.getByRole("button", { name: /^Fixture WAN/ }).waitFor();
    console.log("Created egress through the editor");
    await page.getByRole("link", { name: "Routes", exact: true }).click();
    await page.getByRole("button", { name: "Edit", exact: true }).click();
    await page.getByRole("button", { name: "Add leg", exact: true }).click();
    await page
      .getByRole("group", { name: "Leg 2", exact: true })
      .getByRole("button", { name: "Egress", exact: true })
      .click();
    await page
      .getByRole("menuitemradio", { name: "Fixture WAN", exact: true })
      .click();
    await page.getByRole("button", { name: "Save route", exact: true }).click();
    await page
      .getByText("20 NNTP connections · 2 legs", { exact: true })
      .waitFor();
    console.log("Saved two-leg route");
    await page.getByRole("link", { name: "Overview", exact: true }).click();
    await page
      .getByRole("link", {
        name: "Edit the route for news.fixture.invalid, leg 2",
        exact: true,
      })
      .waitFor();
    assert.equal(
      await page
        .locator("svg")
        .getByRole("link", { name: /Edit the route for .* leg/ })
        .count(),
      2,
    );
    assert.equal(await page.locator("svg path[stroke-dasharray]").count(), 6);
    const gql = async (query, variables = {}) => {
      const r = await page.request.post(`${baseUrl}/graphql`, {
        data: { query, variables },
      });
      const body = await r.json();
      assert.equal(body.errors, undefined, JSON.stringify(body.errors));
      return body.data;
    };
    const data = await gql(
      "{egressInterfaces{id name} networkFlow{legs{position target state}}}",
    );
    assert.deepEqual(
      data.networkFlow.legs.map((l) => l.target),
      [10, 10],
    );
    const id = data.egressInterfaces.find((e) => e.name === "Fixture WAN").id;
    await gql(
      'mutation($id:Int!){updateEgressInterface(id:$id,input:{name:"Fixture WAN",bindingKind:SOURCE_ADDRESS,sourceAddress:"127.0.0.1",enabled:false}){id}}',
      { id },
    );
    await page.getByText("share moved", { exact: true }).waitFor();
    const after = await gql("{networkFlow{legs{position target state}}}");
    assert.deepEqual(
      after.networkFlow.legs.map((l) => l.target),
      [20, 0],
    );
    assert.equal(after.networkFlow.legs[1].state, "DOWN");
    await page
      .locator("svg a")
      .filter({ hasText: "Fixture WAN" })
      .getByText("Down", { exact: true })
      .waitFor();
    assert.equal(errors.length, 0, errors.join("\n"));
    if (process.env.NETWORKING_SCREENSHOT)
      await page.screenshot({
        path: process.env.NETWORKING_SCREENSHOT.replace(/\.png$/, "-api.png"),
        fullPage: true,
      });
    await page.close();
  },
);
test("flow displays route evidence, opens editors, and edits weights without losing capacity", async () => {
  // Tall enough to hold the whole fixture: the page itself does not scroll.
  const page = await browser.newPage({
    viewport: { width: 1440, height: 2700 },
  });
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto(`${baseUrl}/tests/browser/networking.html`);
  const diagram = page.locator("svg[aria-label^='Egress interfaces']").first();
  const lanes = ["ROUTES", "EGRESS INTERFACES", "PROXIES", "ENDPOINTS"];
  for (const lane of lanes)
    await diagram.getByText(lane, { exact: true }).waitFor();
  const laneX = await Promise.all(
    lanes.map(async (lane) =>
      Number(await diagram.getByText(lane, { exact: true }).getAttribute("x")),
    ),
  );
  assert.deepEqual(
    laneX,
    [...laneX].sort((a, b) => a - b),
  );
  assert.equal(await diagram.getByText(/consumer/i).count(), 0);
  await page.getByRole("button", { name: "Endpoint", exact: true }).waitFor();
  assert.equal(
    await diagram.locator("a[href='/settings/networking/egress']").count(),
    3,
  );
  assert.equal(
    await diagram.getByText("Spare uplink", { exact: true }).count(),
    0,
  );
  const members = diagram.getByRole("group", {
    name: "Europe pool members",
    exact: true,
  });
  // The member carrying the pool's traffic says so, with what it carries now; the one idle beside it stands by on its timings.
  await members.getByText("Amsterdam · Active", { exact: true }).waitFor();
  // The pool lists Frankfurt, Lisbon, Amsterdam; it is drawn by what carries traffic, then by the quickest to connect.
  assert.deepEqual(await members.locator("text").allTextContents(), [
    "Amsterdam · Active",
    "24 open · 22.89 MiB/s",
    "Frankfurt · Standby",
    "25 ms · 0.76 MiB/s per connection",
    "Lisbon · Disabled",
  ]);
  // A connect time wears the signal mark instead of words; the hover, which has no room for it, says what it is.
  assert.equal(
    await members
      .locator("a")
      .filter({ hasText: "Frankfurt · Standby" })
      .locator("svg.lucide-signal")
      .count(),
    1,
  );
  assert.equal(await members.locator("svg.lucide-signal").count(), 1);
  assert.equal(
    await members
      .locator("a")
      .filter({ hasText: "Amsterdam · Active" })
      .locator("title")
      .textContent(),
    "Connects in 20 ms · 0.95 MiB/s per connection",
  );
  assert.equal(
    await members.locator("rect[fill='var(--color-wv-ok-bg)']").count(),
    1,
  );
  const pool = diagram.locator("a").filter({ hasText: "Europe · pool" });
  assert.deepEqual(await pool.locator("text").allTextContents(), [
    "Europe · pool",
    "24 connections",
    "Up",
    "News primary · leg 1 · Active",
  ]);
  const chain = diagram.getByRole("group", {
    name: "Relay one > Relay two > Exit",
    exact: true,
  });
  assert.deepEqual(await chain.locator("text").allTextContents(), [
    "Relay one",
    "Up",
    "Relay two",
    "Failing",
    "The connection was",
    "refused. Check the",
    "port and that the",
    "proxy is running.",
    "Exit",
    "Unreached",
    "Cooling down",
    "1 · Feed mirror",
  ]);
  // The chain's line runs on between its hops, level across each gap from one box to the next.
  const gaps = (
    await diagram
      .locator("path[stroke-dasharray='4 5']")
      .evaluateAll((paths) => paths.map((path) => path.getAttribute("d")))
  )
    .map(outline)
    .filter(
      (points) =>
        points.length === 2 &&
        points[0][1] === points[1][1] &&
        points[1][0] - points[0][0] === 26,
    );
  assert.equal(gaps.length, 2);
  await diagram.getByText("Direct · Active", { exact: true }).first().waitFor();
  const proxy = diagram
    .locator("a")
    .filter({ hasText: "Frankfurt · WireGuard" });
  assert.deepEqual(await proxy.locator("text").allTextContents(), [
    "Frankfurt · WireGuard",
    "Failing",
    "No handshake within 12 seconds. Check the endpoint, and that the",
    "server's peer list has public key Fixture+peer+key=.",
    "2 · Feed mirror · Failing",
  ]);
  await diagram
    .locator("a")
    .filter({ hasText: "Amsterdam · WireGuard" })
    .getByText("News backup · Active", { exact: true })
    .waitFor();
  assert.equal(
    await diagram.locator("a[href='/settings/networking/proxies']").count(),
    9,
  );
  // A server behind a kill switch has no rung and may not go direct: its line stops at its slot in the kill switch.
  const killSwitch = diagram.getByRole("link", {
    name: "Set a route for News archive",
    exact: true,
  });
  assert.deepEqual(await killSwitch.locator("text").allTextContents(), [
    "News archive · Blocked",
  ]);
  const killSwitchBox = killSwitch.locator("xpath=../..");
  assert.deepEqual(await killSwitchBox.locator("text").allTextContents(), [
    "Kill switch",
    "Blocked · no proxy, and direct is off",
    "News archive · Blocked",
  ]);
  // Every box wears its state down its left edge: egresses, legs, endpoints, chain hops, lone proxies, the pool's heading and card, and the kill switch.
  assert.equal(
    await diagram.locator("rect[width='3']").count(),
    3 + 7 + 5 + 3 + 2 + 2 + 1,
  );
  const legCards = diagram.locator("a[aria-label^='Edit the route for']");
  assert.deepEqual(
    await legCards
      .filter({ hasText: "leg 3" })
      .locator("text")
      .allTextContents(),
    [
      "News primary · leg 3",
      "10%",
      "Down · 0/0 open · 0.00 MiB/s",
      "parked · hold",
      "Interface is down",
    ],
  );
  // An egress says each limit it is held to under its load, speed then quota, a row each on a card that grows to fit.
  const fiber = diagram
    .locator("a[href='/settings/networking/egress']")
    .filter({ hasText: "WAN Fiber" });
  assert.deepEqual(await fiber.locator("text").allTextContents(), [
    "WAN Fiber",
    "Up",
    "192.0.2.10",
    "24 open · 22.89 MiB/s",
    "↓ 50.00 MiB/s",
    "↓ 120 GB / 500 GB",
  ]);
  assert.deepEqual(
    await fiber.locator("g:has(> title) svg").evaluateAll((icons) =>
      icons.map((icon) =>
        icon
          .getAttribute("class")
          .split(" ")
          .find((name) => name !== "lucide"),
      ),
    ),
    ["lucide-gauge", "lucide-chart-pie"],
  );
  assert.deepEqual(
    await fiber.locator("g:has(> title) > title").allTextContents(),
    ["Limit", "Quota"],
  );
  // An egress leaving from more than one address stacks them, one to a line, and its card grows to hold them.
  const system = diagram
    .locator("a[href='/settings/networking/egress']")
    .filter({ hasText: "System" });
  const systemTexts = await system
    .locator("text")
    .evaluateAll((texts) =>
      texts.map((text) => [text.textContent, Number(text.getAttribute("y"))]),
    );
  assert.deepEqual(systemTexts.map(([text]) => text).slice(0, 4), [
    "System",
    "Up",
    "192.0.2.21",
    "2001:db8::21",
  ]);
  assert.deepEqual(
    systemTexts
      .slice(2, 5)
      .map(([, y], index, all) => (index ? y - all[index - 1][1] : 0)),
    [0, 14, 20],
  );
  assert.deepEqual(
    await diagram
      .locator("a[href='/settings/networking/egress'] > rect:first-child")
      .evaluateAll((rects) => rects.map((rect) => rect.getAttribute("height"))),
    ["148", "128", "122"],
  );
  const lte = diagram
    .locator("a[href='/settings/networking/egress']")
    .filter({ hasText: "LTE standby" });
  assert.deepEqual(await lte.locator("text").allTextContents(), [
    "LTE standby",
    "Down",
    "198.51.100.10",
    "Interface is down",
    "↓ 20.0 GB / 20.0 GB · Stopped",
  ]);
  assert.notEqual(
    await lte.locator("g:has(> title) > text").getAttribute("fill"),
    await fiber.locator("g:has(> title) > text").last().getAttribute("fill"),
  );
  // The daemon knows only that its egress is up; the leg is blocked all the same.
  assert.deepEqual(
    await legCards
      .filter({ hasText: "News archive" })
      .locator("text")
      .allTextContents(),
    ["News archive", "Blocked · 0/0 open · 0.00 MiB/s", "0 planned"],
  );
  // A feed or Default outbound opens a connection only for a moment, over its one leg: the leg is its name, its state, and where it leaves from while open.
  assert.deepEqual(
    await legCards
      .filter({ hasText: "Default outbound" })
      .locator("text")
      .allTextContents(),
    ["Default outbound", "Up"],
  );
  assert.deepEqual(
    await legCards
      .filter({ hasText: "Feed mirror" })
      .locator("text")
      .allTextContents(),
    ["Feed mirror", "Up", "Source 127.0.0.1:45130"],
  );
  await diagram
    .locator("path[stroke-dasharray]:not([stroke-dasharray='18 30'])")
    .nth(14)
    .waitFor({ state: "attached" });
  assert.equal(
    await diagram
      .locator("path[stroke-dasharray]:not([stroke-dasharray='18 30'])")
      .count(),
    15,
  );
  const faded = diagram.locator("[opacity='0.2']");
  const fadedLegs = diagram.locator(
    "g[opacity='0.2'] > a[aria-label^='Edit the route for']",
  );
  const fadedEgresses = diagram.locator(
    "g[opacity='0.2'] > a[href='/settings/networking/egress']",
  );
  const endpoints = diagram.locator(
    "a[href^='/settings/networking/routes']:not([aria-label])",
  );
  const fadedEndpoints = diagram.locator(
    "g[opacity='0.2'] > a[href^='/settings/networking/routes']:not([aria-label])",
  );
  assert.equal(await faded.count(), 0);
  // Only a server's card counts its connections: a feed's is its name over what it is, Default outbound's its name alone.
  for (const [name, texts] of [
    ["Feed mirror", ["Feed mirror", "RSS feed"]],
    ["Default outbound", ["Default outbound"]],
  ]) {
    const card = endpoints.filter({ hasText: name });
    assert.deepEqual(await card.locator("text").allTextContents(), texts);
    assert.equal(await card.locator("rect").count(), 2);
  }
  // A feed's card carries the RSS mark; no other card does.
  assert.equal(
    await endpoints
      .filter({ hasText: "Feed mirror" })
      .locator("svg.lucide-rss")
      .count(),
    1,
  );
  assert.equal(await diagram.locator("svg.lucide-rss").count(), 1);
  // A server's card keeps a box for each of its 50 connections.
  assert.equal(
    await endpoints.filter({ hasText: "News primary" }).locator("rect").count(),
    2 + 50,
  );
  // At rest only the legs moving bytes move: News primary's first and News backup's, three lines each.
  // Pointed at a box, only what it lights does.
  const snakes = diagram.locator("animate");
  const fadedSnakes = diagram.locator("g[opacity='0.2'] animate");
  // Every snake runs in a ribbon of its own green; a dashed thread never carries one.
  // The snakes are dashed too; these are the threads.
  const dashed = diagram.locator(
    "path[stroke-dasharray]:not([stroke-dasharray='18 30'])",
  );
  const ribbons = diagram.locator(
    "g:has(> path > animate) > path:not([fill='none'])",
  );
  await snakes.nth(5).waitFor({ state: "attached" });
  assert.equal(await snakes.count(), 6);
  assert.equal(await ribbons.count(), 6);
  // The pool's traffic goes in and out at the member carrying it, not at the pool's head.
  const carrier = members.locator("rect[fill='var(--color-wv-ok-bg)']");
  const carrierMiddle =
    Number(await carrier.getAttribute("y")) +
    Number(await carrier.getAttribute("height")) / 2;
  const snakePaths = await snakes.evaluateAll((nodes) =>
    nodes.map((node) =>
      node.parentElement.getAttribute("d").trim().split(/\s+/).map(Number),
    ),
  );
  assert.ok(
    snakePaths.some((d) => Math.abs(d.at(-1) - carrierMiddle) < 0.01),
    "a snake ends at the carrying member",
  );
  assert.ok(
    snakePaths.some((d) => Math.abs(d[2] - carrierMiddle) < 0.01),
    "a snake starts at the carrying member",
  );
  await chain.hover();
  await fadedEndpoints
    .filter({ hasText: "News primary" })
    .waitFor({ state: "attached" });
  assert.deepEqual(
    await fadedLegs.evaluateAll((legs) =>
      legs.map((leg) => leg.getAttribute("aria-label")),
    ),
    [
      "Edit the route for Default outbound, leg 1",
      "Edit the route for News primary, leg 1",
      "Edit the route for News primary, leg 2",
      "Edit the route for News primary, leg 3",
      "Edit the route for News backup, leg 1",
      "Edit the route for News archive, leg 1",
    ],
  );
  assert.equal(await chain.getAttribute("opacity"), null);
  assert.equal(await fadedSnakes.count(), 0);
  assert.ok((await snakes.count()) > 0);
  assert.equal(await ribbons.count(), await snakes.count());
  assert.equal(
    await ribbons.evaluateAll(
      (paths) =>
        paths.filter(
          (path) =>
            path.getAttribute("fill") !==
            path.parentElement
              .querySelector(":scope > path:has(> animate)")
              .getAttribute("stroke"),
        ).length,
    ),
    0,
  );
  assert.equal(await proxy.locator("xpath=..").getAttribute("opacity"), "0.2");
  assert.equal(await killSwitchBox.getAttribute("opacity"), "0.2");
  assert.equal(await fadedEgresses.count(), 2);
  assert.equal(await fadedEndpoints.count(), 3);
  // An endpoint nothing reaches is already dimmed, and fades further.
  const archive = endpoints
    .filter({ hasText: "News archive" })
    .locator("xpath=..");
  assert.ok(Number(await archive.getAttribute("opacity")) < 0.2);
  if (process.env.NETWORKING_SCREENSHOT)
    await page.screenshot({
      path: process.env.NETWORKING_SCREENSHOT.replace(
        /\.png$/,
        "-focus-chain.png",
      ),
      fullPage: true,
    });
  await diagram
    .locator("a[href='/settings/networking/egress']")
    .filter({ hasText: "WAN Fiber" })
    .hover();
  await fadedEndpoints
    .filter({ hasText: "Feed mirror" })
    .waitFor({ state: "attached" });
  assert.deepEqual(
    await fadedLegs.evaluateAll((legs) =>
      legs.map((leg) => leg.getAttribute("aria-label")),
    ),
    [
      "Edit the route for Default outbound, leg 1",
      "Edit the route for News primary, leg 2",
      "Edit the route for News primary, leg 3",
      "Edit the route for News backup, leg 1",
      "Edit the route for News archive, leg 1",
      "Edit the route for Feed mirror, leg 1",
    ],
  );
  assert.ok((await snakes.count()) > 0);
  assert.equal(await fadedSnakes.count(), 0);
  assert.equal(await ribbons.count(), await snakes.count());
  assert.equal(
    await ribbons.evaluateAll(
      (paths) =>
        paths.filter(
          (path) =>
            path.getAttribute("fill") !==
            path.parentElement
              .querySelector(":scope > path:has(> animate)")
              .getAttribute("stroke"),
        ).length,
    ),
    0,
  );
  assert.equal(await fadedEgresses.count(), 2);
  assert.equal(await fadedEndpoints.count(), 3);
  assert.ok(Number(await archive.getAttribute("opacity")) < 0.2);
  if (process.env.NETWORKING_SCREENSHOT)
    await page.screenshot({
      path: process.env.NETWORKING_SCREENSHOT.replace(
        /\.png$/,
        "-focus-egress.png",
      ),
      fullPage: true,
    });
  // The highlight follows the pointer and nothing else: it is gone once the pointer is.
  await page.mouse.move(0, 0);
  await faded.first().waitFor({ state: "detached" });
  assert.equal(await snakes.count(), 6);
  assert.equal(await dashed.count(), 15);
  // A route behind a kill switch lights up but does not move: nothing can go that way.
  await killSwitch.hover();
  await fadedEndpoints
    .filter({ hasText: "News primary" })
    .waitFor({ state: "attached" });
  assert.equal(await killSwitchBox.getAttribute("opacity"), null);
  assert.equal(await snakes.count(), 0);
  assert.equal(await dashed.count(), 15);
  await page.mouse.move(0, 0);
  await faded.first().waitFor({ state: "detached" });
  // A reader who asks for less motion gets none, from the moment they ask: the traffic stands still in its ribbons.
  await page.emulateMedia({ reducedMotion: "reduce" });
  await snakes.first().waitFor({ state: "detached" });
  assert.equal(
    await diagram.locator("path[stroke-dasharray='18 30']").count(),
    6,
  );
  await page.emulateMedia({ reducedMotion: "no-preference" });
  await snakes.nth(5).waitFor({ state: "attached" });
  // Picking a box opens the editor for what the box stands for, and holds no highlight.
  const edits = [
    [
      diagram.getByRole("link", {
        name: "Edit the route for Feed mirror, leg 1",
        exact: true,
      }),
      "Route for Feed mirror",
    ],
    [endpoints.filter({ hasText: "News backup" }), "Route for News backup"],
    [
      endpoints.filter({ hasText: "Default outbound" }),
      "Route for Default outbound",
    ],
    [killSwitch, "Route for News archive"],
    [
      diagram
        .locator("a[href='/settings/networking/egress']")
        .filter({ hasText: "WAN Fiber" }),
      "WAN Fiber",
    ],
    [pool, "Europe"],
    [
      members.locator("a").filter({ hasText: "Frankfurt · Standby" }),
      "Frankfurt",
    ],
    [chain.locator("a").filter({ hasText: "Relay two" }), "Relay two"],
  ];
  for (const [box, title] of edits) {
    await box.click();
    const editor = page.getByRole("dialog", { name: title, exact: true });
    await editor.waitFor();
    if (title === "Europe" && process.env.NETWORKING_SCREENSHOT)
      await page.screenshot({
        path: process.env.NETWORKING_SCREENSHOT.replace(/\.png$/, "-edit.png"),
        fullPage: true,
      });
    if (title === "Route for News archive" && process.env.NETWORKING_SCREENSHOT)
      await editor.screenshot({
        path: process.env.NETWORKING_SCREENSHOT.replace(
          /\.png$/,
          "-edit-kill-switch.png",
        ),
      });
    await page.keyboard.press("Escape");
    await editor.waitFor({ state: "detached" });
    await page.mouse.move(0, 0);
    await faded.first().waitFor({ state: "detached" });
  }
  if (process.env.NETWORKING_SCREENSHOT)
    await page.screenshot({
      path: process.env.NETWORKING_SCREENSHOT.replace(/\.png$/, "-live.png"),
      fullPage: true,
    });
  // The flow is not offered as a file.
  assert.equal(
    await page.getByRole("button", { name: "Download SVG" }).count(),
    0,
  );
  const slider = page.getByRole("slider").first();
  await slider.focus();
  await page.keyboard.press("ArrowRight");
  await page
    .getByLabel("Route weights")
    .filter({ hasText: "61,29,10" })
    .waitFor();
  // A rung may only name a pool with a member in it: the empty one is not offered.
  await page.getByRole("button", { name: "Leg 1 rung 1", exact: true }).click();
  const offered = await page
    .getByRole("menu", { name: "Leg 1 rung 1", exact: true })
    .getByRole("menuitemradio")
    .allTextContents();
  assert.ok(
    offered.includes("Europe") && offered.includes("Relays"),
    offered.join(","),
  );
  assert.ok(!offered.includes("Empty"), offered.join(","));
  await page.keyboard.press("Escape");
  await page
    .getByRole("menu", { name: "Leg 1 rung 1", exact: true })
    .waitFor({ state: "detached" });
  await page.getByRole("button", { name: "Toggle all down" }).click();
  await page.getByText("0 / 50", { exact: true }).first().waitFor();
  await dashed.nth(20).waitFor({ state: "attached" });
  assert.equal(await dashed.count(), 21);
  // With one route picked, only what it reaches is drawn: its legs, the egress they leave through and its own card.
  const egressCards = diagram.locator("a[href='/settings/networking/egress']");
  await page.getByRole("button", { name: "Endpoint", exact: true }).click();
  await page
    .getByRole("menuitemradio", { name: "Feed mirror", exact: true })
    .click();
  await egressCards
    .filter({ hasText: "WAN Fiber" })
    .waitFor({ state: "detached" });
  assert.equal(await egressCards.count(), 1);
  await egressCards.filter({ hasText: "System" }).waitFor();
  assert.deepEqual(await endpoints.allTextContents(), ["Feed mirrorRSS feed"]);
  assert.deepEqual(
    await legCards.evaluateAll((legs) =>
      legs.map((leg) => leg.getAttribute("aria-label")),
    ),
    ["Edit the route for Feed mirror, leg 1"],
  );
  assert.equal(
    await diagram.locator("a").filter({ hasText: "Europe · pool" }).count(),
    0,
  );
  if (process.env.NETWORKING_SCREENSHOT)
    await page.screenshot({
      path: process.env.NETWORKING_SCREENSHOT.replace(
        /\.png$/,
        "-one-route.png",
      ),
      fullPage: true,
    });
  await page.getByRole("button", { name: "Endpoint", exact: true }).click();
  await page
    .getByRole("menuitemradio", { name: "All endpoints", exact: true })
    .click();
  await egressCards.filter({ hasText: "WAN Fiber" }).waitFor();
  assert.equal(await endpoints.count(), 5);
  assert.equal(errors.length, 0, errors.join("\n"));
  if (process.env.NETWORKING_SCREENSHOT)
    await page.screenshot({
      path: process.env.NETWORKING_SCREENSHOT,
      fullPage: true,
    });
  await page.close();
});
test("a server's route with one leg offers Add leg alone, and the split and its controls come with a second leg", async () => {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 2700 },
  });
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto(`${baseUrl}/tests/browser/networking.html`);
  const multi = [
    page.getByLabel("Leg weight distribution", { exact: true }),
    page.getByText("Weight", { exact: true }),
    page.getByText("Simulate leg down", { exact: true }),
    page.getByText("When a leg goes down", { exact: true }),
  ];
  const remove = page.getByRole("button", { name: "Remove leg", exact: true });
  await remove.nth(2).waitFor();
  await remove.last().click();
  await page
    .getByLabel("Route weights")
    .filter({ hasText: /^\d+,\d+$/ })
    .waitFor();
  await remove.last().click();
  await page.getByLabel("Route weights").filter({ hasText: /^100$/ }).waitFor();
  assert.deepEqual(
    await Promise.all(multi.map((control) => control.count())),
    [0, 0, 0, 0],
  );
  assert.equal(await remove.count(), 0);
  await page.getByRole("button", { name: "Add leg", exact: true }).click();
  await page.getByLabel("Leg weight distribution", { exact: true }).waitFor();
  assert.deepEqual(
    await Promise.all(multi.map((control) => control.count())),
    [1, 2, 2, 1],
  );
  assert.equal(errors.length, 0, errors.join("\n"));
  await page.close();
});
test("a pool carried by two members splits its ribbon between them, each part into its member's row", async () => {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 2700 },
  });
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto(`${baseUrl}/tests/browser/networking.html?split`);
  const diagram = page.locator("svg[aria-label^='Egress interfaces']").first();
  const members = diagram.getByRole("group", {
    name: "Europe pool members",
    exact: true,
  });
  await members.getByText("Frankfurt · Active", { exact: true }).waitFor();
  const row = (name) =>
    members
      .locator("a")
      .filter({ hasText: `${name} · Active` })
      .locator("rect")
      .first()
      .evaluate((rect) => {
        const x = Number(rect.getAttribute("x")),
          y = Number(rect.getAttribute("y"));
        return {
          left: x,
          right: x + Number(rect.getAttribute("width")),
          middle: y + Number(rect.getAttribute("height")) / 2,
        };
      });
  const ribbons = (
    await diagram
      .locator("path[fill][opacity]:not([stroke])")
      .evaluateAll((paths) => paths.map((path) => path.getAttribute("d")))
  ).map(outline);
  /** The ribbon reaching `x`: how far down it reaches there, its middle and its thickness. */
  const at = (x) =>
    ribbons.flatMap((points) => {
      const ys = points
        .filter(([px]) => Math.abs(px - x) < 0.01)
        .map(([, y]) => y);
      return ys.length
        ? [
            {
              points,
              middle: (Math.min(...ys) + Math.max(...ys)) / 2,
              thickness: Math.max(...ys) - Math.min(...ys),
            },
          ]
        : [];
    });
  const amsterdam = await row("Amsterdam"),
    frankfurt = await row("Frankfurt");
  assert.equal(amsterdam.left, frankfurt.left);
  const box = await members.evaluate((group) => {
    const { y, height } = group.getBBox();
    return { top: y, bottom: y + height };
  });
  const inPool = (parts) =>
    parts.filter((part) => part.middle > box.top && part.middle < box.bottom);
  // A part runs in to each member's row and another out of it, level with its middle.
  const into = inPool(at(amsterdam.left)),
    out = inPool(at(amsterdam.right));
  assert.deepEqual(
    into.map((part) => part.middle),
    [amsterdam.middle, frankfurt.middle],
  );
  assert.deepEqual(
    out.map((part) => part.middle),
    [amsterdam.middle, frankfurt.middle],
  );
  // Amsterdam holds 18 of the 24 connections and Frankfurt 6, so its part is the thicker.
  assert.ok(into[0].thickness > into[1].thickness);
  // Where the parts leave the leg they lie side by side, as the one ribbon they make there.
  const start = ([first]) => first;
  const [legX] = start(into[0].points);
  const edges = into.map((part) =>
    part.points
      .filter(([x]) => x === legX)
      .map(([, y]) => y)
      .sort((a, b) => a - b),
  );
  assert.equal(edges[0][1], edges[1][0]);
  assert.equal(errors.length, 0, errors.join("\n"));
  await page.close();
});
test("a proxy two routes use is one box, and pointing at an endpoint lights only its own line through it", async () => {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 2700 },
  });
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto(`${baseUrl}/tests/browser/networking.html?shared`);
  const diagram = page.locator("svg[aria-label^='Egress interfaces']").first();
  const proxy = diagram
    .locator("a")
    .filter({ hasText: "Frankfurt · WireGuard" });
  await proxy.waitFor();
  assert.equal(await proxy.count(), 1);
  // It carries one route and fails the other: the box says it is up, and each slot what it does for its own route.
  const texts = await proxy.locator("text").allTextContents();
  assert.deepEqual(texts.slice(0, 4), [
    "Frankfurt · WireGuard",
    "Up",
    "News backup · Active",
    "2 · Feed mirror · Failing",
  ]);
  const slot = (name) =>
    proxy.locator("g").filter({
      has: page.locator("title", { hasText: `${name} · Leg 1 rung` }),
      hasNot: page.locator("rect[width='3']"),
    });
  const fadedEndpoints = diagram.locator(
    "g[opacity='0.2'] > a[href^='/settings/networking/routes']:not([aria-label])",
  );
  const box = proxy.locator("xpath=..");
  await diagram
    .locator("a[href^='/settings/networking/routes']:not([aria-label])")
    .filter({ hasText: "News backup" })
    .hover();
  await fadedEndpoints
    .filter({ hasText: "Feed mirror" })
    .waitFor({ state: "attached" });
  assert.equal(await box.getAttribute("opacity"), null);
  assert.equal(await slot("News backup").first().getAttribute("opacity"), null);
  assert.equal(
    await slot("Feed mirror").first().getAttribute("opacity"),
    "0.2",
  );
  // Pointed at, the box lights both routes through it.
  await proxy.hover();
  await fadedEndpoints
    .filter({ hasText: "Feed mirror" })
    .waitFor({ state: "detached" });
  assert.equal(await fadedEndpoints.count(), 2);
  assert.equal(await slot("Feed mirror").first().getAttribute("opacity"), null);
  assert.equal(errors.length, 0, errors.join("\n"));
  await page.close();
});
test("a direct way is broken where it says it goes direct", async () => {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 2700 },
  });
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto(`${baseUrl}/tests/browser/networking.html`);
  const diagram = page.locator("svg[aria-label^='Egress interfaces']").first();
  const label = diagram.getByText("Direct · Failing", { exact: true });
  await label.waitFor();
  const square = await label.evaluate((text) => {
    const rect = text.previousElementSibling;
    return {
      x: Number(rect.getAttribute("x")),
      middle:
        Number(rect.getAttribute("y")) +
        Number(rect.getAttribute("height")) / 2,
    };
  });
  const words = await label.evaluate((text) => {
    const box = text.getBBox();
    return box.x + box.width;
  });
  const lines = (
    await diagram
      .locator("path[stroke-dasharray='4 5']")
      .evaluateAll((paths) => paths.map((path) => path.getAttribute("d")))
  ).map(outline);
  // The line stops short of the words, level with them, and picks up again past them.
  const level = lines.filter((points) =>
    points.some(([, y]) => y === square.middle),
  );
  assert.ok(
    level.some((points) => {
      const [x, y] = points.at(-1);
      return x < square.x && x > square.x - 10 && y === square.middle;
    }),
  );
  assert.ok(
    level.some((points) => {
      const [x, y] = points[0];
      return x > words && x < words + 10 && y === square.middle;
    }),
  );
  assert.equal(
    level.flat().filter(([x]) => x > square.x && x < words).length,
    0,
  );
  assert.equal(errors.length, 0, errors.join("\n"));
  await page.close();
});
test("an egress is tested alone and a pool member by member, each through a route drafted for it", async () => {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 2700 },
  });
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto(`${baseUrl}/tests/browser/networking.html`);
  const diagram = page.locator("svg[aria-label^='Egress interfaces']").first();
  const button = (scope, name) =>
    scope.getByRole("button", { name, exact: true });
  const tests = () => page.evaluate(() => window.networkingFixture.tests);
  const dialog = page.getByRole("dialog", { name: "Test via", exact: true });
  const rows = dialog
    .getByRole("list", { name: "Paths", exact: true })
    .getByRole("listitem");
  /** Each row as it reads: its hops, and the hop it failed at. */
  const paths = async (count) => {
    await rows.nth(count - 1).waitFor();
    assert.equal(await rows.count(), count);
    return Promise.all(
      Array.from({ length: count }, async (_, index) => [
        await rows.nth(index).locator("span").first().textContent(),
        await rows
          .nth(index)
          .locator("span.text-wv-error-text")
          .allTextContents(),
      ]),
    );
  };
  // An egress tested alone starts its draft on itself, and needs somewhere to connect to.
  await diagram
    .locator("a[href='/settings/networking/egress']")
    .filter({ hasText: "WAN Fiber" })
    .click();
  const egress = page.getByRole("dialog", { name: "WAN Fiber", exact: true });
  await button(egress, "Test").click();
  await button(dialog, "Egress").waitFor();
  assert.equal(await button(dialog, "Egress").textContent(), "WAN Fiber");
  const run = button(dialog, "Test");
  assert.equal(await run.isDisabled(), true);
  await dialog.getByLabel("Host", { exact: true }).fill("news.fixture.invalid");
  await dialog.getByLabel("Port", { exact: true }).fill("563");
  await run.click();
  assert.deepEqual(await paths(1), [["WAN Fiber", []]]);
  await rows
    .first()
    .getByText("8.4 ms · source 192.0.2.10:40000", { exact: true })
    .waitFor();
  await rows.first().getByText("Connected.", { exact: true }).waitFor();
  assert.deepEqual((await tests()).at(-1), {
    route: {
      failover: "REDISTRIBUTE",
      legs: [{ egressId: 1, weight: 100, path: { direct: true } }],
    },
    subject: null,
    target: { host: "news.fixture.invalid", port: 563 },
    torrent: false,
  });
  if (process.env.NETWORKING_SCREENSHOT)
    await page.screenshot({
      path: process.env.NETWORKING_SCREENSHOT.replace(
        /\.png$/,
        "-test-egress.png",
      ),
    });
  await button(dialog, "Close").click();
  await dialog.waitFor({ state: "detached" });
  await page.keyboard.press("Escape");
  await egress.waitFor({ state: "detached" });
  // A pool is tried member by member down the draft's one leg; a disabled member fails where it stands.
  await diagram.locator("a").filter({ hasText: "Europe · pool" }).click();
  await button(
    page.getByRole("dialog", { name: "Europe", exact: true }),
    "Test pool",
  ).click();
  await dialog.getByText("Europe · WireGuard", { exact: true }).waitFor();
  assert.equal(await button(dialog, "Egress").textContent(), "System");
  assert.equal(await button(dialog, "Add leg").count(), 0);
  await button(dialog, "Egress").click();
  await page
    .getByRole("menuitemradio", { name: "WAN Fiber", exact: true })
    .click();
  await run.click();
  assert.deepEqual(await paths(3), [
    ["WAN Fiber > Frankfurt", []],
    ["WAN Fiber > Lisbon", ["Lisbon"]],
    ["WAN Fiber > Amsterdam", []],
  ]);
  await rows.nth(1).getByText("Failed at Lisbon", { exact: true }).waitFor();
  await rows
    .nth(1)
    .getByText("The proxy is disabled or could not be set up.", { exact: true })
    .waitFor();
  const sent = (await tests()).at(-1);
  assert.deepEqual(
    [sent.subject, sent.target, sent.route.legs.map((leg) => leg.egressId)],
    [{ pool: 1 }, null, [1]],
  );
  assert.equal(errors.length, 0, errors.join("\n"));
  if (process.env.NETWORKING_SCREENSHOT)
    await page.screenshot({
      path: process.env.NETWORKING_SCREENSHOT.replace(
        /\.png$/,
        "-test-pool.png",
      ),
    });
  await page.close();
});
test("on touch screens a route lies sideways where its boxes fit the flow's width, and top to bottom where they do not", async () => {
  // The flow's width is its container's: the page sets it with `width`, and the window holds more.
  const page = await browser.newPage({
    viewport: { width: 1000, height: 2600 },
  });
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  // What the drawing shows, read in one pass: News backup runs System,
  // Amsterdam, then the server, eight connections open; News primary has
  // 24 of 30 open on its first leg.
  const read = () => {
    // The words under a route's first line, found from the server's check.
    const wordsOf = (checkId, text) => {
      const check = document.querySelector(`[data-testid='${checkId}']`);
      for (let node = check; node; node = node.parentElement) {
        const span = [...node.querySelectorAll("span")].find(
          (entry) => entry.textContent === text,
        );
        if (span) return { check, span };
      }
      return null;
    };
    // A sideways line is as thick as it is tall, a line down the card as it is wide.
    const line = (words) => {
      const drawn = words.previousElementSibling.getBoundingClientRect();
      const style = getComputedStyle(words.previousElementSibling);
      const across = drawn.width > drawn.height;
      return {
        thickness: Math.round(across ? drawn.height : drawn.width),
        dashed:
          style.borderTopStyle === "dashed" ||
          style.borderLeftStyle === "dashed",
        centre: across ? null : drawn.left + drawn.width / 2,
        clear: Math.round(words.getBoundingClientRect().left - drawn.right),
      };
    };
    const backup = wordsOf("flow-public-check-server:2-0", "8/20 open");
    const primary = wordsOf("flow-public-check-server:1-0", "24/30 open");
    const down = document.querySelector("[data-testid='flow-leg-2-DOWN']");
    // The route cards come before the Proxies section, so the first is the feed's own step.
    const relay = (name) =>
      [...document.querySelectorAll("button")]
        .find((button) => button.textContent.trim().startsWith(name))
        ?.getBoundingClientRect();
    if (!backup || !primary || !down) return null;
    const check = backup.check.getBoundingClientRect();
    const words = backup.span.getBoundingClientRect();
    return {
      sideways: check.left > words.right,
      checkX: check.x,
      wordsX: words.x,
      backupLine: line(backup.span),
      primaryLine: line(primary.span),
      downDashed: line(down).dashed,
      relayOne: relay("Relay one")?.toJSON(),
      relayTwo: relay("Relay two")?.toJSON(),
    };
  };
  const settled = async (sideways) =>
    (
      await page.waitForFunction(
        ([source, sideways]) => {
          const facts = new Function(`return (${source})()`)();
          return facts && facts.sideways === sideways ? facts : null;
        },
        [read.toString(), sideways],
      )
    ).jsonValue();
  await page.goto(`${baseUrl}/tests/browser/networking.html?touch&width=900`);
  const wide = await settled(true);
  // Sideways, the server's box with its check stands right of the line out of the egress.
  assert.ok(wide.checkX > wide.wordsX + 196);
  // The line is as thick as the connections open on it.
  assert.equal(wide.backupLine.thickness, 5);
  assert.equal(wide.backupLine.dashed, false);
  assert.equal(wide.primaryLine.thickness, 8);
  assert.equal(wide.primaryLine.dashed, false);
  // A leg with nothing open is a dashed line.
  assert.equal(wide.downDashed, true);
  // The feed's chain of three proxies does not fit: its card runs top to bottom.
  assert.equal(wide.relayOne.x, wide.relayTwo.x);
  assert.ok(wide.relayTwo.y > wide.relayOne.y + wide.relayOne.height);
  // A narrower window narrows the flow, and every card turns top to bottom.
  await page.setViewportSize({ width: 560, height: 2600 });
  const narrow = await settled(false);
  assert.ok(narrow.checkX < narrow.wordsX);
  // Down the card too, each line is as thick as the connections open on
  // it, all of them centred on one line, and their words clear of them.
  assert.equal(narrow.backupLine.thickness, 5);
  assert.equal(narrow.primaryLine.thickness, 8);
  assert.equal(narrow.downDashed, true);
  assert.equal(narrow.backupLine.centre, narrow.primaryLine.centre);
  assert.ok(narrow.backupLine.clear >= 6 && narrow.primaryLine.clear >= 6);
  // And a wider one brings the sideways cards back.
  await page.setViewportSize({ width: 1000, height: 2600 });
  await settled(true);
  assert.equal(errors.length, 0, errors.join("\n"));
  await page.close();
});
test("on touch screens a proxy two routes use has one card, with a row for each route, and the route cards only name it", async () => {
  const page = await browser.newPage({
    viewport: { width: 420, height: 3200 },
  });
  page.setDefaultTimeout(0);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto(
    `${baseUrl}/tests/browser/networking.html?shared&touch&width=400`,
  );
  const section = page.getByTestId("flow-proxies");
  const card = section.getByTestId("flow-proxy-PROXY:2");
  await card.waitFor();
  assert.equal(await page.getByTestId("flow-proxy-PROXY:2").count(), 1);
  // The proxy carries one route and fails the other: it is up, and each row says what it does for its own route.
  const rows = card.getByTestId(/^flow-rung-/);
  assert.equal(await rows.count(), 2);
  assert.match(
    await card.innerText(),
    /Frankfurt · WireGuard\s+Up\s+News backup\s+Active\s+2 · Feed mirror\s+Failing/,
  );
  assert.equal(await card.getByTestId("flow-rung-0-0-ACTIVE").count(), 1);
  assert.equal(await card.getByTestId("flow-rung-0-1-FAILING").count(), 1);
  // Every row belongs to a proxy's card: a route's own card names its proxies and says nothing of them.
  assert.equal(
    await page.getByTestId(/^flow-rung-/).count(),
    await section.getByTestId(/^flow-rung-/).count(),
  );
  const step = page.getByRole("button", { name: "Frankfurt", exact: true });
  assert.equal(await step.count(), 2);
  assert.equal((await step.first().innerText()).includes("WireGuard"), false);
  // A chain's card opens nothing itself; each of its hops opens its own proxy.
  const chain = section.getByTestId("flow-proxy-CHAIN:4>5>6");
  assert.equal(await chain.getByRole("button").count(), 3);
  for (const hop of await chain.getByRole("button").all()) {
    assert.ok((await hop.boundingBox()).height >= 44);
  }
  // What the kill switch holds opens its route.
  await section
    .getByTestId("flow-proxy-KILL_SWITCH")
    .getByRole("button", { name: "Set a route for News archive" })
    .waitFor();
  assert.equal(errors.length, 0, errors.join("\n"));
  await page.close();
});
