// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import type { Page } from "@playwright/test";
import { expect, graphql, test } from "./helpers";
import { PROXIES_PAGE, savedId } from "./support/dns-page";
import { isOperation, operationResponse } from "./support/graphql-operations";
import {
  deleteDnsProfile, deleteDnsServerList, deleteProxyProfile,
  plainDnsServers, saveDnsProfile, saveDnsServerList,
} from "./support/network-flow";
import { choose, confirmDialog } from "./support/settings-locators";
import { withTorrentsOn } from "./support/setup/torrent-switch";
import { networkIds, postingIds, testIds } from "./support/testids";

const I2P_PAGE = "/settings/torrents/i2p";

interface ListState {
  i2pStarterList: { autoUpdate: boolean; builtInDisabled: boolean; ownList: boolean; builtInRelease: number };
}
const LIST_STATE = "{ i2pStarterList { autoUpdate builtInDisabled ownList builtInRelease } }";
const SAVE_LIST_SETTINGS = "mutation($input:I2pListSettingsInput!){ saveI2pListSettings(input:$input) }";

/** Commit one edit on the I2P page, which writes that edit alone, and wait until the router has applied it. */
async function commitEdit(page: Page, input: Record<string, unknown>, commit: () => Promise<unknown>) {
  const save = operationResponse(page, "SaveI2pSettings");
  await commit();
  const response = await save;
  expect((response.request().postDataJSON() as { variables: unknown }).variables, "only the edit is sent").toEqual({ input });
  const answer = await response.json() as { errors?: unknown };
  expect(answer.errors, "the edit was saved").toBeUndefined();
  // Only a status asked for after the answer tells whether that change is applied.
  for (let pending = true; pending;) {
    const read = await page.waitForRequest((request) => isOperation(request, "I2pStatus"));
    const status = await (await read.response())?.json() as { data?: { i2pRouterStatus?: { changePending: boolean } } } | undefined;
    pending = status?.data?.i2pRouterStatus?.changePending ?? true;
  }
}

// The list belongs to the whole instance. Only run against a disposable, unconfigured daemon.
test("the built-in I2P list is in use at first and survives the router's settings", async ({ cleanPage: page, request }) => {
  test.skip(process.env.E2E_WEAVER_EMPTY_I2P !== "1", "Requires a fresh, isolated Weaver database");
  const key = randomUUID();
  // Secondary evidence: never change a list the operator set up.
  const before = await graphql<ListState & {
    i2pRouterSettings: { dnsProfileId: number | null; memoryMib: number; autoMemory: boolean; reachability: string };
  }>(request, `{ i2pRouterSettings { dnsProfileId memoryMib autoMemory reachability } ${LIST_STATE.slice(1, -1)} }`);
  expect(before.i2pStarterList).toMatchObject({ autoUpdate: false, builtInDisabled: false, ownList: false });
  expect(before.i2pRouterSettings.dnsProfileId).toBeNull();
  // Fixture setup: dismiss the unrelated first-run Usenet provider wizard.
  await graphql(request, "mutation { finishFirstRunSetup { pending } }");
  const servers = await saveDnsServerList(request, { name: key, servers: plainDnsServers(["127.0.0.1:5353"]) });
  let profileId: number | undefined;
  let proxyId: number | undefined;
  try {
    const profile = await saveDnsProfile(request, {
      name: key, kind: "PROXY_NAME", who: "WEAVER", transit: "EGRESS", trust: "AS_SENT", serverListId: servers.id,
    });
    profileId = profile.id;
    await page.goto(PROXIES_PAGE);
    await page.getByTestId(testIds.tableAdd("proxies")).click();
    const proxy = page.getByTestId(testIds.dialog("proxy"));
    const field = testIds.field;
    await choose(page, proxy, field("kind"), "I2P");
    await proxy.getByTestId(field("name")).fill(key);
    await choose(page, proxy, field("i2pMode"), "BUILT_IN");
    await expect(proxy.getByTestId(field("host")), "a built-in proxy has no SAM host").toHaveCount(0);
    await choose(page, proxy, field("proxyDnsProfile"), String(profileId));
    await proxy.getByTestId(testIds.editorSave).click();
    // The first enable asks for a route and a DNS profile, and offers neither beforehand.
    const first = page.getByTestId(testIds.dialog("i2p-first-enable"));
    const turnOn = first.getByTestId(testIds.confirmAccept);
    await expect(turnOn, "nothing is chosen beforehand").toBeDisabled();
    await choose(page, first, networkIds.routeLegEgress(0), "0");
    await choose(page, first, field("i2p-first-hop"), "direct");
    await expect(turnOn, "a route alone does not turn the router on").toBeDisabled();
    await choose(page, first, field("i2p-first-dns"), String(profileId));
    const enabled = operationResponse(page, "SaveProxyProfile");
    await turnOn.click();
    proxyId = await savedId(await enabled, "saveProxyProfile");
    await expect(first, "the confirmed save closed the question").toBeHidden();

    // Saving a built-in proxy opens the router's own page.
    await expect(page).toHaveURL(new RegExp(I2P_PAGE + "$"));
    const section = (id: string) => page.getByTestId(testIds.section(id));
    const list = section("i2p-list");
    await expect(list.getByTestId(field("i2p-built-in-release")), "the release Weaver was built with is told")
      .toContainText(`v${before.i2pStarterList.builtInRelease}`); // copy-is-claim: the release number in use
    await expect(list.getByTestId(field("i2p-enable-built-in")), "the built-in list is on at first").toBeChecked();
    await expect(list.getByTestId(testIds.tableEmpty("i2p-sources")), "sources need no action").toHaveCount(0);
    const settings = section("i2p-settings");
    const resources = section("i2p-resources");
    const addresses = section("i2p-addresses");
    await expect(settings.getByTestId(testIds.selected(field("routerDns"), String(profileId))), "the router has the DNS profile confirmed").toBeVisible();
    const memory = resources.getByTestId(field("memoryMib"));
    const relay = section("i2p-relay").getByTestId(field("relay"));
    await expect(relay, "a fresh router is client-only").not.toBeChecked();
    await commitEdit(page, { reachability: "FIREWALLED" }, () => choose(page, addresses, field("reachability"), "FIREWALLED"));
    if (before.i2pRouterSettings.autoMemory) {
      await expect(memory, "automatic memory is an empty field").toHaveValue("");
      await expect(memory, "automatic memory shows what the hardware profile gives").toHaveAttribute("placeholder", String(before.i2pRouterSettings.memoryMib));
    } else {
      await expect(memory, "a manual limit shows as saved").toHaveValue(String(before.i2pRouterSettings.memoryMib));
    }
    const changed = before.i2pRouterSettings.memoryMib === 128 ? "192" : "128";
    await commitEdit(page, { memoryMib: Number(changed) }, async () => {
      await memory.fill(changed);
      await memory.blur();
    });
    await page.reload();
    await expect(memory, "the shared memory limit survived a reload").toHaveValue(changed);
    await expect(relay, "a firewalled client stays out of transit service").not.toBeChecked();
    await expect(addresses.getByTestId(testIds.selected(field("reachability"), "FIREWALLED")), "the saved reachability policy survived a reload").toBeVisible();
    await expect(settings.getByTestId(testIds.selected(field("routerDns"), String(profileId))), "the DNS binding survived a reload").toBeVisible();
    await commitEdit(page, { memoryMib: null }, async () => {
      await memory.fill("");
      await memory.blur();
    });
    await page.reload();
    await expect(memory, "an emptied field is automatic memory again").toHaveValue("");
    await expect(list.getByTestId(field("i2p-enable-built-in")), "the built-in list is still in use").toBeChecked();
  } finally {
    if (proxyId !== undefined) await deleteProxyProfile(request, proxyId);
    await graphql(request, "mutation($input:I2pRouterSettingsInput!){ saveI2pRouterSettings(input:$input) }",
      { input: { dnsProfileId: before.i2pRouterSettings.dnsProfileId,
        reachability: before.i2pRouterSettings.reachability,
        memoryMib: before.i2pRouterSettings.autoMemory ? null : before.i2pRouterSettings.memoryMib } });
    if (profileId !== undefined) await deleteDnsProfile(request, profileId);
    await deleteDnsServerList(request, servers.id);
  }
});

test("with the built-in I2P list off only the operator's file is in use", async ({ cleanPage: page, request }) => {
  test.skip(process.env.E2E_WEAVER_EMPTY_I2P !== "1", "Requires a fresh, isolated Weaver database");
  // Secondary evidence: never change a list the operator set up.
  const before = await graphql<ListState>(request, LIST_STATE);
  expect(before.i2pStarterList).toMatchObject({ autoUpdate: false, builtInDisabled: false, ownList: false });
  const signer = randomUUID();
  const own = `https://${randomUUID()}.invalid/`;
  // Fixture setup only.
  await graphql(request, "mutation { finishFirstRunSetup { pending } }");
  const list = page.getByTestId(testIds.section("i2p-list"));
  const builtIn = list.getByTestId(testIds.field("i2p-enable-built-in"));
  const removeOwn = list.getByTestId(testIds.tableAction("i2p-own-list-remove"));
  const inUse = async () => (await graphql<{
    i2pStarterList: { sources: { location: string | null }[]; signers: { name: string }[] };
  }>(request, "{ i2pStarterList { sources { location } signers { name } } }")).i2pStarterList;
  const empty = list.getByTestId(testIds.tableEmpty("i2p-sources"));
  try {
    // The built-in router row's Edit opens the router's own page.
    await page.goto(PROXIES_PAGE);
    await page.getByTestId(testIds.tableAction("i2p-router")).click();
    await expect(page).toHaveURL(new RegExp(I2P_PAGE + "$"));
    await list.getByTestId(testIds.field("i2p-own-list")).setInputFiles({
      name: "own.json", mimeType: "application/json",
      buffer: Buffer.from(JSON.stringify({
        version: 1, sources: [own], names: [],
        signers: [{ name: signer, modulusBase64: Buffer.alloc(512, 255).toString("base64") }],
      })),
    });
    await expect(removeOwn, "the operator's file is in use").toBeVisible();
    // Secondary evidence: the page does not list the sources.
    const both = await inUse();
    expect(both.sources[0].location, "the operator's source is asked first").toBe(own);
    expect(both.sources.length, "the file adds to the built-in list").toBeGreaterThan(1);
    await builtIn.click();
    await expect(builtIn, "the built-in list is off").not.toBeChecked();
    await page.reload();
    await expect(builtIn, "the choice survived a reload").not.toBeChecked();
    await expect(removeOwn, "the operator's file survived a reload").toBeVisible();
    expect(await inUse(), "only the operator's file is in use").toEqual({
      sources: [{ location: own }], signers: [{ name: signer }],
    });
    await removeOwn.click();
    await confirmDialog(page, "i2p-own-list-remove");
    await expect(empty, "nothing is configured without either list").toBeVisible();
    await builtIn.click();
    await expect(builtIn, "the built-in list is on again").toBeChecked();
    await expect(empty, "the built-in list is back in use").toHaveCount(0);
  } finally {
    await graphql(request, "mutation { removeI2pOwnList }");
    await graphql(request, SAVE_LIST_SETTINGS, { input: { builtInDisabled: false } });
  }
});

test("I2P torrent creation keeps only selected local and base32 trackers in the downloaded file", async ({ cleanPage: page, request }) => {
  const source = process.env.E2E_WEAVER_I2P_SOURCE;
  test.skip(!source || process.env.E2E_WEAVER_EMPTY_I2P !== "1", "Requires an isolated daemon and a small local upload fixture");
  const key = randomUUID();
  const name = key + ".i2p";
  const address = Buffer.alloc(391, 7);
  address.set([5, 0, 4, 0, 7, 0, 0], 384);
  // Fixture setup only. The browser chooses the destination and creates the torrent.
  await graphql(request, "mutation { finishFirstRunSetup { pending } }");
  const created = await graphql<{ saveProxyProfile: { id: number } }>(request,
    'mutation($name:String!) {saveProxyProfile(input:{name:$name,kind:I2P,enabled:true,host:"",port:0,i2pMode:BUILT_IN},i2pFirstEnable:{egressId:0,proxyIds:[],dnsProfileId:0}){id}}',
    { name: key });
  let job: number | undefined;
  try {
    await graphql(request, "mutation($input:I2pNameInput!) { setI2pName(input:$input) }",
      { input: { name, addressBase64: address.toString("base64").replaceAll("+", "-").replaceAll("/", "~") } });
    await withTorrentsOn(request, async () => {
      await page.goto("/upload");
      await page.getByTestId(postingIds.emptyAdd("torrent")).click();
      const field = (id: string) => page.getByTestId(testIds.field(id));
      const trackers = field("torrent-trackers");
      const start = page.getByTestId(postingIds.start);
      await expect(field("torrent-source-path"), "the new torrent form opened").toBeVisible();
      await page.reload();
      await expect(field("torrent-source-path"), "reloading waits for the caller scope").toBeVisible();
      await field("torrent-source-path").fill(source!);
      await field("torrent-start-seeding").click();
      await expect(field("torrent-start-seeding"), "creation must leave the fixture unseeded").toHaveAttribute("aria-checked", "false");
      await trackers.fill("https://excluded.invalid/announce");
      await field("torrent-web-seeds").fill("https://excluded.invalid/data");
      await field("torrent-i2p").click();
      await expect(field("torrent-web-seeds")).toHaveCount(0);
      await expect(trackers).toHaveValue("");
      await expect(start, "I2P requires a tracker").toBeDisabled();
      await trackers.fill("https://excluded.invalid/announce");
      await expect(start, "an Internet tracker cannot enter an I2P torrent").toBeDisabled();
      const b32 = "http://" + "a".repeat(52) + ".b32.i2p/announce";
      const named = "http://" + name + "/announce";
      await trackers.fill(b32);
      await page.getByTestId(testIds.row("i2p-trackers", name)).click();
      await expect(trackers).toHaveValue(b32 + "\n\n" + named);
      const started = operationResponse(page, "CreateTorrentJob");
      await start.click();
      job = await savedId(await started, "createTorrentJob");
      await expect(page).toHaveURL(new RegExp("/upload\\?job=" + job + "$"));
      await expect(page.getByTestId(postingIds.jobStatus("CREATED")), "the torrent file is ready").toBeVisible();
      const downloading = page.waitForEvent("download");
      await page.getByTestId(testIds.tableAction("torrent-download")).click();
      const wire = await readFile(await (await downloading).path());
      expect(wire.includes(Buffer.from(b32)), "base32 tracker in the torrent").toBe(true);
      expect(wire.includes(Buffer.from(named)), "named tracker in the torrent").toBe(true);
      expect(wire.includes(Buffer.from("excluded.invalid")), "neither the old tracker nor the web seed survived").toBe(false);
    });
  } finally {
    if (job !== undefined) await graphql(request, "mutation($id:Int!){ removeUploadJob(id:$id){id} }", { id: job });
    await graphql(request, "mutation($name:String!){removeI2pName(name:$name)}", { name });
    await deleteProxyProfile(request, created.saveProxyProfile.id);
  }
});
