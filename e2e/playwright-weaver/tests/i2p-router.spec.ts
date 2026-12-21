// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { createHash, generateKeyPairSync, privateEncrypt, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { expect, graphql, test } from "./helpers";
import { PROXIES_PAGE, saveEditor, savedId } from "./support/dns-page";
import { operationResponse } from "./support/graphql-operations";
import {
  deleteDnsProfile, deleteDnsServerList, deleteProxyProfile,
  plainDnsServers, saveDnsProfile, saveDnsServerList,
} from "./support/network-flow";
import { choose, confirmDialog } from "./support/settings-locators";
import { withTorrentsOn } from "./support/setup/torrent-switch";
import { postingIds, testIds } from "./support/testids";

const I2P_PAGE = "/settings/torrents/i2p";

// A list replaces global trust. Only run against a disposable, unconfigured daemon.
test("built-in I2P binds trust to the reviewed file and saved DNS profile", async ({ cleanPage: page, request }) => {
  test.skip(process.env.E2E_WEAVER_EMPTY_I2P !== "1", "Requires a fresh, isolated Weaver database");
  const key = randomUUID();
  // Secondary evidence: never replace pre-existing bootstrap trust.
  const before = await graphql<{
    i2pRouterSettings: { dnsProfileId: number | null; memoryMib: number; autoMemory: boolean; reachability: string };
    i2pBootstrap: { sources: string[]; signers: unknown[]; su3Sha256: string | null };
  }>(request, "{ i2pRouterSettings { dnsProfileId memoryMib autoMemory reachability } i2pBootstrap { sources su3Sha256 signers { name } } }");
  expect(before.i2pBootstrap).toEqual({ sources: [], signers: [], su3Sha256: null });
  expect(before.i2pRouterSettings.dnsProfileId).toBeNull();
  // Fixture setup: dismiss the unrelated first-run Usenet provider wizard.
  await graphql(request, "mutation { finishFirstRunSetup { pending } }");
  const list = await saveDnsServerList(request, { name: key, servers: plainDnsServers(["127.0.0.1:5353"]) });
  let profileId: number | undefined;
  let proxyId: number | undefined;
  try {
    const profile = await saveDnsProfile(request, {
      name: key, kind: "PROXY_NAME", who: "WEAVER", transit: "EGRESS", trust: "AS_SENT", serverListId: list.id,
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
    proxyId = await saveEditor(page, proxy, "SaveProxyProfile", "saveProxyProfile");

    // Saving a built-in proxy opens the router's own page.
    await expect(page).toHaveURL(new RegExp(I2P_PAGE + "$"));
    const section = (id: string) => page.getByTestId(testIds.section(id));
    const list = section("i2p-list");
    const action = (id: string) => page.getByTestId(testIds.tableAction(id));
    const file = list.getByTestId(field("i2p-list"));
    const accept = action("i2p-accept");
    const empty = list.getByTestId(testIds.tableEmpty("i2p-sources"));
    await expect(empty, "first use has no trusted sources").toBeVisible();
    const review = async (source: string) => {
      const buffer = Buffer.from(JSON.stringify({
        version: 1, sources: [source], names: [],
        signers: [{ name: "fixture", modulusBase64: Buffer.alloc(512, 255).toString("base64") }],
      }));
      const digest = createHash("sha256").update(buffer).digest("hex");
      await file.setInputFiles({ name: "starter.json", mimeType: "application/json", buffer });
      await expect(list.getByTestId(field("i2p-digest")), "digest covers exactly the uploaded bytes").toContainText(digest); // copy-is-claim: the displayed hash identifies the review
      await expect(accept, "a new digest needs fresh consent").toBeDisabled();
      await list.getByTestId(field("i2p-trust")).click();
    };
    await review("https://first.invalid/");
    await expect(accept, "consent alone cannot substitute for a saved DNS profile").toBeDisabled();
    const settings = section("i2p-settings");
    const resources = section("i2p-resources");
    const addresses = section("i2p-addresses");
    await choose(page, settings, field("routerDns"), String(profileId));
    await expect(accept, "an unsaved DNS draft cannot enable bootstrap").toBeDisabled();
    const memory = resources.getByTestId(field("memoryMib"));
    const auto = resources.getByTestId(field("autoMemory"));
    const relay = section("i2p-relay").getByTestId(field("relay"));
    await expect(relay, "a fresh router is client-only").not.toBeChecked();
    await choose(page, addresses, field("reachability"), "FIREWALLED");
    if (before.i2pRouterSettings.autoMemory) {
      await expect(memory, "automatic memory follows the hardware profile").toHaveCount(0);
      await auto.click();
    }
    await expect(memory, "manual editing starts at the current allowance").toHaveValue(String(before.i2pRouterSettings.memoryMib));
    const changed = before.i2pRouterSettings.memoryMib === 128 ? "192" : "128";
    await memory.fill(changed);
    await memory.blur();
    const save = operationResponse(page, "SaveI2pSettings");
    const refreshed = operationResponse(page, "I2pStatus");
    await action("i2p-save").click();
    await save;
    await refreshed;
    await expect(action("i2p-save"), "no changes left to save").toBeDisabled();
    await expect(accept, "the reviewed file can be accepted after saving DNS").toBeEnabled();
    await review("https://second.invalid/");
    const committed = operationResponse(page, "AcceptI2pList");
    await accept.click();
    await committed;
    await expect(action("i2p-sources"), "the accepted list is active").toBeVisible();
    await page.reload();
    await expect(memory, "the shared memory limit survived a reload").toHaveValue(changed);
    await expect(relay, "a firewalled client stays out of transit service").not.toBeChecked();
    await expect(addresses.getByTestId(testIds.selected(field("reachability"), "FIREWALLED")), "the saved reachability policy survived a reload").toBeVisible();
    await expect(settings.getByTestId(testIds.selected(field("routerDns"), String(profileId))), "the DNS binding survived a reload").toBeVisible();
    await memory.fill(String(before.i2pRouterSettings.memoryMib));
    await memory.blur();
    await expect(action("i2p-save"), "a new memory limit can be saved").toBeEnabled();
    await memory.fill(changed);
    await memory.blur();
    await expect(action("i2p-save"), "reverting the edit leaves the running configuration alone").toBeDisabled();
    await auto.click();
    await expect(memory, "resuming automatic memory removes the manual limit").toHaveCount(0);
    const resumed = operationResponse(page, "SaveI2pSettings");
    await action("i2p-save").click();
    await resumed;
    await expect(action("i2p-save"), "automatic mode was saved").toBeDisabled();
    await action("i2p-sources").click();
    await expect(list.getByTestId(testIds.row("i2p-saved-sources", "1")), "the saved list holds source #1").toBeVisible();
    await expect(list.getByTestId(testIds.row("i2p-saved-sources", "2")), "the saved list holds exactly one source").toHaveCount(0);
    await expect(list, "only the confirmed source was saved").toContainText("https://second.invalid/"); // copy-is-claim: stored source URL
    await expect(list).not.toContainText("https://first.invalid/"); // copy-is-claim: superseded source URL
    await action("i2p-revoke").click();
    await confirmDialog(page, "i2p-revoke");
    await expect(empty, "revocation removes bootstrap trust").toBeVisible();
  } finally {
    if (proxyId !== undefined) await deleteProxyProfile(request, proxyId);
    // Restore the empty fixture even if an assertion failed after acceptance.
    await graphql(request, "mutation { replaceI2pBootstrap(input:{sources:[],signers:[]}) }");
    await graphql(request, "mutation($input:I2pRouterSettingsInput!){ saveI2pRouterSettings(input:$input) }",
      { input: { dnsProfileId: before.i2pRouterSettings.dnsProfileId,
        reachability: before.i2pRouterSettings.reachability,
        memoryMib: before.i2pRouterSettings.autoMemory ? null : before.i2pRouterSettings.memoryMib } });
    if (profileId !== undefined) await deleteDnsProfile(request, profileId);
    await deleteDnsServerList(request, list.id);
  }
});

test("a local SU3 replaces proposed HTTPS sources without a DNS profile", async ({ cleanPage: page, request }) => {
  test.skip(process.env.E2E_WEAVER_EMPTY_I2P !== "1", "Requires a fresh, isolated Weaver database");
  // Secondary evidence: do not change an existing trust configuration.
  const before = await graphql(request, "{ i2pRouterSettings { dnsProfileId } i2pBootstrap { sources su3Sha256 signers { name } } }");
  expect(before).toEqual({
    i2pRouterSettings: { dnsProfileId: null },
    i2pBootstrap: { sources: [], su3Sha256: null, signers: [] },
  });
  // Test-only signer and empty ZIP. No router identities or reachable hosts.
  const { publicKey, privateKey } = generateKeyPairSync("rsa", { modulusLength: 4096 });
  const modulusBase64 = Buffer.from(publicKey.export({ format: "jwk" }).n!, "base64url").toString("base64");
  const signer = randomUUID();
  const header = Buffer.alloc(40);
  header.write("I2Psu3");
  header.writeUInt16BE(6, 8);
  header.writeUInt16BE(512, 10);
  header[13] = 16;
  header[15] = signer.length;
  const zip = Buffer.alloc(22);
  zip.writeUInt32BE(0x504b0506);
  header.writeBigUInt64BE(BigInt(zip.length), 16);
  header[27] = 3;
  const version = Buffer.alloc(16);
  version.write(String(Math.floor(Date.now() / 1000)));
  const signed = Buffer.concat([header, version, Buffer.from(signer), zip]);
  // SU3 type 6 signs the raw SHA-512 digest with PKCS#1 v1.5 padding.
  const buffer = Buffer.concat([signed, privateEncrypt(privateKey, createHash("sha512").update(signed).digest())]);
  const digest = createHash("sha256").update(buffer).digest("hex");
  // Fixture setup only.
  await graphql(request, "mutation { finishFirstRunSetup { pending } }");
  const list = page.getByTestId(testIds.section("i2p-list"));
  const action = (id: string) => list.getByTestId(testIds.tableAction(id));
  const accept = action("i2p-accept");
  try {
    // The built-in router row's Edit opens the router's own page.
    await page.goto(PROXIES_PAGE);
    await page.getByTestId(testIds.tableAction("i2p-router")).click();
    await expect(page).toHaveURL(new RegExp(I2P_PAGE + "$"));
    await list.getByTestId(testIds.field("i2p-list")).setInputFiles({
      name: "proposal.json", mimeType: "application/json",
      buffer: Buffer.from(JSON.stringify({
        version: 1, sources: ["https://unused.invalid/"], names: [], signers: [{ name: signer, modulusBase64 }],
      })),
    });
    await expect(list.getByTestId(testIds.row("i2p-proposal-sources", "1")), "the proposal lists source #1").toBeVisible();
    await expect(list.getByTestId(testIds.row("i2p-proposal-sources", "2")), "the proposal lists exactly one source").toHaveCount(0);
    await action("i2p-edit-sources").click();
    await list.getByTestId(testIds.field("i2p-su3")).setInputFiles({
      name: "local.su3", mimeType: "application/octet-stream", buffer,
    });
    await expect(list, "the new review identifies the selected file").toContainText(digest); // copy-is-claim: digest of the upload
    await expect(accept, "upload requires explicit trust").toBeDisabled();
    await list.getByTestId(testIds.field("i2p-trust")).click();
    const committed = operationResponse(page, "AcceptI2pList");
    await accept.click();
    await committed;
    await expect(action("i2p-sources"), "the upload was accepted").toBeVisible();
    await page.reload();
    await action("i2p-sources").click();
    await expect(list, "the same upload survived a reload").toContainText(digest); // copy-is-claim: digest of the saved file
    await expect(list).not.toContainText("https://unused.invalid/"); // copy-is-claim: the HTTPS proposal was replaced
    await action("i2p-revoke").click();
    await confirmDialog(page, "i2p-revoke");
    await expect(list.getByTestId(testIds.tableEmpty("i2p-sources")), "the local trust was removed").toBeVisible();
  } finally {
    await graphql(request, "mutation { replaceI2pBootstrap(input:{sources:[],signers:[]}) }");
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
    'mutation($name:String!) {saveProxyProfile(input:{name:$name,kind:I2P,enabled:true,host:"",port:0,i2pMode:BUILT_IN}){id}}',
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
