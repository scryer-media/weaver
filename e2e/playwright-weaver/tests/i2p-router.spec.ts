// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { createHash, randomUUID } from "node:crypto";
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

// A list replaces global trust. Only run against a disposable, unconfigured daemon.
test("built-in I2P binds trust to the reviewed file and saved DNS profile", async ({ cleanPage: page, request }) => {
  test.skip(process.env.E2E_WEAVER_EMPTY_I2P !== "1", "Requires a fresh, isolated Weaver database");
  const key = randomUUID();
  // Secondary evidence: never replace pre-existing bootstrap trust.
  const before = await graphql<{
    i2pRouterSettings: { dnsProfileId: number | null; memoryMib: number };
    i2pBootstrap: { sources: string[]; signers: unknown[] };
  }>(request, "{ i2pRouterSettings { dnsProfileId memoryMib } i2pBootstrap { sources signers { name } } }");
  expect(before.i2pBootstrap).toEqual({ sources: [], signers: [] });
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

    const router = page.getByTestId(testIds.dialog("i2p-router"));
    const action = (id: string) => router.getByTestId(testIds.tableAction(id));
    const file = router.getByTestId(field("i2p-list"));
    const accept = action("i2p-accept");
    const empty = router.getByTestId(testIds.tableEmpty("i2p-sources"));
    await expect(empty, "first use has no trusted sources").toBeVisible();
    const review = async (source: string) => {
      const buffer = Buffer.from(JSON.stringify({
        version: 1, sources: [source], names: [],
        signers: [{ name: "fixture", modulusBase64: Buffer.alloc(512, 255).toString("base64") }],
      }));
      const digest = createHash("sha256").update(buffer).digest("hex");
      await file.setInputFiles({ name: "starter.json", mimeType: "application/json", buffer });
      await expect(router.getByTestId(field("i2p-digest")), "digest covers exactly the uploaded bytes").toContainText(digest); // copy-is-claim: the displayed hash identifies the review
      await expect(accept, "a new digest needs fresh consent").toBeDisabled();
      await router.getByTestId(field("i2p-trust")).click();
    };
    await review("https://first.invalid/");
    await expect(accept, "consent alone cannot substitute for a saved DNS profile").toBeDisabled();
    await choose(page, router, field("routerDns"), String(profileId));
    await expect(accept, "an unsaved DNS draft cannot enable bootstrap").toBeDisabled();
    await action("i2p-limits").click();
    const memory = router.getByTestId(field("memoryMib"));
    const changed = before.i2pRouterSettings.memoryMib === 128 ? "192" : "128";
    await memory.fill(changed);
    await memory.blur();
    const save = operationResponse(page, "SaveI2pSettings");
    await action("i2p-save").click();
    await save;
    await expect(accept, "the reviewed file can be accepted after saving DNS").toBeEnabled();
    await review("https://second.invalid/");
    const committed = operationResponse(page, "AcceptI2pList");
    await accept.click();
    await committed;
    await expect(action("i2p-sources"), "the accepted list is active").toBeVisible();
    await page.reload();
    await page.getByTestId(testIds.tableAction("i2p-router")).click();
    await action("i2p-limits").click();
    await expect(memory, "the shared memory limit survived a reload").toHaveValue(changed);
    await action("i2p-sources").click();
    await expect(router, "only the confirmed source was saved").toContainText("https://second.invalid/"); // copy-is-claim: stored source URL
    await expect(router).not.toContainText("https://first.invalid/"); // copy-is-claim: superseded source URL
    await action("i2p-revoke").click();
    await confirmDialog(page, "i2p-revoke");
    await expect(empty, "revocation removes bootstrap trust").toBeVisible();
  } finally {
    if (proxyId !== undefined) await deleteProxyProfile(request, proxyId);
    // Restore the empty fixture even if an assertion failed after acceptance.
    await graphql(request, "mutation { replaceI2pBootstrap(input:{sources:[],signers:[]}) }");
    await graphql(request, "mutation($input:I2pRouterSettingsInput!){ saveI2pRouterSettings(input:$input) }",
      { input: before.i2pRouterSettings });
    if (profileId !== undefined) await deleteDnsProfile(request, profileId);
    await deleteDnsServerList(request, list.id);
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
