// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { print } from "graphql";
import { serverPostingQueries } from "../src/graphql/posting.ts";
import { SERVER_QUERY } from "../src/graphql/queries.ts";
import {
  postingAddsOffered,
  postingShown,
  postingStateFrom,
  uploadsAvailable,
  type UploadPresence,
} from "../src/next/data/posting-shown.ts";
import {
  connectionTestKey,
  EMPTY_LAYER,
  fieldLayer,
  inputsFolder,
  jobInput,
  passwordReady,
  pathName,
  layerInput,
  layerOf,
  postingRemovable,
  postingResumable,
  type PostingSettingsLayer,
} from "../src/next/features/posting/data.ts";

const presence = (
  enabled: boolean,
  jobs: boolean,
  torrentJobs = false,
): UploadPresence => ({
  available: true,
  enabled,
  jobs,
  running: jobs,
  torrentJobs,
  torrentRunning: false,
  revision: 0,
});

test("posting stays hidden until the server has answered", () => {
  for (const answer of [undefined, null]) {
    const state = postingStateFrom(answer);
    assert.equal(state, "unknown");
    assert.equal(postingShown(state), false);
    assert.equal(postingAddsOffered(answer), false);
  }
});

test("posting is hidden when off with no job", () => {
  const answer = presence(false, false);
  const state = postingStateFrom(answer);
  assert.equal(state, "off");
  assert.equal(postingShown(state), false);
  assert.equal(postingAddsOffered(answer), false);
});

test("posting shows when off with a job left, without offering a new one", () => {
  const answer = presence(false, true);
  const state = postingStateFrom(answer);
  assert.equal(state, "on");
  assert.equal(postingShown(state), true);
  assert.equal(postingAddsOffered(answer), false);
});

test("torrent jobs alone show no posting thing", () => {
  const answer = presence(false, false, true);
  assert.equal(postingStateFrom(answer), "off");
  assert.equal(postingShown(postingStateFrom(answer)), false);
  assert.equal(postingStateFrom(presence(false, true, true)), "on");
});

test("posting shows and offers new jobs while on", () => {
  for (const jobs of [false, true]) {
    const answer = presence(true, jobs);
    assert.equal(postingShown(postingStateFrom(answer)), true);
    assert.equal(postingAddsOffered(answer), true);
  }
});

test("a server without uploads says so", () => {
  const none = { ...presence(false, false), available: false };
  assert.equal(uploadsAvailable(undefined), false);
  assert.equal(uploadsAvailable(presence(false, false)), true);
  assert.equal(uploadsAvailable(none), false);
});

test("the server editor asks for no posting field while posting is hidden", () => {
  // The server's own read names nothing of posting.
  assert.doesNotMatch(print(SERVER_QUERY), /posting/i);
  assert.deepEqual(serverPostingQueries(false), []);
  const shown = serverPostingQueries(true).map(print).join("\n");
  assert.match(shown, /postingAllowed/);
  assert.match(shown, /postingRoute/);
});

const layer = (
  fields: Partial<PostingSettingsLayer>,
): PostingSettingsLayer => ({ ...EMPTY_LAYER, ...fields });

test("a field's layer is the job's, then the profile's, then the defaults'", () => {
  const defaults = layer({ from: "d@example.invalid", articleBytes: 700000 });
  const profile = layer({ from: "p@example.invalid" });
  const job = layer({ articleBytes: 500000 });
  assert.equal(fieldLayer("articleBytes", job, profile, defaults), "JOB");
  assert.equal(fieldLayer("from", job, profile, defaults), "PROFILE");
  assert.equal(fieldLayer("from", job, null, defaults), "DEFAULTS");
  assert.equal(fieldLayer("domain", job, profile, defaults), "BUILT_IN");
  // An empty list of groups sets nothing.
  assert.equal(
    fieldLayer("groups", layer({ groups: [] }), null, null),
    "BUILT_IN",
  );
});

test("a layer saved from the web keeps the tunings the form does not show", () => {
  const read = layerOf({
    from: "d@example.invalid",
    checkTries: 4,
    resends: 2,
  });
  assert.deepEqual(layerInput(read), {
    from: "d@example.invalid",
    checkTries: 4,
    resends: 2,
  });
});

test("a job input sends only what the draft sets", () => {
  assert.deepEqual(
    jobInput({
      name: " Holiday ",
      inputs: ["/data/out/a.mkv"],
      profile: null,
      overrides: EMPTY_LAYER,
      servers: null,
    }),
    { name: "Holiday", baseDir: "/data/out", inputs: ["/data/out/a.mkv"] },
  );
  assert.deepEqual(
    jobInput({
      name: "x",
      inputs: ["/d/a"],
      profile: "fast",
      overrides: layer({ check: false }),
      servers: null,
    }),
    {
      name: "x",
      baseDir: "/d",
      inputs: ["/d/a"],
      profile: "fast",
      overrides: { check: false },
    },
  );
});

test("a job's base folder is the folder that holds every input", () => {
  assert.equal(inputsFolder(["/data/out/a.mkv"]), "/data/out");
  assert.equal(inputsFolder(["/data/out/Show"]), "/data/out");
  assert.equal(
    inputsFolder(["/data/out/a/x.mkv", "/data/out/b/y.mkv"]),
    "/data/out",
  );
  assert.equal(inputsFolder(["/a.mkv", "/data/b.mkv"]), "/");
  assert.equal(inputsFolder(["C:\\out\\a.mkv", "C:\\out\\b"]), "C:\\out");
  assert.equal(inputsFolder(["C:\\a.mkv"]), "C:\\");
  assert.equal(pathName("/data/out/Show"), "Show");
  assert.equal(pathName("C:\\out\\a.mkv"), "a.mkv");
});

test("a job input sends its chosen servers, an empty choice included", () => {
  const draft = {
    name: "x",
    inputs: ["/d/a"],
    profile: "fast",
    overrides: EMPTY_LAYER,
  };
  assert.deepEqual(jobInput({ ...draft, servers: [3, 1] }).servers, [3, 1]);
  assert.deepEqual(jobInput({ ...draft, servers: [] }).servers, []);
  assert.equal("servers" in jobInput({ ...draft, servers: null }), false);
});

test("actions follow the service's rules", () => {
  assert.equal(postingResumable("HELD"), true);
  assert.equal(postingResumable("POSTING"), false);
  assert.equal(postingRemovable("POSTING"), false);
  assert.equal(postingRemovable("CHECKING"), false);
  assert.equal(postingRemovable("PAUSED"), true);
  assert.equal(postingRemovable("FAILED"), true);
});

test("a connection test result stands only while the fields it tested hold", () => {
  const server = { host: "news.example", port: 563 };
  const posting = { allowed: true, route: null };
  const byPosting = connectionTestKey(server, posting, true);
  const byDownload = connectionTestKey(server, posting, false);

  // A server field changed: both results go.
  const moved = { ...server, port: 443 };
  assert.notEqual(connectionTestKey(moved, posting, true), byPosting);
  assert.notEqual(connectionTestKey(moved, posting, false), byDownload);

  // A posting field changed: only the test by the posting route goes.
  const off = { ...posting, allowed: false };
  assert.notEqual(connectionTestKey(server, off, true), byPosting);
  assert.equal(connectionTestKey(server, off, false), byDownload);

  // Nothing changed: both stand.
  assert.equal(
    connectionTestKey({ ...server }, { ...posting }, true),
    byPosting,
  );
});

test("a job input sends its archive password only for a 7z job", () => {
  const draft = {
    name: "x",
    inputs: ["/d/a"],
    profile: null,
    overrides: EMPTY_LAYER,
    servers: null,
    password: { generate: false, text: "s3cret pass", inNzb: false },
  };
  assert.deepEqual(jobInput(draft, true), {
    name: "x",
    baseDir: "/d",
    inputs: ["/d/a"],
    archivePassword: "s3cret pass",
    passwordInNzb: false,
  });
  assert.equal("archivePassword" in jobInput(draft), false);
  assert.equal(
    "archivePassword" in jobInput({ ...draft, password: null }, true),
    false,
  );
});

test("a password is ready at 1 to 128 characters, or with none", () => {
  const draft = {
    name: "x",
    inputs: ["/d/a"],
    profile: null,
    overrides: EMPTY_LAYER,
    servers: null,
  };
  const at = (text: string) =>
    passwordReady({
      ...draft,
      password: { generate: false, text, inNzb: true },
    });
  assert.equal(passwordReady(draft), true);
  assert.equal(at(""), false);
  assert.equal(at("a"), true);
  assert.equal(at("é".repeat(128)), true);
  assert.equal(at("x".repeat(129)), false);
});
