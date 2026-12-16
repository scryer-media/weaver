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
  postingView,
  uploadsAvailable,
  uploadStateFrom,
  type UploadPresence,
} from "../src/next/data/posting-shown.ts";
import type { TorrentPresence } from "../src/next/data/torrents-shown.ts";
import {
  connectionTestKey,
  EMPTY_LAYER,
  fieldLayer,
  jobInput,
  layerInput,
  layerOf,
  needsFirstRun,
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
    assert.equal(postingView(state, "on", "off", "pending"), "pending");
  }
});

test("posting is hidden when off with no job", () => {
  const answer = presence(false, false);
  const state = postingStateFrom(answer);
  assert.equal(state, "off");
  assert.equal(postingShown(state), false);
  assert.equal(postingAddsOffered(answer), false);
  assert.equal(postingView(state, "on", "off", "pending"), "off");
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

const torrents = (enabled: boolean): TorrentPresence => ({
  available: true,
  enabled,
  jobs: false,
  running: false,
  windingDown: false,
  windDown: null,
});

test("the Upload section shows while posting or torrents are on, or a job is left", () => {
  assert.equal(uploadStateFrom(undefined, torrents(true)), "unknown");
  assert.equal(uploadStateFrom(presence(true, false), undefined), "unknown");
  assert.equal(uploadStateFrom(presence(false, false), torrents(false)), "off");
  assert.equal(uploadStateFrom(presence(false, false), torrents(true)), "on");
  assert.equal(uploadStateFrom(presence(true, false), torrents(false)), "on");
  assert.equal(uploadStateFrom(presence(false, true), torrents(false)), "on");
  // A torrent job left shows it while posting and torrents are off.
  assert.equal(
    uploadStateFrom(presence(false, false, true), torrents(false)),
    "on",
  );
  // A server without torrents makes none, whatever its settings say.
  assert.equal(
    uploadStateFrom(presence(false, false), {
      ...torrents(true),
      available: false,
    }),
    "off",
  );
});

test("a server without uploads offers none, and shows the section only for a job left", () => {
  const none = { ...presence(false, false), available: false };
  assert.equal(uploadsAvailable(undefined), false);
  assert.equal(uploadsAvailable(presence(false, false)), true);
  assert.equal(uploadsAvailable(none), false);
  // Torrents are on there, and still none is made.
  assert.equal(uploadStateFrom(none, torrents(true)), "off");
  assert.equal(
    uploadStateFrom({ ...none, torrentJobs: true }, torrents(true)),
    "on",
  );
  assert.equal(uploadStateFrom({ ...none, jobs: true }, torrents(true)), "on");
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

test("the first run asks while no layer gives both groups and a From", () => {
  assert.equal(needsFirstRun(null, []), true);
  assert.equal(
    needsFirstRun(layer({ groups: ["alt.binaries.test"] }), [
      layer({ from: "p@example.invalid" }),
    ]),
    true,
  );
  assert.equal(
    needsFirstRun(null, [
      layer({ groups: ["alt.binaries.test"], from: "p@example.invalid" }),
    ]),
    false,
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
      baseDir: "/data/out ",
      inputs: ["a.mkv"],
      profile: null,
      overrides: EMPTY_LAYER,
      servers: null,
    }),
    { name: "Holiday", baseDir: "/data/out", inputs: ["a.mkv"] },
  );
  assert.deepEqual(
    jobInput({
      name: "x",
      baseDir: "/d",
      inputs: ["a"],
      profile: "fast",
      overrides: layer({ check: false }),
      servers: null,
    }),
    {
      name: "x",
      baseDir: "/d",
      inputs: ["a"],
      profile: "fast",
      overrides: { check: false },
    },
  );
});

test("a job input sends its chosen servers, an empty choice included", () => {
  const draft = {
    name: "x",
    baseDir: "/d",
    inputs: ["a"],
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
