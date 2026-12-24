// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import {
  foundHost,
  hostSharesInput,
  jobFailureText,
  NEW_SMB_SHARE,
  outcomeKey,
  pickedShare,
  serverName,
  sendFailureKey,
  shareDestInput,
  shareDestText,
  shareLocation,
  sharePlace,
  signInNeeds,
  smbShareForm,
  smbShareInput,
  type ShareSendFailureCode,
  type SmbSearchOutcome,
  type SmbShare,
  type SmbShareOutcome,
} from "../src/lib/smb-shares.ts";
import { refusalMessage } from "../src/lib/refusal.ts";
import { nextEn } from "../src/next/i18n/en.ts";
import { englishTranslate } from "./english-translate.ts";

const SAVED: SmbShare = {
  id: 4,
  name: "Tower",
  host: "tower.lan",
  port: 445,
  share: "media",
  username: "weaver",
  domain: "",
  hasPassword: true,
  requireEncryption: false,
  verifyUploads: true,
};

test("a job's place on a share reads as a file manager takes it", () => {
  assert.equal(
    shareLocation({ host: "tower.lan", share: "media", path: "tv/Show.S01" }),
    "\\\\tower.lan\\media\\tv\\Show.S01",
  );
  assert.equal(
    shareLocation({ host: "tower.lan", share: "media", path: "" }),
    "\\\\tower.lan\\media",
  );
});

test("a save sends a password only when one was typed", () => {
  const form = smbShareForm(SAVED);
  assert.equal(form.password, "");
  assert.equal("password" in smbShareInput(form), false);
  assert.equal(
    smbShareInput({ ...form, password: " typed " }).password,
    " typed ",
  );
  assert.equal(smbShareInput({ ...form, host: " tower " }).host, "tower");
});

test("a saved share's own server is asked by its id, with its saved password", () => {
  assert.deepEqual(hostSharesInput(smbShareForm(SAVED), SAVED), { shareId: 4 });
});

test("the saved password goes to no other server or account", () => {
  const form = smbShareForm(SAVED);
  for (const changed of [
    { host: "other.lan" },
    { port: 1445 },
    { username: "someone" },
    { domain: "HOME" },
  ]) {
    assert.equal(hostSharesInput({ ...form, ...changed }, SAVED), null);
  }
  assert.deepEqual(
    hostSharesInput({ ...form, host: "other.lan", password: "typed" }, SAVED),
    {
      host: "other.lan",
      port: 445,
      username: "weaver",
      domain: "",
      password: "typed",
    },
  );
});

test("a server is asked only once there is an account to ask with, and not where encryption is required", () => {
  assert.equal(hostSharesInput(NEW_SMB_SHARE, null), null);
  const typed = {
    ...NEW_SMB_SHARE,
    host: "tower",
    username: "weaver",
    password: "typed",
  };
  assert.notEqual(hostSharesInput(typed, null), null);
  assert.equal(
    hostSharesInput({ ...typed, requireEncryption: true }, null),
    null,
  );
});

test("a found server is saved under its IPv4 address, else what it has", () => {
  const found = {
    id: 1,
    port: 445,
    name: "tower",
    workgroup: null,
    domain: null,
    via: ["MDNS" as const],
  };
  assert.equal(
    foundHost({ ...found, addresses: ["fe80::1", "192.0.2.4"] }),
    "192.0.2.4",
  );
  assert.equal(foundHost({ ...found, addresses: ["fe80::1"] }), "fe80::1");
  assert.equal(foundHost({ ...found, addresses: [] }), "tower");
});

test("a category's destination is cleared by choosing no share", () => {
  assert.equal(shareDestInput("", "tv"), null);
  assert.deepEqual(shareDestInput("4", " tv "), { shareId: 4, folder: "tv" });
  assert.equal(
    shareDestText({ shareId: 4, folder: "tv" }, [SAVED]),
    "Tower/tv",
  );
  assert.equal(shareDestText({ shareId: 4, folder: "" }, [SAVED]), "Tower");
  assert.equal(shareDestText({ shareId: 9, folder: "tv" }, [SAVED]), "#9/tv");
});

const schema = readFileSync(
  new URL("../../../api/graphql/schema.graphql", import.meta.url),
  "utf8",
);

const values = (name: string) => {
  const body = schema.split(`enum ${name} {`)[1]?.split("\n}")[0];
  assert.ok(body, `${name} is in the schema`);
  return [...body.matchAll(/^\t([A-Z_]+)$/gm)].map((match) => match[1]!);
};

test("every outcome the API answers has a sentence", () => {
  for (const outcome of [
    ...values("SmbShareTestOutcome"),
    ...values("SmbServerSearchOutcome"),
  ]) {
    const key = outcomeKey(outcome as SmbShareOutcome | SmbSearchOutcome);
    assert.ok(nextEn[key], key);
  }
});

test("a refused session and required encryption are told apart from the rest", () => {
  const told = (outcome: SmbShareOutcome) => nextEn[outcomeKey(outcome)];
  assert.equal(told("SESSION_REFUSED"), "The server refused the session");
  assert.equal(
    told("ENCRYPTION_REQUIRED"),
    "The server requires encryption, which needs an account",
  );
});

test("every cause of a failed send has a sentence", () => {
  const codes = values("ShareSendFailureCode") as ShareSendFailureCode[];
  assert.ok(codes.length > 0);
  for (const code of codes) {
    const key = sendFailureKey(code);
    assert.ok(nextEn[key], `${code}: ${key}`);
  }
});

test("a failed job says its cause, and the server's text when it has none", () => {
  const error = "could not send the files to the share: the server said so";
  assert.equal(
    jobFailureText(englishTranslate, {
      error,
      failure: { code: "ACCESS_DENIED", file: null },
    }),
    "The account may not use the share",
  );
  assert.equal(
    jobFailureText(englishTranslate, {
      error,
      failure: { code: "VERIFY_FAILED", file: "season/one.mkv" },
    }),
    "The file on the share differs from the job's: season/one.mkv",
  );
  assert.equal(
    jobFailureText(englishTranslate, { error, failure: null }),
    error,
  );
  assert.equal(jobFailureText(englishTranslate, { error }), error);
  assert.equal(jobFailureText(englishTranslate, { error: null }), null);
  assert.equal(
    jobFailureText(englishTranslate, {
      error,
      failure: { code: "LATER" as ShareSendFailureCode, file: null },
    }),
    error,
  );
});

test("a share in use says which category sends to it", () => {
  const message = "the server's own words";
  assert.equal(
    refusalMessage(englishTranslate, {
      message,
      graphQLErrors: [
        {
          message,
          extensions: {
            code: "SMB_SHARE_IN_USE",
            params: { category: "tv" },
          },
        },
      ],
    }),
    "The category tv sends its jobs to this share.",
  );
});

test("a server keeps the name it was found under until another host is typed", () => {
  const found = {
    id: 1,
    addresses: ["192.0.2.20"],
    port: 445,
    name: "NAS",
    workgroup: null,
    domain: null,
    via: [],
  };
  assert.equal(serverName("192.0.2.20", found), "NAS");
  assert.equal(serverName(" 192.0.2.20 ", found), "NAS");
  assert.equal(serverName("192.0.2.21", found), "192.0.2.21");
  assert.equal(
    serverName("192.0.2.20", { ...found, name: null }),
    "192.0.2.20",
  );
  assert.equal(serverName("nas.lan", null), "nas.lan");
});

test("a picked share is named after its server, encrypted and verified", () => {
  assert.deepEqual(pickedShare("NAS", "media"), {
    name: "NAS media",
    share: "media",
    requireEncryption: true,
    verifyUploads: true,
  });
  assert.equal(sharePlace(SAVED), "tower.lan · media");
});

test("a sign-in asks for its first missing field, in the order they are filled", () => {
  const form = { ...NEW_SMB_SHARE, host: "", username: "", password: "" };
  assert.equal(signInNeeds(form), "host");
  assert.equal(signInNeeds({ ...form, host: "nas" }), "username");
  assert.equal(
    signInNeeds({ ...form, host: "nas", username: "media" }),
    "password",
  );
  assert.equal(
    signInNeeds({ ...form, host: "nas", username: "media", password: "typed" }),
    null,
  );
});
