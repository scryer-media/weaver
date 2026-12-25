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
  parseSmbAddress,
  pickedShare,
  serverName,
  sendFailureKey,
  sentFile,
  shareDestInput,
  shareDestText,
  shareLocation,
  sharePlace,
  signInNeeds,
  smbAddress,
  smbShareForm,
  smbShareInput,
  testResultText,
  type OutputShare,
  type ShareSendFailureCode,
  type SmbAddressProblem,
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

const PLACE: OutputShare = {
  host: "tower.lan",
  port: 445,
  share: "media",
  path: "",
};

test("a job's place on a share reads as a file manager takes it", () => {
  assert.equal(
    shareLocation({ ...PLACE, path: "tv/Show.S01" }),
    "\\\\tower.lan\\media\\tv\\Show.S01",
  );
  assert.equal(shareLocation(PLACE), "\\\\tower.lan\\media");
});

test("the place names the port only where it is not the usual one", () => {
  for (const [host, port, place] of [
    ["tower.lan", 445, "\\\\tower.lan\\media"],
    ["tower.lan", null, "\\\\tower.lan\\media"],
    ["tower.lan", 1445, "\\\\tower.lan:1445\\media"],
    ["fd00::7", 1445, "\\\\[fd00::7]:1445\\media"],
  ] as const) {
    assert.equal(shareLocation({ ...PLACE, host, port }), place);
  }
});

test("a sent file is named by its folders and placed on the share", () => {
  const share = { ...PLACE, port: 1445, path: "tv/Show" };
  const folder = "//tower.lan:1445/media/tv/Show";
  assert.deepEqual(
    sentFile(share, folder, {
      name: "notes.txt",
      path: `${folder}/extras/notes.txt`,
      sizeBytes: 5,
    }),
    {
      name: "extras/notes.txt",
      path: "\\\\tower.lan:1445\\media\\tv\\Show\\extras\\notes.txt",
      sizeBytes: 5,
    },
  );
  const elsewhere = { name: "a.mkv", path: "/complete/Show/a.mkv" };
  assert.equal(sentFile(share, folder, elsewhere), elsewhere);
});

test("a refused test says which folder, and nothing for the share's root", () => {
  const text = (outcome: SmbShareOutcome, folder: string | null) =>
    testResultText(englishTranslate, { outcome, folder });
  const refused = nextEn["next.shares.outcome.WRITE_REFUSED"];
  assert.equal(text("WRITE_REFUSED", "library/tv"), `${refused}: library/tv`);
  assert.equal(text("WRITE_REFUSED", ""), refused);
  assert.equal(
    text("SIGN_IN_REFUSED", null),
    nextEn["next.shares.outcome.SIGN_IN_REFUSED"],
  );
});

test("a save sends a password only when one was typed", () => {
  const form = smbShareForm(SAVED);
  assert.equal(form.password, "");
  const at = { host: "tower", port: 1445 };
  assert.equal("password" in smbShareInput(form, at), false);
  assert.equal(
    smbShareInput({ ...form, password: " typed " }, at).password,
    " typed ",
  );
  const input = smbShareInput(form, at);
  assert.equal(input.host, "tower");
  assert.equal(input.port, 1445);
  assert.equal("address" in input, false);
});

test("a saved share's own server is asked by its id, with its saved password", () => {
  assert.deepEqual(hostSharesInput(smbShareForm(SAVED), SAVED), { shareId: 4 });
});

test("the saved password goes to no other server or account", () => {
  const form = smbShareForm(SAVED);
  for (const changed of [
    { address: "other.lan" },
    { address: "tower.lan:1445" },
    { username: "someone" },
    { domain: "HOME" },
  ]) {
    assert.equal(hostSharesInput({ ...form, ...changed }, SAVED), null);
  }
  assert.deepEqual(
    hostSharesInput(
      { ...form, address: "other.lan:1445", password: "typed" },
      SAVED,
    ),
    {
      host: "other.lan",
      port: 1445,
      username: "weaver",
      domain: "",
      password: "typed",
    },
  );
});

test("a server is asked only once there is an account to ask with, and not for a saved share that requires encryption", () => {
  assert.equal(hostSharesInput(NEW_SMB_SHARE, null), null);
  const typed = {
    ...NEW_SMB_SHARE,
    address: "tower",
    username: "weaver",
    password: "typed",
  };
  assert.equal(typed.requireEncryption, true);
  assert.notEqual(hostSharesInput(typed, null), null);
  assert.equal(hostSharesInput(typed, SAVED), null);
  assert.notEqual(
    hostSharesInput({ ...typed, requireEncryption: false }, SAVED),
    null,
  );
  assert.equal(hostSharesInput({ ...typed, address: "tower:0" }, null), null);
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
      failure: { code: "ACCESS_DENIED", file: "done/Show/one.mkv" },
    }),
    "The server refused access to done/Show/one.mkv",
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
  assert.equal(serverName("192.0.2.20:1445", found), "192.0.2.20:1445");
  assert.equal(serverName("192.0.2.20:1445", { ...found, port: 1445 }), "NAS");
});

test("a picked share requires encryption, and a share is placed by its server", () => {
  assert.deepEqual(pickedShare("media"), {
    share: "media",
    requireEncryption: true,
  });
  assert.equal(sharePlace(SAVED), "tower.lan · media");
  assert.equal(sharePlace({ ...SAVED, port: 1445 }), "tower.lan:1445 · media");
});

test("a sign-in asks for its first missing field, in the order they are filled", () => {
  const form = { ...NEW_SMB_SHARE, address: "", username: "", password: "" };
  assert.equal(signInNeeds(form), "address");
  assert.equal(signInNeeds({ ...form, address: "nas" }), "username");
  assert.equal(
    signInNeeds({ ...form, address: "nas", username: "media" }),
    "password",
  );
  assert.equal(
    signInNeeds({
      ...form,
      address: "nas",
      username: "media",
      password: "typed",
    }),
    null,
  );
});

test("an address is a host, a host with a port, or an IPv6 address either way", () => {
  for (const [typed, host, port] of [
    ["tower.lan", "tower.lan", 445],
    ["  tower  ", "tower", 445],
    ["my_nas", "my_nas", 445],
    ["192.0.2.4", "192.0.2.4", 445],
    ["192.0.2.4:14460", "192.0.2.4", 14460],
    ["tower.lan:445", "tower.lan", 445],
    ["tower.lan:1", "tower.lan", 1],
    ["tower.lan:65535", "tower.lan", 65535],
    ["2001:db8::4", "2001:db8::4", 445],
    ["::1", "::1", 445],
    ["fe80::1%en0", "fe80::1%en0", 445],
    ["::ffff:192.0.2.4", "::ffff:192.0.2.4", 445],
    ["[2001:db8::4]", "2001:db8::4", 445],
    ["[2001:db8::4]:1445", "2001:db8::4", 1445],
    ["[fe80::1%en0]:1445", "fe80::1%en0", 1445],
  ] as const) {
    assert.deepEqual(
      parseSmbAddress(typed),
      { ok: true, address: { host, port } },
      typed,
    );
  }
});

test("an address that is none is refused by what is wrong with it", () => {
  for (const [typed, problem] of [
    ["", "MISSING"],
    ["   ", "MISSING"],
    ["tower:0", "PORT"],
    ["tower:65536", "PORT"],
    ["tower:", "PORT"],
    ["tower:smb", "PORT"],
    ["tower:+44", "PORT"],
    ["tower:4 5", "PORT"],
    ["[2001:db8::4]:0", "PORT"],
    ["[2001:db8::4]:", "PORT"],
    [":445", "HOST"],
    ["my nas", "HOST"],
    ["smb://tower", "HOST"],
    ["\\\\tower\\media", "HOST"],
    ["2001:db8::4::1", "HOST"],
    ["2001:db8:4", "HOST"],
    ["[tower]:445", "HOST"],
    ["[2001:db8::4", "HOST"],
    ["[2001:db8::4]1445", "HOST"],
    ["[]:445", "HOST"],
  ] as const satisfies readonly (readonly [string, SmbAddressProblem])[]) {
    assert.deepEqual(parseSmbAddress(typed), { ok: false, problem }, typed);
  }
});

test("an address is shown with its port only where that is not 445", () => {
  for (const [host, port, shown] of [
    ["tower.lan", 445, "tower.lan"],
    ["tower.lan", 1445, "tower.lan:1445"],
    ["2001:db8::4", 445, "2001:db8::4"],
    ["2001:db8::4", 1445, "[2001:db8::4]:1445"],
  ] as const) {
    assert.equal(smbAddress({ host, port }), shown);
    assert.deepEqual(parseSmbAddress(shown), {
      ok: true,
      address: { host, port },
    });
  }
  assert.equal(
    smbShareForm({ ...SAVED, port: 1445 }).address,
    "tower.lan:1445",
  );
});

test("a new share requires encryption until it is switched off", () => {
  assert.equal(NEW_SMB_SHARE.requireEncryption, true);
  assert.equal(NEW_SMB_SHARE.verifyUploads, true);
});
