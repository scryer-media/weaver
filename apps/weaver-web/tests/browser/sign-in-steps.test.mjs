// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer } from "vite";
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE_PATH ?? "playwright"
);
let server, browser, baseUrl;
before(async () => {
  server = await createServer({
    cacheDir: "node_modules/.vite/browser-sign-in-steps",
    // A passkey needs `localhost` by name, not its address.
    server: { host: "localhost", port: 0 },
  });
  await server.listen();
  baseUrl = `http://localhost:${server.httpServer.address().port}`;
  browser = await chromium.launch({ headless: true });
});
after(async () => {
  await browser?.close();
  await server?.close();
});

const json = (route, status, body) =>
  route.fulfill({
    status,
    contentType: "application/json",
    body: JSON.stringify(body),
  });

/**
 * A page of the fixture. `answers` gives each sign-in route's answers in
 * order; every request to one is kept in `asked`.
 */
async function open(query, { answers = {}, status = {}, userAgent } = {}) {
  const context = await browser.newContext({
    viewport: { width: 1400, height: 1000 },
    ...(userAgent ? { userAgent } : {}),
  });
  const page = await context.newPage();
  page.setDefaultTimeout(0);
  const errors = [];
  const asked = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== baseUrl) return route.abort();
    const name = url.pathname.split("/api/")[1];
    if (url.pathname.endsWith("/api/auth/status")) {
      return json(route, 200, {
        enabled: true,
        authenticated: false,
        passwordLogin: true,
        ...status,
      });
    }
    if (name && answers[name]) {
      asked.push({ name, body: route.request().postDataJSON() });
      return json(route, ...answers[name].shift());
    }
    return route.continue();
  });
  const go = (next) =>
    page.goto(`${baseUrl}/tests/browser/sign-in-steps.html?${next}`);
  await go(query);
  return { page, errors, asked, go };
}

/** An authenticator with a screen lock that always agrees. */
async function authenticator(page) {
  const session = await page.context().newCDPSession(page);
  await session.send("WebAuthn.enable");
  const { authenticatorId } = await session.send(
    "WebAuthn.addVirtualAuthenticator",
    {
      options: {
        protocol: "ctap2",
        transport: "internal",
        hasResidentKey: true,
        hasUserVerification: true,
        isUserVerified: true,
        automaticPresenceSimulation: true,
      },
    },
  );
  return {
    credentials: async () =>
      (await session.send("WebAuthn.getCredentials", { authenticatorId }))
        .credentials,
  };
}

const id = (page, value) => page.locator(`[data-testid="${value}"]`);
const sent = (page) =>
  page.evaluate(() => structuredClone(window.signInFixture.sent));
const clientData = (text) =>
  JSON.parse(Buffer.from(text, "base64url").toString("utf8"));

async function fillCredentials(page) {
  await page.locator("#username").fill("admin");
  await page.locator("#password").fill("test-password");
  await id(page, "login-submit").click();
}
const REQUIRED = [401, { error: "code", code: "ONE_TIME_CODE_REQUIRED" }];
const INVALID = [401, { error: "code", code: "ONE_TIME_CODE_INVALID" }];

test("the page asks for a code once the password is right, and signs in with it", async () => {
  const { page, errors, asked } = await open("", {
    answers: { login: [REQUIRED, INVALID, [200, { ok: true }]] },
  });
  try {
    await id(page, "login-submit").waitFor();
    assert.equal(await id(page, "login-code").count(), 0);
    assert.equal(await id(page, "login-passkey").count(), 0);
    await fillCredentials(page);
    const code = id(page, "login-code");
    await code.waitFor();
    assert.equal(await code.getAttribute("autocomplete"), "one-time-code");
    assert.equal(await page.getByRole("alert").count(), 0);

    await code.fill("000000");
    await id(page, "login-submit").click();
    await page
      .getByRole("alert")
      .getByText("That code is not valid.")
      .waitFor();
    assert.equal(await code.inputValue(), "");

    await code.fill("123456");
    const reloaded = page.waitForEvent("load");
    await id(page, "login-submit").click();
    await reloaded;
    const credentials = {
      username: "admin",
      password: "test-password",
      remember: false,
    };
    assert.deepEqual(
      asked.map(({ body }) => body),
      [
        credentials,
        { ...credentials, code: "000000" },
        { ...credentials, code: "123456" },
      ],
    );
    assert.deepEqual(errors, []);
  } finally {
    await page.context().close();
  }
});

test("a recovery code goes in the same place, and cancel returns to the password", async () => {
  const { page, errors, asked } = await open("", {
    answers: { login: [REQUIRED, INVALID] },
  });
  try {
    await fillCredentials(page);
    await id(page, "login-code-kind").click();
    const code = page.getByLabel("Recovery code", { exact: true }).last();
    await code.fill("aaaa-bbbb");
    await id(page, "login-submit").click();
    await page.getByRole("alert").waitFor();
    assert.equal(asked[1].body.code, "aaaa-bbbb");
    await id(page, "login-code-cancel").click();
    await page.locator("#password").waitFor();
    assert.equal(await page.getByRole("alert").count(), 0);
    assert.deepEqual(errors, []);
  } finally {
    await page.context().close();
  }
});

test("the code step works in the Android app, which offers no passkey", async () => {
  const { page, errors } = await open("", {
    answers: { login: [REQUIRED] },
    status: { passkey: true },
    userAgent:
      "Mozilla/5.0 (Linux; Android 16) Chrome/140.0.0.0 WeaverAndroid/1 (tv)",
  });
  try {
    // The app's side of the bridge, which the page looks for before rendering.
    await page.addInitScript(() => {
      window.weaverAndroid = { postMessage() {}, addEventListener() {} };
    });
    await page.reload();
    await id(page, "login-submit").waitFor();
    assert.equal(await id(page, "login-passkey").count(), 0);
    await fillCredentials(page);
    await id(page, "login-code").waitFor();
    assert.deepEqual(errors, []);
  } finally {
    await page.context().close();
  }
});

test("one-time codes are turned on with a code, renewed and turned off", async () => {
  const { page, errors } = await open("page=security");
  try {
    await id(page, "security-codes-turn-on").click();
    await id(page, "security-codes-qr").waitFor();
    assert.equal(
      await id(page, "security-codes-secret").textContent(),
      "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP",
    );
    const code = id(page, "security-codes-code");
    await code.fill("000000");
    await id(page, "editor-save").click();
    await page.getByText("That code is not valid.").waitFor();
    await code.fill("123456");
    await id(page, "editor-save").click();

    const recovery = id(page, "security-codes-recovery");
    await recovery.getByText("set1-code-9", { exact: true }).waitFor();
    assert.equal(await recovery.locator("li").count(), 10);
    await id(page, "security-codes-recovery-done").click();
    await page.getByText("10 left", { exact: true }).waitFor();
    assert.equal(await page.getByText("set1-code-9").count(), 0);

    await id(page, "security-codes-regenerate").click();
    await id(page, "confirm-accept").click();
    await recovery.getByText("set2-code-0", { exact: true }).waitFor();
    await id(page, "security-codes-recovery-done").click();

    await id(page, "security-codes-turn-off").click();
    await id(page, "confirm-accept").click();
    await id(page, "security-codes-turn-on").waitFor();
    assert.deepEqual(
      (await sent(page)).map(({ name }) => name),
      [
        "StartOneTimeCodes",
        "ConfirmOneTimeCodes",
        "ConfirmOneTimeCodes",
        "RegenerateRecoveryCodes",
        "TurnOffOneTimeCodes",
      ],
    );
    assert.deepEqual(errors, []);
  } finally {
    await page.context().close();
  }
});

test("a passkey is added, renamed, removed, and signs in", async () => {
  const { page, errors, asked, go } = await open("page=security", {
    status: { passkey: true },
    answers: {
      "auth/passkey/start": [
        [
          200,
          {
            ceremony: "sign-in-1",
            options: {
              publicKey: {
                challenge: "c2lnbi1pbi1jaGFsbGVuZ2U",
                rpId: "localhost",
                userVerification: "required",
              },
            },
          },
        ],
      ],
      "auth/passkey/finish": [[200, { ok: true }]],
    },
  });
  try {
    const device = await authenticator(page);
    await page.getByText("Add passkey", { exact: true }).click();
    const dialog = page.getByRole("dialog", { name: "Add passkey" });
    await dialog.getByRole("textbox").fill("Laptop");
    await id(page, "editor-save").click();
    await id(page, "security-passkey-rename-7").waitFor();

    const [start, finish] = await sent(page);
    assert.equal(start.name, "StartPasskeyRegistration");
    assert.equal(finish.variables.name, "Laptop");
    assert.equal(finish.variables.ceremony, "registration-1");
    const { credential } = finish.variables;
    assert.equal(credential.type, "public-key");
    assert.equal(credential.id, credential.rawId);
    const made = clientData(credential.response.clientDataJSON);
    assert.equal(made.type, "webauthn.create");
    assert.equal(made.challenge, "cmVnaXN0cmF0aW9uLWNoYWxsZW5nZQ");
    assert.equal(made.origin, baseUrl);
    const [stored] = await device.credentials();
    assert.equal(stored.isResidentCredential, true);

    await id(page, "security-passkey-rename-7").click();
    await page
      .getByRole("dialog", { name: "Rename passkey" })
      .getByRole("textbox")
      .fill("Desk");
    await id(page, "editor-save").click();
    await page.getByText("Desk", { exact: true }).waitFor();
    await id(page, "security-passkey-remove-7").click();
    await id(page, "confirm-accept").click();
    // None is left and one can still be added, so the list stays, empty.
    await page.getByText("No passkeys.", { exact: true }).waitFor();

    // An authenticator that holds one of the listed passkeys makes no second.
    await go(`page=security&exclude=${credential.id}`);
    await page.getByText("Add passkey", { exact: true }).click();
    await dialog.getByRole("textbox").fill("Again");
    await id(page, "editor-save").click();
    await page.getByText("This passkey is already added.").waitFor();

    await go("");
    const reloaded = page.waitForEvent("load");
    await id(page, "login-passkey").click();
    await reloaded;
    const answer = asked[1].body;
    assert.equal(answer.ceremony, "sign-in-1");
    assert.equal(answer.remember, false);
    assert.equal(answer.credential.id, credential.id);
    const given = clientData(answer.credential.response.clientDataJSON);
    assert.equal(given.type, "webauthn.get");
    assert.equal(given.challenge, "c2lnbi1pbi1jaGFsbGVuZ2U");
    assert.equal(answer.credential.response.userHandle, "AAECAwQFBgc");
    assert.deepEqual(errors, []);
  } finally {
    await page.context().close();
  }
});

test("a refused passkey says so and leaves the page usable", async () => {
  const { page, errors } = await open("", {
    status: { passkey: true, passwordLogin: false },
    answers: {
      "auth/passkey/start": [
        [401, { error: "refused", code: "PASSKEY_REFUSED" }],
      ],
    },
  });
  try {
    await id(page, "login-passkey").click();
    await page.getByText("That passkey was not accepted.").waitFor();
    assert.equal(await id(page, "login-passkey").isEnabled(), true);
    assert.deepEqual(errors, []);
  } finally {
    await page.context().close();
  }
});

test("where no passkey can be made, the settings show none", async () => {
  const { page, errors } = await open("page=security&available=0");
  try {
    await id(page, "security-codes-turn-on").waitFor();
    assert.equal(await page.getByText("Add passkey").count(), 0);
    assert.deepEqual(errors, []);
  } finally {
    await page.context().close();
  }
});

test("the trusted networks say that browsers in them skip the sign-in", async () => {
  const { page, errors } = await open("page=security&access=trusted");
  try {
    await id(page, "field-trustedNetworks").waitFor();
    const warning = id(page, "warning-trustedNetworks");
    assert.equal(await warning.count(), 1);
    assert.equal(await warning.isVisible(), true);
    assert.match(await warning.innerText(), /skip the sign-in/);
    assert.deepEqual(errors, []);
  } finally {
    await page.context().close();
  }
});

test("changing the password says that it signs out every session", async () => {
  const { page, errors } = await open("page=security");
  try {
    await id(page, "security-password-change").click();
    await id(page, "field-next").waitFor();
    const warning = id(page, "warning-next");
    assert.equal(await warning.count(), 1);
    assert.equal(await warning.isVisible(), true);
    assert.match(await warning.innerText(), /signs out every session/);
    assert.deepEqual(errors, []);
  } finally {
    await page.context().close();
  }
});
