// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { after, mock, test } from "node:test";
import { shellConnectionState } from "../src/next/shell/connection-state.ts";

type ClientModule = typeof import("../src/graphql/client.ts");

const RETRY_MS = 15_000;
const TOO_MANY = 4429;

/** The page the client module runs in; hiding it is up to the test. */
class FakeDocument extends EventTarget {
  baseURI = "http://weaver.test/";
  visibilityState: "visible" | "hidden" = "visible";

  show(visible: boolean) {
    this.visibilityState = visible ? "visible" : "hidden";
    this.dispatchEvent(new Event("visibilitychange"));
  }
}

/** A socket whose server side the test plays. */
class FakeSocket {
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSING = 2;
  static CLOSED = 3;
  static opened: (socket: FakeSocket) => void = () => {};

  readyState = FakeSocket.CONNECTING;
  onopen: (() => void) | null = null;
  onclose: ((event: object) => void) | null = null;
  onmessage: ((event: { data: string }) => void) | null = null;
  onerror: (() => void) | null = null;

  constructor() {
    // The library sets its handlers right after this returns.
    queueMicrotask(() => FakeSocket.opened(this));
  }

  send() {}
  close() {
    this.readyState = FakeSocket.CLOSED;
  }
  serverCloses(code: number) {
    this.readyState = FakeSocket.CLOSED;
    this.onclose?.({ code, reason: "" });
  }
  serverAccepts() {
    this.readyState = FakeSocket.OPEN;
    this.onmessage?.({ data: JSON.stringify({ type: "connection_ack" }) });
  }
}

let page = new FakeDocument();
// A restart asks for the session's CSRF value first, in the same turn, so the
// count says at once whether a retry was made.
let sessionReads = 0;

Object.assign(globalThis, {
  window: globalThis,
  WebSocket: FakeSocket,
  fetch: async () => {
    sessionReads += 1;
    return Response.json({ csrfToken: "csrf" });
  },
});
Object.defineProperty(globalThis, "document", { get: () => page });
after(() => mock.timers.reset());

let loads = 0;

/** A client module of its own, on a page of its own. */
async function loadClient() {
  // A clock of its own too: an earlier client's timers are dropped.
  mock.timers.reset();
  mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
  page = new FakeDocument();
  loads += 1;
  const client = (await import(
    `../src/graphql/client.ts?load=${loads}`
  )) as ClientModule;

  /** Subscribes on the current transport, and gives the socket that opens. */
  const connect = async () => {
    const opened = new Promise<FakeSocket>((resolve) => {
      FakeSocket.opened = resolve;
    });
    client
      .getGraphqlWsClient()
      .subscribe(
        { query: "subscription { tick }" },
        { next() {}, error() {}, complete() {} },
      );
    return opened;
  };

  /** Runs `act`, and waits until it has replaced the current transport. */
  const replacedBy = async (act: () => void) => {
    const previous = client.getGraphqlWsClient();
    const disposed = new Promise<void>((resolve) => {
      previous.dispose = resolve;
    });
    act();
    await disposed;
    assert.notEqual(client.getGraphqlWsClient(), previous);
  };

  /** How many retries `act` starts. */
  const retriesDuring = (act: () => void) => {
    const before = sessionReads;
    act();
    return sessionReads - before;
  };

  const status = () => client.getGraphqlConnectionSnapshot().status;
  return { client, connect, replacedBy, retriesDuring, status };
}

test("only the server's socket limit makes a page limited", async () => {
  for (const [code, expected] of [
    [TOO_MANY, "limited"],
    [1006, "disconnected"],
    [4401, "disconnected"],
    [4403, "disconnected"],
    [4499, "disconnected"],
  ] as const) {
    const { connect, status } = await loadClient();
    (await connect()).serverCloses(code);
    assert.equal(status(), expected, `close code ${code}`);
  }
});

test("a limited page replaces its transport every 15 seconds until one connects", async () => {
  const { connect, replacedBy, retriesDuring, status } = await loadClient();
  (await connect()).serverCloses(TOO_MANY);

  assert.equal(
    retriesDuring(() => mock.timers.tick(RETRY_MS - 1)),
    0,
  );
  await replacedBy(() => mock.timers.tick(1));

  // Refused again: still limited all the way through, and tried again.
  const second = await connect();
  assert.equal(status(), "limited");
  second.serverCloses(TOO_MANY);
  assert.equal(status(), "limited");
  await replacedBy(() => mock.timers.tick(RETRY_MS));

  const third = await connect();
  assert.equal(status(), "limited");
  third.serverAccepts();
  assert.equal(status(), "connected");
  assert.equal(
    retriesDuring(() => mock.timers.tick(RETRY_MS * 4)),
    0,
  );
});

test("a second refusal on one transport adds no second timer", async () => {
  const { connect, replacedBy, retriesDuring } = await loadClient();
  (await connect()).serverCloses(TOO_MANY);
  (await connect()).serverCloses(TOO_MANY);

  await replacedBy(() => {
    assert.equal(
      retriesDuring(() => mock.timers.tick(RETRY_MS)),
      1,
    );
  });
});

test("a hidden page does not retry, and retries once when it is shown", async () => {
  const { connect, replacedBy, retriesDuring } = await loadClient();
  (await connect()).serverCloses(TOO_MANY);

  page.show(false);
  assert.equal(
    retriesDuring(() => mock.timers.tick(RETRY_MS * 4)),
    0,
  );
  await replacedBy(() => {
    assert.equal(
      retriesDuring(() => page.show(true)),
      1,
    );
  });
});

test("a transport replaced for another reason ends the retry", async () => {
  const { client, connect, replacedBy, retriesDuring } = await loadClient();
  (await connect()).serverCloses(TOO_MANY);

  await replacedBy(() => void client.requestGraphqlClientRestart());
  assert.equal(
    retriesDuring(() => mock.timers.tick(RETRY_MS * 4)),
    0,
  );
});

test("another close after a refusal ends the retry", async () => {
  const { connect, retriesDuring, status } = await loadClient();
  (await connect()).serverCloses(TOO_MANY);
  (await connect()).serverCloses(4401);

  assert.equal(status(), "disconnected");
  assert.equal(
    retriesDuring(() => mock.timers.tick(RETRY_MS * 4)),
    0,
  );
});

test("a limited page polls, and says so in its own words", async () => {
  const { client } = await loadClient();
  const seen = (["connecting", "connected", "disconnected", "limited"] as const)
    .map((status) => {
      const isDisconnected = client.isSocketDown(status);
      return [false, true].map((isPolling) => [
        isDisconnected,
        shellConnectionState({ status, isDisconnected, isPolling }),
      ]);
    })
    .map(([idle, polling]) => ({ idle, polling }));

  assert.deepEqual(seen, [
    { idle: [false, "connected"], polling: [false, "connected"] },
    { idle: [false, "connected"], polling: [false, "connected"] },
    { idle: [true, "reconnecting"], polling: [true, "polling"] },
    { idle: [true, "limited"], polling: [true, "limited"] },
  ]);
});
