// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useSyncExternalStore } from "react";
import { Client, fetchExchange, subscriptionExchange } from "urql";
import {
  type Client as GraphqlWsClient,
  createClient as createWSClient,
  type ExecutionResult,
  type Sink,
  type SubscribePayload,
} from "graphql-ws";
import { browserTimers, createVisibleInterval } from "../next/data/timers.ts";
import { followSubscription } from "./resubscribe.ts";
import { canRetrySessionRequest } from "./session-request.ts";

const graphqlUrl = "graphql";
const WS_KEEP_ALIVE_MS = 10_000;
const WS_PONG_TIMEOUT_MS = 5_000;
const CLIENT_RESTART_THROTTLE_MS = 2_000;
const LIMITED_RETRY_MS = 15_000;

const CLOSE_UNAUTHORIZED = 4401;
const CLOSE_FORBIDDEN = 4403;
/** The server refused the socket: this session already holds its limit. */
const CLOSE_TOO_MANY = 4429;
const CLOSE_HEARTBEAT_TIMEOUT = 4499;

let browserCsrf: string | null = null;
let csrfRequest: Promise<boolean> | null = null;
let csrfLoaded = false;

/** `limited`: the server refused the socket because too many are open. */
export type GraphqlConnectionStatus =
  "connecting" | "connected" | "disconnected" | "limited";

/** Whether the socket is down in this status, so data is polled instead. */
export function isSocketDown(status: GraphqlConnectionStatus): boolean {
  switch (status) {
    case "disconnected":
    case "limited":
      return true;
    case "connecting":
    case "connected":
      return false;
  }
}

interface GraphqlConnectionSnapshot {
  status: GraphqlConnectionStatus;
  reconnectAttempt: number;
  disconnectedAt: number | null;
  lastConnectedAt: number | null;
  closeCode: number | null;
  closeReason: string | null;
  /** Subscriptions the server ended that wait to be opened again. */
  resubscribing: number;
  /** How many times one was opened again. */
  resubscriptions: number;
}

/**
 * Whether live data is polled: while the socket is down, and while a
 * subscription the server ended waits to be opened again.
 */
export function needsPolling(
  snapshot: Pick<GraphqlConnectionSnapshot, "status" | "resubscribing">,
): boolean {
  return isSocketDown(snapshot.status) || snapshot.resubscribing > 0;
}

type SubscriptionSink = Sink<ExecutionResult>;

const connectionListeners = new Set<() => void>();
const graphqlClientListeners = new Set<() => void>();

interface GraphqlClientResources {
  transportId: number;
  client: Client;
  wsClient: GraphqlWsClient;
}

let connectionSnapshot: GraphqlConnectionSnapshot = {
  status: "connecting",
  reconnectAttempt: 0,
  disconnectedAt: null,
  lastConnectedAt: null,
  closeCode: null,
  closeReason: null,
  resubscribing: 0,
  resubscriptions: 0,
};

let pongTimeoutId: number | null = null;
let stopLimitedRetryTimer: (() => void) | null = null;
let nextTransportId = 0;
let lastClientRestartAt = 0;
let currentResources = createGraphqlClientResources();

function getCloseEventMetadata(event: unknown) {
  if (typeof event !== "object" || event === null) {
    return {
      code: null,
      reason: null,
    };
  }

  const closeEvent = event as { code?: unknown; reason?: unknown };
  return {
    code: typeof closeEvent.code === "number" ? closeEvent.code : null,
    reason: typeof closeEvent.reason === "string" ? closeEvent.reason : null,
  };
}

function emitConnectionSnapshot() {
  connectionListeners.forEach((listener) => listener());
}

function emitGraphqlClientSnapshot() {
  graphqlClientListeners.forEach((listener) => listener());
}

function updateConnectionSnapshot(
  update:
    | Partial<GraphqlConnectionSnapshot>
    | ((current: GraphqlConnectionSnapshot) => GraphqlConnectionSnapshot),
) {
  const nextSnapshot =
    typeof update === "function"
      ? update(connectionSnapshot)
      : { ...connectionSnapshot, ...update };

  const hasChanged =
    nextSnapshot.status !== connectionSnapshot.status ||
    nextSnapshot.reconnectAttempt !== connectionSnapshot.reconnectAttempt ||
    nextSnapshot.disconnectedAt !== connectionSnapshot.disconnectedAt ||
    nextSnapshot.lastConnectedAt !== connectionSnapshot.lastConnectedAt ||
    nextSnapshot.closeCode !== connectionSnapshot.closeCode ||
    nextSnapshot.closeReason !== connectionSnapshot.closeReason ||
    nextSnapshot.resubscribing !== connectionSnapshot.resubscribing ||
    nextSnapshot.resubscriptions !== connectionSnapshot.resubscriptions;

  if (!hasChanged) {
    return;
  }

  connectionSnapshot = nextSnapshot;
  emitConnectionSnapshot();
}

function isCurrentTransport(transportId: number) {
  return currentResources.transportId === transportId;
}

function schedulePongTimeout(transportId: number, wsClient: GraphqlWsClient) {
  if (!isCurrentTransport(transportId)) {
    return;
  }

  clearPongTimeout(transportId);
  pongTimeoutId = window.setTimeout(() => {
    if (!isCurrentTransport(transportId)) {
      return;
    }

    pongTimeoutId = null;
    updateConnectionSnapshot((current) => ({
      ...current,
      status: "disconnected",
      disconnectedAt: current.disconnectedAt ?? Date.now(),
      closeCode: CLOSE_HEARTBEAT_TIMEOUT,
      closeReason: "WebSocket heartbeat timed out",
    }));
    wsClient.terminate();
  }, WS_PONG_TIMEOUT_MS);
}

function clearPongTimeout(transportId?: number) {
  if (transportId != null && !isCurrentTransport(transportId)) {
    return;
  }

  if (pongTimeoutId === null) {
    return;
  }

  window.clearTimeout(pongTimeoutId);
  pongTimeoutId = null;
}

/**
 * The socket library never retries a refused socket, so the page replaces the
 * transport itself: on a period while it is shown, and once when it is shown
 * again.
 */
function startLimitedRetry() {
  stopLimitedRetryTimer ??= createVisibleInterval(
    () => void requestGraphqlClientRestart(),
    LIMITED_RETRY_MS,
  );
}

function stopLimitedRetry() {
  stopLimitedRetryTimer?.();
  stopLimitedRetryTimer = null;
}

/** A refused page stays `limited` through its retries, until one connects. */
function statusWhileConnecting(
  current: GraphqlConnectionStatus,
  firstConnection: boolean,
): GraphqlConnectionStatus {
  if (current === "limited") return "limited";
  return firstConnection ? "connecting" : "disconnected";
}

// Resolve WebSocket URL from the document base URI (respects <base href>).
function wsUrl(): string {
  const resolved = new URL("graphql/ws", document.baseURI);
  resolved.protocol = resolved.protocol === "https:" ? "wss:" : "ws:";
  return resolved.href;
}

function tokenRefreshUrl(): string {
  if (
    typeof __WEAVER_DEV_BACKEND_ORIGIN__ === "string" &&
    __WEAVER_DEV_BACKEND_ORIGIN__.trim().length > 0
  ) {
    return new URL("__weaver/session", document.baseURI).href;
  }

  return new URL(".", document.baseURI).href;
}

function withSessionCredentials(
  input: RequestInfo | URL,
  init?: RequestInit,
): RequestInit {
  const headers = new Headers(
    input instanceof Request ? input.headers : undefined,
  );
  new Headers(init?.headers).forEach((value, key) => headers.set(key, value));
  const target = new URL(
    input instanceof Request ? input.url : String(input),
    document.baseURI,
  );
  if (browserCsrf && target.origin === window.location.origin)
    headers.set("X-Weaver-Csrf", browserCsrf);
  return {
    ...init,
    headers,
    credentials: init?.credentials ?? "include",
  };
}

export async function fetchWithSessionRetry(
  input: RequestInfo | URL,
  init?: RequestInit,
): Promise<Response> {
  if (!csrfLoaded) await refreshSessionCookie();
  let response = await fetch(input, withSessionCredentials(input, init));
  if (response.status !== 401 || !canRetrySessionRequest(input, init)) {
    return response;
  }

  const refreshed = await refreshSessionCookie();
  if (!refreshed) {
    return response;
  }

  response = await fetch(input, withSessionCredentials(input, init));
  return response;
}

/**
 * Opens a subscription on a transport and keeps it: one the server ends is
 * opened again, until the page stops it or the transport is replaced.
 */
function subscribeOn(
  { transportId, wsClient }: Omit<GraphqlClientResources, "client">,
  request: SubscribePayload,
  sink: SubscriptionSink,
): () => void {
  return followSubscription({
    open: (each) => wsClient.subscribe(request, each),
    sink,
    current: () => isCurrentTransport(transportId),
    waiting: (waiting) =>
      updateConnectionSnapshot((current) => ({
        ...current,
        resubscribing: current.resubscribing + (waiting ? 1 : -1),
      })),
    reopened: () =>
      updateConnectionSnapshot((current) => ({
        ...current,
        resubscriptions: current.resubscriptions + 1,
      })),
    timers: browserTimers,
  });
}

/** Subscribes on the page's current transport, outside the query client. */
export function subscribeGraphql(
  request: SubscribePayload,
  sink: SubscriptionSink,
): () => void {
  return subscribeOn(currentResources, request, sink);
}

function createGraphqlClientResources(): GraphqlClientResources {
  const transportId = ++nextTransportId;
  const wsClient = createTrackedWsClient(transportId);

  return {
    transportId,
    wsClient,
    client: new Client({
      url: graphqlUrl,
      fetch: (input, init) => fetchWithSessionRetry(input, init),
      preferGetMethod: false,
      requestPolicy: "network-only",
      fetchOptions: () => ({ credentials: "include" }),
      exchanges: [
        subscriptionExchange({
          forwardSubscription(request) {
            const input = { ...request, query: request.query || "" };
            return {
              subscribe(sink) {
                const unsubscribe = subscribeOn(
                  { transportId, wsClient },
                  input,
                  sink,
                );
                return { unsubscribe };
              },
            };
          },
        }),
        fetchExchange,
      ],
    }),
  };
}

function createTrackedWsClient(transportId: number): GraphqlWsClient {
  const wsClient = createWSClient({
    url: wsUrl(),
    keepAlive: WS_KEEP_ALIVE_MS,
    // Keep the socket alive briefly across React StrictMode unmount/remount
    // cycles so subscriptions don't get killed and re-created.
    lazyCloseTimeout: 3_000,
    retryAttempts: 6,
    connectionParams: async () => {
      await refreshSessionCookie();
      return browserCsrf ? { csrf: browserCsrf } : {};
    },
    shouldRetry: (event) => {
      const { code } = getCloseEventMetadata(event);
      return code !== CLOSE_UNAUTHORIZED && code !== CLOSE_FORBIDDEN;
    },
    retryWait: async (retries) => {
      const delay =
        retries === 0 ? 0 : Math.min(1_000 * 2 ** (retries - 1), 30_000);
      await new Promise((resolve) => setTimeout(resolve, delay));
      // Try to pick up a new session cookie before the next connection attempt.
      await refreshSessionCookie();
    },
    on: {
      connecting: (isRetry) => {
        if (!isCurrentTransport(transportId)) {
          return;
        }

        updateConnectionSnapshot((current) => ({
          ...current,
          status: statusWhileConnecting(
            current.status,
            current.lastConnectedAt === null && !isRetry,
          ),
          reconnectAttempt:
            current.lastConnectedAt === null && !isRetry
              ? 0
              : current.reconnectAttempt + 1,
          disconnectedAt:
            current.lastConnectedAt === null && !isRetry
              ? null
              : (current.disconnectedAt ?? Date.now()),
        }));
      },
      connected: () => {
        if (!isCurrentTransport(transportId)) {
          return;
        }

        clearPongTimeout(transportId);
        stopLimitedRetry();
        updateConnectionSnapshot({
          status: "connected",
          reconnectAttempt: 0,
          disconnectedAt: null,
          lastConnectedAt: Date.now(),
          closeCode: null,
          closeReason: null,
        });
      },
      ping: (received) => {
        if (!received) {
          schedulePongTimeout(transportId, wsClient);
        }
      },
      pong: (received) => {
        if (received) {
          clearPongTimeout(transportId);
        }
      },
      closed: (event) => {
        if (!isCurrentTransport(transportId)) {
          return;
        }

        clearPongTimeout(transportId);
        const { code, reason } = getCloseEventMetadata(event);
        const limited = code === CLOSE_TOO_MANY;
        if (limited) {
          startLimitedRetry();
        } else {
          stopLimitedRetry();
        }
        updateConnectionSnapshot((current) => ({
          ...current,
          status: limited ? "limited" : "disconnected",
          disconnectedAt: current.disconnectedAt ?? Date.now(),
          closeCode: code,
          closeReason: reason,
        }));
      },
    },
  });

  return wsClient;
}

function subscribeToConnectionSnapshot(listener: () => void) {
  connectionListeners.add(listener);
  return () => {
    connectionListeners.delete(listener);
  };
}

export function getGraphqlConnectionSnapshot(): GraphqlConnectionSnapshot {
  return connectionSnapshot;
}

function subscribeToGraphqlClient(listener: () => void) {
  graphqlClientListeners.add(listener);
  return () => {
    graphqlClientListeners.delete(listener);
  };
}

export function getGraphqlClient(): Client {
  return currentResources.client;
}

export function getGraphqlWsClient() {
  return currentResources.wsClient;
}

export function useGraphqlConnectionState(): GraphqlConnectionSnapshot {
  return useSyncExternalStore(
    subscribeToConnectionSnapshot,
    getGraphqlConnectionSnapshot,
    getGraphqlConnectionSnapshot,
  );
}

export function useGraphqlClient(): Client {
  return useSyncExternalStore(
    subscribeToGraphqlClient,
    getGraphqlClient,
    getGraphqlClient,
  );
}

/** Headers that authenticate requests to the Weaver API. */
export function authHeaders(): Record<string, string> {
  return browserCsrf ? { "X-Weaver-Csrf": browserCsrf } : {};
}

/**
 * Recover the current session's CSRF value. Legacy servers refresh their
 * existing browser cookie through the entry page.
 */
export async function refreshSessionCookie(): Promise<boolean> {
  if (csrfRequest) return csrfRequest;
  csrfRequest = (async () => {
    try {
      const csrf = await fetch(new URL("api/auth/csrf", document.baseURI), {
        credentials: "include",
        cache: "no-store",
      });
      if (csrf.ok) {
        const payload = await csrf.json();
        browserCsrf =
          typeof payload.csrfToken === "string" ? payload.csrfToken : null;
        csrfLoaded = true;
        return browserCsrf !== null;
      }
      browserCsrf = null;
      csrfLoaded = true;
      if (csrf.status !== 404) return false;
      const response = await fetch(tokenRefreshUrl(), {
        credentials: "include",
        cache: "no-store",
      });
      if (!response.ok) return false;
      await response.arrayBuffer();
      return true;
    } catch {
      return false;
    }
  })();
  try {
    return await csrfRequest;
  } finally {
    csrfRequest = null;
  }
}

export async function requestGraphqlClientRestart() {
  const now = Date.now();
  if (now - lastClientRestartAt < CLIENT_RESTART_THROTTLE_MS) {
    return;
  }

  lastClientRestartAt = now;
  await refreshSessionCookie();
  const previousResources = currentResources;
  clearPongTimeout();
  stopLimitedRetry();
  currentResources = createGraphqlClientResources();
  emitGraphqlClientSnapshot();
  void previousResources.wsClient.dispose();
}
