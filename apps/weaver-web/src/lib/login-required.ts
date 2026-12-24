// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, useSyncExternalStore, type FormEvent } from "react";
import type { Translate } from "@/lib/context/translate-context";
import { androidApp, type AndroidForm } from "./android-bridge.ts";

/**
 * Whether this browser has to sign in before the interface can do anything.
 *
 * Set at startup from `/api/auth/status`, and again whenever one of Weaver's
 * own requests comes back 401 or 403. This covers expired cookies and sessions
 * bound to another origin, including another port on the same host.
 * A refusal alone never shows the page: the status endpoint has the final word,
 * and only a login this browser lacks counts. Nothing clears it: signing in
 * reloads the page.
 */
let required = false;
const listeners = new Set<() => void>();

export interface AuthStatus {
  enabled?: boolean;
  authenticated?: boolean;
  /** This is the Android app's own window, which has nothing to sign in to. */
  deviceSession?: boolean;
  setupRequired?: boolean;
  /** This browser can be let in with the code the Android app shows. */
  pairing?: boolean;
  oidc?: { displayName: string } | null;
  passwordLogin?: boolean;
}

/** How this server lets a browser sign in. */
export interface SignInWays {
  provider: string | null;
  password: boolean;
}

let ways: SignInWays = { provider: null, password: true };

/**
 * The ways in that a status answer gives this page. The Android app opens no
 * other site in its page, so it offers no provider.
 */
export function signInWaysOf(
  status: AuthStatus,
  app: AndroidForm | null,
): SignInWays {
  return {
    provider: app === null ? (status.oidc?.displayName ?? null) : null,
    password: status.passwordLogin ?? true,
  };
}

/** The ways in, as the last status answer gave them. */
export function useSignInWays(): SignInWays {
  return useSyncExternalStore(
    subscribe,
    () => ways,
    () => ways,
  );
}

export function authStatusUrl(): string {
  return new URL("api/auth/status", document.baseURI).href;
}

function loginUrl(): string {
  return new URL("api/login", document.baseURI).href;
}

function pairUrl(): string {
  return new URL("api/pair", document.baseURI).href;
}

function noteSignInWays(next: SignInWays) {
  if (next.provider === ways.provider && next.password === ways.password) {
    return;
  }
  ways = next;
  for (const listener of listeners) {
    listener();
  }
}

/**
 * Whether this browser is one to pair with the Android app rather than to sign
 * in or set up. Nothing clears it: pairing reloads the page.
 */
let pairingOffered = false;

export function isPairingOffered(): boolean {
  return pairingOffered;
}

export function usePairingOffered(): boolean {
  return useSyncExternalStore(subscribe, isPairingOffered, isPairingOffered);
}

function notePairing(status: AuthStatus) {
  if (pairingOffered || !status.pairing || status.authenticated) {
    return;
  }
  pairingOffered = true;
  for (const listener of listeners) {
    listener();
  }
}

/** Record a status answer; only access this browser lacks changes anything. */
export function noteAuthStatus(status: AuthStatus) {
  notePairing(status);
  if (typeof status.deviceSession === "boolean") {
    noteDeviceSession(status.deviceSession);
  }
  if (typeof status.enabled === "boolean") {
    noteLoginEnabled(status.enabled);
    noteSignInWays(signInWaysOf(status, androidApp()));
  }
  if (required || !status.enabled || status.authenticated) {
    return;
  }
  required = true;
  for (const listener of listeners) {
    listener();
  }
}

let checking: Promise<void> | null = null;

/** Ask the server whether a refused request means this browser must sign in. */
export function recheckLoginRequired(): Promise<void> {
  checking ??= fetch(authStatusUrl(), { credentials: "include" })
    .then((response) =>
      response.ok ? (response.json() as Promise<AuthStatus>) : {},
    )
    .then(noteAuthStatus)
    .catch(() => {
      // Unreachable: the connection banner already says so.
    })
    .finally(() => {
      checking = null;
    });
  return checking;
}

/**
 * Watch every request the page makes for a refusal from Weaver itself.
 *
 * Requests to any other origin are ignored; the daemon's own calls out to
 * GitHub or SRRDB happen server-side and reach the page as ordinary errors.
 */
export function watchForSignOut() {
  const origin = new URL(document.baseURI).origin;
  const ownEndpoints = new Set([authStatusUrl(), loginUrl(), pairUrl()]);
  const nativeFetch = window.fetch.bind(window);
  window.fetch = async (input, init) => {
    const response = await nativeFetch(input, init);
    if (response.status === 401 || response.status === 403) {
      const url = new URL(
        input instanceof Request ? input.url : String(input),
        document.baseURI,
      );
      if (url.origin === origin && !ownEndpoints.has(url.href)) {
        void recheckLoginRequired();
      }
    }
    return response;
  };
}

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export function useLoginRequired(): boolean {
  return useSyncExternalStore(
    subscribe,
    () => required,
    () => required,
  );
}

/**
 * Whether this page is the Android app's own window: the owner of the server
 * on its device, with no session to sign out of and no password to be asked.
 */
let deviceSession = false;

function noteDeviceSession(next: boolean) {
  if (deviceSession === next) {
    return;
  }
  deviceSession = next;
  for (const listener of loginEnabledListeners) {
    listener();
  }
}

export function isDeviceSession(): boolean {
  return deviceSession;
}

export function useDeviceSession(): boolean {
  return useSyncExternalStore(
    subscribeLoginEnabled,
    isDeviceSession,
    isDeviceSession,
  );
}

/**
 * Whether this server has a login at all. Known before the interface mounts,
 * from the same status answer as `required`, and kept current by the security settings, which turn the
 * login on and off from inside the running page.
 */
let loginEnabled = false;
const loginEnabledListeners = new Set<() => void>();

export function noteLoginEnabled(enabled: boolean) {
  if (loginEnabled === enabled) {
    return;
  }
  loginEnabled = enabled;
  for (const listener of loginEnabledListeners) {
    listener();
  }
}

function subscribeLoginEnabled(listener: () => void) {
  loginEnabledListeners.add(listener);
  return () => {
    loginEnabledListeners.delete(listener);
  };
}

/** Whether this page has something to sign out of. */
export function canSignOut(): boolean {
  return loginEnabled && !deviceSession;
}

export function useCanSignOut(): boolean {
  return useSyncExternalStore(subscribeLoginEnabled, canSignOut, canSignOut);
}

/** The answer to a password sign-in while only the provider signs people in. */
const PASSWORD_LOGIN_DISABLED = "PASSWORD_LOGIN_DISABLED";

type SignInOutcome =
  | { ok: true }
  | { ok: false; passwordOff: boolean; status: number; message: string };

/** Post the credentials; rejects only when Weaver cannot be reached at all. */
async function signIn(
  username: string,
  password: string,
  remember: boolean,
): Promise<SignInOutcome> {
  const response = await fetch(loginUrl(), {
    method: "POST",
    credentials: "include",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ username, password, remember }),
  });
  if (response.ok) {
    return { ok: true };
  }
  const payload = (await response.json().catch(() => ({}))) as {
    error?: string;
    code?: string;
  };
  const passwordOff = payload.code === PASSWORD_LOGIN_DISABLED;
  if (passwordOff) {
    // Turned off since this page loaded: the status answer brings the new ways in.
    void recheckLoginRequired();
  }
  return {
    ok: false,
    passwordOff,
    status: response.status,
    message: payload.error ?? `HTTP ${response.status}`,
  };
}

/**
 * Both interfaces' sign-in pages: the same form state and the same outcome,
 * drawn in each one's own controls.
 *
 * A successful sign-in reloads the page rather than mounting the interface in
 * place, so every gate above it — and every query it had already refused —
 * starts again with the new cookie. The form stays busy until that reload.
 */
export function useSignInForm(t: Translate) {
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [remember, setRemember] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const submit = (event: FormEvent) => {
    event.preventDefault();
    if (busy) {
      return;
    }
    setBusy(true);
    setError(null);
    void signIn(username, password, remember)
      .catch(() => null)
      .then((outcome) => {
        if (outcome?.ok) {
          window.location.reload();
          return;
        }
        setBusy(false);
        setError(
          outcome === null
            ? t("next.login.unreachable")
            : outcome.passwordOff
              ? t("next.login.passwordOff")
              : outcome.status === 401
                ? t("next.login.invalid")
                : outcome.status === 429
                  ? t("next.login.tooMany")
                  : t("next.login.failed", { error: outcome.message }),
        );
      });
  };

  return {
    username,
    setUsername,
    password,
    setPassword,
    remember,
    setRemember,
    busy,
    error,
    canSubmit: !busy && username.length > 0 && password.length > 0,
    submit,
  };
}

/** What the "forgot password" help shows; the variable names are the daemon's own. */
export const LOGIN_RESET_COMMANDS = {
  docker:
    "docker run -e WEAVER_RESET_LOGIN=1 -e WEAVER_BOOTSTRAP_LOGIN_USERNAME=admin -e WEAVER_BOOTSTRAP_LOGIN_PASSWORD_FILE=/run/secrets/weaver-login -v /host/password:/run/secrets/weaver-login:ro ...",
  bareMetal:
    "WEAVER_RESET_LOGIN=1 WEAVER_BOOTSTRAP_LOGIN_USERNAME=admin WEAVER_BOOTSTRAP_LOGIN_PASSWORD_FILE=/path/to/password weaver serve",
} as const;
