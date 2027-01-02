// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, useSyncExternalStore, type FormEvent } from "react";
import type { Translate } from "@/lib/context/translate-context";
import { androidApp, type AndroidForm } from "./android-bridge.ts";
import { answerWithPasskey, type RequestOptions } from "./passkeys.ts";
import type { RefusalCode } from "./refusal.ts";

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
  passkey?: boolean;
}

/** How this server lets a browser sign in. */
export interface SignInWays {
  provider: string | null;
  password: boolean;
  /** Whether a passkey made for this address may sign in. */
  passkey: boolean;
}

let ways: SignInWays = { provider: null, password: true, passkey: false };

/**
 * The ways in that a status answer gives this page. The Android app opens no
 * other site in its page and has no passkeys there, so it offers neither.
 */
export function signInWaysOf(
  status: AuthStatus,
  app: AndroidForm | null,
): SignInWays {
  return {
    provider: app === null ? (status.oidc?.displayName ?? null) : null,
    password: status.passwordLogin ?? true,
    passkey: app === null && (status.passkey ?? false),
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

function passkeyUrl(step: "start" | "finish"): string {
  return new URL(`api/auth/passkey/${step}`, document.baseURI).href;
}

function noteSignInWays(next: SignInWays) {
  if (
    next.provider === ways.provider &&
    next.password === ways.password &&
    next.passkey === ways.passkey
  ) {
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
  const ownEndpoints = new Set([
    authStatusUrl(),
    loginUrl(),
    pairUrl(),
    passkeyUrl("start"),
    passkeyUrl("finish"),
  ]);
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

/** The refusals a sign-in page answers in its own words or with a next step. */
type SignInRefusal = Extract<
  RefusalCode,
  | "PASSWORD_LOGIN_DISABLED"
  | "ONE_TIME_CODE_REQUIRED"
  | "ONE_TIME_CODE_INVALID"
  | "PASSKEY_REFUSED"
  | "PASSKEY_CEREMONY_EXPIRED"
>;

/** The message each refusal shows; null where the page asks for a code instead. */
const REFUSAL_TEXT: Record<SignInRefusal, string | null> = {
  PASSWORD_LOGIN_DISABLED: "next.login.passwordOff",
  ONE_TIME_CODE_REQUIRED: null,
  ONE_TIME_CODE_INVALID: "next.login.codeInvalid",
  PASSKEY_REFUSED: "next.login.passkeyRefused",
  PASSKEY_CEREMONY_EXPIRED: "next.oidc.reason.SIGN_IN_EXPIRED",
};

function refusalOf(code: string | undefined): SignInRefusal | null {
  return code !== undefined && Object.hasOwn(REFUSAL_TEXT, code)
    ? (code as SignInRefusal)
    : null;
}

type Refused = {
  ok: false;
  refusal: SignInRefusal | null;
  status: number;
  message: string;
};

/** One sign-in request; rejects only when Weaver cannot be reached at all. */
async function post<T>(
  url: string,
  body: object,
): Promise<{ ok: true; answer: T } | Refused> {
  const response = await fetch(url, {
    method: "POST",
    credentials: "include",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (response.ok) {
    return { ok: true, answer: (await response.json()) as T };
  }
  const payload = (await response.json().catch(() => ({}))) as {
    error?: string;
    code?: string;
  };
  const refusal = refusalOf(payload.code);
  if (refusal === "PASSWORD_LOGIN_DISABLED") {
    // Turned off since this page loaded: the status answer brings the new ways in.
    void recheckLoginRequired();
  }
  return {
    ok: false,
    refusal,
    status: response.status,
    message: payload.error ?? `HTTP ${response.status}`,
  };
}

/** What the page asks for: the credentials, or a code once those were right. */
export type SignInStep = "credentials" | "code" | "recoveryCode";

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
  const [step, setStep] = useState<SignInStep>("credentials");
  const [code, setCode] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const refused = (outcome: Refused, unauthorized: string) => {
    const known = outcome.refusal && REFUSAL_TEXT[outcome.refusal];
    setError(
      known
        ? t(known)
        : outcome.status === 401
          ? t(unauthorized)
          : outcome.status === 429
            ? t("next.login.tooMany")
            : t("next.login.failed", { error: outcome.message }),
    );
  };

  /** Runs one sign-in; it resolves to true once the page is signed in. */
  const attempt = (work: () => Promise<boolean>) => {
    if (busy) return;
    setBusy(true);
    setError(null);
    void work()
      .catch(() => {
        setError(t("next.login.unreachable"));
        return false;
      })
      .then((signedIn) => {
        if (signedIn) window.location.reload();
        else setBusy(false);
      });
  };

  const askFor = (next: SignInStep) => {
    setStep(next);
    setCode("");
    setError(null);
  };

  const submit = (event: FormEvent) => {
    event.preventDefault();
    attempt(async () => {
      const outcome = await post(loginUrl(), {
        username,
        password,
        remember,
        ...(step === "credentials" ? {} : { code }),
      });
      if (outcome.ok) return true;
      setCode("");
      switch (outcome.refusal) {
        case "ONE_TIME_CODE_REQUIRED":
          setStep("code");
          return false;
        case "ONE_TIME_CODE_INVALID":
          break;
        case "PASSWORD_LOGIN_DISABLED":
        case "PASSKEY_REFUSED":
        case "PASSKEY_CEREMONY_EXPIRED":
        case null:
          // Anything but the code: the credentials are what to look at again.
          if (outcome.status === 401) setStep("credentials");
      }
      refused(outcome, "next.login.invalid");
      return false;
    });
  };

  const signInWithPasskey = () =>
    attempt(async () => {
      const started = await post<{ ceremony: string; options: RequestOptions }>(
        passkeyUrl("start"),
        {},
      );
      if (!started.ok) {
        refused(started, "next.login.passkeyRefused");
        return false;
      }
      const { ceremony, options } = started.answer;
      const given = await answerWithPasskey(options);
      if (!given.ok) {
        setError(t("next.passkeys.notUsed"));
        return false;
      }
      const finished = await post(passkeyUrl("finish"), {
        ceremony,
        credential: given.credential,
        remember,
      });
      if (finished.ok) return true;
      refused(finished, "next.login.passkeyRefused");
      return false;
    });

  return {
    username,
    setUsername,
    password,
    setPassword,
    remember,
    setRemember,
    step,
    askFor,
    code,
    setCode,
    busy,
    error,
    canSubmit:
      !busy &&
      username.length > 0 &&
      password.length > 0 &&
      (step === "credentials" || code.trim().length > 0),
    submit,
    signInWithPasskey,
  };
}

/** What the "forgot password" help shows; the variable names are the daemon's own. */
export const LOGIN_RESET_COMMANDS = {
  docker:
    "docker run -e WEAVER_RESET_LOGIN=1 -e WEAVER_BOOTSTRAP_LOGIN_USERNAME=admin -e WEAVER_BOOTSTRAP_LOGIN_PASSWORD_FILE=/run/secrets/weaver-login -v /host/password:/run/secrets/weaver-login:ro ...",
  bareMetal:
    "WEAVER_RESET_LOGIN=1 WEAVER_BOOTSTRAP_LOGIN_USERNAME=admin WEAVER_BOOTSTRAP_LOGIN_PASSWORD_FILE=/path/to/password weaver serve",
} as const;
