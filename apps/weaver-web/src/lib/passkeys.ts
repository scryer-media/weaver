// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { androidApp } from "./android-bridge.ts";

/**
 * The browser's side of a passkey. The server writes bytes as base64url and
 * reads them the same way; the browser's own calls take and give buffers.
 */

type Descriptor = { id: string } & Record<string, unknown>;

/** What the server asks a new passkey with. */
export interface CreationOptions {
  publicKey: {
    challenge: string;
    user: { id: string } & Record<string, unknown>;
    excludeCredentials?: Descriptor[];
  } & Record<string, unknown>;
}

/** What the server asks a sign-in with. */
export interface RequestOptions {
  publicKey: {
    challenge: string;
    allowCredentials?: Descriptor[];
  } & Record<string, unknown>;
}

export function fromBase64Url(text: string): Uint8Array<ArrayBuffer> {
  const binary = atob(text.replaceAll("-", "+").replaceAll("_", "/"));
  return Uint8Array.from(binary, (character) => character.charCodeAt(0));
}

export function toBase64Url(buffer: ArrayBuffer): string {
  return btoa(String.fromCharCode(...new Uint8Array(buffer)))
    .replaceAll("+", "-")
    .replaceAll("/", "_")
    .replace(/=+$/, "");
}

/** Whether this browser can use a passkey here. The Android app's page cannot. */
export function passkeysSupported(): boolean {
  return (
    androidApp() === null &&
    window.isSecureContext &&
    typeof window.PublicKeyCredential === "function"
  );
}

/** Why the browser gave no passkey. */
export type PasskeyFailure = "existing" | "notCompleted";

export type BrowserAnswer =
  { ok: true; credential: object } | { ok: false; failure: PasskeyFailure };

function descriptors(list: Descriptor[] | undefined) {
  return list?.map((entry) => ({ ...entry, id: fromBase64Url(entry.id) }));
}

async function asked(
  request: Promise<Credential | null>,
  response: (credential: PublicKeyCredential) => object,
): Promise<BrowserAnswer> {
  let credential: PublicKeyCredential | null;
  try {
    credential = (await request) as PublicKeyCredential | null;
  } catch (error) {
    // The one name that says more than that nothing was chosen in time.
    const existing =
      error instanceof DOMException && error.name === "InvalidStateError";
    return { ok: false, failure: existing ? "existing" : "notCompleted" };
  }
  if (credential === null) return { ok: false, failure: "notCompleted" };
  return {
    ok: true,
    credential: {
      id: credential.id,
      rawId: toBase64Url(credential.rawId),
      type: credential.type,
      response: response(credential),
    },
  };
}

/** Has the browser make the passkey the server asks for. */
export function createPasskey(
  options: CreationOptions,
): Promise<BrowserAnswer> {
  const { publicKey } = options;
  return asked(
    navigator.credentials.create({
      publicKey: {
        ...publicKey,
        challenge: fromBase64Url(publicKey.challenge),
        user: { ...publicKey.user, id: fromBase64Url(publicKey.user.id) },
        excludeCredentials: descriptors(publicKey.excludeCredentials),
      } as unknown as PublicKeyCredentialCreationOptions,
    }),
    (credential) => {
      const made = credential.response as AuthenticatorAttestationResponse;
      return {
        attestationObject: toBase64Url(made.attestationObject),
        clientDataJSON: toBase64Url(made.clientDataJSON),
        transports: made.getTransports?.() ?? [],
      };
    },
  );
}

/** Has the browser answer the server's sign-in with a passkey. */
export function answerWithPasskey(
  options: RequestOptions,
): Promise<BrowserAnswer> {
  const { publicKey } = options;
  return asked(
    navigator.credentials.get({
      publicKey: {
        ...publicKey,
        challenge: fromBase64Url(publicKey.challenge),
        allowCredentials: descriptors(publicKey.allowCredentials),
      } as unknown as PublicKeyCredentialRequestOptions,
    }),
    (credential) => {
      const given = credential.response as AuthenticatorAssertionResponse;
      return {
        authenticatorData: toBase64Url(given.authenticatorData),
        clientDataJSON: toBase64Url(given.clientDataJSON),
        signature: toBase64Url(given.signature),
        userHandle:
          given.userHandle === null ? null : toBase64Url(given.userHandle),
      };
    },
  );
}
