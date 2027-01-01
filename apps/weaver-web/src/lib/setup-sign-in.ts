// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { AndroidForm } from "@/lib/android-bridge";
import type { OidcProvider, OidcProviderForm } from "@/lib/oidc-provider";

/**
 * The single sign-on step between first-run setup and the app.
 *
 * Setup reloads the page, and linking an account leaves it for the provider,
 * so the step is carried across one page load in the tab's own storage. It is
 * taken out as the next page loads: a reload during the step opens the app.
 */

/** Why this page load shows the step: setup just finished, or the provider was asked. */
export type SetupSignInEntry = "offer" | "linking";

const KEY = "weaver.setup-sign-in";

type EntryStorage = Pick<Storage, "getItem" | "setItem" | "removeItem">;

function entryOf(value: string | null): SetupSignInEntry | null {
  return value === "offer" || value === "linking" ? value : null;
}

/** Has the next page load show the step; without storage it opens the app. */
export function carrySetupSignIn(
  entry: SetupSignInEntry,
  storage: () => EntryStorage = () => window.sessionStorage,
): void {
  try {
    storage().setItem(KEY, entry);
  } catch {
    // Storage is turned off in this browser.
  }
}

/**
 * Offers the step after setup. The Android app opens no other site in its
 * page, so an account cannot be linked from there.
 */
export function offerSetupSignIn(
  app: AndroidForm | null,
  storage?: () => EntryStorage,
): void {
  if (app === null) carrySetupSignIn("offer", storage);
}

/** Takes out what the page before this one carried over. */
export function takeSetupSignIn(
  storage: () => EntryStorage = () => window.sessionStorage,
): SetupSignInEntry | null {
  try {
    const held = storage();
    const entry = entryOf(held.getItem(KEY));
    held.removeItem(KEY);
    return entry;
  } catch {
    return null;
  }
}

/** The entry this page load began with. */
export const setupSignInEntry: SetupSignInEntry | null =
  typeof window === "undefined" ? null : takeSetupSignIn();

/** What the step shows once the provider has sent the browser back. */
export type SetupSignInReturn = "form" | "enable" | "linked";

/**
 * Coming back without a reason is not proof of a link: the operator may have
 * pressed Back at the provider. The saved provider says whether there is one.
 */
export function setupSignInReturn(
  provider: OidcProvider | null,
  reason: string | null,
): SetupSignInReturn {
  if (reason !== null || !provider?.allowedSubject) return "form";
  return provider.enabled ? "linked" : "enable";
}

/**
 * The form to save before the account is known. A provider cannot be turned on
 * without an account or group that may sign in, so it is saved turned off. An
 * account linked before goes too: it may be one of another provider, and an
 * account found on the way back is then the one just linked.
 */
export function beforeLinking(form: OidcProviderForm): OidcProviderForm {
  return { ...form, allowedSubject: "", enabled: false };
}
