// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

export interface SignInActions {
  /** The password and what changes it. */
  password: boolean;
  signOutEverywhere: boolean;
}

/**
 * What Security offers about signing in. The Android app's own window has no
 * session, and without a login there is no password for it to change.
 */
export function signInActions(
  deviceSession: boolean,
  loginEnabled: boolean,
): SignInActions {
  return {
    password: loginEnabled || !deviceSession,
    signOutEverywhere: !deviceSession,
  };
}
