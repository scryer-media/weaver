// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * The sign-in provider as Weaver serves it, and the form that edits it. The
 * security settings and the step after first-run setup share both.
 */

export interface OidcProvider {
  displayName: string;
  issuer: string;
  clientId: string;
  hasClientSecret: boolean;
  extraScopes: string[];
  groupsClaim: string;
  requiredGroup: string | null;
  allowedSubject: string | null;
  hasCaCertificate: boolean;
  enabled: boolean;
  passwordLoginDisabled: boolean;
}

export interface OidcProviderForm {
  displayName: string;
  issuer: string;
  clientId: string;
  /** Empty keeps the saved one. */
  clientSecret: string;
  extraScopes: string;
  groupsClaim: string;
  requiredGroup: string;
  allowedSubject: string;
  /** Empty keeps the saved one, unless `caRemoved`. */
  caCertificate: string;
  caRemoved: boolean;
  enabled: boolean;
  passwordLoginDisabled: boolean;
}

export function oidcFormOf(provider: OidcProvider | null): OidcProviderForm {
  return {
    displayName: provider?.displayName ?? "",
    issuer: provider?.issuer ?? "",
    clientId: provider?.clientId ?? "",
    clientSecret: "",
    extraScopes: provider?.extraScopes.join(" ") ?? "",
    groupsClaim: provider?.groupsClaim ?? "groups",
    requiredGroup: provider?.requiredGroup ?? "",
    allowedSubject: provider?.allowedSubject ?? "",
    caCertificate: "",
    caRemoved: false,
    enabled: provider?.enabled ?? true,
    passwordLoginDisabled: provider?.passwordLoginDisabled ?? false,
  };
}

/** What a save or a test of `form` sends. */
export function oidcInputOf(form: OidcProviderForm) {
  return {
    displayName: form.displayName,
    issuer: form.issuer.trim(),
    clientId: form.clientId.trim(),
    ...(form.clientSecret ? { clientSecret: form.clientSecret } : {}),
    extraScopes: form.extraScopes.split(/\s+/).filter(Boolean),
    groupsClaim: form.groupsClaim,
    requiredGroup: form.requiredGroup || null,
    allowedSubject: form.allowedSubject.trim() || null,
    ...(form.caCertificate.trim()
      ? { caCertificate: form.caCertificate }
      : form.caRemoved
        ? { caCertificate: null }
        : {}),
    enabled: form.enabled,
    passwordLoginDisabled: form.passwordLoginDisabled,
  };
}
