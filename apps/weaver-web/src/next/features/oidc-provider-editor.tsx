// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useState } from "react";
import { useMutation } from "urql";
import {
  SAVE_OIDC_PROVIDER_MUTATION,
  START_OIDC_SUBJECT_LINK_MUTATION,
  TEST_OIDC_PROVIDER_MUTATION,
} from "@/graphql/queries";
import { copyText } from "@/lib/clipboard";
import { useTranslate } from "@/lib/context/translate-context";
import {
  oidcAddresses,
  oidcReasonText,
  oidcRefusalText,
  type OidcReason,
} from "@/lib/oidc";
import {
  oidcInputOf,
  type OidcProvider,
  type OidcProviderForm,
} from "@/lib/oidc-provider";
import { SecondaryButton } from "../components/controls";
import { onTv } from "../components/tv-frame";
import type { FieldSpec } from "../pages/settings/framework";
import { settingsIds } from "../testids";
import { needsPasswordCheck } from "./PasswordCheckDialog";

/**
 * Editing the sign-in provider: the form, its fields, and the requests that
 * test it, save it and link the operator's account. The security settings and
 * the step after first-run setup draw it in their own frames.
 */

export type OidcSettings = { provider: OidcProvider | null };

/** How a request for a change ended; `password` asks for a recent password check. */
export type OidcOutcome<T> =
  | { kind: "done"; value: T }
  | { kind: "password" }
  | { kind: "refused"; text: string };

export type OidcWorking = "save" | "test" | "other";

/** `initial` is what the editor opens with; without it there is no form yet. */
export function useOidcProviderEditor(initial?: {
  form: OidcProviderForm;
  error: string | null;
}) {
  const t = useTranslate();
  const [, saveProvider] = useMutation<{ saveOidcProvider: OidcSettings }>(
    SAVE_OIDC_PROVIDER_MUTATION,
  );
  const [, testProvider] = useMutation<{
    testOidcProvider: { ok: boolean; reason: OidcReason | null };
  }>(TEST_OIDC_PROVIDER_MUTATION);
  const [, startLink] = useMutation<{ startOidcSubjectLink: string }>(
    START_OIDC_SUBJECT_LINK_MUTATION,
  );

  const [form, setForm] = useState<OidcProviderForm | null>(
    initial?.form ?? null,
  );
  const [error, setError] = useState<string | null>(initial?.error ?? null);
  const [tested, setTested] = useState(false);
  const [working, setWorking] = useState<OidcWorking | null>(null);

  // The browser may bring this page back as it was left for the provider.
  useEffect(() => {
    const restored = (event: PageTransitionEvent) => {
      if (event.persisted) setWorking(null);
    };
    window.addEventListener("pageshow", restored);
    return () => window.removeEventListener("pageshow", restored);
  }, []);

  const show = (next: OidcProviderForm | null) => {
    setForm(next);
    setError(null);
    setTested(false);
  };
  const edit = (change: Partial<OidcProviderForm>) => {
    setForm((current) => (current ? { ...current, ...change } : current));
    setError(null);
    setTested(false);
  };

  /** Saves `next`; the provider as it was kept. */
  const save = async (
    next: OidcProviderForm,
  ): Promise<OidcOutcome<OidcProvider | null>> => {
    setWorking("save");
    setError(null);
    setTested(false);
    const result = await saveProvider({ input: oidcInputOf(next) });
    setWorking(null);
    if (needsPasswordCheck(result.error)) return { kind: "password" };
    if (result.error) {
      const text = oidcRefusalText(t, result.error);
      setError(text);
      return { kind: "refused", text };
    }
    return {
      kind: "done",
      value: result.data?.saveOidcProvider.provider ?? null,
    };
  };

  const test = async () => {
    if (form === null) return;
    setWorking("test");
    setError(null);
    setTested(false);
    const result = await testProvider({ input: oidcInputOf(form) });
    setWorking(null);
    const answer = result.data?.testOidcProvider;
    if (result.error) {
      setError(oidcRefusalText(t, result.error));
    } else if (answer?.ok) {
      setTested(true);
    } else {
      setError(oidcReasonText(t, answer?.reason ?? ""));
    }
  };

  /** Leaves this page for the provider, to link the account signed in there. */
  const link = async (leaving?: () => void): Promise<OidcOutcome<null>> => {
    setWorking("other");
    const result = await startLink({});
    if (needsPasswordCheck(result.error)) {
      setWorking(null);
      return { kind: "password" };
    }
    const path = result.data?.startOidcSubjectLink;
    if (result.error || path === undefined) {
      setWorking(null);
      return {
        kind: "refused",
        text: result.error
          ? oidcRefusalText(t, result.error)
          : t("next.oidc.reason.unknown"),
      };
    }
    leaving?.();
    // The path is under this Weaver's base address.
    window.location.assign(new URL(path.replace(/^\/+/, ""), document.baseURI));
    return { kind: "done", value: null };
  };

  const text = (
    id: keyof OidcProviderForm & string,
    label: string,
    extra?: { type?: "password" | "url"; placeholder?: string; mono?: boolean },
  ): FieldSpec => ({
    id,
    label,
    control: {
      kind: "text",
      secret: true,
      ...extra,
      value: form === null ? "" : String(form[id]),
      onChange: (next) => edit({ [id]: next }),
    },
  });

  /** The fields that say which provider it is and who Weaver is to it. */
  const connectionFields = (hasClientSecret: boolean): FieldSpec[] => [
    text("displayName", t("next.oidc.displayName"), { mono: false }),
    text("issuer", t("next.oidc.issuer"), { type: "url" }),
    text("clientId", t("next.oidc.clientId")),
    text("clientSecret", t("next.oidc.clientSecret"), {
      type: "password",
      placeholder: hasClientSecret ? t("next.oidc.saved") : undefined,
    }),
  ];

  return {
    form,
    show,
    edit,
    error,
    setError,
    tested,
    working,
    setWorking,
    save,
    test,
    link,
    text,
    connectionFields,
  };
}

/** The addresses to register with the provider, each with its copy button. */
export function useOidcAddressFields(): Record<
  "callback" | "logout",
  FieldSpec
> {
  const t = useTranslate();
  const [copied, setCopied] = useState<"callback" | "logout" | null>(null);
  const addresses = oidcAddresses(document.baseURI);
  const field = (
    which: "callback" | "logout",
    label: string,
    testId: string,
  ): FieldSpec => ({
    id: `oidc-${which}`,
    label,
    keywords: addresses[which],
    control: {
      kind: "custom",
      summary: addresses[which],
      control: (
        <div className="flex min-w-0 flex-wrap items-center gap-3">
          <span className="min-w-0 font-wv-mono text-[12px] break-all text-wv-fg select-text">
            {addresses[which]}
          </span>
          {onTv() ? null : (
            <SecondaryButton
              icon={copied === which ? "copied" : "copy"}
              testId={testId}
              onClick={() => {
                void copyText(addresses[which]).then((taken) =>
                  setCopied(taken ? which : null),
                );
              }}
            >
              {copied === which
                ? t("next.security.copied")
                : t("next.oidc.copyAddress")}
            </SecondaryButton>
          )}
        </div>
      ),
    },
  });
  return {
    callback: field(
      "callback",
      t("next.oidc.callbackAddress"),
      settingsIds.oidcCopyCallback,
    ),
    logout: field(
      "logout",
      t("next.oidc.logoutAddress"),
      settingsIds.oidcCopyLogout,
    ),
  };
}
