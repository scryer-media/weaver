// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { useMutation, useQuery } from "urql";
import {
  DELETE_OIDC_PROVIDER_MUTATION,
  OIDC_SETTINGS_QUERY,
  SAVE_OIDC_PROVIDER_MUTATION,
  START_OIDC_SUBJECT_LINK_MUTATION,
  TEST_OIDC_PROVIDER_MUTATION,
} from "@/graphql/queries";
import { copyText } from "@/lib/clipboard";
import { useTranslate } from "@/lib/context/translate-context";
import { oidcAddresses, oidcReasonText, oidcRefusalText } from "@/lib/oidc";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import { RecordEditor } from "../../../components/RecordEditor";
import { onTv } from "../../../components/tv";
import { useOidcReason } from "../../../components/use-oidc-reason";
import {
  DangerButton,
  PrimaryButton,
  SecondaryButton,
} from "../../../components/controls";
import {
  needsPasswordCheck,
  type CheckedOutcome,
} from "../../../features/PasswordCheckDialog";
import { settingsIds, testIds } from "../../../testids";
import type { FieldSpec, SettingsBlock } from "../framework";

/**
 * Single sign-on in the security settings: the one provider, the addresses to
 * register with it, and the account that may sign in. The provider is edited in
 * a dialog with its own Save, since the server checks it before keeping it.
 */

interface Provider {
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

interface Form {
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

function formOf(provider: Provider | null): Form {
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

function inputOf(form: Form) {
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

type Settings = { provider: Provider | null };

export function useSingleSignOn(
  runChecked: (attempt: () => Promise<CheckedOutcome>) => Promise<void>,
): { block: SettingsBlock; problem: string | null; dialogs: ReactNode } {
  const t = useTranslate();
  const [{ data }, refetch] = useQuery<{ oidcSettings: Settings }>({
    query: OIDC_SETTINGS_QUERY,
    requestPolicy: "network-only",
  });
  const [, saveProvider] = useMutation<{ saveOidcProvider: Settings }>(
    SAVE_OIDC_PROVIDER_MUTATION,
  );
  const [, testProvider] = useMutation<{
    testOidcProvider: { ok: boolean; code: string | null };
  }>(TEST_OIDC_PROVIDER_MUTATION);
  const [, deleteProvider] = useMutation(DELETE_OIDC_PROVIDER_MUTATION);
  const [, startLink] = useMutation<{ startOidcSubjectLink: string }>(
    START_OIDC_SUBJECT_LINK_MUTATION,
  );

  const provider = data?.oidcSettings.provider ?? null;
  // Why linking an account came back without one.
  const linkReason = useOidcReason();
  const [problem, setProblem] = useState(
    linkReason === null ? null : oidcReasonText(t, linkReason),
  );
  const [form, setForm] = useState<Form | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [tested, setTested] = useState(false);
  const [working, setWorking] = useState<"save" | "test" | "other" | null>(
    null,
  );
  const [removing, setRemoving] = useState(false);
  const [copied, setCopied] = useState<"callback" | "logout" | null>(null);

  const open = () => {
    setForm(formOf(provider));
    setError(null);
    setTested(false);
  };
  const edit = (change: Partial<Form>) => {
    setForm((current) => (current ? { ...current, ...change } : current));
    setError(null);
    setTested(false);
  };

  const save = async (): Promise<CheckedOutcome> => {
    if (form === null) return "done";
    setWorking("save");
    setError(null);
    setTested(false);
    const result = await saveProvider({ input: inputOf(form) });
    setWorking(null);
    if (needsPasswordCheck(result.error)) return "password";
    if (result.error) {
      setError(oidcRefusalText(t, result.error));
      return "done";
    }
    setForm(null);
    refetch({ requestPolicy: "network-only" });
    return "done";
  };

  const test = async () => {
    if (form === null) return;
    setWorking("test");
    setError(null);
    setTested(false);
    const result = await testProvider({ input: inputOf(form) });
    setWorking(null);
    const answer = result.data?.testOidcProvider;
    if (result.error) {
      setError(oidcRefusalText(t, result.error));
    } else if (answer?.ok) {
      setTested(true);
    } else {
      setError(oidcReasonText(t, answer?.code ?? ""));
    }
  };

  const remove = async (): Promise<CheckedOutcome> => {
    setWorking("other");
    const result = await deleteProvider({});
    setWorking(null);
    if (needsPasswordCheck(result.error)) return "password";
    setRemoving(false);
    setProblem(result.error ? oidcRefusalText(t, result.error) : null);
    refetch({ requestPolicy: "network-only" });
    return "done";
  };

  const link = async (): Promise<CheckedOutcome> => {
    setProblem(null);
    setWorking("other");
    const result = await startLink({});
    if (needsPasswordCheck(result.error)) {
      setWorking(null);
      return "password";
    }
    const path = result.data?.startOidcSubjectLink;
    if (result.error || path === undefined) {
      setWorking(null);
      setProblem(
        result.error
          ? oidcRefusalText(t, result.error)
          : t("next.oidc.reason.unknown"),
      );
      return "done";
    }
    // The path is under this Weaver's base address.
    window.location.assign(new URL(path.replace(/^\/+/, ""), document.baseURI));
    return "done";
  };

  const addresses = oidcAddresses(document.baseURI);
  const address = (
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

  const block: SettingsBlock = {
    kind: "section",
    id: "single-sign-on",
    title: t("next.oidc.title"),
    note:
      provider === null
        ? t("next.security.notConfigured")
        : provider.enabled
          ? t("next.oidc.on")
          : t("next.oidc.off"),
    fields: [
      {
        id: "oidcProvider",
        label: provider?.displayName ?? t("next.oidc.provider"),
        keywords: `oidc openid connect sso ${provider?.issuer ?? ""}`,
        control: {
          kind: "custom",
          control:
            provider === null ? (
              <PrimaryButton
                icon="add"
                onClick={open}
                disabled={data === undefined}
                testId={settingsIds.oidcEdit}
              >
                {t("next.oidc.setUp")}
              </PrimaryButton>
            ) : (
              <div className="flex min-w-0 flex-wrap items-center gap-3 sm:flex-nowrap">
                <SecondaryButton
                  icon="edit"
                  onClick={open}
                  testId={settingsIds.oidcEdit}
                >
                  {t("next.oidc.edit")}
                </SecondaryButton>
                <DangerButton
                  icon="remove"
                  onClick={() => setRemoving(true)}
                  testId={settingsIds.oidcRemove}
                >
                  {t("next.oidc.remove")}
                </DangerButton>
              </div>
            ),
        },
      },
      ...(provider === null
        ? []
        : [
            {
              id: "oidcAccount",
              label: t("next.oidc.account"),
              keywords: "oidc subject account",
              control: {
                kind: "custom" as const,
                control: (
                  <div className="flex min-w-0 flex-wrap items-center gap-3">
                    <span className="min-w-0 font-wv-mono text-[12px] break-all text-wv-fg select-text">
                      {provider.allowedSubject ?? t("next.job.none")}
                    </span>
                    <SecondaryButton
                      icon="pasteLink"
                      onClick={() => void runChecked(link)}
                      disabled={working !== null}
                      testId={settingsIds.oidcLink}
                    >
                      {t("next.oidc.useMyAccount")}
                    </SecondaryButton>
                  </div>
                ),
              },
            },
          ]),
      address(
        "callback",
        t("next.oidc.callbackAddress"),
        settingsIds.oidcCopyCallback,
      ),
      address(
        "logout",
        t("next.oidc.logoutAddress"),
        settingsIds.oidcCopyLogout,
      ),
    ],
  };

  const text = (
    id: keyof Form & string,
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

  const savedCa = Boolean(provider?.hasCaCertificate) && !form?.caRemoved;

  const dialogs = (
    <>
      <RecordEditor
        open={form !== null}
        testId={testIds.dialog("oidc-provider")}
        title={provider?.displayName ?? t("next.oidc.setUp")}
        width={620}
        error={error}
        busy={working !== null}
        onSave={() => void runChecked(save)}
        onDismiss={() => setForm(null)}
        extraActions={
          <SecondaryButton
            icon="test"
            onClick={() => void test()}
            disabled={working !== null}
            testId={settingsIds.oidcTest}
          >
            {working === "test" ? t("next.oidc.testing") : t("next.oidc.test")}
          </SecondaryButton>
        }
        sections={[
          {
            id: "oidc-provider",
            title: t("next.oidc.provider"),
            fields: [
              {
                id: "enabled",
                label: t("next.oidc.enabled"),
                control: {
                  kind: "toggle",
                  value: form?.enabled ?? false,
                  onChange: (enabled) => edit({ enabled }),
                },
              },
              text("displayName", t("next.oidc.displayName"), { mono: false }),
              text("issuer", t("next.oidc.issuer"), { type: "url" }),
              text("clientId", t("next.oidc.clientId")),
              text("clientSecret", t("next.oidc.clientSecret"), {
                type: "password",
                placeholder: provider?.hasClientSecret
                  ? t("next.oidc.saved")
                  : undefined,
              }),
              text("extraScopes", t("next.oidc.extraScopes")),
              {
                id: "caCertificate",
                label: t("next.oidc.caCertificate"),
                stacked: true,
                control: {
                  kind: "textarea",
                  value: form?.caCertificate ?? "",
                  rows: 4,
                  secret: true,
                  placeholder: savedCa
                    ? t("next.oidc.saved")
                    : "-----BEGIN CERTIFICATE-----",
                  onChange: (caCertificate) => edit({ caCertificate }),
                },
              },
              ...(savedCa
                ? [
                    {
                      id: "caRemove",
                      label: t("next.oidc.caRemove"),
                      control: {
                        kind: "custom" as const,
                        control: (
                          <SecondaryButton
                            icon="remove"
                            onClick={() => edit({ caRemoved: true })}
                          >
                            {t("next.common.remove")}
                          </SecondaryButton>
                        ),
                      },
                    },
                  ]
                : []),
            ],
          },
          {
            id: "oidc-access",
            title: t("next.oidc.access"),
            fields: [
              text("allowedSubject", t("next.oidc.account")),
              text("requiredGroup", t("next.oidc.requiredGroup")),
              text("groupsClaim", t("next.oidc.groupsClaim")),
              {
                id: "passwordLoginDisabled",
                label: t("next.oidc.providerOnly"),
                control: {
                  kind: "toggle",
                  value: form?.passwordLoginDisabled ?? false,
                  onChange: (passwordLoginDisabled) =>
                    edit({ passwordLoginDisabled }),
                },
              },
            ],
          },
        ]}
      >
        {tested ? (
          <div
            role="status"
            className="px-4 py-4 text-[12.5px] text-wv-fg sm:px-6"
          >
            {t("next.oidc.testOk")}
          </div>
        ) : null}
      </RecordEditor>

      <ConfirmDialog
        open={removing}
        testId={testIds.dialog("oidc-remove")}
        title={t("next.oidc.remove")}
        busy={working !== null}
        destructive
        confirmLabel={t("next.oidc.remove")}
        body={t("next.oidc.removeBody", { name: provider?.displayName ?? "" })}
        onConfirm={() => void runChecked(remove)}
        onDismiss={() => setRemoving(false)}
      />
    </>
  );

  return { block, problem, dialogs };
}
