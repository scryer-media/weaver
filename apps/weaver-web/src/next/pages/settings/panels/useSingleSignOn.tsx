// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { useMutation, useQuery } from "urql";
import {
  DELETE_OIDC_PROVIDER_MUTATION,
  OIDC_SETTINGS_QUERY,
} from "@/graphql/queries";
import { androidApp } from "@/lib/android-bridge";
import { useTranslate } from "@/lib/context/translate-context";
import {
  oidcReasonText,
  oidcRefusalText,
  singleSignOnParts,
  type SingleSignOnParts,
} from "@/lib/oidc";
import { oidcFormOf } from "@/lib/oidc-provider";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import { RecordEditor } from "../../../components/RecordEditor";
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
import {
  useOidcAddressFields,
  useOidcProviderEditor,
  type OidcSettings,
} from "../../../features/oidc-provider-editor";
import { settingsIds, testIds } from "../../../testids";
import type { SettingsBlock } from "../framework";

/**
 * Single sign-on in the security settings: the one provider, the addresses to
 * register with it, and the account that may sign in. The provider is edited in
 * a dialog with its own Save, since the server checks it before keeping it.
 */

export function useSingleSignOn(
  runChecked: (attempt: () => Promise<CheckedOutcome>) => Promise<void>,
): SingleSignOnParts<SettingsBlock, ReactNode> {
  const app = androidApp();
  const t = useTranslate();
  const [{ data }, refetch] = useQuery<{ oidcSettings: OidcSettings }>({
    query: OIDC_SETTINGS_QUERY,
    requestPolicy: "network-only",
    pause: app !== null,
  });
  const [, deleteProvider] = useMutation(DELETE_OIDC_PROVIDER_MUTATION);
  const editor = useOidcProviderEditor();
  const addresses = useOidcAddressFields();
  const { form, edit, working, setWorking, text } = editor;

  const provider = data?.oidcSettings.provider ?? null;
  // Why linking an account came back without one.
  const linkReason = useOidcReason();
  const [problem, setProblem] = useState(
    linkReason === null ? null : oidcReasonText(t, linkReason),
  );
  const [removing, setRemoving] = useState(false);

  const open = () => editor.show(oidcFormOf(provider));

  const save = async (): Promise<CheckedOutcome> => {
    if (form === null) return "done";
    const outcome = await editor.save(form);
    if (outcome.kind === "password") return "password";
    if (outcome.kind === "refused") return "done";
    editor.show(null);
    refetch({ requestPolicy: "network-only" });
    return "done";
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
    const outcome = await editor.link();
    if (outcome.kind === "password") return "password";
    if (outcome.kind === "refused") setProblem(outcome.text);
    return "done";
  };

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
      addresses.callback,
      addresses.logout,
    ],
  };

  const savedCa = Boolean(provider?.hasCaCertificate) && !form?.caRemoved;

  const dialogs = (
    <>
      <RecordEditor
        open={form !== null}
        testId={testIds.dialog("oidc-provider")}
        title={provider?.displayName ?? t("next.oidc.setUp")}
        width={620}
        error={editor.error}
        busy={working !== null}
        onSave={() => void runChecked(save)}
        onDismiss={() => editor.show(null)}
        extraActions={
          <SecondaryButton
            icon="test"
            onClick={() => void editor.test()}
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
              ...editor.connectionFields(provider?.hasClientSecret === true),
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
        {editor.tested ? (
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

  return singleSignOnParts(app, { block, problem, dialogs });
}
