// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { useQuery } from "urql";
import { OIDC_SETTINGS_QUERY } from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { LoadingMark } from "@/lib/loading-mark";
import {
  oidcReasonText,
  oidcRefusalText,
  takeOidcReasonFromPage,
} from "@/lib/oidc";
import { oidcFormOf, type OidcProvider } from "@/lib/oidc-provider";
import {
  beforeLinking,
  carrySetupSignIn,
  setupSignInReturn,
  type SetupSignInEntry,
  type SetupSignInReturn,
} from "@/lib/setup-sign-in";
import { PrimaryButton, SecondaryButton } from "../components/controls";
import {
  ErrorLine,
  SetupFrame,
  SetupHeading,
  SINGLE_SIGN_ON_DOC,
} from "../pages/SetupPage";
import { FieldRows } from "../pages/settings/framework";
import { settingsIds } from "../testids";
import {
  useOidcAddressFields,
  useOidcProviderEditor,
  type OidcSettings,
} from "./oidc-provider-editor";
import { usePasswordCheck, type CheckedOutcome } from "./PasswordCheckDialog";

/** Setting rows across the frame, in line with its heading and buttons. */
const ROWS = "-mx-4 flex flex-col border-t border-wv-hairline sm:-mx-6";

type View =
  | { kind: "offer" }
  | { kind: "form"; saved: OidcProvider | null }
  | { kind: "linked"; provider: OidcProvider };

/** What the page load that shows the step begins from. */
interface Start {
  provider: OidcProvider | null;
  /** Why linking the account came back without one. */
  error: string | null;
  view: "offer" | SetupSignInReturn;
}

/**
 * The step after first-run setup: link single sign-on to the administrator who
 * just signed in, or skip it. The provider is saved turned off, the account is
 * linked at the provider, and the provider is turned on when the browser comes
 * back with it.
 */
export default function SetupSignIn({
  entry,
  onDone,
}: {
  entry: SetupSignInEntry;
  onDone: () => void;
}) {
  switch (entry) {
    case "offer":
      return (
        <SignInStep
          start={{ provider: null, error: null, view: "offer" }}
          onDone={onDone}
        />
      );
    case "linking":
      return <ReturnedStep onDone={onDone} />;
  }
}

/** Reads what the provider's answer left behind, then shows the step from it. */
function ReturnedStep({ onDone }: { onDone: () => void }) {
  const t = useTranslate();
  const [reason] = useState(takeOidcReasonFromPage);
  const [{ data, error }] = useQuery<{ oidcSettings: OidcSettings }>({
    query: OIDC_SETTINGS_QUERY,
    requestPolicy: "network-only",
  });
  // The first answer is held: the step it opens must outlive a later request.
  const [start, setStart] = useState<Start | null>(null);
  if (start === null && (data || error)) {
    const provider = data?.oidcSettings.provider ?? null;
    setStart({
      provider,
      error:
        reason !== null
          ? oidcReasonText(t, reason)
          : error
            ? oidcRefusalText(t, error)
            : null,
      view: setupSignInReturn(provider, reason),
    });
  }
  if (start === null) {
    return (
      <div
        className="flex h-dvh items-center justify-center bg-wv-app"
        aria-hidden="true"
      >
        <LoadingMark className="h-10" reveal />
      </div>
    );
  }
  return <SignInStep start={start} onDone={onDone} />;
}

/** `start` is read once: a later answer never replaces what is being typed. */
function SignInStep({ start, onDone }: { start: Start; onDone: () => void }) {
  const t = useTranslate();
  const [view, setView] = useState<View>(() => firstView(start));
  const editor = useOidcProviderEditor(
    start.view === "offer"
      ? undefined
      : { form: oidcFormOf(start.provider), error: start.error },
  );
  const addresses = useOidcAddressFields();
  const passwordCheck = usePasswordCheck();

  const openForm = () => {
    editor.show(oidcFormOf(null));
    setView({ kind: "form", saved: null });
  };

  const enable = async (provider: OidcProvider): Promise<CheckedOutcome> => {
    const outcome = await editor.save({
      ...oidcFormOf(provider),
      enabled: true,
    });
    switch (outcome.kind) {
      case "password":
        return "password";
      case "refused":
        return "done";
      case "done":
        setView({ kind: "linked", provider: outcome.value ?? provider });
        return "done";
    }
  };

  // The account came back linked: the provider can be turned on now.
  const enabling = useRef(false);
  useEffect(() => {
    const provider = start.provider;
    if (start.view !== "enable" || provider === null || enabling.current) {
      return;
    }
    enabling.current = true;
    void passwordCheck.run(() => enable(provider));
  });

  const link = async (): Promise<CheckedOutcome> => {
    if (view.kind !== "form" || editor.form === null) return "done";
    const saved = await editor.save(beforeLinking(editor.form));
    if (saved.kind === "password") return "password";
    if (saved.kind === "refused") return "done";
    setView({ kind: "form", saved: saved.value });
    const left = await editor.link(() => carrySetupSignIn("linking"));
    if (left.kind === "password") return "password";
    if (left.kind === "refused") editor.setError(left.text);
    return "done";
  };

  const busy = editor.working !== null;
  const skip = (
    <SecondaryButton onClick={onDone} className="w-full justify-center">
      {t("next.firstRun.provider.skip")}
    </SecondaryButton>
  );

  return (
    <SetupFrame welcome={false}>
      <SetupHeading
        title={t("next.oidc.title")}
        doc={{ href: SINGLE_SIGN_ON_DOC, label: t("next.firstRun.readMore") }}
      />
      {view.kind === "offer" ? (
        <div className="flex flex-col gap-3">
          <PrimaryButton
            onClick={openForm}
            className="w-full justify-center"
            testId={settingsIds.oidcEdit}
          >
            {t("next.oidc.setUp")}
          </PrimaryButton>
          {skip}
        </div>
      ) : view.kind === "form" ? (
        <>
          <div className={ROWS}>
            <FieldRows
              fields={[
                // Each field under its label, as the account step before it.
                ...editor
                  .connectionFields(view.saved?.hasClientSecret === true)
                  .map((field) => ({
                    ...field,
                    stacked: true,
                    control:
                      field.control.kind === "text"
                        ? { ...field.control, className: "w-full" }
                        : field.control,
                  })),
                { ...addresses.callback, stacked: true },
              ]}
            />
          </div>
          {editor.error ? <ErrorLine>{editor.error}</ErrorLine> : null}
          {editor.tested ? (
            <div role="status" className="text-[12.5px] text-wv-fg">
              {t("next.oidc.testOk")}
            </div>
          ) : null}
          <div className="flex flex-col gap-3">
            <SecondaryButton
              icon="test"
              onClick={() => void editor.test()}
              disabled={busy}
              className="w-full justify-center"
              testId={settingsIds.oidcTest}
            >
              {editor.working === "test"
                ? t("next.oidc.testing")
                : t("next.oidc.test")}
            </SecondaryButton>
            <PrimaryButton
              onClick={() => void passwordCheck.run(link)}
              disabled={busy}
              className="w-full justify-center"
              testId={settingsIds.oidcLink}
            >
              {t("next.vpn.linkAction")}
            </PrimaryButton>
            {skip}
          </div>
        </>
      ) : (
        <>
          <div className={ROWS}>
            <FieldRows
              fields={[
                {
                  id: "oidcProvider",
                  label: t("next.oidc.provider"),
                  control: { kind: "static", value: view.provider.displayName },
                },
                {
                  id: "oidcAccount",
                  label: t("next.oidc.account"),
                  control: {
                    kind: "static",
                    value: view.provider.allowedSubject,
                  },
                },
              ]}
            />
          </div>
          <div role="status" className="text-[12.5px] text-wv-fg">
            {t("next.vpn.linked")}
          </div>
          <PrimaryButton onClick={onDone} className="w-full justify-center">
            {t("next.firstRun.continue")}
          </PrimaryButton>
        </>
      )}
      {passwordCheck.dialog}
    </SetupFrame>
  );
}

function firstView(start: Start): View {
  switch (start.view) {
    case "offer":
      return { kind: "offer" };
    case "form":
    case "enable":
      return { kind: "form", saved: start.provider };
    case "linked":
      return start.provider
        ? { kind: "linked", provider: start.provider }
        : { kind: "form", saved: null };
  }
}
