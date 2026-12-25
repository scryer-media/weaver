// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { BrandLockup } from "@/lib/brand";
import { useTranslate } from "@/lib/context/translate-context";
import {
  LOGIN_RESET_COMMANDS,
  useSignInForm,
  useSignInWays,
} from "@/lib/login-required";
import {
  oidcReasonText,
  oidcStartUrl,
  takeOidcReasonFromPage,
} from "@/lib/oidc";
import { passkeysSupported } from "@/lib/passkeys";
import { tvSafe } from "@/lib/tv-safe-area";
import { cn } from "@/lib/utils";
import {
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "../components/controls";
import { settingsIds } from "../testids";

/**
 * The Next interface's sign-in page: the lockup, two fields and a button.
 *
 * It is loaded on its own rather than with the rest of the Next tree, so a
 * signed-out browser downloads nothing it cannot use yet.
 */
export default function LoginPage() {
  const t = useTranslate();
  const form = useSignInForm(t);
  const ways = useSignInWays();
  const [showReset, setShowReset] = useState(false);
  // Why a sign-in with the provider came back here, until the next try.
  const [providerError] = useState(takeOidcReasonFromPage);
  const error =
    form.error ??
    (providerError === null || form.busy
      ? null
      : oidcReasonText(t, providerError));

  const problem = error ? (
    <div
      id="error"
      role="alert"
      className="text-[12.5px] leading-[1.45] text-wv-error-text"
    >
      {error}
    </div>
  ) : null;

  const signInWithProvider = () => {
    window.location.assign(
      oidcStartUrl(document.baseURI, window.location.href),
    );
  };
  // Alone it is the page's one action; beside the password form it is the second.
  const ProviderButton = ways.password ? SecondaryButton : PrimaryButton;
  const providerButton =
    ways.provider === null ? null : (
      <ProviderButton
        onClick={signInWithProvider}
        className="w-full justify-center"
        testId={settingsIds.loginProvider}
      >
        {t("next.login.withProvider", { name: ways.provider })}
      </ProviderButton>
    );

  const passkeyButton =
    ways.passkey && passkeysSupported() ? (
      <SecondaryButton
        icon="password"
        onClick={form.signInWithPasskey}
        disabled={form.busy}
        className="w-full justify-center"
        testId={settingsIds.loginPasskey}
      >
        {t("next.login.withPasskey")}
      </SecondaryButton>
    ) : null;
  const recovery = form.step === "recoveryCode";
  const codeLabel = t(recovery ? "next.login.recoveryCode" : "next.login.code");

  return (
    <div
      className={cn(
        "flex min-h-dvh items-center justify-center bg-wv-app p-6 text-wv-fg",
        tvSafe("screen"),
      )}
    >
      <div className="flex w-full max-w-[340px] flex-col items-stretch gap-8">
        <BrandLockup className="h-[26px] w-auto self-center text-wv-strong" />

        {form.step !== "credentials" ? (
          <form
            onSubmit={form.submit}
            className="flex flex-col gap-4 border border-wv-control bg-wv-chrome p-6 shadow-wv-menu wv-touch:rounded-wv-card wv-touch:border-wv-card-edge wv-touch:bg-wv-card wv-touch:shadow-none"
          >
            <Field label={codeLabel} htmlFor="code">
              <TextField
                key={form.step}
                id="code"
                label={codeLabel}
                value={form.code}
                onChange={form.setCode}
                autoComplete={recovery ? "off" : "one-time-code"}
                autoFocus
                className="w-full"
                testId={settingsIds.loginCode}
              />
            </Field>
            {problem}
            <PrimaryButton
              type="submit"
              disabled={!form.canSubmit}
              className="mt-1 w-full justify-center"
              testId={settingsIds.loginSubmit}
            >
              {form.busy ? t("next.login.signingIn") : t("next.login.submit")}
            </PrimaryButton>
            <SecondaryButton
              onClick={() => form.askFor(recovery ? "code" : "recoveryCode")}
              disabled={form.busy}
              className="w-full justify-center"
              testId={settingsIds.loginCodeKind}
            >
              {t(recovery ? "next.login.useCode" : "next.login.useRecovery")}
            </SecondaryButton>
            <SecondaryButton
              onClick={() => form.askFor("credentials")}
              disabled={form.busy}
              className="w-full justify-center"
              testId={settingsIds.loginCodeCancel}
            >
              {t("action.cancel")}
            </SecondaryButton>
          </form>
        ) : ways.password ? (
          <form
            onSubmit={form.submit}
            className="flex flex-col gap-4 border border-wv-control bg-wv-chrome p-6 shadow-wv-menu wv-touch:rounded-wv-card wv-touch:border-wv-card-edge wv-touch:bg-wv-card wv-touch:shadow-none"
          >
            <Field label={t("next.login.username")} htmlFor="username">
              <TextField
                id="username"
                label={t("next.login.username")}
                value={form.username}
                onChange={form.setUsername}
                autoComplete="username"
                autoFocus
                className="w-full"
              />
            </Field>
            <Field label={t("next.login.password")} htmlFor="password">
              <TextField
                id="password"
                type="password"
                label={t("next.login.password")}
                value={form.password}
                onChange={form.setPassword}
                autoComplete="current-password"
                className="w-full"
              />
            </Field>
            <label className="flex items-center gap-2 text-[12px] text-wv-muted wv-touch:min-h-11 wv-touch:gap-3 wv-touch:text-[13px]">
              <input
                type="checkbox"
                className="wv-touch:size-5"
                checked={form.remember}
                onChange={(event) => form.setRemember(event.target.checked)}
              />{" "}
              Remember this browser for 30 days
            </label>
            {problem}
            <PrimaryButton
              type="submit"
              disabled={!form.canSubmit}
              className="mt-1 w-full justify-center"
              testId={settingsIds.loginSubmit}
            >
              {form.busy ? t("next.login.signingIn") : t("next.login.submit")}
            </PrimaryButton>
            {passkeyButton}
            {providerButton}
          </form>
        ) : (
          <div className="flex flex-col gap-4 border border-wv-control bg-wv-chrome p-6 shadow-wv-menu wv-touch:rounded-wv-card wv-touch:border-wv-card-edge wv-touch:bg-wv-card wv-touch:shadow-none">
            {problem}
            {providerButton}
            {passkeyButton}
          </div>
        )}

        <div className="flex flex-col items-center gap-3">
          <button
            type="button"
            aria-expanded={showReset}
            onClick={() => setShowReset((current) => !current)}
            className="cursor-pointer text-[12px] text-wv-muted hover:text-wv-fg wv-touch:min-h-11 wv-touch:px-3 wv-touch:text-[13px]"
          >
            {t("next.login.forgot")}
          </button>
          {showReset ? (
            <div className="flex w-full flex-col gap-3 border border-wv-hairline bg-wv-chrome p-4 text-[12px] leading-[1.5] text-wv-muted wv-touch:rounded-wv-card wv-touch:border-wv-card-edge wv-touch:bg-wv-card">
              <p>{t("next.login.resetHelp")}</p>
              <ResetCommand
                label={t("next.login.docker")}
                command={LOGIN_RESET_COMMANDS.docker}
              />
              <ResetCommand
                label={t("next.login.bareMetal")}
                command={LOGIN_RESET_COMMANDS.bareMetal}
              />
              <p>
                Without bootstrap credentials, use the one-time code shown at
                startup after resetting login. Remove the reset override when
                setup is complete.
              </p>
            </div>
          ) : null}
        </div>
      </div>
    </div>
  );
}

function Field({
  label,
  htmlFor,
  children,
}: {
  label: string;
  htmlFor: string;
  children: React.ReactNode;
}) {
  return (
    <div className="flex flex-col gap-[7px]">
      <label
        htmlFor={htmlFor}
        className="text-[12px] font-medium text-wv-secondary"
      >
        {label}
      </label>
      {children}
    </div>
  );
}

function ResetCommand({ label, command }: { label: string; command: string }) {
  return (
    <div className="flex flex-col gap-1">
      <div className="font-medium text-wv-fg">{label}</div>
      <code className="block break-all bg-wv-input px-2 py-1.5 font-wv-mono text-[11px] text-wv-fg">
        {command}
      </code>
    </div>
  );
}
