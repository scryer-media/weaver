// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState, type ReactNode } from "react";
import { authHeaders } from "@/graphql/client";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { refusalCode, type FailedRequest } from "@/lib/refusal";
import { Dialog, DismissButton } from "../components/Dialog";
import { PrimaryButton, TextField } from "../components/controls";

/**
 * What an attempt reports: finished (it handled its own success or failure),
 * or refused until this browser session proves its password again.
 */
export type CheckedOutcome = "done" | "password";

/** Whether a GraphQL failure is the server asking for a recent password check. */
export function needsPasswordCheck(error: FailedRequest | undefined): boolean {
  return Boolean(
    error?.graphQLErrors.some(
      (entry) => refusalCode(entry.extensions?.code) === "REAUTH_REQUIRED",
    ),
  );
}

/** Has the server check the password; resolves to why it refused, or null once it accepted. */
async function verifyPassword(
  t: Translate,
  password: string,
): Promise<string | null> {
  try {
    const response = await fetch(new URL("api/auth/verify", document.baseURI), {
      method: "POST",
      headers: { "Content-Type": "application/json", ...authHeaders() },
      credentials: "include",
      body: JSON.stringify({ password }),
    });
    if (!response.ok) {
      return response.status === 429
        ? t("next.security.checkBusy")
        : t("next.security.checkFailed");
    }
    return null;
  } catch {
    return t("next.security.checkUnreachable");
  }
}

/**
 * Security changes on an install that requires sign-in need the password
 * checked within the last 15 minutes. Rather than asking for it up front, a
 * change runs through `run`: when the server refuses it for that reason, this
 * asks for the password, checks it, and runs the same change again.
 *
 * An attempt asks `needed` of what refused it. That is so once for each `run`:
 * a change refused again after the password was checked says why, instead of
 * asking in a loop.
 */
export function usePasswordCheck(): {
  run: (attempt: () => Promise<CheckedOutcome>) => Promise<void>;
  /** Whether to report "password" for a refusal, or to say it like any other. */
  needed: (refusal: FailedRequest | undefined) => boolean;
  dialog: ReactNode;
} {
  const t = useTranslate();
  const [open, setOpen] = useState(false);
  const asked = useRef(false);
  const pending = useRef<(() => Promise<CheckedOutcome>) | null>(null);
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [checking, setChecking] = useState(false);

  const needed = (refusal: FailedRequest | undefined) => {
    if (asked.current || !needsPasswordCheck(refusal)) return false;
    asked.current = true;
    return true;
  };

  const run = async (attempt: () => Promise<CheckedOutcome>) => {
    asked.current = false;
    if ((await attempt()) === "password") {
      pending.current = attempt;
      setError(null);
      setOpen(true);
    }
  };

  const dismiss = () => {
    pending.current = null;
    setPassword("");
    setOpen(false);
  };

  const check = async () => {
    if (!password || checking) {
      return;
    }
    setChecking(true);
    setError(null);
    const refusal = await verifyPassword(t, password);
    if (refusal !== null) {
      setError(refusal);
      setChecking(false);
      return;
    }
    setChecking(false);
    const attempt = pending.current;
    dismiss();
    if (attempt) {
      // Checked once for this change: a second refusal is not asked about
      // again in a loop, the attempt reports it like any other failure.
      await attempt();
    }
  };

  const dialog = (
    <Dialog
      open={open}
      title={t("next.security.checkTitle")}
      width={520}
      onDismiss={dismiss}
      footer={
        <>
          <DismissButton onClick={dismiss}>
            {t("next.security.checkCancel")}
          </DismissButton>
          <PrimaryButton
            onClick={() => void check()}
            disabled={!password || checking}
          >
            {checking
              ? t("next.security.checking")
              : t("next.security.checkContinue")}
          </PrimaryButton>
        </>
      }
    >
      <form
        className="flex flex-col gap-3 px-4 py-5 sm:px-6"
        onSubmit={(event) => {
          event.preventDefault();
          void check();
        }}
      >
        <TextField
          label={t("next.security.password")}
          type="password"
          value={password}
          onChange={setPassword}
          secret
          autoFocus
          className="w-full"
        />
        {error ? (
          <div
            role="alert"
            className="text-[12.5px] leading-[1.45] text-wv-error-text"
          >
            {error}
          </div>
        ) : null}
      </form>
    </Dialog>
  );

  return { run, needed, dialog };
}
