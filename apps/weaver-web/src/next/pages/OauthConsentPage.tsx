// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { useLocation } from "react-router";
import { useQuery } from "urql";
import { authHeaders } from "@/graphql/client";
import { OAUTH_CLIENT_QUERY } from "@/graphql/queries";
import { useRemoteFocusScope } from "@/lib/android-focus";
import { BrandLockup } from "@/lib/brand";
import { useTranslate } from "@/lib/context/translate-context";
import {
  accessLabel,
  oauthProblemText,
  readAuthorizationRequest,
  redirectHost,
  sendDecision,
} from "@/lib/oauth";
import { tvSafe } from "@/lib/tv-safe-area";
import { cn } from "@/lib/utils";
import { PrimaryButton, SecondaryButton } from "../components/controls";
import {
  usePasswordCheck,
  type CheckedOutcome,
} from "../features/PasswordCheckDialog";
import { settingsIds } from "../testids";

/**
 * Where an app sends the operator to be linked: who asks, where the answer
 * goes, how much access it wants, and the two answers.
 */
export function OauthConsentPage() {
  const t = useTranslate();
  const { search } = useLocation();
  const request = readAuthorizationRequest(search);
  const { clientId, redirectUri } = request;
  const incomplete = clientId === null || redirectUri === null;
  const [{ data, error }] = useQuery<{ oauthClient: { name: string } }>({
    query: OAUTH_CLIENT_QUERY,
    variables: { clientId, redirectUri },
    requestPolicy: "network-only",
    pause: incomplete,
  });
  const passwordCheck = usePasswordCheck();
  const [busy, setBusy] = useState(false);
  const [refusal, setRefusal] = useState<string | null>(null);

  const answer = async (approved: boolean): Promise<CheckedOutcome> => {
    setBusy(true);
    setRefusal(null);
    const decision = await sendDecision(request, approved, authHeaders());
    switch (decision.kind) {
      case "answered":
        // The buttons stay busy until the browser has left.
        window.location.assign(decision.redirectUri);
        return "done";
      case "password":
        setBusy(false);
        return "password";
      case "refused":
        setBusy(false);
        setRefusal(oauthProblemText(t, decision.code));
        return "done";
    }
  };

  const problem =
    clientId === null
      ? oauthProblemText(t, "invalid_client")
      : redirectUri === null
        ? oauthProblemText(t, "invalid_redirect_uri")
        : error
          ? oauthProblemText(t, error.graphQLErrors[0]?.extensions?.code)
          : refusal;
  const name = incomplete || error ? undefined : data?.oauthClient.name;
  // A remote starts on the first of the two answers, the one that gives nothing.
  const answers = useRef<HTMLDivElement>(null);
  useRemoteFocusScope(name !== undefined, answers);

  return (
    <div
      className={cn(
        "flex min-h-dvh items-center justify-center bg-wv-app p-6 text-wv-fg",
        tvSafe("screen"),
      )}
    >
      <main className="flex w-full max-w-[380px] flex-col items-stretch gap-8">
        <BrandLockup className="h-[26px] w-auto self-center text-wv-strong" />
        {name === undefined && problem === null ? null : (
          <div className="flex flex-col gap-5 border border-wv-control bg-wv-chrome p-6 shadow-wv-menu wv-touch:rounded-wv-card wv-touch:border-wv-card-edge wv-touch:bg-wv-card wv-touch:shadow-none">
            {name === undefined ? null : (
              <>
                <h1
                  data-testid={settingsIds.consentName}
                  className="font-wv-title text-[17px] font-semibold tracking-[-0.01em] break-words text-wv-strong"
                >
                  {name}
                </h1>
                <dl className="flex flex-col gap-4 text-[13px]">
                  <Fact
                    label={t("next.oauth.host")}
                    value={redirectHost(redirectUri)}
                  />
                  <Fact
                    label={t("next.oauth.access")}
                    value={accessLabel(t, request.scope)}
                  />
                </dl>
              </>
            )}
            {problem === null ? null : (
              <div
                role="alert"
                data-testid={settingsIds.consentProblem}
                className="text-[12.5px] leading-[1.45] text-wv-error-text"
              >
                {problem}
              </div>
            )}
            {name === undefined ? null : (
              <div ref={answers} className="flex gap-3">
                <SecondaryButton
                  onClick={() => void passwordCheck.run(() => answer(false))}
                  disabled={busy}
                  className="flex-1 justify-center"
                  testId={settingsIds.consentDeny}
                >
                  {t("next.oauth.deny")}
                </SecondaryButton>
                <PrimaryButton
                  onClick={() => void passwordCheck.run(() => answer(true))}
                  disabled={busy}
                  className="flex-1 justify-center"
                  testId={settingsIds.consentAllow}
                >
                  {t("next.oauth.allow")}
                </PrimaryButton>
              </div>
            )}
          </div>
        )}
      </main>
      {passwordCheck.dialog}
    </div>
  );
}

function Fact({ label, value }: { label: string; value: string }) {
  return (
    <div className="flex flex-col gap-1">
      <dt className="text-[12px] text-wv-muted">{label}</dt>
      <dd className="break-all text-wv-fg">{value}</dd>
    </div>
  );
}
