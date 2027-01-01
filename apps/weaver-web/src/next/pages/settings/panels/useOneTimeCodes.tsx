// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { useMutation, useQuery, type CombinedError } from "urql";
import {
  CONFIRM_ONE_TIME_CODES_MUTATION,
  ONE_TIME_CODE_STATUS_QUERY,
  REGENERATE_RECOVERY_CODES_MUTATION,
  START_ONE_TIME_CODES_MUTATION,
  TURN_OFF_ONE_TIME_CODES_MUTATION,
} from "@/graphql/queries";
import { androidApp } from "@/lib/android-bridge";
import { copyText } from "@/lib/clipboard";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { refusalCodeOf } from "@/lib/refusal";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import { Dialog } from "../../../components/Dialog";
import { QrCode } from "../../../components/QrCode";
import { RecordEditor } from "../../../components/RecordEditor";
import {
  DangerButton,
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "../../../components/controls";
import { formatDate } from "../../../data/format";
import {
  needsPasswordCheck,
  type CheckedOutcome,
} from "../../../features/PasswordCheckDialog";
import { settingsIds, testIds } from "../../../testids";
import type { SettingsBlock } from "../framework";

/**
 * One-time codes in the security settings. The secret is on screen only while
 * they are being turned on, and recovery codes only once, right after they are
 * made: neither can be read back.
 */

interface Status {
  enabledAt: number | null;
  recoveryCodesLeft: number;
}

interface Enrolment {
  authenticatorUrl: string;
  secret: string;
}

function refusalText(t: Translate, error: CombinedError): string {
  const refusal = error.graphQLErrors[0];
  return refusalCodeOf(error) === "ONE_TIME_CODE_INVALID"
    ? t("next.login.codeInvalid")
    : (refusal?.message ?? error.message);
}

export function useOneTimeCodes(
  runChecked: (attempt: () => Promise<CheckedOutcome>) => Promise<void>,
): { block: SettingsBlock | null; problem: string | null; dialogs: ReactNode } {
  const t = useTranslate();
  const inApp = androidApp() !== null;
  const [{ data }, refetch] = useQuery<{ oneTimeCodeStatus: Status }>({
    query: ONE_TIME_CODE_STATUS_QUERY,
    requestPolicy: "network-only",
    pause: inApp,
  });
  const [, startCodes] = useMutation<{ startOneTimeCodes: Enrolment }>(
    START_ONE_TIME_CODES_MUTATION,
  );
  const [, confirmCodes] = useMutation<{ confirmOneTimeCodes: string[] }>(
    CONFIRM_ONE_TIME_CODES_MUTATION,
  );
  const [, regenerateCodes] = useMutation<{
    regenerateRecoveryCodes: string[];
  }>(REGENERATE_RECOVERY_CODES_MUTATION);
  const [, turnOffCodes] = useMutation(TURN_OFF_ONE_TIME_CODES_MUTATION);

  const [enrolment, setEnrolment] = useState<Enrolment | null>(null);
  const [code, setCode] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [recovery, setRecovery] = useState<string[] | null>(null);
  const [copied, setCopied] = useState<"idle" | "copied" | "failed">("idle");
  const [asking, setAsking] = useState<"regenerate" | "turnOff" | null>(null);
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState<string | null>(null);

  const status = data?.oneTimeCodeStatus;
  const reload = () => refetch({ requestPolicy: "network-only" });

  const show = (codes: string[]) => {
    setCopied("idle");
    setRecovery(codes);
    reload();
  };

  const start = async (): Promise<CheckedOutcome> => {
    setBusy(true);
    const result = await startCodes({});
    setBusy(false);
    if (needsPasswordCheck(result.error)) return "password";
    setProblem(result.error ? refusalText(t, result.error) : null);
    setCode("");
    setError(null);
    setEnrolment(result.data?.startOneTimeCodes ?? null);
    return "done";
  };

  const confirm = async (): Promise<CheckedOutcome> => {
    setBusy(true);
    setError(null);
    const result = await confirmCodes({ code: code.trim() });
    setBusy(false);
    if (needsPasswordCheck(result.error)) return "password";
    const codes = result.data?.confirmOneTimeCodes;
    if (result.error || codes === undefined) {
      setCode("");
      setError(result.error ? refusalText(t, result.error) : null);
      return "done";
    }
    setEnrolment(null);
    show(codes);
    return "done";
  };

  const regenerate = async (): Promise<CheckedOutcome> => {
    setBusy(true);
    const result = await regenerateCodes({});
    setBusy(false);
    if (needsPasswordCheck(result.error)) return "password";
    setAsking(null);
    setProblem(result.error ? refusalText(t, result.error) : null);
    const codes = result.data?.regenerateRecoveryCodes;
    if (codes) show(codes);
    return "done";
  };

  const turnOff = async (): Promise<CheckedOutcome> => {
    setBusy(true);
    const result = await turnOffCodes({});
    setBusy(false);
    if (needsPasswordCheck(result.error)) return "password";
    setAsking(null);
    setProblem(result.error ? refusalText(t, result.error) : null);
    reload();
    return "done";
  };

  const on = status !== undefined && status.enabledAt !== null;
  const block: SettingsBlock | null = inApp
    ? null
    : {
        kind: "section",
        id: "one-time-codes",
        title: t("next.codes.title"),
        note:
          status === undefined
            ? undefined
            : status.enabledAt === null
              ? t("next.oidc.off")
              : t("next.oidc.on"),
        fields: [
          {
            id: "oneTimeCodes",
            label: t("next.codes.title"),
            keywords: "totp otp 2fa two-factor authenticator",
            control: {
              kind: "custom",
              control: on ? (
                <div className="flex min-w-0 flex-wrap items-center gap-3">
                  <span className="font-wv-mono text-[12px] text-wv-fg">
                    {formatDate(status.enabledAt ?? 0)}
                  </span>
                  <DangerButton
                    icon="unlock"
                    onClick={() => setAsking("turnOff")}
                    testId={settingsIds.codesTurnOff}
                  >
                    {t("next.security.turnOff")}
                  </DangerButton>
                </div>
              ) : (
                <PrimaryButton
                  icon="lock"
                  onClick={() => void runChecked(start)}
                  disabled={busy || status === undefined}
                  testId={settingsIds.codesTurnOn}
                >
                  {t("next.codes.turnOn")}
                </PrimaryButton>
              ),
            },
          },
          ...(on
            ? [
                {
                  id: "recoveryCodes",
                  label: t("next.codes.recovery"),
                  keywords: "recovery backup codes",
                  control: {
                    kind: "custom" as const,
                    control: (
                      <div className="flex min-w-0 flex-wrap items-center gap-3">
                        <span className="font-wv-mono text-[12px] text-wv-fg">
                          {t("next.codes.left", {
                            count: status.recoveryCodesLeft,
                          })}
                        </span>
                        <SecondaryButton
                          icon="refresh"
                          onClick={() => setAsking("regenerate")}
                          testId={settingsIds.codesRegenerate}
                        >
                          {t("next.codes.regenerate")}
                        </SecondaryButton>
                      </div>
                    ),
                  },
                },
              ]
            : []),
        ],
      };

  const dialogs = (
    <>
      <RecordEditor
        open={enrolment !== null}
        testId={testIds.dialog("codes-turn-on")}
        title={t("next.codes.title")}
        error={error}
        busy={busy}
        saveLabel={t("next.codes.turnOn")}
        saveDisabled={code.trim() === ""}
        onSave={() => void runChecked(confirm)}
        onDismiss={() => setEnrolment(null)}
        sections={[
          {
            id: "authenticator",
            title: t("next.codes.authenticator"),
            fields: [
              {
                id: "qr",
                label: t("next.codes.qr"),
                control: {
                  kind: "custom",
                  control:
                    enrolment === null ? null : (
                      <QrCode
                        text={enrolment.authenticatorUrl}
                        label={t("next.codes.qr")}
                        testId={settingsIds.codesQr}
                      />
                    ),
                },
              },
              {
                id: "secret",
                label: t("next.codes.secret"),
                control: {
                  kind: "custom",
                  control: (
                    <span
                      data-testid={settingsIds.codesSecret}
                      className="min-w-0 font-wv-mono text-[12px] break-all text-wv-fg select-text"
                    >
                      {enrolment?.secret}
                    </span>
                  ),
                },
              },
              {
                id: "code",
                label: t("next.login.code"),
                control: {
                  kind: "custom",
                  control: (
                    <TextField
                      label={t("next.login.code")}
                      value={code}
                      onChange={setCode}
                      autoComplete="one-time-code"
                      onKeyDown={(event) => {
                        if (event.key === "Enter" && code.trim() && !busy) {
                          void runChecked(confirm);
                        }
                      }}
                      testId={settingsIds.codesCode}
                    />
                  ),
                },
              },
            ],
          },
        ]}
      />

      <Dialog
        open={recovery !== null}
        testId={testIds.dialog("recovery-codes")}
        title={t("next.codes.recovery")}
        width={440}
        onDismiss={() => setRecovery(null)}
        footer={
          <>
            <SecondaryButton
              icon={copied === "copied" ? "copied" : "copy"}
              onClick={() => {
                void copyText((recovery ?? []).join("\n")).then((taken) =>
                  setCopied(taken ? "copied" : "failed"),
                );
              }}
              testId={settingsIds.codesRecoveryCopy}
            >
              {copied === "copied"
                ? t("next.security.copied")
                : copied === "failed"
                  ? t("next.security.copyFailed")
                  : t("next.job.copy")}
            </SecondaryButton>
            <PrimaryButton
              onClick={() => setRecovery(null)}
              testId={settingsIds.codesRecoveryDone}
            >
              {t("next.security.done")}
            </PrimaryButton>
          </>
        }
      >
        <ul
          data-testid={settingsIds.codesRecovery}
          className="grid grid-cols-1 gap-x-6 gap-y-2 px-4 py-5 font-wv-mono text-[13px] text-wv-fg select-text sm:grid-cols-2 sm:px-6"
        >
          {(recovery ?? []).map((entry) => (
            <li key={entry}>{entry}</li>
          ))}
        </ul>
      </Dialog>

      <ConfirmDialog
        open={asking === "regenerate"}
        testId={testIds.dialog("codes-regenerate")}
        title={t("next.codes.regenerate")}
        busy={busy}
        confirmLabel={t("next.codes.regenerate")}
        body={t("next.codes.regenerateBody")}
        onConfirm={() => void runChecked(regenerate)}
        onDismiss={() => setAsking(null)}
      />
      <ConfirmDialog
        open={asking === "turnOff"}
        testId={testIds.dialog("codes-turn-off")}
        title={t("next.codes.title")}
        busy={busy}
        confirmLabel={t("next.security.turnOff")}
        body={t("next.codes.turnOffBody")}
        onConfirm={() => void runChecked(turnOff)}
        onDismiss={() => setAsking(null)}
      />
    </>
  );

  return { block, problem, dialogs };
}
