// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type FormEvent } from "react";
import { BrandLockup } from "@/lib/brand";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { claimPairCode } from "@/lib/pair-fragment";
import {
  formatCountdown,
  formatPairCode,
  isWholePairCode,
  PAIR_CODE_DISPLAY_LENGTH,
  secondsLeft,
  sendPairCode,
  type PairProblem,
} from "@/lib/pairing";
import { tvSafe } from "@/lib/tv-safe-area";
import { cn } from "@/lib/utils";
import { PrimaryButton, SecondaryButton } from "../components/controls";
import { useNow } from "../data/clock";
import { settingsIds } from "../testids";

function problemText(t: Translate, problem: PairProblem, now: number): string {
  switch (problem.kind) {
    case "wrong":
      return t("next.pair.wrong");
    case "paused":
      return t("next.pair.paused", {
        time: formatCountdown(secondsLeft(problem.until, now)),
      });
    case "closed":
      return t("next.pair.closed");
    case "off":
      return t("next.pair.off");
    case "full":
      return t("next.pair.full");
    case "failed":
      return t("next.pair.failed");
    case "unreachable":
      return t("next.login.unreachable");
  }
}

/**
 * Where a browser on another device enters the code the TV shows. It is loaded
 * on its own and asks the server for nothing but the pairing.
 */
export default function PairPage({ onSignIn }: { onSignIn?: () => void }) {
  const t = useTranslate();
  const [code, setCode] = useState(() => formatPairCode(claimPairCode() ?? ""));
  const [handedOver] = useState(code !== "");
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState<PairProblem | null>(null);
  const now = useNow(1000, problem?.kind === "paused");
  const paused = problem?.kind === "paused" && problem.until > now;
  // A pause that is over has nothing left to say.
  const told = problem?.kind === "paused" && !paused ? null : problem;
  const ready = !busy && !paused && isWholePairCode(code);

  const submit = (event: FormEvent) => {
    event.preventDefault();
    if (!ready) return;
    setBusy(true);
    setProblem(null);
    void sendPairCode(code, document.baseURI).then((outcome) => {
      if (outcome.ok) {
        // A fresh load, so every gate starts again with the new cookie.
        window.location.replace(new URL(".", document.baseURI).href);
        return;
      }
      setBusy(false);
      setProblem(outcome.problem);
    });
  };

  return (
    <div
      className={cn(
        "flex min-h-dvh items-center justify-center bg-wv-app p-6 text-wv-fg",
        tvSafe("screen"),
      )}
    >
      <div className="flex w-full max-w-[340px] flex-col items-stretch gap-8">
        <div className="flex flex-col items-center gap-3">
          <BrandLockup className="h-[26px] w-auto text-wv-strong" />
          <div className="font-wv-mono text-[12px] break-all text-wv-muted">
            {window.location.host}
          </div>
        </div>
        <form
          onSubmit={submit}
          className="flex flex-col gap-4 border border-wv-control bg-wv-chrome p-6 shadow-wv-menu wv-touch:rounded-wv-card wv-touch:border-wv-card-edge wv-touch:bg-wv-card wv-touch:shadow-none"
        >
          <div className="flex flex-col gap-[7px]">
            <label
              htmlFor="pair-code"
              className="text-[12px] font-medium text-wv-secondary"
            >
              {t("next.pair.code")}
            </label>
            <input
              id="pair-code"
              data-testid={settingsIds.pairCode}
              type="text"
              autoComplete="one-time-code"
              autoCapitalize="characters"
              autoCorrect="off"
              spellCheck={false}
              autoFocus={!handedOver}
              // Room for a pasted code with spaces; the format takes its length.
              maxLength={PAIR_CODE_DISPLAY_LENGTH * 2}
              value={code}
              aria-invalid={told?.kind === "wrong"}
              aria-describedby={told === null ? undefined : "pair-problem"}
              onChange={(event) => {
                setCode(formatPairCode(event.target.value));
                if (!paused) setProblem(null);
              }}
              // The app's own field, larger: a code is read off another screen.
              className={cn(
                "h-12 w-full border border-wv-control bg-wv-input px-3 text-center font-wv-mono text-[20px] tracking-[6px] text-wv-strong outline-none focus:border-wv-control-focus wv-touch:px-4",
                told?.kind === "wrong" && "!border-wv-error",
              )}
            />
          </div>
          {told === null ? null : (
            <div
              id="pair-problem"
              role="alert"
              data-problem={told.kind}
              className="text-[12.5px] leading-[1.45] text-wv-error-text"
            >
              {problemText(t, told, now)}
            </div>
          )}
          <PrimaryButton
            type="submit"
            disabled={!ready}
            className="mt-1 w-full justify-center"
            testId={settingsIds.pairSubmit}
          >
            {t("next.pair.submit")}
          </PrimaryButton>
          {onSignIn === undefined ? null : (
            <SecondaryButton
              onClick={onSignIn}
              className="w-full justify-center"
              testId={settingsIds.pairSignIn}
            >
              {t("next.login.submit")}
            </SecondaryButton>
          )}
        </form>
      </div>
    </div>
  );
}
