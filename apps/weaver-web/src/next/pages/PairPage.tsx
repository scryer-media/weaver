// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type FormEvent } from "react";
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
        "flex min-h-dvh items-center justify-center bg-wv-app p-6 text-[18px] text-wv-fg",
        tvSafe("screen"),
      )}
    >
      <form
        onSubmit={submit}
        className="flex w-full max-w-[528px] flex-col gap-7 font-wv-ui"
      >
        <h1 className="font-wv-title text-[36px] leading-[1.2] font-semibold text-wv-strong">
          Weaver
        </h1>
        <div className="break-all text-wv-muted">{window.location.host}</div>
        <div className="flex flex-col gap-2">
          <label htmlFor="pair-code" className="text-[15px] text-wv-muted">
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
            className="h-[72px] w-full rounded-[14px] border-2 border-wv-control bg-wv-input px-6 text-[34px] tracking-[8px] text-wv-strong outline-none focus:border-wv-accent"
          />
        </div>
        {told === null ? null : (
          <div
            id="pair-problem"
            role="alert"
            data-problem={told.kind}
            className="text-[16px] text-wv-error-text"
          >
            {problemText(t, told, now)}
          </div>
        )}
        <button
          type="submit"
          data-testid={settingsIds.pairSubmit}
          disabled={!ready}
          className="h-14 cursor-pointer rounded-[16px] bg-wv-accent font-semibold text-wv-on-accent disabled:cursor-default disabled:bg-wv-button-hover disabled:text-wv-disabled"
        >
          {t("next.pair.submit")}
        </button>
        {onSignIn === undefined ? null : (
          <button
            type="button"
            data-testid={settingsIds.pairSignIn}
            onClick={onSignIn}
            className="h-14 cursor-pointer rounded-[16px] border border-wv-control font-semibold"
          >
            {t("next.login.submit")}
          </button>
        )}
      </form>
    </div>
  );
}
