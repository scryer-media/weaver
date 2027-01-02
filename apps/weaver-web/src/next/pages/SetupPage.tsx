// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { androidApp } from "@/lib/android-bridge";
import {
  useLayoutEffect,
  useRef,
  useState,
  type CSSProperties,
  type ReactNode,
} from "react";
import { BrandLockup, BrandMark } from "@/lib/brand";
import { PASSWORD_MANAGER_IGNORE } from "@/lib/password-manager";
import { restartInstead, type RestartRefusal } from "@/lib/restart-refusal";
import {
  SETUP_CODE_DISPLAY_LENGTH,
  SETUP_CODE_PLACEHOLDER,
} from "@/lib/setup-code";
import {
  BIND_CHOICES,
  CONTAINER_BIND_NOTE,
  ENV_PINNED_BIND_NOTE,
  MODES,
  NO_LOGIN_NETWORK_WARNING,
  RESTART_UNREACHABLE_NOTE,
  useRestartAction,
  useSetupForm,
  type SetupEnvironment,
} from "@/lib/setup-flow";
import { tvSafe } from "@/lib/tv-safe-area";
import { cn } from "@/lib/utils";
import { Eyebrow } from "../components/chrome";
import {
  DangerButton,
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "../components/controls";

/**
 * The Next interface's first-run setup page: who can open Weaver, the
 * administrator account, and where Weaver answers.
 *
 * It shows before any credentials exist, so it is loaded on its own and draws
 * only controls that need nothing from the interface's providers. Its copy
 * comes with the shared setup flow, in English, because no translations have
 * loaded yet.
 */
export default function SetupPage({
  environment,
}: {
  environment?: SetupEnvironment | null;
}) {
  const form = useSetupForm(environment);

  if (form.restart) {
    return (
      <SetupFrame>
        <SetupHeading
          title="Setup complete"
          body="Weaver listens only on this machine until it restarts."
        />
        <RestartActions
          supported={form.restart.supported}
          refusal={form.restart.refusal}
        />
      </SetupFrame>
    );
  }

  return (
    <SetupFrame>
      <SetupHeading
        title="Set up Weaver"
        doc={{ href: SIGN_IN_DOC, label: "Read more" }}
      />

      {!form.authenticatedAccess ? (
        <fieldset role="radiogroup" className="flex flex-col gap-2">
          <legend className="mb-2.5">
            <Eyebrow tone="rail">Who can open Weaver?</Eyebrow>
          </legend>
          {MODES.map((candidate) => (
            <Choice
              key={candidate.id}
              name="access-mode"
              title={candidate.title}
              checked={form.mode === candidate.id}
              onSelect={() => form.setMode(candidate.id)}
            />
          ))}
        </fieldset>
      ) : null}

      {form.needsCredentials ? (
        <div className="flex flex-col gap-3">
          <Eyebrow tone="rail">Administrator account</Eyebrow>
          <FormField label="Username" htmlFor="setup-username">
            <TextField
              id="setup-username"
              label="Username"
              value={form.username}
              onChange={form.setUsername}
              secret
              className="w-full"
            />
          </FormField>
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <FormField label="Password" htmlFor="setup-password">
              <TextField
                id="setup-password"
                type="password"
                label="Password"
                value={form.password}
                onChange={form.setPassword}
                secret
                className="w-full"
              />
            </FormField>
            <FormField label="Confirm password" htmlFor="setup-confirm">
              <TextField
                id="setup-confirm"
                type="password"
                label="Confirm password"
                value={form.confirm}
                onChange={form.setConfirm}
                secret
                className="w-full"
              />
            </FormField>
          </div>
          {form.passwordsDiffer ? (
            <ErrorLine>Passwords do not match.</ErrorLine>
          ) : null}
        </div>
      ) : null}

      {form.codeFieldShown ? (
        <FormField
          label="One-time setup code, shown when Weaver started"
          htmlFor="setup-code"
        >
          <input
            id="setup-code"
            value={form.setupCode}
            onChange={(event) => form.setSetupCode(event.target.value)}
            {...PASSWORD_MANAGER_IGNORE}
            autoCapitalize="characters"
            spellCheck={false}
            maxLength={SETUP_CODE_DISPLAY_LENGTH}
            placeholder={SETUP_CODE_PLACEHOLDER}
            className="h-[42px] w-[220px] border !border-wv-control wv-touch:h-11 wv-touch:rounded-wv-control bg-wv-input px-3 font-wv-mono text-[18px] tracking-[0.35em] text-wv-strong uppercase outline-none placeholder:text-wv-faint focus:!border-wv-control-focus"
          />
        </FormField>
      ) : null}

      {form.bindQuestionApplies ? (
        <fieldset role="radiogroup" className="flex flex-col gap-2">
          <legend className="mb-2.5">
            <Eyebrow tone="rail">How can I access Weaver?</Eyebrow>
          </legend>
          {(["local", "network"] as const).map((choice) => (
            <Choice
              key={choice}
              name="bind"
              title={BIND_CHOICES[choice]}
              checked={form.bindWide === (choice === "network")}
              onSelect={() => form.setBindWide(choice === "network")}
            />
          ))}
          {form.bindWide && form.mode === "NO_LOGIN" ? (
            <p className="pt-1 text-[12px] leading-[1.5] text-wv-warn">
              {NO_LOGIN_NETWORK_WARNING}
            </p>
          ) : null}
        </fieldset>
      ) : androidApp() !== null ? null : (
        // The Android app sets the address itself; there is nothing to say.
        <p className="text-[12px] leading-[1.5] text-wv-muted">
          {form.containerized ? CONTAINER_BIND_NOTE : ENV_PINNED_BIND_NOTE}
        </p>
      )}

      {form.error ? <ErrorLine>{form.error}</ErrorLine> : null}

      <PrimaryButton
        onClick={() => void form.submit()}
        disabled={!form.canSubmit}
        className="w-full justify-center"
      >
        {form.submitting ? "Setting up…" : "Continue"}
      </PrimaryButton>
    </SetupFrame>
  );
}

/** The mark's share of the lockup's width: both viewBoxes start at x 0 and share a height. */
const MARK_SHARE_OF_LOCKUP = 553 / 2500;

function prefersReducedMotion() {
  return (
    window.matchMedia?.("(prefers-reduced-motion: reduce)").matches === true
  );
}

/**
 * The page around a setup form: the lockup over one panel. `welcome` plays
 * the mark flying into the lockup, for a new install's first page.
 */
export function SetupFrame({
  children,
  welcome = true,
}: {
  children: ReactNode;
  welcome?: boolean;
}) {
  // The welcome plays once per page load. It stays mounted across the switch
  // to "Setup complete", so finishing setup does not play it again.
  const [intro, setIntro] = useState(() => welcome && !prefersReducedMotion());
  const lockupRef = useRef<HTMLDivElement>(null);
  const flyingRef = useRef<HTMLDivElement>(null);
  const [flight, setFlight] = useState<CSSProperties | null>(null);

  // Measured before the first paint: where the mark in the lockup sits, and how
  // far the big centred mark has to travel and shrink to land exactly on it.
  useLayoutEffect(() => {
    const lockupArt = lockupRef.current?.querySelector("svg");
    if (!intro || !lockupArt || !flyingRef.current) {
      return;
    }
    const lockup = lockupArt.getBoundingClientRect();
    const flying = flyingRef.current.getBoundingClientRect();
    const target = {
      x: lockup.left + (lockup.width * MARK_SHARE_OF_LOCKUP) / 2,
      y: lockup.top + lockup.height / 2,
    };
    setFlight({
      "--wv-intro-x": `${target.x - (flying.left + flying.width / 2)}px`,
      "--wv-intro-y": `${target.y - (flying.top + flying.height / 2)}px`,
      "--wv-intro-scale": String(lockup.height / flying.height),
    } as CSSProperties);
  }, [intro]);

  return (
    // The Next interface locks page scrolling, so the page scrolls itself.
    <div
      className={cn(
        "h-dvh overflow-y-auto bg-wv-app text-wv-fg",
        intro && "wv-setup-intro",
        tvSafe("screen"),
      )}
    >
      <div className="mx-auto flex w-full max-w-[560px] flex-col gap-8 px-4 py-10 sm:px-6 sm:py-16">
        <div ref={lockupRef} className="h-[26px] self-center">
          <BrandLockup className="block h-full w-auto text-wv-strong" />
        </div>
        <main className="wv-setup-intro-form flex flex-col gap-6 border !border-wv-control bg-wv-chrome px-5 py-6 shadow-wv-menu sm:px-7 wv-touch:rounded-wv-card wv-touch:!border-wv-card-edge wv-touch:bg-wv-card wv-touch:shadow-none">
          {children}
        </main>
      </div>
      {intro ? (
        <div
          aria-hidden="true"
          className="pointer-events-none fixed inset-0 flex items-center justify-center"
        >
          <div
            ref={flyingRef}
            style={flight ?? { opacity: 0 }}
            className={cn(
              "aspect-[553/363] h-[min(38vmin,260px)]",
              flight && "wv-setup-intro-mark",
            )}
            onAnimationEnd={() => setIntro(false)}
          >
            <BrandMark decorative className="block size-full" />
          </div>
        </div>
      ) : null}
    </div>
  );
}

/** The documentation pages of the two steps before the walk. */
export const SIGN_IN_DOC =
  "https://www.scryer.media/weaver/docs/guides/signing-in/";
export const SINGLE_SIGN_ON_DOC =
  "https://www.scryer.media/weaver/docs/guides/single-sign-on/";

export function SetupHeading({
  title,
  body,
  doc,
}: {
  title: string;
  body?: string;
  /** The documentation page the step is about, and what its link says. */
  doc?: { href: string; label: string };
}) {
  return (
    <div className="flex flex-col gap-1.5">
      <div className="flex items-baseline gap-3">
        <h1 className="min-w-0 flex-1 font-wv-title text-[19px] font-semibold text-wv-strong">
          {title}
        </h1>
        {doc ? (
          <a
            href={doc.href}
            target="_blank"
            rel="noopener noreferrer"
            data-testid="setup-read-more"
            className="flex-none text-[12px] whitespace-nowrap text-wv-muted underline-offset-2 hover:text-wv-fg hover:underline wv-touch:text-[14px]"
          >
            {doc.label}
          </a>
        ) : null}
      </div>
      {body ? (
        <p className="text-[13px] leading-[1.55] text-wv-muted">{body}</p>
      ) : null}
    </div>
  );
}

function FormField({
  label,
  htmlFor,
  children,
}: {
  label: string;
  htmlFor: string;
  children: ReactNode;
}) {
  return (
    <div className="flex min-w-0 flex-col gap-[7px]">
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

export function ErrorLine({ children }: { children: ReactNode }) {
  return (
    <div
      role="alert"
      className="text-[12.5px] leading-[1.45] text-wv-error-text"
    >
      {children}
    </div>
  );
}

/**
 * One option of a choice. The native radio stays for keyboard and screen
 * readers; the square beside the title is what shows. An option this
 * deployment refuses still shows, dimmed, with the reason under it.
 */
export function Choice({
  name,
  title,
  checked,
  disabledReason,
  onSelect,
}: {
  name: string;
  title: string;
  checked: boolean;
  disabledReason?: string | null;
  onSelect: () => void;
}) {
  const disabled = Boolean(disabledReason);
  return (
    <label
      className={cn(
        "flex items-start gap-3 border px-3.5 py-3 has-[:focus-visible]:!border-wv-control-focus wv-touch:min-h-12 wv-touch:rounded-wv-control wv-touch:px-4 wv-touch:py-3.5",
        disabled
          ? "cursor-not-allowed !border-wv-control opacity-60"
          : checked
            ? "cursor-pointer !border-wv-accent bg-wv-accent/7"
            : "cursor-pointer !border-wv-control hover:!border-wv-control-focus",
      )}
    >
      <input
        type="radio"
        name={name}
        checked={checked}
        disabled={disabled}
        onChange={onSelect}
        className="sr-only"
      />
      <span
        aria-hidden="true"
        className={cn(
          "mt-[3px] flex size-3.5 flex-none items-center justify-center border",
          // On a touch screen a single choice has the round mark of a radio.
          "wv-touch:mt-0 wv-touch:size-5 wv-touch:rounded-full wv-touch:border-2",
          checked ? "!border-wv-accent" : "!border-wv-faint",
        )}
      >
        {checked ? (
          <span className="size-1.5 bg-wv-accent wv-touch:size-2.5 wv-touch:rounded-full" />
        ) : null}
      </span>
      <span className="flex min-w-0 flex-col gap-1">
        <span className="text-[13px] font-medium text-wv-fg">{title}</span>
        {disabledReason ? (
          <span className="text-[12px] leading-[1.5] text-wv-warn">
            {disabledReason}
          </span>
        ) : null}
      </span>
    </label>
  );
}

/// Restart where that is safe; otherwise the manual instruction and a way on.
export function RestartActions({
  supported,
  refusal,
  onContinue = () => window.location.reload(),
}: {
  supported: boolean;
  refusal: RestartRefusal | null;
  onContinue?: () => void;
}) {
  const { phase, error, restart } = useRestartAction();

  if (!supported) {
    return (
      <div className="flex flex-col gap-3">
        {refusal ? (
          <p className="text-[12.5px] leading-[1.5] text-wv-muted">
            {restartInstead(refusal)}
          </p>
        ) : null}
        <PrimaryButton onClick={onContinue} className="w-full justify-center">
          Continue on this machine
        </PrimaryButton>
      </div>
    );
  }

  if (phase === "restarting") {
    return (
      <p role="status" className="text-[12.5px] leading-[1.5] text-wv-muted">
        Restarting Weaver. This page reloads by itself as soon as Weaver answers
        again.
      </p>
    );
  }

  return (
    <div className="flex flex-col gap-3">
      {phase === "unreachable" ? (
        <p className="text-[12.5px] leading-[1.5] text-wv-muted">
          {RESTART_UNREACHABLE_NOTE}
        </p>
      ) : null}
      {error ? <ErrorLine>{error}</ErrorLine> : null}
      {phase === "idle" ? (
        <DangerButton onClick={() => void restart()} className="w-full">
          Restart Weaver
        </DangerButton>
      ) : null}
      <SecondaryButton onClick={onContinue} className="w-full justify-center">
        Continue on this machine
      </SecondaryButton>
    </div>
  );
}
