// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState, type ReactNode } from "react";
import { useMutation } from "urql";
import { UPDATE_POSTING_SWITCH_MUTATION } from "@/graphql/posting";
import { DISMISS_CONFIRMATION_MUTATION } from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { postingIds, testIds } from "@/next/testids";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { Dialog } from "../../components/Dialog";
import {
  DangerButton,
  PrimaryButton,
  SecondaryButton,
} from "../../components/controls";
import {
  CONFIRM_ONCE,
  confirmOnceDismissed,
  heldDismissedConfirmations,
  holdDismissedConfirmations,
  noteDismissedConfirmations,
  withDismissed,
  withoutDismissed,
} from "../../data/confirm-once";
import { useUploadPresence } from "../../data/use-posting-shown";
import { usePostingAbilities } from "./use-posting-abilities";

const ID = CONFIRM_ONCE.postingOptIn;

/**
 * Turning Usenet uploads on. The first time, an admin is asked to accept the
 * rights notice; accepting turns posting on and keeps the notice dismissed
 * for the instance, so a later turn-on is not asked again. A key that may not
 * change settings is told an admin can turn them on.
 *
 * `ask(after)` runs `after` once posting is on, as the server reports it, so
 * a page that needs posting on does not open before it is.
 */
export function usePostingOptIn(): {
  enabled: boolean;
  ask: (after?: () => void) => void;
  dialog: ReactNode;
} {
  const t = useTranslate();
  const enabled = useUploadPresence()?.enabled === true;
  const admin = usePostingAbilities().admin;
  const [open, setOpen] = useState<"accept" | "admin" | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [state, update] = useMutation(UPDATE_POSTING_SWITCH_MUTATION);
  const [, dismiss] = useMutation<
    { dismissConfirmation: string[] },
    { id: string }
  >(DISMISS_CONFIRMATION_MUTATION);
  const after = useRef<(() => void) | null>(null);

  // What waits on the switch runs once the server reports it on.
  useEffect(() => {
    if (!enabled || after.current === null) return;
    const run = after.current;
    after.current = null;
    run();
  }, [enabled]);

  const turnOn = (onDone: () => void) => {
    setError(null);
    void update({ input: { posting: { enabled: true } } }).then((result) => {
      if (result.error || !result.data?.updateSettings) {
        setError(result.error?.message ?? t("next.posting.saveFailed"));
        // The notice holds the failure and the way to try again.
        setOpen("accept");
        return;
      }
      onDone();
    });
  };

  const keepDismissed = () => {
    holdDismissedConfirmations(withDismissed(heldDismissedConfirmations(), ID));
    void dismiss({ id: ID }).then((result) => {
      if (result.data) {
        noteDismissedConfirmations(result.data.dismissConfirmation);
      } else {
        holdDismissedConfirmations(
          withoutDismissed(heldDismissedConfirmations(), ID),
        );
      }
    });
  };

  const ask = (next?: () => void) => {
    if (enabled) {
      next?.();
      return;
    }
    if (!admin) {
      setOpen("admin");
      return;
    }
    after.current = next ?? null;
    if (confirmOnceDismissed(heldDismissedConfirmations(), ID)) {
      turnOn(() => undefined);
      return;
    }
    setError(null);
    setOpen("accept");
  };

  const close = () => {
    after.current = null;
    setOpen(null);
  };

  const dialog = (
    <>
      <Dialog
        open={open === "accept"}
        title={t("next.posting.optIn.title")}
        width={440}
        onDismiss={close}
        testId={postingIds.optInDialog}
        footer={
          <>
            <DangerButton
              onClick={close}
              className="basis-full !border-wv-danger-border bg-wv-danger-bg hover:!border-wv-danger-border-hover hover:bg-wv-danger-bg-hover wv-touch:bg-wv-danger-bg"
              testId={testIds.confirmDismiss}
            >
              {t("action.cancel")}
            </DangerButton>
            {/* The acknowledgement is a sentence: it wraps on its own line. */}
            <PrimaryButton
              onClick={() =>
                turnOn(() => {
                  keepDismissed();
                  setOpen(null);
                })
              }
              disabled={state.fetching}
              className="order-first h-auto min-h-[34px] basis-full whitespace-normal py-2 text-center text-balance wv-touch:h-auto"
              testId={testIds.confirmAccept}
            >
              {t("next.posting.optIn.confirm")}
            </PrimaryButton>
          </>
        }
      >
        <div className="px-4 py-5 text-[13px] leading-[1.55] text-pretty text-wv-secondary sm:px-6">
          <div>{t("next.posting.optIn.body")}</div>
          {error === null ? null : (
            <div className="mt-3 text-wv-error">{error}</div>
          )}
        </div>
      </Dialog>
      <Dialog
        open={open === "admin"}
        title={t("next.posting.optIn.title")}
        width={440}
        onDismiss={close}
        testId={postingIds.optInAdminDialog}
        footer={
          <SecondaryButton onClick={close}>
            {t("next.posting.optIn.close")}
          </SecondaryButton>
        }
      >
        <div className="px-4 py-5 text-[13px] leading-[1.55] text-pretty text-wv-secondary sm:px-6">
          {t("next.posting.optIn.adminBody")}
        </div>
      </Dialog>
    </>
  );

  return { enabled, ask, dialog };
}

/** Turning Usenet uploads off, after a confirmation. */
export function usePostingOptOut(): {
  ask: () => void;
  dialog: ReactNode;
} {
  const t = useTranslate();
  const [open, setOpen] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [state, update] = useMutation(UPDATE_POSTING_SWITCH_MUTATION);
  const dialog = (
    <ConfirmDialog
      open={open}
      title={t("next.posting.optOut.button")}
      busy={state.fetching}
      confirmLabel={t("next.posting.optOut.confirm")}
      onDismiss={() => setOpen(false)}
      onConfirm={() => {
        setError(null);
        void update({ input: { posting: { enabled: false } } }).then(
          (result) => {
            if (result.error || !result.data?.updateSettings) {
              setError(result.error?.message ?? t("next.posting.saveFailed"));
              return;
            }
            setOpen(false);
          },
        );
      }}
      testId={postingIds.optOutDialog}
      body={
        <>
          <div>{t("next.posting.optOut.body")}</div>
          {error === null ? null : (
            <div className="mt-3 text-wv-error">{error}</div>
          )}
        </>
      }
    />
  );
  return {
    ask: () => {
      setError(null);
      setOpen(true);
    },
    dialog,
  };
}
