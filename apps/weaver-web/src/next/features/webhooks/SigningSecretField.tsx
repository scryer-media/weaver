// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { testIds } from "@/next/testids";
import { SecondaryButton } from "../../components/controls";
import { RevealField } from "../../components/RevealField";
import type { SecretEdit } from "../secrets/choice";

/**
 * A webhook's signing secret: typed, or made by the server and shown, so that
 * it can be copied to the receiver before it is saved. A stored one is never
 * shown: blank keeps it, a value replaces it, Clear removes it.
 */
export function SigningSecretField({
  id,
  stored,
  edit,
  onEdit,
  make,
}: {
  /** The settings field it is the control of. */
  id: string;
  stored: boolean;
  edit: SecretEdit;
  onEdit: (next: SecretEdit) => void;
  /** A fresh secret, or null where none was made. */
  make: () => Promise<string | null>;
}) {
  const t = useTranslate();
  const [shown, setShown] = useState(false);
  const [making, setMaking] = useState(false);
  const cleared = edit === null;
  const testId = testIds.field(id);

  const generate = async () => {
    setMaking(true);
    const secret = await make();
    setMaking(false);
    if (secret === null) return;
    onEdit(secret);
    setShown(true);
  };
  const enter = (text: string) => {
    // The next one typed starts hidden.
    if (text === "") setShown(false);
    onEdit(text === "" ? undefined : text);
  };

  return (
    <div className="flex flex-wrap items-start justify-end gap-2">
      <RevealField
        value={edit ?? ""}
        onChange={enter}
        shown={shown}
        onShown={setShown}
        label={t("next.webhooks.signingSecret")}
        words={{
          show: t("next.webhooks.showSecret"),
          hide: t("next.webhooks.hideSecret"),
          copy: t("next.webhooks.copySecret"),
        }}
        className="wv-touch:w-full"
        placeholder={
          !stored
            ? undefined
            : cleared
              ? t("next.proxies.clearedPlaceholder")
              : "••••••••"
        }
        testIds={{
          field: testId,
          show: testIds.option(testId, "show"),
          copy: testIds.option(testId, "copy"),
        }}
      />
      <SecondaryButton
        disabled={making}
        onClick={() => void generate()}
        testId={testIds.option(testId, "generate")}
      >
        {t("next.webhooks.generateSecret")}
      </SecondaryButton>
      {stored ? (
        <SecondaryButton
          onClick={() => {
            setShown(false);
            onEdit(cleared ? undefined : null);
          }}
        >
          {t(cleared ? "next.proxies.keepStored" : "next.proxies.clearStored")}
        </SecondaryButton>
      ) : null}
    </div>
  );
}
