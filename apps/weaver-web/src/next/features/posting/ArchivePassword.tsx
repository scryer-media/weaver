// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { useClient } from "urql";
import { UPLOAD_JOB_PASSWORD_QUERY } from "@/graphql/posting";
import { copyText } from "@/lib/clipboard";
import { useTranslate } from "@/lib/context/translate-context";
import { postingIds } from "@/next/testids";
import { TextField } from "../../components/controls";
import { Icon } from "../../components/icons";
import { RowIconButton } from "../../components/rows";

/** What a hidden password shows: the same length whatever it is. */
export const PASSWORD_MASK = "••••••••••••";

/** Show or hide, and copy, beside a password. */
function PasswordButtons({
  shown,
  onToggle,
  onCopy,
}: {
  shown: boolean;
  onToggle: () => void;
  onCopy: () => Promise<boolean>;
}) {
  const t = useTranslate();
  const [copied, setCopied] = useState(false);
  return (
    <>
      <RowIconButton
        icon={shown ? "hide" : "show"}
        label={
          shown
            ? t("next.posting.hidePassword")
            : t("next.posting.showPassword")
        }
        onClick={onToggle}
        testId={postingIds.passwordShow}
      />
      <RowIconButton
        icon={copied ? "copied" : "copy"}
        label={t("next.posting.copyPassword")}
        onClick={() => void onCopy().then(setCopied)}
        testId={postingIds.passwordCopy}
      />
    </>
  );
}

type Copied = "idle" | "copied" | "failed";

/** A new job's archive password: typed or made, hidden until shown, and copied. */
export function PasswordInput({
  value,
  onChange,
}: {
  value: string;
  onChange: (next: string) => void;
}) {
  const t = useTranslate();
  const [shown, setShown] = useState(false);
  // What was copied, so a changed password reads as not copied yet.
  const [copied, setCopied] = useState<{ of: string; as: Copied }>({
    of: "",
    as: "idle",
  });
  const field = useRef<HTMLInputElement | null>(null);
  const state: Copied = copied.of === value ? copied.as : "idle";
  const empty = value === "";

  // A copy the browser refuses shows the password selected, so the user's
  // own copy keystroke is the next thing to do.
  const copy = async () => {
    const taken = await copyText(value);
    setCopied({ of: value, as: taken ? "copied" : "failed" });
    if (taken) return;
    setShown(true);
    window.requestAnimationFrame(() => {
      field.current?.focus();
      field.current?.select();
    });
  };
  const showLabel = shown
    ? t("next.posting.hidePassword")
    : t("next.posting.showPassword");
  const copyLabel =
    state === "copied"
      ? t("next.security.copied")
      : state === "failed"
        ? t("next.security.copyFailed")
        : t("next.posting.copyPassword");
  const inside =
    "flex w-9 items-center justify-center text-wv-dim enabled:cursor-pointer enabled:hover:text-wv-fg disabled:opacity-50";
  return (
    <span className="relative block w-[268px] max-w-full">
      <TextField
        ref={field}
        value={value}
        onChange={onChange}
        label={t("next.posting.archivePassword")}
        type={shown ? "text" : "password"}
        secret
        className="w-full pr-[76px]"
        testId={postingIds.password}
      />
      <span className="absolute inset-y-0 right-0 flex pr-1">
        <button
          type="button"
          title={showLabel}
          aria-label={showLabel}
          disabled={empty}
          onClick={() => setShown(!shown)}
          className={inside}
          data-testid={postingIds.passwordShow}
        >
          <Icon name={shown ? "hide" : "show"} size={15} />
        </button>
        <button
          type="button"
          title={copyLabel}
          aria-label={copyLabel}
          disabled={empty}
          onClick={() => void copy()}
          className={inside}
          data-testid={postingIds.passwordCopy}
          data-state={state}
        >
          <Icon name={state === "copied" ? "copied" : "copy"} size={15} />
        </button>
      </span>
    </span>
  );
}

/**
 * A job's archive password, hidden. An admin key shows and copies it; it is
 * read from the server only then.
 */
export function JobPassword({ id, admin }: { id: number; admin: boolean }) {
  const client = useClient();
  const [password, setPassword] = useState<string | null>(null);
  const [shown, setShown] = useState(false);

  const read = async (): Promise<string | null> => {
    if (password !== null) return password;
    const result = await client
      .query<{ uploadJob: { archivePassword: string | null } | null }>(
        UPLOAD_JOB_PASSWORD_QUERY,
        { id },
        { requestPolicy: "network-only" },
      )
      .toPromise();
    const text = result.data?.uploadJob?.archivePassword ?? null;
    setPassword(text);
    return text;
  };

  return (
    <span className="flex items-center gap-1">
      <span
        className="min-w-0 flex-1 font-wv-mono [overflow-wrap:anywhere]"
        data-testid={postingIds.jobPassword}
      >
        {shown && password !== null ? password : PASSWORD_MASK}
      </span>
      {admin ? (
        <PasswordButtons
          shown={shown}
          onToggle={() => {
            if (shown) return setShown(false);
            void read().then((text) => setShown(text !== null));
          }}
          onCopy={async () => {
            const text = await read();
            return text !== null && copyText(text);
          }}
        />
      ) : null}
    </span>
  );
}
