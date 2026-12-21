// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useClient } from "urql";
import { UPLOAD_JOB_PASSWORD_QUERY } from "@/graphql/posting";
import { copyText } from "@/lib/clipboard";
import { useTranslate } from "@/lib/context/translate-context";
import { postingIds } from "@/next/testids";
import { TextField } from "../../components/controls";
import { RowIconButton } from "../../components/rows";

/** What a hidden password shows: the same length whatever it is. */
export const PASSWORD_MASK = "••••••••••••";

/** Show or hide, and copy, beside a password. */
function PasswordButtons({
  shown,
  onToggle,
  onCopy,
  disabled = false,
}: {
  shown: boolean;
  onToggle: () => void;
  onCopy: () => Promise<boolean>;
  disabled?: boolean;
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
        disabled={disabled}
        onClick={onToggle}
        testId={postingIds.passwordShow}
      />
      <RowIconButton
        icon={copied ? "copied" : "copy"}
        label={t("next.posting.copyPassword")}
        disabled={disabled}
        onClick={() => void onCopy().then(setCopied)}
        testId={postingIds.passwordCopy}
      />
    </>
  );
}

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
  return (
    <span className="flex items-center gap-1">
      <TextField
        value={value}
        onChange={onChange}
        label={t("next.posting.archivePassword")}
        type={shown ? "text" : "password"}
        secret
        className="w-[268px] max-w-full"
        testId={postingIds.password}
      />
      <PasswordButtons
        shown={shown}
        onToggle={() => setShown(!shown)}
        onCopy={() => copyText(value)}
        disabled={value === ""}
      />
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
