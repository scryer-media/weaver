// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { postingIds } from "@/next/testids";
import { DetailBlock } from "../../components/chrome";
import { countLabel } from "../../i18n/labels";

export type PostingRenameReason =
  | "NOT_UTF8"
  | "CONTROL_CHARACTER"
  | "NOT_ALLOWED_IN_PAR3"
  | "TOO_LONG"
  | "DUPLICATE_AFTER_CLEANING"
  | "SAME_NAME_IN_ANOTHER_FOLDER";

export interface PostingRenames {
  listed: {
    from: string;
    to: string | null;
    setName: string;
    reasons: PostingRenameReason[];
  }[];
  count: number;
}

export interface PostingLeftOut {
  listed: { path: string }[];
  count: number;
}

/**
 * The files a plan gives a changed name: the first listed, as read, as
 * posted and as the recovery set or archive names them, with why.
 */
export function RenamedFiles({ renames }: { renames: PostingRenames }) {
  const t = useTranslate();
  const more = renames.count - renames.listed.length;
  return (
    <DetailBlock
      title={countLabel(t, "next.posting.renamedTitle", renames.count)}
    >
      <ul
        className="flex flex-col gap-2 text-[12.5px]"
        data-testid={postingIds.renamed}
      >
        {renames.listed.map((rename, index) => (
          <li
            key={index}
            className="flex min-w-0 flex-col gap-[2px]"
            data-testid={postingIds.renamedFile}
          >
            <span className="break-all font-mono text-wv-muted">
              {rename.from}
            </span>
            {rename.to !== null ? (
              <span className="break-all font-mono">→ {rename.to}</span>
            ) : null}
            {rename.setName !== rename.to && rename.setName !== rename.from ? (
              <span className="break-all font-mono">
                {t("next.posting.renameSetName", { name: rename.setName })}
              </span>
            ) : null}
            <span className="text-[12px] text-wv-faint">
              {rename.reasons.map((reason, at) => (
                <span
                  key={reason}
                  data-testid={postingIds.renamedReason(reason)}
                >
                  {at > 0 ? ", " : ""}
                  {t(`next.posting.renameReason.${reason}`)}
                </span>
              ))}
            </span>
          </li>
        ))}
      </ul>
      {more > 0 ? (
        <p className="text-[12.5px] text-wv-muted">
          {countLabel(t, "next.posting.renamedMore", more)}
        </p>
      ) : null}
    </DetailBlock>
  );
}

/** The operating system's own files a plan leaves out: the first listed, every one counted. */
export function LeftOutFiles({ leftOut }: { leftOut: PostingLeftOut }) {
  const t = useTranslate();
  const more = leftOut.count - leftOut.listed.length;
  return (
    <DetailBlock
      title={countLabel(t, "next.posting.leftOutTitle", leftOut.count)}
    >
      <p className="text-[12.5px] text-wv-muted">
        {t("next.posting.leftOutNote")}
      </p>
      <ul
        className="flex flex-col gap-1 text-[12.5px]"
        data-testid={postingIds.leftOut}
      >
        {leftOut.listed.map((entry, index) => (
          <li
            key={index}
            className="break-all font-mono text-wv-muted"
            data-testid={postingIds.leftOutFile}
          >
            {entry.path}
          </li>
        ))}
      </ul>
      {more > 0 ? (
        <p className="text-[12.5px] text-wv-muted">
          {countLabel(t, "next.posting.renamedMore", more)}
        </p>
      ) : null}
    </DetailBlock>
  );
}
