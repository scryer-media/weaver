// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useMutation } from "urql";
import { SET_SERVER_POSTING_ALLOWED_MUTATION } from "@/graphql/posting";
import { useTranslate } from "@/lib/context/translate-context";
import { postingIds } from "@/next/testids";
import { SecondaryButton, Select } from "../../components/controls";
import { RowIconButton } from "../../components/rows";
import type { PostingServerChoice } from "./data";

/**
 * The servers a job or profile posts to, in the order it takes them, by
 * host: chosen from the configured servers, moved up and down, removed. An
 * empty list is every server that allows posting. A server with posting
 * disabled is marked and can be allowed from here; a deleted one is shown as
 * such.
 */
export function ServerPicker({
  value,
  choices,
  onChange,
}: {
  value: number[];
  choices: PostingServerChoice[];
  onChange: (next: number[]) => void;
}) {
  const t = useTranslate();
  const [allowing, allow] = useMutation(SET_SERVER_POSTING_ALLOWED_MUTATION);
  const byId = new Map(choices.map((server) => [server.id, server]));
  const label = (server: PostingServerChoice) =>
    !server.postingAllowed
      ? `${server.host} (${t("next.posting.serverPostingDisabled")})`
      : !server.active
        ? `${server.host} (${t("next.posting.serverOff")})`
        : server.host;
  const enable = (server: PostingServerChoice) =>
    server.postingAllowed ? null : (
      <SecondaryButton
        size="compact"
        disabled={allowing.fetching}
        onClick={() => void allow({ id: server.id, allowed: true })}
        testId={postingIds.serverEnable(server.id)}
      >
        {t("next.posting.enablePosting")}
      </SecondaryButton>
    );
  const moved = (index: number, by: number) => {
    const next = [...value];
    const [id] = next.splice(index, 1);
    next.splice(index + by, 0, id);
    return next;
  };
  const left = choices.filter((server) => !value.includes(server.id));

  return (
    <div className="flex flex-col gap-2">
      {value.length === 0 ? (
        <>
          <span className="text-[12.5px] text-wv-muted">
            {t("next.posting.allPostingServers")}
          </span>
          {choices
            .filter((server) => !server.postingAllowed)
            .map((server) => (
              <span
                key={server.id}
                className="flex min-w-0 items-center gap-2 text-[12.5px]"
                data-testid={postingIds.server(server.id)}
              >
                <span className="min-w-0 flex-1 truncate text-wv-muted">
                  {label(server)}
                </span>
                {enable(server)}
              </span>
            ))}
        </>
      ) : (
        value.map((id, index) => {
          const server = byId.get(id);
          return (
            <span
              key={id}
              className="flex min-w-0 items-center gap-2 text-[12.5px]"
              data-testid={postingIds.server(id)}
            >
              <span
                className={`min-w-0 flex-1 truncate ${
                  server && server.active && server.postingAllowed
                    ? ""
                    : "text-wv-muted"
                }`}
              >
                {server
                  ? label(server)
                  : t("next.posting.serverGone", { id: String(id) })}
              </span>
              {server ? enable(server) : null}
              <RowIconButton
                icon="moveUp"
                label={t("next.routing.moveUp")}
                disabled={index === 0}
                onClick={() => onChange(moved(index, -1))}
              />
              <RowIconButton
                icon="moveDown"
                label={t("next.routing.moveDown")}
                disabled={index === value.length - 1}
                onClick={() => onChange(moved(index, 1))}
              />
              <RowIconButton
                icon="remove"
                label={t("next.posting.removeServer")}
                testId={postingIds.serverRemove}
                onClick={() => onChange(value.filter((held) => held !== id))}
              />
            </span>
          );
        })
      )}
      {left.length > 0 ? (
        <Select
          value=""
          label={t("next.posting.addServer")}
          placeholder={t("next.posting.addServer")}
          options={left.map((server) => ({
            value: String(server.id),
            label: label(server),
          }))}
          onChange={(next) => onChange([...value, Number(next)])}
          testId={postingIds.serverAdd}
        />
      ) : null}
    </div>
  );
}
