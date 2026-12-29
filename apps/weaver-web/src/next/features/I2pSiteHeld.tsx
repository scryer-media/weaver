// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback, useEffect, useRef, useState } from "react";
import { useClient, useMutation, useQuery } from "urql";
import {
  I2P_SITE_HELD_ADD_MUTATION,
  I2P_SITE_HELD_DROP_MUTATION,
  I2P_SITE_HELD_QUERY,
} from "@/graphql/i2p";
import { CATEGORIES_QUERY } from "@/graphql/queries";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import {
  i2pHeldFailure,
  i2pHeldQueue,
  type I2pHeldFailure,
  type I2pSiteHeld,
} from "@/lib/i2p";
import { refusalMessage, type FailedRequest } from "@/lib/refusal";
import { ConfirmDialog } from "../components/ConfirmDialog";
import { Select } from "../components/controls";
import { FormRow } from "../components/rows";
import { formatSize } from "../data/format";
import { testIds } from "../testids";

/**
 * The torrent that the site at `host` led to and is asked about now. `look`
 * asks the daemon what it holds; `answered` moves on to the next.
 */
export function useI2pSiteHeld(host: string): {
  held: I2pSiteHeld | null;
  look: () => void;
  answered: (id: string) => void;
} {
  const client = useClient();
  const [queue, setQueue] = useState<I2pSiteHeld[]>([]);
  const past = useRef(new Set<string>());
  // A site can call for this without end: one request at a time answers all
  // that came before it.
  const wanted = useRef(false);
  const asking = useRef(false);
  const shown = useRef(true);
  useEffect(() => {
    shown.current = true;
    return () => {
      shown.current = false;
    };
  }, []);
  const look = useCallback(() => {
    wanted.current = true;
    if (asking.current) return;
    asking.current = true;
    const ask = async () => {
      while (wanted.current && shown.current) {
        wanted.current = false;
        const { data } = await client
          .query<{ i2pSiteHeld: I2pSiteHeld[] }>(
            I2P_SITE_HELD_QUERY,
            { host },
            { requestPolicy: "network-only" },
          )
          .toPromise();
        if (data !== undefined)
          setQueue((now) => i2pHeldQueue(now, data.i2pSiteHeld, past.current));
      }
      asking.current = false;
    };
    void ask();
  }, [client, host]);
  const answered = useCallback((id: string) => {
    past.current.add(id);
    setQueue((now) => now.filter((held) => held.id !== id));
  }, []);
  return { held: queue[0] ?? null, look, answered };
}

function failureText(
  t: Translate,
  failure: I2pHeldFailure,
  error: FailedRequest,
): string {
  switch (failure) {
    case "GONE":
      return t("next.i2p.browsing.heldGone");
    case "OTHER":
      return refusalMessage(t, error);
  }
}

/** Asks whether to add `held`. */
export function I2pHeldDialog({
  held,
  onAnswered,
}: {
  held: I2pSiteHeld;
  onAnswered: (id: string) => void;
}) {
  const t = useTranslate();
  const [{ data, error, fetching }, add] = useMutation<
    {
      addI2pSiteHeld: {
        status: "ACCEPTED" | "IDEMPOTENT_REPLAY" | "DUPLICATE";
      };
    },
    { id: string; category: string | null }
  >(I2P_SITE_HELD_ADD_MUTATION);
  const [{ data: listed }] = useQuery<{ categories: { name: string }[] }>({
    query: CATEGORIES_QUERY,
  });
  // No name is the empty one, so this stands for having none.
  const [category, setCategory] = useState("");
  const categories = [
    { value: "", label: t("next.torrent.noCategory") },
    ...(listed?.categories ?? []).map(({ name }) => ({
      value: name,
      label: name,
    })),
  ];
  const [, drop] = useMutation<{ dropI2pSiteHeld: boolean }, { id: string }>(
    I2P_SITE_HELD_DROP_MUTATION,
  );
  const duplicate = data?.addI2pSiteHeld.status === "DUPLICATE";
  const failure = error === undefined ? null : i2pHeldFailure(error);
  const over = duplicate || failure === "GONE";
  const confirm = async () => {
    const answer = await add({
      id: held.id,
      category: category === "" ? null : category,
    });
    const status = answer.data?.addI2pSiteHeld.status;
    if (status !== undefined && status !== "DUPLICATE") onAnswered(held.id);
  };
  const dismiss = () => {
    if (fetching) return;
    if (!over) void drop({ id: held.id });
    onAnswered(held.id);
  };
  return (
    <ConfirmDialog
      open
      title={t("next.addNzb.submitOne")}
      testId={testIds.dialog("i2p-site-held")}
      destructive={false}
      confirmLabel={t("next.addNzb.title")}
      dismissLabel={over ? t("next.networking.close") : undefined}
      busy={fetching || over}
      onConfirm={() => void confirm()}
      onDismiss={dismiss}
      body={
        <div className="flex flex-col gap-2">
          <div
            data-testid={testIds.field("i2p-site-held-name")}
            className="max-h-40 overflow-y-auto wrap-anywhere text-wv-fg"
          >
            {held.name}
          </div>
          {held.sizeBytes === null ? null : (
            <div data-testid={testIds.field("i2p-site-held-size")}>
              {formatSize(held.sizeBytes)}
            </div>
          )}
          <FormRow label={t("table.category")}>
            <Select
              label={t("table.category")}
              value={category}
              options={categories}
              onChange={setCategory}
            />
          </FormRow>
          {duplicate ? (
            <div role="status">{t("next.firstRun.import.alreadyAdded")}</div>
          ) : null}
          {error === undefined || failure === null ? null : (
            <div role="alert" className="text-wv-error">
              {failureText(t, failure, error)}
            </div>
          )}
        </div>
      }
    />
  );
}
