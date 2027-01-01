// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useMutation, useQuery } from "urql";
import { DELETE_PROXY_MUTATION, PROXY_CHOICES_QUERY } from "@/graphql/proxies";
import { useTranslate } from "@/lib/context/translate-context";
import type { ProxyProfile } from "@/lib/proxies";
import { refusalCodeOf, refusalMessage } from "@/lib/refusal";
import { useNamedRefusal } from "../../../features/networking/refusal-names";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import { SecondaryButton, Select } from "../../../components/controls";

type Choice = Pick<ProxyProfile, "id" | "name" | "kind" | "enabled">;

/** The choice that puts no proxy in the removed one's place. */
const TAKE_OUT = "takeOut";

/**
 * Remove a proxy, mounted while it is asked. The daemon refuses while a route
 * or a pool still uses the proxy and names them all; the dialog then asks what
 * they should use instead, and the daemon moves them in the same change. A
 * route is never sent direct for it: one that would be left with no proxy is
 * refused as well.
 */
export function RemoveProxyDialog({
  profile,
  onClose,
  onRemoved,
}: {
  profile: ProxyProfile;
  onClose: () => void;
  onRemoved: () => void;
}) {
  const t = useTranslate();
  const namedRefusal = useNamedRefusal();
  const [, deleteProxy] = useMutation(DELETE_PROXY_MUTATION);
  const [busy, setBusy] = useState(false);
  const [refused, setRefused] = useState<string | null>(null);
  const [inUse, setInUse] = useState<{ pooled: boolean } | null>(null);
  const [instead, setInstead] = useState("");
  const [{ data, error, fetching }, readChoices] = useQuery<{
    proxyProfiles: Choice[];
  }>({
    query: PROXY_CHOICES_QUERY,
    pause: inUse === null,
  });

  // A pool holds one kind of proxy, and a route holds I2P proxies or none.
  const fits = (choice: Choice) =>
    inUse?.pooled || profile.kind === "I2P"
      ? choice.kind === profile.kind
      : choice.kind !== "I2P";
  const others = (data?.proxyProfiles ?? []).filter(
    (choice) => choice.id !== profile.id && choice.enabled && fits(choice),
  );
  const options = [
    ...others.map((choice) => ({
      value: String(choice.id),
      label: choice.name,
    })),
    { value: TAKE_OUT, label: t("next.proxies.takeOut") },
  ];

  const remove = async () => {
    setBusy(true);
    const result = await deleteProxy({
      id: profile.id,
      replaceWith: instead && instead !== TAKE_OUT ? Number(instead) : null,
      takeOut: instead === TAKE_OUT,
    });
    if (!result.error) {
      onRemoved();
      return;
    }
    const code = refusalCodeOf(result.error);
    setRefused(await namedRefusal(result.error));
    if (code === "PROXY_IN_USE" || code === "PROXY_IN_POOL") {
      setInUse({ pooled: code === "PROXY_IN_POOL" });
    }
    setBusy(false);
  };

  return (
    <ConfirmDialog
      open
      title={t("next.proxies.remove")}
      note={profile.name}
      busy={busy || (inUse !== null && instead === "")}
      confirmLabel={t("next.proxies.remove")}
      body={
        <>
          {t("next.proxies.removeBody")}
          {refused === null ? null : (
            <span
              role="alert"
              className="mt-3 block text-[12.5px] text-wv-error-text"
            >
              {refused}
            </span>
          )}
          {inUse === null ? null : (
            <div className="mt-4 flex flex-col gap-2">
              <span className="text-wv-fg">{t("next.proxies.useInstead")}</span>
              {error ? (
                <>
                  <span role="alert" className="text-wv-error-text">
                    {refusalMessage(t, error)}
                  </span>
                  <SecondaryButton
                    onClick={() =>
                      readChoices({ requestPolicy: "network-only" })
                    }
                    disabled={fetching}
                  >
                    {t("next.errorPage.retry")}
                  </SecondaryButton>
                </>
              ) : data === undefined ? (
                <span role="status">{t("next.common.loading")}</span>
              ) : (
                <>
                  {others.length === 0 ? (
                    <span role="status">{t("next.proxies.noOther")}</span>
                  ) : null}
                  <Select
                    label={t("next.proxies.useInstead")}
                    value={instead}
                    placeholder={t("next.proxies.chooseInstead")}
                    options={options}
                    onChange={setInstead}
                    className="w-full"
                  />
                </>
              )}
            </div>
          )}
        </>
      }
      onConfirm={() => void remove()}
      onDismiss={onClose}
    />
  );
}
