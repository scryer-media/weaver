// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useMutation } from "urql";
import { SAVE_PROXY_MUTATION } from "@/graphql/proxies";
import { needsI2pFirstEnable, type I2pFirstEnable } from "@/lib/i2p";
import { proxyInput, type ProxyForm } from "@/lib/proxy-form";
import { useNamedRefusal } from "./refusal-names";

/** What came of saving a proxy. */
export type ProxySaveOutcome =
  | { kind: "saved"; id: number | null }
  /** The built-in I2P router's route and DNS are still to be confirmed. */
  | { kind: "unconfirmed" }
  | { kind: "refused"; sentence: string };

/**
 * Saves a proxy: the stored one `id` names, or a new one for null.
 * `confirmed` is the route and DNS chosen for the built-in I2P router.
 */
export function useSaveProxy() {
  const [, saveProxy] = useMutation<{ saveProxyProfile: { id: number } }>(
    SAVE_PROXY_MUTATION,
  );
  const namedRefusal = useNamedRefusal();
  return async (
    id: number | null,
    form: ProxyForm,
    confirmed?: I2pFirstEnable,
  ): Promise<ProxySaveOutcome> => {
    const { data, error } = await saveProxy({
      id,
      input: proxyInput(form),
      i2pFirstEnable: confirmed ?? null,
    });
    if (!error) return { kind: "saved", id: data?.saveProxyProfile.id ?? null };
    return needsI2pFirstEnable(error)
      ? { kind: "unconfirmed" }
      : { kind: "refused", sentence: await namedRefusal(error) };
  };
}
