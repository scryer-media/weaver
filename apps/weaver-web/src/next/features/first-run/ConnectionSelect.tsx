// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import type { ConsumerKind } from "@/lib/networking";
import { proxyLabel, routeOffers } from "@/lib/proxies";
import { Select } from "../../components/controls";
import type {
  ChosenConnection,
  Connection,
  ConnectionChoice,
} from "../../data/first-run-routes";
import { EM_DASH } from "../../data/format";

const NONE = "none";

/** Chooses one saved proxy, or going without: `none` names that. */
export function ConnectionSelect({
  label,
  none,
  value,
  proxies,
  kind,
  disabled,
  onChange,
  testId,
}: {
  label: string;
  none: string;
  value: Connection;
  proxies: readonly ConnectionChoice[];
  /** What owns the route the choice is for. */
  kind: ConsumerKind;
  disabled: boolean;
  onChange: (connection: ChosenConnection) => void;
  testId: string;
}) {
  const t = useTranslate();
  return (
    <Select<string>
      label={label}
      value={
        value.kind === "DIRECT"
          ? NONE
          : value.kind === "PROXY"
            ? String(value.id)
            : ""
      }
      placeholder={EM_DASH}
      disabled={disabled}
      options={[
        { value: NONE, label: none },
        ...routeOffers(
          proxies.filter(({ enabled }) => enabled),
          kind,
        ).map((proxy) => ({
          value: String(proxy.id),
          label: `${proxy.name} · ${proxyLabel(t, proxy)}`,
        })),
      ]}
      onChange={(next) =>
        onChange(
          next === NONE
            ? { kind: "DIRECT" }
            : { kind: "PROXY", id: Number(next) },
        )
      }
      testId={testId}
    />
  );
}
