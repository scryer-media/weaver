// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { useClient, useQuery } from "urql";
import { PROXY_PROFILES_QUERY } from "@/graphql/proxies";
import {
  I2P_CLEAR_HISTORY_MUTATION,
  I2P_CLEAR_ROUTERS_MUTATION,
  I2P_RESET_MUTATION,
  I2P_SAVE_MUTATION,
  I2P_SETTINGS_QUERY,
  I2P_STATUS_QUERY,
} from "@/graphql/i2p";
import { useTranslate } from "@/lib/context/translate-context";
import { SYSTEM_DNS_PROFILE_ID } from "@/lib/dns";
import {
  compatibleDns,
  i2pBlockedKey,
  draftAfterSave,
  i2pChangeFailure,
  i2pChangeOutcome,
  i2pIssueKey,
  i2pResourceMode,
  i2pStateKey,
  settingsPatch,
  type I2pChangeOutcome,
  type I2pResource,
  type I2pSettings,
  type I2pStatus,
} from "@/lib/i2p";
import type { ProxyProfile } from "@/lib/proxies";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import {
  DangerButton,
  PrimaryButton,
  SecondaryButton,
} from "@/next/components/controls";
import { formatSize } from "@/next/data/format";
import { useVisibleInterval } from "@/next/data/timers";
import { useProxyNameProfiles } from "@/next/features/networking/dns-choices";
import { countLabel } from "@/next/i18n/labels";
import { testIds } from "@/next/testids";
import {
  SettingsBlocks,
  type FieldSpec,
  type SettingsBlock,
  type SettingsCustomModel,
  usePanelStatus,
} from "../framework";
import { I2pNames, I2pStarterList } from "./I2pStarterList";

function RouterStatus({ status }: { status: I2pStatus }) {
  const t = useTranslate();
  const c = status.counters;
  return (
    <div className="min-w-0 text-[13px]">
      <p className="font-medium break-words">
        {[
          t(i2pStateKey[status.state]),
          status.reason && t(i2pBlockedKey[status.reason]),
          status.supported === false && t("next.download.reason.unsupported"),
          status.outboundOnly && t("next.i2p.outboundOnly"),
        ]
          .filter(Boolean)
          .join(" · ")}
      </p>
      {c && (
        <p className="mt-1 text-wv-muted tabular-nums">
          {t("next.i2p.routers")} {c.knownRouters} · TCP {c.tcpLinks} · UDP{" "}
          {c.udpLinks}
          <br />
          {t("next.proxies.i2pInboundQuantity")} {c.inboundTunnels} ·{" "}
          {t("next.proxies.i2pOutboundQuantity")} {c.outboundTunnels} ·{" "}
          {t("next.i2p.relay")} {c.relayedTunnels}
          <br />
          {t("next.system.memory")} {formatSize(c.memoryUsedBytes)} /{" "}
          {formatSize(c.memoryMib * 1024 * 1024)}
        </p>
      )}
      {status.sourceIssues?.map((issue) => (
        <p key={issue.position} className="mt-1 text-wv-error-text">
          {t("next.i2p.list")} #{issue.position} ·{" "}
          {t(i2pIssueKey[issue.reason])}
        </p>
      ))}
    </div>
  );
}

const CHANGE_POLL_MS = 1000;

/**
 * Follow a change once it has answered: read the router status on the
 * visible-tab interval until it reports nothing left to apply, then give
 * every caller waiting on it the outcome and refresh the status shown.
 * Only a read issued after a caller started waiting can settle it, and
 * nothing is polled while no change is being followed.
 */
export function useChangeFollower(
  refreshStatus: () => void,
): () => Promise<I2pChangeOutcome> {
  const client = useClient();
  const issued = useRef(0);
  const waiters = useRef<
    { after: number; settle: (outcome: I2pChangeOutcome) => void }[]
  >([]);
  const [following, setFollowing] = useState(false);
  const check = async () => {
    const read = ++issued.current;
    const result = await client
      .query<{ i2pRouterStatus: I2pStatus }>(
        I2P_STATUS_QUERY,
        {},
        { requestPolicy: "network-only" },
      )
      .toPromise();
    const status = result.data?.i2pRouterStatus;
    if (!status) return;
    const outcome = i2pChangeOutcome(status);
    if (outcome === "pending") return;
    const due = waiters.current.filter(({ after }) => after < read);
    if (due.length === 0) return;
    waiters.current = waiters.current.filter(({ after }) => after >= read);
    if (waiters.current.length === 0) setFollowing(false);
    refreshStatus();
    for (const { settle } of due) settle(outcome);
  };
  useVisibleInterval(() => void check(), following ? CHANGE_POLL_MS : null);
  return () =>
    new Promise<I2pChangeOutcome>((settle) => {
      waiters.current.push({ after: issued.current, settle });
      setFollowing(true);
      void check();
    });
}

/**
 * The built-in I2P router's own page: its status, its settings, its starter
 * list, its local names and its maintenance actions. A router this build
 * cannot run shows its status and the names alone.
 */
export function I2pPanel() {
  const t = useTranslate();
  const [profilesRead] = useQuery<{ proxyProfiles: ProxyProfile[] }>({
    query: PROXY_PROFILES_QUERY,
  });
  const profiles = profilesRead.data?.proxyProfiles ?? [];
  const [status, refresh] = useQuery<{ i2pRouterStatus: I2pStatus }>({
    query: I2P_STATUS_QUERY,
    requestPolicy: "network-only",
  });
  const supported = status.data?.i2pRouterStatus.supported;
  // Subscribe only for the initial read. A failed post-save read must
  // leave the form mounted with its pending edits and read-only retry.
  const [initial, setInitial] = useState<I2pSettings>();
  const [read, reload] = useQuery<{ i2pRouterSettings: I2pSettings }>({
    query: I2P_SETTINGS_QUERY,
    requestPolicy: "network-only",
    pause: !supported || !!initial,
  });
  if (!initial && !read.error && read.data?.i2pRouterSettings) {
    setInitial(read.data.i2pRouterSettings);
  }
  const refreshStatus = () => refresh({ requestPolicy: "network-only" });
  const track = useChangeFollower(refreshStatus);
  const statusBlock: SettingsCustomModel = {
    kind: "custom",
    id: "i2p-status",
    title: t("next.i2p.status"),
    searchText: `I2P ${t("next.i2p.routers")} TCP UDP ${t("next.system.memory")}`,
    body: (
      <div className="flex items-center justify-between gap-3 px-4 py-3 sm:px-6">
        {status.error ? (
          t("next.networking.loadFailed")
        ) : status.data ? (
          <RouterStatus status={status.data.i2pRouterStatus} />
        ) : (
          t("next.common.loading")
        )}
        <SecondaryButton
          size="compact"
          testId={testIds.tableAction("i2p-refresh")}
          onClick={refreshStatus}
          disabled={status.fetching}
        >
          {t("action.refresh")}
        </SecondaryButton>
      </div>
    ),
  };
  if (supported === false) {
    return (
      <SettingsBlocks
        blocks={[
          statusBlock,
          {
            kind: "custom",
            id: "i2p-names",
            title: t("next.i2p.names"),
            searchText: `I2P ${t("next.i2p.names")}`,
            body: <I2pNames onChanged={track} />,
          },
        ]}
      />
    );
  }
  if (initial) {
    return (
      <RouterForm
        profiles={profiles}
        initial={initial}
        track={track}
        statusBlock={statusBlock}
      />
    );
  }
  return (
    <>
      <SettingsBlocks blocks={[statusBlock]} />
      {supported === undefined ? null : read.error ? (
        <div className="px-4 py-3 sm:px-6">
          <SecondaryButton
            onClick={() => reload({ requestPolicy: "network-only" })}
          >
            {t("next.networking.retry")}
          </SecondaryButton>
        </div>
      ) : (
        <p className="px-4 py-3 sm:px-6">{t("next.common.loading")}</p>
      )}
    </>
  );
}

function RouterForm({
  profiles,
  initial,
  track,
  statusBlock,
}: {
  profiles: ProxyProfile[];
  initial: I2pSettings;
  track: () => Promise<I2pChangeOutcome>;
  statusBlock: SettingsBlock;
}) {
  const t = useTranslate();
  const dns = useProxyNameProfiles();
  const [saved, setSaved] = useState(initial);
  const [draft, setDraft] = useState(initial);
  const [rebind, setRebind] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState(false);
  const [showNames, setShowNames] = useState(false);
  const [revision, setRevision] = useState(0);
  const client = useClient();
  const [fetching, setFetching] = useState(false);
  const [pendingRead, setPendingRead] = useState<I2pSettings | null>(null);
  const edit = (value: Partial<I2pSettings>) => {
    setDraft((current) => ({ ...current, ...value }));
    setSuccess(false);
    if (!pendingRead) setError(null);
  };
  const input = settingsPatch(saved, draft, rebind);
  const dirty = Object.keys(input).length > 0;
  const choices = (dns ?? []).filter(
    (profile) => profile.id !== SYSTEM_DNS_PROFILE_ID,
  );
  const selected = draft.dnsProfileId;
  const unknown =
    selected !== null && !choices.some(({ id }) => id === selected);
  const mismatch =
    !compatibleDns(profiles, selected) || (dns !== undefined && unknown);
  const save = async () => {
    if (fetching) return;
    setFetching(true);
    try {
      // A failed read must never replay a successful endpoint rebind.
      if (!pendingRead) {
        const result = await client
          .mutation(I2P_SAVE_MUTATION, { input })
          .toPromise();
        if (result.error || !result.data?.saveI2pRouterSettings) {
          setError(
            i2pChangeFailure(t, result.error, t("next.settings.saveFailed")),
          );
          return;
        }
        setRebind(false);
      }
      const settled = track();
      const result = await client
        .query<{ i2pRouterSettings: I2pSettings }>(
          I2P_SETTINGS_QUERY,
          {},
          { requestPolicy: "network-only" },
        )
        .toPromise();
      const next = result.data?.i2pRouterSettings;
      if (result.error || !next) {
        setPendingRead(pendingRead ?? draft);
        setError(t("next.networking.loadFailed"));
        return;
      }
      setPendingRead(null);
      setSaved(next);
      setDraft((current) =>
        draftAfterSave(pendingRead ?? draft, current, next),
      );
      setError(null);
      // Saved once the router has applied it; a blocked reason shows in
      // the router status instead.
      setSuccess((await settled) === "done");
    } finally {
      setFetching(false);
    }
  };
  usePanelStatus(null, false, {
    edited: dirty,
    revert: () => {
      setDraft(saved);
      setRebind(false);
      setError(null);
    },
  });

  const toggle = (
    id: string,
    label: string,
    value: boolean,
    onChange: (value: boolean) => void,
  ): FieldSpec => ({ id, label, control: { kind: "toggle", value, onChange } });
  const number = (
    id: string,
    label: string,
    value: number,
    min: number,
    max: number,
    onChange: (value: number) => void,
    suffix?: string,
  ): FieldSpec => ({
    id,
    label,
    control: { kind: "number", value, min, max, onChange, suffix },
  });
  const rate = (
    key: "inboundKib" | "outboundKib",
    inherit: "inheritInbound" | "inheritOutbound",
    label: string,
  ): FieldSpec[] => {
    const value = draft[key];
    const mode = draft[inherit]
      ? "inherit"
      : value === null
        ? "unlimited"
        : "limit";
    return [
      {
        id: inherit,
        label,
        control: {
          kind: "select",
          value: mode,
          options: [
            { value: "inherit", label: t("next.seeding.leafInherit") },
            { value: "unlimited", label: t("next.networking.unlimited") },
            { value: "limit", label: t("next.schedules.speedSet") },
          ],
          onChange: (next) =>
            edit({
              [inherit]: next === "inherit",
              [key]:
                next === "unlimited"
                  ? null
                  : next === "limit"
                    ? (value ?? 1024)
                    : value,
            }),
        },
      },
      ...(mode === "limit"
        ? [
            number(
              key,
              label,
              value!,
              5,
              10000000,
              (n) => edit({ [key]: n }),
              "KiB/s",
            ),
          ]
        : []),
    ];
  };
  const resource = (
    key: I2pResource,
    label: string,
    min: number,
    max: number,
    suffix?: string,
  ): FieldSpec[] => {
    const mode = i2pResourceMode[key];
    const auto = draft[mode];
    const value = draft.profile[key];
    const unit = suffix ? ` ${suffix}` : "";
    return [
      toggle(
        mode,
        `${label} · ${t("next.posting.pieceSizeAuto")} (${value}${unit})`,
        auto,
        (enabled) =>
          edit({
            [mode]: enabled,
            [key]: enabled || saved[mode] ? value : saved[key],
          }),
      ),
      ...(auto
        ? []
        : [
            number(
              key,
              label,
              draft[key],
              min,
              max,
              (n) => edit({ [key]: n }),
              suffix,
            ),
          ]),
    ];
  };
  const r = draft.relay;
  const resources: FieldSpec[] = [
    ...rate("inboundKib", "inheritInbound", t("next.bandwidth.downloadLimit")),
    ...rate("outboundKib", "inheritOutbound", t("next.bandwidth.uploadLimit")),
    ...resource(
      "memoryMib",
      t("next.system.memory"),
      64,
      draft.maxMemoryMib,
      "MiB",
    ),
    ...resource("tcpMaxLinks", "TCP", 8, 2000),
    ...resource("udpMaxLinks", "UDP", 8, 4000),
    ...resource("maxAddresses", t("next.i2p.addresses"), 1, 64),
    {
      id: "socketCeiling",
      label: t("next.i2p.sockets"),
      control: { kind: "static", value: saved.socketCeiling },
    },
    {
      id: "routerWorkers",
      label: "CPU",
      control: {
        kind: "static",
        value: countLabel(t, "next.monitoring.workers", saved.profile.workers, {
          tier: "I2P",
        }),
      },
    },
  ];
  const addresses: FieldSpec[] = [
    toggle("ipv4", "IPv4", draft.ipv4, (ipv4) => edit({ ipv4 })),
    toggle("ipv6", "IPv6", draft.ipv6, (ipv6) => edit({ ipv6 })),
    toggle(
      "autoPort",
      `${t("next.proxies.port")} · ${t("next.posting.pieceSizeAuto")}`,
      draft.listenPort === null,
      (auto) => edit({ listenPort: auto ? null : (saved.listenPort ?? 7654) }),
    ),
    ...(draft.listenPort === null
      ? []
      : [
          number(
            "listenPort",
            t("next.proxies.port"),
            draft.listenPort,
            1024,
            65535,
            (listenPort) => edit({ listenPort }),
          ),
        ]),
    {
      id: "reachability",
      label: t("next.i2p.reachability"),
      control: {
        kind: "select",
        value: draft.reachability,
        options: [
          { value: "AUTO", label: t("next.posting.pieceSizeAuto") },
          { value: "PUBLISHED", label: t("next.i2p.published") },
          { value: "FIREWALLED", label: t("next.i2p.firewalled") },
        ],
        onChange: (value) =>
          edit({ reachability: value as I2pSettings["reachability"] }),
      },
    },
    {
      id: "publicEndpoint",
      label: t("next.i2p.endpoint"),
      control: {
        kind: "text",
        value: draft.publicEndpoint ?? "",
        placeholder: "IP:port",
        onChange: (publicEndpoint) => {
          setRebind(false);
          edit({ publicEndpoint });
        },
      },
    },
    ...(saved.publicEndpoint && saved.publicEndpoint === draft.publicEndpoint
      ? [
          toggle("rebind", t("next.i2p.rebind"), rebind, (next) => {
            setRebind(next);
            setSuccess(false);
          }),
        ]
      : []),
  ];
  const relay: FieldSpec[] = [
    toggle("relay", t("next.i2p.relay"), !!r, (enabled) =>
      edit({
        relay: enabled
          ? (saved.relay ?? {
              family: draft.ipv4 ? "IPV4" : "IPV6",
              sharePercent: 80,
              maxTunnels: 1000,
              stopAfterMs: 600000,
            })
          : null,
      }),
    ),
  ];
  if (r)
    relay.push(
      {
        id: "relayFamily",
        label: "IP",
        control: {
          kind: "select",
          options: [
            { value: "IPV4", label: "IPv4" },
            { value: "IPV6", label: "IPv6" },
          ],
          value: r.family,
          onChange: (value) =>
            edit({
              relay: { ...r, family: value === "IPV6" ? "IPV6" : "IPV4" },
            }),
        },
      },
      number(
        "sharePercent",
        t("next.networking.speed.bandwidth"),
        r.sharePercent,
        10,
        90,
        (sharePercent) => edit({ relay: { ...r, sharePercent } }),
        "%",
      ),
      number(
        "maxTunnels",
        t("next.proxies.i2pTunnels"),
        r.maxTunnels,
        0,
        25000,
        (maxTunnels) => edit({ relay: { ...r, maxTunnels } }),
      ),
      number(
        "stopAfterMs",
        t("next.i2p.drain"),
        r.stopAfterMs,
        0,
        600000,
        (stopAfterMs) => edit({ relay: { ...r, stopAfterMs } }),
        "ms",
      ),
    );
  const blocks = (
    sections: readonly [string, string, FieldSpec[]][],
  ): SettingsBlock[] =>
    sections.map(([id, label, fields]) => ({
      kind: "section",
      id,
      title: label,
      fields,
    }));
  return (
    <>
      <SettingsBlocks blocks={[statusBlock]} />
      <fieldset disabled={fetching} className="min-w-0 flex-none">
        <SettingsBlocks
          blocks={blocks([
            [
              "i2p-settings",
              t("next.i2p.shared"),
              [
                {
                  id: "routerDns",
                  label: "DNS · HTTPS",
                  control: {
                    kind: "select",
                    value: String(draft.dnsProfileId ?? ""),
                    options: [
                      { value: "", label: "—" },
                      ...choices.map(({ id, name }) => ({
                        value: String(id),
                        label: name,
                      })),
                      ...(unknown
                        ? [
                            {
                              value: String(selected),
                              label: t("next.proxies.dnsProfileNumber", {
                                id: selected,
                              }),
                            },
                          ]
                        : []),
                    ],
                    onChange: (value) =>
                      edit({ dnsProfileId: value ? Number(value) : null }),
                  },
                },
              ],
            ],
          ])}
        />
        {dns && choices.length === 0 && (
          <p
            role="status"
            className="px-4 py-2 text-[12.5px] text-wv-muted sm:px-6"
          >
            {t("next.dns.nameProfiles.title")} · {t("next.rail.noneConfigured")}
          </p>
        )}
        <SettingsBlocks
          blocks={blocks([
            ["i2p-resources", t("next.i2p.resources"), resources],
            ["i2p-addresses", t("next.i2p.network"), addresses],
            ["i2p-relay", t("next.i2p.relay"), relay],
          ])}
        />
        <div className="flex flex-wrap items-center justify-end gap-3 px-4 py-3 text-[13px] sm:px-6">
          {error && (
            <p role="alert" className="text-wv-error-text">
              {error}
            </p>
          )}
          {mismatch && (
            <p role="alert" className="text-wv-error-text">
              {t("next.i2p.dnsHelp")}
            </p>
          )}
          {success && !dirty && <p role="status">{t("next.settings.saved")}</p>}
          <PrimaryButton
            testId={testIds.tableAction("i2p-save")}
            disabled={
              fetching ||
              (!pendingRead &&
                (mismatch || !dirty || (!draft.ipv4 && !draft.ipv6)))
            }
            onClick={() => void save()}
          >
            {fetching
              ? t("settings.saving")
              : pendingRead
                ? t("next.networking.retry")
                : t("next.settings.saveChanges")}
          </PrimaryButton>
        </div>
      </fieldset>
      <SettingsBlocks
        blocks={[
          {
            kind: "custom",
            id: "i2p-list",
            title: t("next.i2p.list"),
            searchText: `I2P ${t("next.i2p.list")} HTTPS SU3`,
            body: (
              <I2pStarterList
                dnsProfileId={
                  !unknown && !mismatch && saved.dnsProfileId === selected
                    ? selected
                    : null
                }
                onChanged={() => {
                  setRevision((n) => n + 1);
                  return track();
                }}
              />
            ),
          },
          {
            kind: "custom",
            id: "i2p-names",
            title: t("next.i2p.names"),
            searchText: `I2P ${t("next.i2p.names")}`,
            body: (
              <>
                <div className="px-4 py-3 sm:px-6">
                  <SecondaryButton
                    testId={testIds.tableAction("i2p-names")}
                    expanded={showNames}
                    onClick={() => setShowNames(!showNames)}
                  >
                    {showNames
                      ? t("next.networking.close")
                      : t("next.common.edit")}
                  </SecondaryButton>
                </div>
                {showNames && <I2pNames key={revision} onChanged={track} />}
              </>
            ),
          },
          {
            kind: "custom",
            id: "i2p-maintenance",
            title: t("next.i2p.maintenance"),
            searchText: `I2P ${t("next.i2p.clearRouters")} ${t("next.i2p.clearHistory")} ${t("next.i2p.resetIdentity")}`,
            body: <Maintenance onChanged={track} />,
          },
        ]}
      />
    </>
  );
}

function Maintenance({
  onChanged,
}: {
  onChanged: () => Promise<I2pChangeOutcome>;
}) {
  const t = useTranslate();
  const client = useClient();
  const [pending, setPending] = useState<number | null>(null);
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState("");
  const actions = [
    { label: t("next.i2p.clearRouters"), mutation: I2P_CLEAR_ROUTERS_MUTATION },
    { label: t("next.i2p.clearHistory"), mutation: I2P_CLEAR_HISTORY_MUTATION },
    { label: t("next.i2p.resetIdentity"), mutation: I2P_RESET_MUTATION },
  ];
  const commit = async () => {
    if (pending === null || busy) return;
    setBusy(true);
    setResult("");
    const response = await client
      .mutation(actions[pending].mutation, {})
      .toPromise();
    setPending(null);
    if (response.error || !response.data) {
      setBusy(false);
      setResult(
        i2pChangeFailure(t, response.error, t("next.settings.saveFailed")),
      );
      return;
    }
    // Done once the router has applied it; a failed reset shows its
    // blocked reason in the router status instead.
    const outcome = await onChanged();
    setBusy(false);
    setResult(outcome === "done" ? t("next.settings.saved") : "");
  };
  return (
    <div className="flex flex-wrap gap-2 px-4 py-4 sm:px-6">
      {actions.map(({ label }, index) => (
        <DangerButton
          key={label}
          disabled={busy}
          onClick={() => setPending(index)}
        >
          {label}
        </DangerButton>
      ))}
      {result && (
        <p role="status" className="text-[13px]">
          {result}
        </p>
      )}
      <ConfirmDialog
        open={pending !== null}
        busy={busy}
        title={t("next.i2p.shared")}
        body={pending === null ? "" : actions[pending].label}
        confirmLabel={t("next.common.confirm")}
        onConfirm={() => void commit()}
        onDismiss={() => setPending(null)}
      />
    </div>
  );
}
