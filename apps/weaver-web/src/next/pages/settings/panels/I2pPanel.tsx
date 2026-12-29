// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useEffect,
  useRef,
  useState,
  useSyncExternalStore,
  type ReactNode,
} from "react";
import { useClient, useQuery, type Client } from "urql";
import { PROXY_PROFILES_QUERY } from "@/graphql/proxies";
import {
  I2P_CLEAR_HISTORY_MUTATION,
  I2P_CLEAR_ROUTERS_MUTATION,
  I2P_RESET_MUTATION,
  I2P_SAVE_MUTATION,
  I2P_SETTINGS_QUERY,
  I2P_STATUS_QUERY,
} from "@/graphql/i2p";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { dnsProfileName } from "@/lib/dns";
import {
  compatibleDns,
  i2pBlockedKey,
  i2pChangeFailure,
  i2pChangeOutcome,
  i2pEnableOffered,
  i2pEnableStep,
  i2pIssueKey,
  i2pRanges,
  i2pResourceMode,
  i2pStateKey,
  i2pUnsavable,
  i2pUnsent,
  I2pSettingsSaver,
  type I2pChangeOutcome,
  type I2pEnableStep,
  type I2pFirstEnable,
  type I2pNumber,
  type I2pResource,
  type I2pSettings,
  type I2pStatus,
  type I2pUnsavable,
} from "@/lib/i2p";
import { proxyLabels, type ProxyProfile } from "@/lib/proxies";
import { formFor, newBuiltInI2pForm } from "@/lib/proxy-form";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import { DangerButton, SecondaryButton } from "@/next/components/controls";
import { formatSize } from "@/next/data/format";
import { useVisibleInterval } from "@/next/data/timers";
import { useProxyNameProfiles } from "@/next/features/networking/dns-choices";
import { I2pFirstEnableDialog } from "@/next/features/networking/I2pFirstEnable";
import { useSaveProxy } from "@/next/features/networking/save-proxy";
import { countLabel } from "@/next/i18n/labels";
import { testIds } from "@/next/testids";
import {
  FieldControlView,
  SettingsBlocks,
  type FieldSpec,
  type SettingsBlock,
  type SettingsCustomModel,
  usePanelStatus,
} from "../framework";
import { useI2pBrowsingSection } from "./I2pBrowsing";
import { I2pStarterList } from "./I2pStarterList";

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

/** The settings as the daemon holds them now, or null when they cannot be read. */
async function readSettings(client: Client): Promise<I2pSettings | null> {
  const { data, error } = await client
    .query<{ i2pRouterSettings: I2pSettings }>(
      I2P_SETTINGS_QUERY,
      {},
      { requestPolicy: "network-only" },
    )
    .toPromise();
  return error ? null : (data?.i2pRouterSettings ?? null);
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
  // An edit may wait on the change being followed, so leaving the page does
  // not end the following of one under way.
  const last = useRef(check);
  useEffect(() => {
    last.current = check;
  });
  useEffect(
    () => () => {
      const timer = setInterval(() => {
        if (waiters.current.length === 0) clearInterval(timer);
        else if (!document.hidden) void last.current();
      }, CHANGE_POLL_MS);
    },
    [],
  );
  return () =>
    new Promise<I2pChangeOutcome>((settle) => {
      waiters.current.push({ after: issued.current, settle });
      setFollowing(true);
      void check();
    });
}

/** How often the router's status is read while the page is visible. */
const STATUS_REFRESH_MS = 2000;

/** An enable that has a proxy to save. */
type EnableSave = Exclude<I2pEnableStep<ProxyProfile>, { kind: "none" }>;

/**
 * Turns the built-in router on through the one proxy it runs for: the saved
 * one that is off, or a new one, whose route and DNS are asked first.
 */
function useEnableRouter(onEnabled: () => void) {
  const t = useTranslate();
  const client = useClient();
  const saveProxy = useSaveProxy();
  // The save waiting on the route and DNS it is to run on.
  const [asking, setAsking] = useState<EnableSave | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const save = async (step: EnableSave, confirmed?: I2pFirstEnable) => {
    const outcome = await (step.kind === "create"
      ? saveProxy(null, newBuiltInI2pForm(proxyLabels.I2P), confirmed)
      : saveProxy(
          step.proxy.id,
          { ...formFor(step.proxy), enabled: true },
          confirmed,
        ));
    switch (outcome.kind) {
      case "unconfirmed":
        setAsking(step);
        return;
      case "refused":
        setError(outcome.sentence);
        return;
      case "saved":
        setAsking(null);
        onEnabled();
    }
  };
  const run = async (work: () => Promise<void>) => {
    if (busy) return;
    setBusy(true);
    setError(null);
    try {
      await work();
    } finally {
      setBusy(false);
    }
  };
  const start = () =>
    run(async () => {
      const { data } = await client
        .query<{ proxyProfiles: ProxyProfile[] }>(
          PROXY_PROFILES_QUERY,
          {},
          { requestPolicy: "network-only" },
        )
        .toPromise();
      if (!data) {
        setError(t("next.networking.loadFailed"));
        return;
      }
      const step = i2pEnableStep(data.proxyProfiles);
      switch (step.kind) {
        case "create":
          setAsking(step);
          return;
        case "enable":
          await save(step);
          return;
        case "none":
          onEnabled();
      }
    });
  return {
    start: () => void start(),
    busy,
    error: asking ? null : error,
    dialog: asking ? (
      <I2pFirstEnableDialog
        busy={busy}
        error={error}
        onConfirm={(choice) => void run(() => save(asking, choice))}
        onDismiss={() => {
          setError(null);
          setAsking(null);
        }}
      />
    ) : null,
  };
}

/**
 * The built-in I2P router's own page: its status, its settings, its starter
 * list and its maintenance actions. A router this build cannot run shows its
 * status alone.
 */
export function I2pPanel() {
  const t = useTranslate();
  const client = useClient();
  const [profilesRead, rereadProfiles] = useQuery<{
    proxyProfiles: ProxyProfile[];
  }>({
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
  // A build with no router never gains one, so its status is not read again.
  useVisibleInterval(
    refreshStatus,
    supported === false ? null : STATUS_REFRESH_MS,
  );
  // The router binds its port as it starts and lets go of it as it stops, so
  // the port is read again each time its state changes.
  const [boundPort, setBoundPort] = useState<number | null>(null);
  const state = status.data?.i2pRouterStatus.state;
  useEffect(() => {
    if (!supported || state === undefined) return;
    let current = true;
    void readSettings(client).then((settings) => {
      if (current && settings) setBoundPort(settings.boundPort);
    });
    return () => {
      current = false;
    };
  }, [client, state, supported]);
  const track = useChangeFollower(refreshStatus);
  const enable = useEnableRouter(() => {
    rereadProfiles({ requestPolicy: "network-only" });
    void track();
    // Enabling chose the router's DNS, so settings already shown are read again.
    void readSettings(client).then((settings) => {
      if (settings) setInitial(settings);
    });
  });
  const statusBlock: SettingsCustomModel = {
    kind: "custom",
    id: "i2p-status",
    title: t("next.i2p.status"),
    searchText: `I2P ${t("next.i2p.routers")} TCP UDP ${t("next.system.memory")}`,
    body: (
      <div className="flex items-center justify-between gap-3 px-4 py-3 sm:px-6">
        <div className="min-w-0">
          {status.error ? (
            t("next.networking.loadFailed")
          ) : status.data ? (
            <RouterStatus status={status.data.i2pRouterStatus} />
          ) : (
            t("next.common.loading")
          )}
          {enable.error ? (
            <p role="alert" className="mt-1 text-[13px] text-wv-error-text">
              {enable.error}
            </p>
          ) : null}
        </div>
        {!status.error && i2pEnableOffered(status.data?.i2pRouterStatus) ? (
          <SecondaryButton
            size="compact"
            testId={testIds.tableAction("i2p-enable")}
            onClick={enable.start}
            disabled={enable.busy}
          >
            {t("next.i2p.enableButton")}
          </SecondaryButton>
        ) : null}
      </div>
    ),
  };
  let content: ReactNode;
  if (supported === false) {
    content = <SettingsBlocks blocks={[statusBlock]} />;
  } else if (initial) {
    content = (
      <RouterForm
        profiles={profiles}
        initial={initial}
        boundPort={boundPort}
        track={track}
        statusBlock={statusBlock}
      />
    );
  } else {
    content = (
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
  // Beside the content, so a choice being made outlives a change of it.
  return (
    <>
      {content}
      {enable.dialog}
    </>
  );
}

/** The label of each number. */
const numberKey: Record<I2pNumber, string> = {
  inboundKib: "next.bandwidth.downloadLimit",
  outboundKib: "next.bandwidth.uploadLimit",
  memoryMib: "next.system.memory",
  tcpMaxLinks: "next.i2p.tcpLinks",
  udpMaxLinks: "next.i2p.udpLinks",
  maxAddresses: "next.i2p.addresses",
  listenPort: "next.i2p.transportPort",
  sharePercent: "next.i2p.relayShare",
  maxTunnels: "next.i2p.relayTunnels",
  stopAfterMs: "next.i2p.drain",
};

/** What the status line says of settings that are not sent as they stand. */
function unsavableText(t: Translate, reason: I2pUnsavable): string {
  switch (reason.kind) {
    case "noFamily":
      return t("next.i2p.needsFamily");
    case "dnsMismatch":
      return t("next.i2p.dnsHelp");
    case "range": {
      // The drain time is shown in seconds.
      const unit = reason.field === "stopAfterMs" ? 1000 : 1;
      const range = t("next.posting.range", {
        min: reason.min / unit,
        max: reason.max / unit,
      });
      return `${t(numberKey[reason.field])}: ${t("next.posting.invalidRange", { range })}`;
    }
  }
}

function RouterForm({
  profiles,
  initial,
  boundPort,
  track,
  statusBlock,
}: {
  profiles: ProxyProfile[];
  initial: I2pSettings;
  boundPort: number | null;
  track: () => Promise<I2pChangeOutcome>;
  statusBlock: SettingsBlock;
}) {
  const t = useTranslate();
  const dns = useProxyNameProfiles();
  const client = useClient();
  const [saver] = useState(
    () =>
      new I2pSettingsSaver(initial, {
        write: async (input) => {
          const { data, error } = await client
            .mutation(I2P_SAVE_MUTATION, { input })
            .toPromise();
          return error || !data?.saveI2pRouterSettings
            ? { ok: false, error }
            : { ok: true };
        },
        read: () => readSettings(client),
        applied: track,
      }),
  );
  const state = useSyncExternalStore(saver.subscribe, saver.state);
  const { saved, draft, rebind, saving, failure } = state;
  // Settings read again after the router was enabled keep the edits in the form.
  useEffect(() => saver.adopt(initial), [initial, saver]);
  // The endpoint as it is typed, until the field is left.
  const [typed, setTyped] = useState<string | null>(null);
  const endpoint = typed ?? draft.publicEndpoint ?? "";
  // Every edit here is a commit: it is written at once.
  const edit = (value: Partial<I2pSettings>) => saver.commit(value);
  const choices = dns ?? [];
  const selected = draft.dnsProfileId;
  const isUnknown = (id: number | null) =>
    id !== null && !choices.some((choice) => choice.id === id);
  const unknown = isUnknown(selected);
  const dnsFits = (id: number | null) =>
    compatibleDns(profiles, id) && (dns === undefined || !isUnknown(id));
  useEffect(() => saver.judgeDns(dnsFits));
  const unsavable = i2pUnsavable(saved, draft, dnsFits);
  const browsing = useI2pBrowsingSection();
  const edited =
    browsing.status.edited ||
    (typed !== null && typed !== (draft.publicEndpoint ?? "")) ||
    (!saving && Object.keys(i2pUnsent(state)).length > 0);
  const routerFailed =
    failure === null
      ? unsavable && unsavableText(t, unsavable)
      : failure.kind === "unread"
        ? t("next.networking.loadFailed")
        : i2pChangeFailure(t, failure.error, t("next.settings.saveFailed"));
  const failed = routerFailed ?? browsing.status.failed;
  usePanelStatus(
    failed ??
      (saving || browsing.status.saving
        ? t("settings.saving")
        : edited
          ? t("next.settings.unsaved")
          : state.done || browsing.status.done
            ? t("next.settings.saved")
            : null),
    failed !== null,
    {
      edited,
      revert: () => {
        setTyped(null);
        saver.revert();
        browsing.status.revert();
      },
      inHeader: true,
    },
  );

  const ranges = i2pRanges(draft);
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
    { min, max }: { min: number; max: number },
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
    const choice: FieldSpec = {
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
    };
    if (mode !== "limit") return [choice];
    // The value goes under the choice in one row, so the label is said once.
    const amount = number(
      key,
      label,
      value!,
      ranges[key],
      (n) => edit({ [key]: n }),
      "KiB/s",
    );
    return [
      {
        id: inherit,
        label,
        control: {
          kind: "custom",
          control: (
            <div className="flex flex-col items-start gap-[8px] sm:items-end">
              <FieldControlView spec={choice} />
              <FieldControlView spec={amount} />
            </div>
          ),
        },
      },
    ];
  };
  const resource = (
    key: I2pResource,
    label: string,
    suffix?: string,
  ): FieldSpec[] => {
    const mode = i2pResourceMode[key];
    const auto = draft[mode];
    const value = draft.profile[key];
    // Empty is automatic, and shows what automatic comes to.
    return [
      {
        id: key,
        label,
        control: {
          kind: "number",
          value: auto ? null : draft[key],
          ghost: String(value),
          ...ranges[key],
          suffix,
          onChange: (n) => edit({ [mode]: false, [key]: n }),
          onClear: () => edit({ [mode]: true, [key]: value }),
        },
      },
    ];
  };
  const r = draft.relay;
  const resources: FieldSpec[] = [
    ...rate("inboundKib", "inheritInbound", t("next.bandwidth.downloadLimit")),
    ...rate("outboundKib", "inheritOutbound", t("next.bandwidth.uploadLimit")),
    ...resource("memoryMib", t("next.system.memory"), "MiB"),
    ...resource("tcpMaxLinks", t("next.i2p.tcpLinks")),
    ...resource("udpMaxLinks", t("next.i2p.udpLinks")),
    ...resource("maxAddresses", t("next.i2p.addresses")),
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
    // Empty is a port the router picks, and shows the one it has bound.
    {
      id: "listenPort",
      label: t("next.i2p.transportPort"),
      control: {
        kind: "number",
        value: draft.listenPort,
        ghost:
          boundPort === null
            ? t("next.posting.pieceSizeAuto")
            : String(boundPort),
        ...ranges.listenPort,
        onChange: (listenPort) => edit({ listenPort }),
        onClear: () => edit({ listenPort: null }),
      },
    },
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
        value: endpoint,
        placeholder: "IP:port",
        onChange: setTyped,
        onCommit: (publicEndpoint) => {
          setTyped(null);
          // Another endpoint is bound to the current route by being sent.
          if (publicEndpoint === (draft.publicEndpoint ?? "")) edit({});
          else saver.commit({ publicEndpoint }, false);
        },
      },
    },
    ...(saved.publicEndpoint && saved.publicEndpoint === endpoint
      ? [
          // Turning it on commits the endpoint as it is saved, which binds it.
          toggle("rebind", t("next.i2p.rebind"), rebind, (next) =>
            saver.commit({}, next),
          ),
        ]
      : []),
  ];
  const relay: FieldSpec[] = [
    toggle("relay", t("next.i2p.relayOthers"), !!r, (enabled) =>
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
        t("next.i2p.relayShare"),
        r.sharePercent,
        ranges.sharePercent,
        (sharePercent) => edit({ relay: { ...r, sharePercent } }),
        "%",
      ),
      number(
        "maxTunnels",
        t("next.i2p.relayTunnels"),
        r.maxTunnels,
        ranges.maxTunnels,
        (maxTunnels) => edit({ relay: { ...r, maxTunnels } }),
      ),
      number(
        "stopAfterMs",
        t("next.i2p.drain"),
        Math.round(r.stopAfterMs / 1000),
        {
          min: ranges.stopAfterMs.min / 1000,
          max: ranges.stopAfterMs.max / 1000,
        },
        (seconds) => edit({ relay: { ...r, stopAfterMs: seconds * 1000 } }),
        t("next.general.seconds"),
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
      <SettingsBlocks
        blocks={blocks([
          [
            "i2p-settings",
            t("next.i2p.shared"),
            [
              {
                id: "routerDns",
                label: t("next.dns.routeProfile"),
                control: {
                  kind: "select",
                  value: String(draft.dnsProfileId ?? ""),
                  options: [
                    { value: "", label: "—" },
                    ...choices.map((choice) => ({
                      value: String(choice.id),
                      label: dnsProfileName(t, choice, "PROXY_NAME"),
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
      <SettingsBlocks
        blocks={blocks([
          ["i2p-resources", t("next.i2p.resources"), resources],
          ["i2p-addresses", t("next.i2p.network"), addresses],
          ["i2p-relay", t("next.i2p.relay"), relay],
        ])}
      />
      <SettingsBlocks
        blocks={[
          ...browsing.blocks,
          {
            kind: "custom",
            id: "i2p-list",
            title: t("next.i2p.list"),
            searchText: `I2P ${t("next.i2p.list")} ${t("next.i2p.autoUpdate")} ${t("next.i2p.enableBuiltIn")} ${t("next.i2p.ownList")} HTTPS SU3 reseed`,
            body: <I2pStarterList onChanged={track} />,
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
      {browsing.dialog}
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
    <div className="flex flex-wrap items-center justify-end gap-2 px-4 py-4 sm:px-6">
      {result && (
        <p role="status" className="text-[13px]">
          {result}
        </p>
      )}
      {actions.map(({ label }, index) => (
        <DangerButton
          key={label}
          disabled={busy}
          onClick={() => setPending(index)}
        >
          {label}
        </DangerButton>
      ))}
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
