// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useCallback,
  useEffect,
  useRef,
  useState,
  type ReactNode,
} from "react";
import { useMutation, useQuery } from "urql";
import {
  OTHER_DEVICES_QUERY,
  REMOVE_PAIRED_DEVICE_MUTATION,
  SET_OTHER_DEVICES_MUTATION,
} from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { accessName } from "@/lib/oauth";
import {
  formatCountdown,
  formatPairCode,
  PAIR_CODE_CHARACTERS,
  PAIR_CODE_LIFETIME_MS,
  pairLink,
  PLATFORM_LABELS,
  secondsLeft,
  seenLabel,
  type PairedDevicePlatform,
  type PairingView,
} from "@/lib/pairing";
import { qrModules, qrPath } from "@/lib/qr";
import { useRestartAction } from "@/lib/setup-flow";
import { cn } from "@/lib/utils";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import {
  TvAlert,
  TvButton,
  TvCard,
  TvNote,
  TvRow,
  TvScreen,
  TvScroll,
} from "../../../components/tv";
import { useNow } from "../../../data/clock";
import { usePhoneBack } from "../../../shell/PhoneShell";
import { settingsIds, testIds } from "../../../testids";
import { useOauthApps, type ConnectedApp } from "./oauth-apps";
import { usePairing } from "./use-pairing";

interface PairedDevice {
  id: number;
  platform: PairedDevicePlatform;
  lastSeenAt: number;
}

/** One row of the list: a paired device, or an app linked with OAuth. */
type Entry =
  | { kind: "device"; id: number; name: string; device: PairedDevice }
  | { kind: "app"; id: number; name: string; app: ConnectedApp };

const isSame = (a: Entry | null, b: Entry) =>
  a !== null && a.kind === b.kind && a.id === b.id;

/**
 * The devices and apps that may use this server, and the code that lets
 * another device in.
 */
export function TvDevicesScreen() {
  const t = useTranslate();
  const back = usePhoneBack();
  const now = useNow(60_000);
  const [{ data, error }, refetch] = useQuery<{
    otherDevices: { enabled: boolean; devices: PairedDevice[] };
  }>({ query: OTHER_DEVICES_QUERY, requestPolicy: "network-only" });
  const [{ fetching: switching }, setOtherDevices] = useMutation(
    SET_OTHER_DEVICES_MUTATION,
  );
  const [{ fetching: removingDevice }, removeDevice] = useMutation(
    REMOVE_PAIRED_DEVICE_MUTATION,
  );
  const apps = useOauthApps();
  const restart = useRestartAction();
  const [failed, setFailed] = useState(false);

  const enabled = data?.otherDevices.enabled ?? false;
  const reload = useCallback(
    () => refetch({ requestPolicy: "network-only" }),
    [refetch],
  );
  const settled = restart.phase === "idle" && !switching;
  const pairing = usePairing(enabled && settled, reload);

  const entries: Entry[] = [
    ...(data?.otherDevices.devices ?? []).map((device): Entry => ({
      kind: "device",
      id: device.id,
      name: t(PLATFORM_LABELS[device.platform]),
      device,
    })),
    ...apps.apps.map((app): Entry => ({
      kind: "app",
      id: app.grantId,
      name: app.clientName,
      app,
    })),
  ];
  // Remove acts on the row that last had focus; OK on a row goes to Remove.
  const [chosen, setChosen] = useState<Entry | null>(null);
  const target = entries.find((entry) => isSame(chosen, entry)) ?? null;
  const [removing, setRemoving] = useState<Entry | null>(null);
  const busy = removingDevice || apps.busy;

  const allow = useRef<HTMLButtonElement>(null);
  const remove = useRef<HTMLButtonElement>(null);
  const [removals, setRemovals] = useState(0);
  useEffect(() => {
    if (removals > 0) allow.current?.focus();
  }, [removals]);

  const flip = async () => {
    if (!settled || data === undefined) return;
    setFailed(false);
    const result = await setOtherDevices({ enabled: !enabled });
    if (result.error) {
      setFailed(true);
      return;
    }
    // Weaver listens for other devices, or stops, as it starts.
    await restart.restart();
    reload();
  };

  const confirmRemoval = async (entry: Entry) => {
    if (busy) return;
    const refused =
      entry.kind === "device"
        ? (await removeDevice({ id: entry.id })).error
        : await apps.revoke(entry.app);
    setRemoving(null);
    setFailed(refused !== undefined);
    if (entry.kind === "device") reload();
    else apps.restart();
    if (refused === undefined) {
      setChosen(null);
      setRemovals((count) => count + 1);
    }
  };

  return (
    <>
      <TvScreen
        title={t("next.settings.panel.devices")}
        crumb={t("nav.settings")}
        testId={testIds.dialog("devices")}
        initialFocus={allow}
        bar={
          <TvButton
            ref={remove}
            testId={settingsIds.devicesRemove}
            disabled={target === null}
            className={target === null ? undefined : "text-wv-error"}
            onClick={() => setRemoving(target)}
          >
            {t("next.common.remove")}
          </TvButton>
        }
        onBack={back}
      >
        <div className="flex min-h-0 flex-1 gap-14">
          <TvScroll className="min-w-0 flex-[1.25_1_0]">
            <TvCard>
              <TvRow
                ref={allow}
                testId={settingsIds.devicesAllow}
                switched={enabled}
                cells={[[t("next.devices.allow"), 1]]}
                trailing={<Pill on={enabled} />}
                onClick={() => void flip()}
              />
            </TvCard>
            {error || apps.error || failed ? (
              <TvAlert>{t("next.devices.failed")}</TvAlert>
            ) : null}
            {restart.error === null &&
            restart.phase !== "unreachable" ? null : (
              <TvAlert>{t("next.devices.restartFailed")}</TvAlert>
            )}
            {entries.length === 0 ? null : (
              <TvCard
                role="radiogroup"
                label={t("next.settings.panel.devices")}
              >
                {entries.map((entry) => (
                  <TvRow
                    key={`${entry.kind}-${entry.id}`}
                    testId={settingsIds.devicesEntry(entry.kind, entry.id)}
                    chosen={isSame(chosen, entry)}
                    cells={[
                      [entry.name, 2.2],
                      [
                        entry.kind === "device"
                          ? seenLabel(t, entry.device.lastSeenAt, now)
                          : t("next.devices.app", {
                              access: accessName(t, entry.app.scope),
                            }),
                        1.6,
                      ],
                    ]}
                    onFocus={() => setChosen(entry)}
                    onClick={() => remove.current?.focus()}
                  />
                ))}
              </TvCard>
            )}
            {apps.more ? (
              <TvCard>
                <TvRow
                  cells={[[t("next.job.showMore"), 1]]}
                  onClick={() => {
                    if (!apps.busy)
                      void apps
                        .showMore()
                        .then((refused) => setFailed(refused !== undefined));
                  }}
                />
              </TvCard>
            ) : null}
          </TvScroll>
          <div className="flex min-w-0 flex-[1_1_0] flex-col gap-6">
            {restart.phase === "restarting" ? (
              <TvNote>{t("applicationUpgrade.phase.restarting")}</TvNote>
            ) : enabled && settled ? (
              <PairingColumn view={pairing} />
            ) : null}
          </div>
        </div>
      </TvScreen>
      <ConfirmDialog
        open={removing !== null}
        testId={testIds.dialog("device-remove")}
        title={t("next.common.remove")}
        body={t("next.oauth.revokeBody", { name: removing?.name ?? "" })}
        busy={busy}
        confirmLabel={t("next.common.remove")}
        onConfirm={() => {
          if (removing) void confirmRemoval(removing);
        }}
        onDismiss={() => setRemoving(null)}
      />
    </>
  );
}

/** The switch at the end of its row, which says itself whether it is on. */
function Pill({ on }: { on: boolean }) {
  return (
    <span
      aria-hidden="true"
      className={cn(
        "flex h-8 w-14 flex-none items-center rounded-full px-1",
        on ? "justify-end bg-wv-accent" : "justify-start bg-wv-button-hover",
      )}
    >
      <span
        className={cn(
          "size-6 rounded-full",
          on ? "bg-wv-on-accent" : "bg-wv-muted",
        )}
      />
    </span>
  );
}

const ROUND_TILE = "rounded-[calc(var(--spacing)*4.5)]";

/** Where another device goes, and the code it needs there. */
function PairingColumn({ view }: { view: PairingView }) {
  const t = useTranslate();
  switch (view.kind) {
    case "waiting":
      return <BlankTile />;
    case "noNetwork":
      return (
        <>
          <BlankTile />
          <TvAlert>{t("next.devices.noNetwork")}</TvAlert>
        </>
      );
    case "failed":
      return (
        <>
          <BlankTile />
          <TvAlert>{t("next.devices.failed")}</TvAlert>
        </>
      );
    case "paused":
      return (
        <>
          <BlankTile />
          <Address address={view.address} />
          <Paused until={view.until} />
        </>
      );
    case "open":
      return (
        <>
          <QrTile link={pairLink(view.address, view.code)} />
          <Address address={view.address} />
          <Code code={view.code} expiresAt={view.expiresAt} />
        </>
      );
  }
}

function BlankTile() {
  return <div className={cn("size-54 flex-none bg-wv-card", ROUND_TILE)} />;
}

function QrTile({ link }: { link: string }) {
  const t = useTranslate();
  const modules = qrModules(link);
  if (modules === null) return <BlankTile />;
  // White with near-black modules in either appearance, which cameras expect.
  return (
    <div className={cn("size-54 flex-none bg-white p-4.5", ROUND_TILE)}>
      <svg
        role="img"
        aria-label={t("next.devices.qr")}
        data-testid={settingsIds.devicesQr}
        viewBox={`0 0 ${modules.length} ${modules.length}`}
        shapeRendering="crispEdges"
        className="size-full"
      >
        <path d={qrPath(modules)} fill="#10201c" />
      </svg>
    </div>
  );
}

function Labelled({
  label,
  mark,
  children,
}: {
  label: string;
  mark?: string;
  children: ReactNode;
}) {
  return (
    <div className="flex flex-none flex-col gap-2">
      <div className="flex items-center justify-between text-[length:calc(var(--spacing)*4)] text-wv-muted">
        <span>{label}</span>
        {mark === undefined ? null : <span>{mark}</span>}
      </div>
      {children}
    </div>
  );
}

function Address({ address }: { address: string }) {
  const t = useTranslate();
  return (
    <Labelled label={t("next.devices.address")}>
      <div
        data-testid={settingsIds.devicesAddress}
        className="text-[length:calc(var(--spacing)*6.5)] break-all text-wv-strong"
      >
        {address}
      </div>
    </Labelled>
  );
}

function Paused({ until }: { until: number }) {
  const t = useTranslate();
  const left = secondsLeft(until, useNow(1000));
  return (
    <TvAlert>{t("next.pair.paused", { time: formatCountdown(left) })}</TvAlert>
  );
}

function Code({ code, expiresAt }: { code: string; expiresAt: number }) {
  const t = useTranslate();
  const now = useNow(1000);
  const left = secondsLeft(expiresAt, now);
  const share = Math.min(
    100,
    Math.round((left * 1000 * 100) / PAIR_CODE_LIFETIME_MS),
  );
  return (
    <Labelled
      label={t("next.pair.code")}
      mark={t("next.devices.newCode", { time: formatCountdown(left) })}
    >
      <div
        role="img"
        aria-label={formatPairCode(code)}
        data-testid={settingsIds.devicesCode}
        className="flex gap-2"
      >
        {Array.from(code, (character, index) => (
          <span
            key={index}
            className={cn(
              "flex h-17 w-13.5 items-center justify-center rounded-[calc(var(--spacing)*3)] bg-wv-card text-[length:calc(var(--spacing)*9)] font-semibold text-wv-strong",
              index === PAIR_CODE_CHARACTERS / 2 && "ml-5",
            )}
          >
            {character}
          </span>
        ))}
      </div>
      <div
        role="progressbar"
        aria-label={t("next.devices.timeLeft")}
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={share}
        className="h-2 overflow-hidden rounded-full bg-wv-button-hover"
      >
        <div
          style={{ width: `${share}%` }}
          className="h-full rounded-full bg-wv-accent"
        />
      </div>
    </Labelled>
  );
}
