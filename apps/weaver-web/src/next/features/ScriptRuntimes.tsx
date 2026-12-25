// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useMutation, useQuery, type CombinedError } from "urql";
import {
  CHECK_SCRIPT_RUNTIMES_MUTATION,
  INSTALL_SCRIPT_RUNTIME_MUTATION,
  REMOVE_SCRIPT_RUNTIME_MUTATION,
  SCRIPT_RUNTIMES_QUERY,
  SET_SCRIPT_RUNTIME_AUTO_UPDATE_MUTATION,
  UPGRADE_SCRIPT_RUNTIME_MUTATION,
} from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { refusalMessage } from "@/lib/refusal";
import { jobIds, testIds } from "@/next/testids";
import { ConfirmDialog } from "../components/ConfirmDialog";
import {
  DangerButton,
  PrimaryButton,
  SecondaryButton,
  Segmented,
  Select,
  TextField,
  Toggle,
} from "../components/controls";
import { Dialog, DismissButton } from "../components/Dialog";
import { formatPercent, formatSize } from "../data/format";
import type { InterpreterId } from "../data/post-processing-settings";
import {
  lineLabel,
  runtimeDroppedLine,
  runtimeErrorText,
  runtimeMoving,
  runtimeOffered,
  runtimeProgress,
  runtimeUpgrades,
  versionLabel,
  type ScriptRuntime,
  type ScriptRuntimeLine,
  type ScriptRuntimeName,
} from "../data/script-runtimes";
import { useVisibleInterval } from "../data/timers";

const REFRESH_MS = 2_000;

type Outcome = Promise<{ error?: CombinedError }>;

/**
 * The toolchains the daemon installs, followed while one is on its way.
 *
 * A screen whose own query already reads them passes `held`, and nothing is
 * asked again until something changes.
 */
export function useScriptRuntimes(held?: {
  runtimes: ScriptRuntime[] | undefined;
}) {
  const [{ data }, refresh] = useQuery<{ scriptRuntimes: ScriptRuntime[] }>({
    query: SCRIPT_RUNTIMES_QUERY,
    requestPolicy: "cache-and-network",
    pause: held !== undefined,
  });
  const [, install] = useMutation(INSTALL_SCRIPT_RUNTIME_MUTATION);
  const [, upgrade] = useMutation(UPGRADE_SCRIPT_RUNTIME_MUTATION);
  const [, setAutoUpdate] = useMutation(
    SET_SCRIPT_RUNTIME_AUTO_UPDATE_MUTATION,
  );
  const [, check] = useMutation(CHECK_SCRIPT_RUNTIMES_MUTATION);
  const [, remove] = useMutation(REMOVE_SCRIPT_RUNTIME_MUTATION);

  const runtimes = data?.scriptRuntimes ?? held?.runtimes ?? [];
  const reread = () => refresh({ requestPolicy: "network-only" });
  useVisibleInterval(reread, runtimes.some(runtimeMoving) ? REFRESH_MS : null);

  const then = async (sent: Outcome) => {
    const { error } = await sent;
    reread();
    return error;
  };
  const of = (runtime: ScriptRuntimeName) =>
    runtimes.find((entry) => entry.runtime === runtime);
  return {
    of,
    /** The version in use, empty for none. */
    summary: (runtime: ScriptRuntimeName) => {
      const version = of(runtime)?.version;
      return version ? versionLabel(version) : "";
    },
    install: (runtime: ScriptRuntimeName, line: ScriptRuntimeLine) =>
      then(install({ runtime, line })),
    upgrade: (runtime: ScriptRuntimeName, version: string) =>
      then(upgrade({ runtime, version })),
    setAutoUpdate: (runtime: ScriptRuntimeName, enabled: boolean) =>
      then(setAutoUpdate({ runtime, enabled })),
    check: (runtime: ScriptRuntimeName) => then(check({ runtime })),
    remove: (runtime: ScriptRuntimeName) => then(remove({ runtime })),
  };
}

export type ScriptRuntimesControl = ReturnType<typeof useScriptRuntimes>;

type Source = "path" | "managed";

/** Turns a settings page id into the id the screen gives that control. */
type TestKey = (id: string) => string;

const settingsKey: TestKey = (id) => id;

/**
 * Where an interpreter comes from: a path the operator names, or the
 * toolchain the daemon installs. A typed path is the one in use, so
 * choosing the installed one clears it.
 */
export function InterpreterField({
  id,
  label,
  value,
  placeholder,
  onChange,
  runtime,
  control,
  testKey = settingsKey,
}: {
  id: InterpreterId;
  label: string;
  value: string;
  placeholder: string;
  onChange: (next: string) => void;
  runtime: ScriptRuntimeName;
  control: ScriptRuntimesControl;
  testKey?: TestKey;
}) {
  const t = useTranslate();
  const [chosen, setChosen] = useState<Source | null>(null);
  const managed = control.of(runtime);
  const offered = managed !== undefined && runtimeOffered(managed);
  const path = (
    <TextField
      value={value}
      onChange={onChange}
      label={label}
      placeholder={placeholder}
      className="w-[268px] max-w-full"
      testId={testIds.field(testKey(id))}
    />
  );
  if (!offered) return path;
  const source: Source =
    value !== ""
      ? "path"
      : (chosen ??
        (managed.version !== null || managed.state === "INSTALLING"
          ? "managed"
          : "path"));
  return (
    <div className="flex min-w-0 flex-col items-start gap-[10px] sm:items-end">
      <Segmented<Source>
        value={source}
        options={[
          { value: "path", label: t("next.torrent.path") },
          { value: "managed", label: t("next.job.downloaded") },
        ]}
        label={label}
        testId={testIds.field(testKey(`${id}Source`))}
        onChange={(next) => {
          setChosen(next);
          if (next === "managed" && value !== "") onChange("");
        }}
      />
      {source === "path" ? (
        path
      ) : (
        <ManagedToolchain
          label={label}
          managed={managed}
          control={control}
          testKey={testKey}
          onRemove={() => setChosen("managed")}
        />
      )}
    </div>
  );
}

function ManagedToolchain({
  label,
  managed,
  control,
  testKey,
  onRemove,
}: {
  label: string;
  managed: ScriptRuntime;
  control: ScriptRuntimesControl;
  testKey: TestKey;
  /** The row stays on the toolchain once it is gone, to download another. */
  onRemove: () => void;
}) {
  const t = useTranslate();
  const { runtime } = managed;
  const key = testKey(runtime);
  const [sending, setSending] = useState(false);
  const [refused, setRefused] = useState<string | null>(null);
  const [picking, setPicking] = useState(false);
  const [removing, setRemoving] = useState(false);

  const send = async (sent: Promise<CombinedError | undefined>) => {
    setSending(true);
    setRefused(null);
    const error = await sent;
    setSending(false);
    setRefused(error ? refusalMessage(t, error) : null);
    return error === undefined;
  };

  const installing = managed.state === "INSTALLING";
  const progress = runtimeProgress(managed);
  const dropped = runtimeDroppedLine(managed);
  const problem =
    refused ?? (managed.error ? runtimeErrorText(t, managed.error) : null);

  return (
    <div
      data-testid={jobIds.scriptRuntime(key)}
      data-state={managed.state}
      className="flex min-w-0 max-w-full flex-col items-start gap-[10px] sm:items-end"
    >
      <div className="flex min-w-0 flex-wrap items-center gap-3">
        {managed.version === null ? null : (
          <span
            data-testid={jobIds.scriptRuntimeVersion(key)}
            className="font-wv-mono text-[12.5px] text-wv-fg"
          >
            {versionLabel(managed.version)}
          </span>
        )}
        {dropped === null ? null : (
          <span className="text-[12.5px] text-wv-muted">
            {t("next.scriptRuntime.lineDropped", { line: dropped })}
          </span>
        )}
        {installing ? (
          <span className="text-[12.5px] text-wv-muted">
            {`${t("next.appearance.stage.downloading")} ${
              progress === null
                ? formatSize(managed.received ?? 0)
                : formatPercent(progress)
            }`}
          </span>
        ) : null}
        {managed.version === null && !installing ? (
          <SecondaryButton
            icon="downloads"
            disabled={sending}
            testId={jobIds.scriptRuntimeDownload(key)}
            onClick={() => {
              setPicking(true);
              void send(control.check(runtime));
            }}
          >
            {t("next.job.download")}
          </SecondaryButton>
        ) : null}
        {runtimeUpgrades(managed).map((version) => (
          <SecondaryButton
            key={version}
            icon="update"
            disabled={sending}
            testId={jobIds.scriptRuntimeUpgrade(key, version)}
            onClick={() => void send(control.upgrade(runtime, version))}
          >
            {t("next.scriptRuntime.upgrade", {
              version: versionLabel(version, managed.version ?? undefined),
            })}
          </SecondaryButton>
        ))}
        {managed.version === null ? null : (
          <DangerButton
            icon="remove"
            disabled={sending || installing}
            testId={jobIds.scriptRuntimeRemove(key)}
            onClick={() => setRemoving(true)}
          >
            {t("next.common.remove")}
          </DangerButton>
        )}
      </div>
      {managed.version === null ? null : (
        <div className="flex items-center gap-3 text-[13px] text-wv-fg">
          <span aria-hidden="true">{t("next.scriptRuntime.autoUpdate")}</span>
          <Toggle
            checked={managed.autoUpdate}
            disabled={sending}
            label={`${label}: ${t("next.scriptRuntime.autoUpdate")}`}
            testId={jobIds.scriptRuntimeAutoUpdate(key)}
            onChange={(enabled) =>
              void send(control.setAutoUpdate(runtime, enabled))
            }
          />
        </div>
      )}
      {problem === null || picking ? null : (
        <div role="alert" className="text-[12.5px] text-wv-error">
          {problem}
        </div>
      )}
      <LinePicker
        open={picking}
        label={label}
        managed={managed}
        refused={refused}
        sending={sending}
        testKey={testKey}
        onDismiss={() => setPicking(false)}
        onPick={async (line) => {
          if (await send(control.install(runtime, line))) setPicking(false);
        }}
      />
      <ConfirmDialog
        open={removing}
        title={t("next.firstRun.categories.remove", { name: label })}
        body={managed.version === null ? null : versionLabel(managed.version)}
        busy={sending}
        confirmLabel={t("next.common.remove")}
        onConfirm={() => {
          setRemoving(false);
          onRemove();
          void send(control.remove(runtime));
        }}
        onDismiss={() => setRemoving(false)}
      />
    </div>
  );
}

/** Which line to download, the newest unless another is chosen. */
function LinePicker({
  open,
  label,
  managed,
  refused,
  sending,
  testKey,
  onDismiss,
  onPick,
}: {
  open: boolean;
  label: string;
  managed: ScriptRuntime;
  refused: string | null;
  sending: boolean;
  testKey: TestKey;
  onDismiss: () => void;
  onPick: (line: ScriptRuntimeLine) => void;
}) {
  const t = useTranslate();
  const [chosen, setChosen] = useState<string | null>(null);
  const { offered, checkError } = managed;
  const pick =
    offered.find((offer) => lineLabel(offer.line) === chosen) ?? offered[0];
  const problem =
    refused ?? (checkError ? runtimeErrorText(t, checkError) : null);
  return (
    <Dialog
      open={open}
      title={label}
      width={440}
      onDismiss={onDismiss}
      testId={testIds.dialog(testKey("script-runtime-line"))}
      footer={
        <>
          <DismissButton onClick={onDismiss} testId={testIds.confirmDismiss}>
            {t("action.cancel")}
          </DismissButton>
          <PrimaryButton
            icon="downloads"
            disabled={pick === undefined || sending}
            testId={testIds.confirmAccept}
            onClick={() => pick && onPick(pick.line)}
          >
            {t("next.job.download")}
          </PrimaryButton>
        </>
      }
    >
      <div className="flex flex-col gap-3 px-4 py-5 sm:px-6">
        {pick ? (
          <div className="flex min-w-0 flex-wrap items-center justify-between gap-3">
            <span className="text-[13px] text-wv-fg">
              {t("next.system.version")}
            </span>
            <Select
              value={lineLabel(pick.line)}
              options={offered.map((offer) => ({
                value: lineLabel(offer.line),
                label: lineLabel(offer.line),
              }))}
              label={t("next.system.version")}
              testId={testIds.field(testKey("scriptRuntimeLine"))}
              onChange={setChosen}
            />
          </div>
        ) : problem === null ? (
          <span className="text-[13px] text-wv-muted">
            {t("next.common.loading")}
          </span>
        ) : null}
        {problem === null || managed.checking ? null : (
          <div role="alert" className="text-[12.5px] text-wv-error">
            {problem}
          </div>
        )}
      </div>
    </Dialog>
  );
}
