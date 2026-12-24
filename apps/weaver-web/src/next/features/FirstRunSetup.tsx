// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useEffect,
  useRef,
  useState,
  type ReactElement,
  type ReactNode,
} from "react";
import { useClient, useMutation, useQuery, type CombinedError } from "urql";
import {
  ADD_CATEGORY_MUTATION,
  ADD_SERVER_MUTATION,
  BEGIN_FIRST_RUN_SETUP_MUTATION,
  CATEGORIES_QUERY,
  FINISH_FIRST_RUN_SETUP_MUTATION,
  FIRST_RUN_SCRIPTS_QUERY,
  FIRST_RUN_SETUP_QUERY,
  HARDWARE_PROFILE_QUERY,
  PATH_STORAGE_QUERY,
  REMOVE_CATEGORY_MUTATION,
  SERVERS_QUERY,
  SET_HARDWARE_PROFILE_MUTATION,
  SET_POST_PROCESSING_SCRIPT_DIRECTORY_MUTATION,
  SET_POST_PROCESSING_SETTINGS_MUTATION,
  SETTINGS_QUERY,
  SYSTEM_INFO_QUERY,
  TEST_CONNECTION_MUTATION,
  UPDATE_SETTINGS_MUTATION,
} from "@/graphql/queries";
import { FIRST_RUN_CONNECTIONS_QUERY } from "@/graphql/networking";
import { BrandLockup } from "@/lib/brand";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { LoadingMark } from "@/lib/loading-mark";
import { isDeviceSession } from "@/lib/login-required";
import { refusalMessage } from "@/lib/refusal";
import { tvSafe } from "@/lib/tv-safe-area";
import { cn } from "@/lib/utils";
import { firstRunIds, jobIds, testIds } from "@/next/testids";
import { Eyebrow, Square } from "../components/chrome";
import {
  NumberField,
  PrimaryButton,
  SecondaryButton,
  TextField,
  Toggle,
} from "../components/controls";
import { Icon } from "../components/icons";
import { ConfirmDialog } from "../components/ConfirmDialog";
import { HardwareProfilePicker } from "../components/HardwareProfilePicker";
import { LanguagePicker } from "../components/LanguagePicker";
import { useTouchLayout } from "../components/use-touch-layout";
import { WorkingOverlay } from "../components/WorkingOverlay";
import { StorageMounts, type StorageVolume } from "../components/storage";
import {
  heldForInterests,
  heldPathMap,
  heldSavePaths,
  NO_IMPORTS,
  type HeldImports,
} from "../data/client-import";
import {
  defaultProviderConnection,
  providerConnections,
  providerRoute,
  type ChosenConnection,
  type ConnectionChoice,
} from "../data/first-run-routes";
import {
  scriptSetupForm,
  scriptStepSaves,
  type ScriptSetup,
  type ScriptSetupForm,
  type ScriptStepExit,
  type ScriptStepSaves,
} from "../data/first-run-scripts";
import {
  NO_ROUTING,
  stepFrom,
  stepsFor,
  type FirstRunPlan,
  type FirstRunStep,
  type GateChoice,
  type Interests,
  type Routing,
} from "../data/first-run-steps";
import { formatHostnames, formatLatency } from "../data/format";
import {
  initialProfile,
  offersProfileChoice,
  type HardwareProfileName,
  type HardwareProfileSettings,
} from "../data/hardware-profiles";
import { WV } from "../data/palette";
import type { ScriptRuntime } from "../data/script-runtimes";
import { ConnectionSelect } from "./first-run/ConnectionSelect";
import { GateStep } from "./first-run/GateStep";
import { InterestsStep } from "./first-run/InterestsStep";
import { NetworkConnectionStep } from "./first-run/NetworkConnectionStep";
import { NetworkRoutesStep } from "./first-run/NetworkRoutesStep";
import { TorrentImportStep } from "./first-run/TorrentImportStep";
import { TrackerSetupStep } from "./first-run/TrackerSetupStep";
import { PathField } from "./DirectoryBrowserDialog";
import {
  ImportedScripts,
  ImportStep,
  useClientImports,
  type HoldImport,
} from "./FirstRunImport";
import { ErrorLine, FormField, StepBody } from "./FirstRunStepParts";
import {
  needsPasswordCheck,
  usePasswordCheck,
  type CheckedOutcome,
} from "./PasswordCheckDialog";
import {
  ScriptDirectoryConfirm,
  ScriptDirectoryField,
} from "./ScriptDirectory";
import { InterpreterField, useScriptRuntimes } from "./ScriptRuntimes";
import type { SeedingPolicy } from "../pages/settings/seeding";

interface FirstRunSetupState {
  firstRunSetup: { pending: boolean };
}

interface SavedServer {
  id: number;
  host: string;
  port: number;
  tls: boolean;
  connections: number;
}

interface TestResult {
  success: boolean;
  message: string;
  latencyMs: number | null;
  supportsPipelining?: boolean;
  adoptableTlsNameMismatchCertificate: {
    derBase64: string;
    sha256Fingerprint: string;
    names: string[];
  } | null;
}

interface Category {
  id: number;
  name: string;
  destDir: string | null;
  aliases?: string;
  seeding?: SeedingPolicy | null;
  torrentRoute?: boolean;
}

interface FolderSettings {
  settings: { dataDir: string; intermediateDir: string; completeDir: string };
}

interface ProviderForm {
  host: string;
  port: number;
  tls: boolean;
  username: string;
  password: string;
  connections: number;
  certificate: {
    derBase64: string;
    fingerprint: string;
    names?: string[];
  } | null;
}

/**
 * The code a save answers with when the provider's certificate names another
 * host. The step recognises it and runs a test, whose result carries the
 * certificate to trust.
 */
const TLS_NAME_MISMATCH = "TLS_NAME_MISMATCH";

const NEW_PROVIDER: ProviderForm = {
  host: "",
  port: 563,
  tls: true,
  username: "",
  password: "",
  connections: 20,
  certificate: null,
};

function normalizeHost(host: string): string {
  return host
    .trim()
    .replace(/^(nntps?|https?):\/\//i, "")
    .replace(/\/+$/, "");
}

function errorMessage(error: {
  graphQLErrors: { message: string }[];
  message: string;
}): string {
  return error.graphQLErrors[0]?.message ?? error.message;
}

/**
 * Walks a new install through its first provider and its folders before the
 * Next interface opens.
 *
 * The server decides whether the walk is owed, so it shows once per install
 * rather than once per browser, and an install that already had a provider
 * when it upgraded never sees it. The decision is taken once per page load: a
 * refetch never pulls the interface out from under someone. If the question
 * cannot be answered the interface opens as usual.
 */
export function FirstRunGate({ children }: { children: ReactNode }) {
  const [decision, setDecision] = useState<"pending" | "wizard" | "app">(
    "pending",
  );
  const [{ data, error, fetching }] = useQuery<FirstRunSetupState>({
    query: FIRST_RUN_SETUP_QUERY,
    requestPolicy: "network-only",
  });

  const [, finishSetup] = useMutation(FINISH_FIRST_RUN_SETUP_MUTATION);

  useEffect(() => {
    if (decision !== "pending" || fetching || (!data && !error)) {
      return;
    }
    const owed = !error && data?.firstRunSetup.pending === true;
    // The Android app has its own first screen, so its window records the
    // setup as skipped and goes to the queue.
    if (owed && isDeviceSession()) {
      void finishSetup({});
    }
    setDecision(owed && !isDeviceSession() ? "wizard" : "app");
  }, [data, decision, error, fetching, finishSetup]);

  if (decision === "pending") {
    return (
      <div
        className="flex h-dvh items-center justify-center bg-wv-app"
        aria-hidden="true"
      >
        <LoadingMark className="h-10" reveal />
      </div>
    );
  }
  if (decision === "wizard") {
    return <FirstRunWizard onDone={() => setDecision("app")} />;
  }
  return <>{children}</>;
}

function FirstRunWizard({ onDone }: { onDone: () => void }) {
  const t = useTranslate();
  const [step, setStep] = useState<FirstRunStep>("interests");
  const [interests, setInterests] = useState<Interests>({
    usenet: true,
    torrents: true,
  });
  const [networking, setNetworking] = useState<GateChoice>("undecided");
  const [trackers, setTrackers] = useState<GateChoice>("undecided");
  // A torrent import on its way, which ending the setup would stop.
  const [importing, setImporting] = useState(false);
  // Other clients' config files. They can hold passwords, so they live here
  // only and go when the setup ends.
  const [held, setHeld] = useState<HeldImports>(NO_IMPORTS);
  const holdImport: HoldImport = (slot, next) =>
    setHeld((current) => ({ ...current, [slot]: next }));
  const [finishing, setFinishing] = useState(false);
  const [finishError, setFinishError] = useState<string | null>(null);
  const [, beginSetup] = useMutation(BEGIN_FIRST_RUN_SETUP_MUTATION);
  const [, finishSetup] = useMutation(FINISH_FIRST_RUN_SETUP_MUTATION);
  // Asked once, here rather than in the step: whether the machine has anything
  // to choose decides how many steps the rail draws.
  const [{ data: profileData }] = useQuery<{
    hardwareProfile: HardwareProfileSettings;
  }>({
    query: HARDWARE_PROFILE_QUERY,
    requestPolicy: "network-only",
  });
  // The proxies saved in the connection step, which it forgets when it is left.
  const [savedConnections, setSavedConnections] = useState<number[]>([]);
  const [routing, setRouting] = useState<Routing>(NO_ROUTING);
  const began = useRef(false);

  // Adding the provider would otherwise end the owed walk on the next reload.
  useEffect(() => {
    if (!began.current) {
      began.current = true;
      void beginSetup({});
    }
  }, [beginSetup]);

  const finish = async () => {
    setFinishing(true);
    setFinishError(null);
    const result = await finishSetup({});
    if (result.error) {
      setFinishing(false);
      setFinishError(
        t("next.firstRun.finishFailed", {
          message: errorMessage(result.error),
        }),
      );
      return;
    }
    setHeld(NO_IMPORTS);
    onDone();
  };

  const plan: FirstRunPlan = {
    ...interests,
    offersProfile: offersProfileChoice(profileData?.hardwareProfile),
    networking,
    routing,
    trackers,
  };
  const steps = stepsFor(plan);
  const index = Math.max(steps.indexOf(step), 0);
  const labels: Record<FirstRunStep, string> = {
    interests: t("next.firstRun.interests.title"),
    import: t("next.firstRun.import.title"),
    network: t("next.firstRun.network.title"),
    networkConnection: t("next.monitoring.connections"),
    networkRoutes: t("next.torrents.routes"),
    provider: t("next.firstRun.stepProvider"),
    trackers: t("next.firstRun.trackers.title"),
    trackerSetup: t("next.firstRun.trackers.title"),
    folders: t("next.firstRun.stepFolders"),
    torrentImport: t("next.firstRun.torrentImport.title"),
    performance: t("next.firstRun.stepPerformance"),
    scripts: t("next.settings.panel.scripts"),
    done: t("next.firstRun.stepDone"),
  };
  const back = () => setStep(stepFrom(steps, step, -1));
  // A step whose answer changes the walk moves on along the walk as changed.
  const forward = (next: FirstRunPlan = plan) =>
    setStep(stepFrom(stepsFor(next), step, 1));
  const onward = () => forward();
  const answerNetworking = (choice: GateChoice) => {
    setNetworking(choice);
    forward({ ...plan, networking: choice });
  };
  const answerTrackers = (choice: GateChoice) => {
    setTrackers(choice);
    forward({ ...plan, trackers: choice });
  };
  const chooseInterests = (next: Interests) => {
    setInterests(next);
    setHeld((current) => heldForInterests(current, next));
  };

  const screen = (): ReactElement => {
    switch (step) {
      case "interests":
        return (
          <InterestsStep
            interests={interests}
            onInterests={chooseInterests}
            onContinue={onward}
          />
        );
      case "import":
        return (
          <ImportStep
            held={held}
            onHold={holdImport}
            interests={interests}
            onBack={back}
            onContinue={onward}
          />
        );
      case "network":
        return (
          <GateStep
            key="network"
            gate="network"
            title={labels.network}
            onBack={back}
            onNow={() => answerNetworking("now")}
            onSkip={() => answerNetworking("later")}
          />
        );
      case "networkConnection":
        return (
          <NetworkConnectionStep
            onSaved={(ids) =>
              setSavedConnections((current) => [
                ...new Set([...current, ...ids]),
              ])
            }
            onRouting={setRouting}
            onBack={back}
            onContinue={onward}
          />
        );
      case "networkRoutes":
        return (
          <NetworkRoutesStep
            interests={interests}
            onBack={back}
            onContinue={onward}
          />
        );
      case "provider":
        return (
          <ProviderStep
            savedConnections={savedConnections}
            onBack={back}
            onContinue={onward}
          />
        );
      case "trackers":
        return (
          <GateStep
            key="trackers"
            gate="trackers"
            title={labels.trackers}
            onBack={back}
            onNow={() => answerTrackers("now")}
            onSkip={() => answerTrackers("later")}
          />
        );
      case "trackerSetup":
        return <TrackerSetupStep onBack={back} onContinue={onward} />;
      case "torrentImport":
        return (
          <TorrentImportStep
            savePaths={heldSavePaths(held)}
            pathMap={heldPathMap(held)}
            onBack={back}
            onContinue={onward}
            onBusy={setImporting}
          />
        );
      case "folders":
        return <FoldersStep onBack={back} onContinue={onward} />;
      case "performance":
        return (
          <PerformanceStep
            settings={profileData?.hardwareProfile ?? null}
            onBack={back}
            onContinue={onward}
          />
        );
      case "scripts":
        return (
          <ScriptsStep
            held={held}
            onHold={holdImport}
            onBack={back}
            onContinue={onward}
          />
        );
      case "done":
        return (
          <DoneStep
            usenet={interests.usenet}
            onBack={back}
            onOpen={() => void finish()}
            finishing={finishing}
          />
        );
    }
  };

  return (
    // The Next interface locks page scrolling, so the walk scrolls itself.
    <div
      className={cn(
        "relative h-dvh overflow-y-auto bg-wv-app text-wv-fg",
        tvSafe("screen"),
      )}
    >
      <div
        className={cn(
          "mx-auto flex w-full flex-col gap-8 px-4 py-10 sm:px-6 sm:py-16",
          // The torrents are a table of seven columns.
          step === "torrentImport" ? "max-w-[960px]" : "max-w-[600px]",
        )}
      >
        {/* Above the lockup on a phone; in the page's corner once there is room. */}
        <div className="-mt-6 -mb-4 self-end sm:absolute sm:top-4 sm:right-6 sm:m-0">
          <LanguagePicker />
        </div>
        <BrandLockup className="h-[26px] w-auto self-center text-wv-strong" />

        <main className="relative flex flex-col border border-wv-control bg-wv-chrome shadow-wv-menu wv-touch:overflow-hidden wv-touch:rounded-wv-card wv-touch:border-wv-card-edge wv-touch:bg-wv-card wv-touch:shadow-none">
          <div className="flex flex-col gap-4 border-b border-wv-hairline px-5 pt-5 pb-4 sm:px-7">
            <div className="flex items-center gap-3">
              <Eyebrow className="min-w-0 truncate">
                {t("next.firstRun.title")}
              </Eyebrow>
              <span className="flex-none font-wv-mono text-[11px] whitespace-nowrap text-wv-note">
                {t("next.firstRun.step", {
                  step: index + 1,
                  total: steps.length,
                })}
              </span>
              {step === "done" ? null : (
                <button
                  type="button"
                  onClick={() => void finish()}
                  disabled={finishing || importing}
                  className="ml-auto flex-none cursor-pointer text-[12px] whitespace-nowrap text-wv-muted hover:text-wv-fg disabled:cursor-default wv-touch:-my-3 wv-touch:min-h-11 wv-touch:text-[14px]"
                >
                  {t("next.firstRun.skipSetup")}
                </button>
              )}
            </div>
            {/* One equal column to each step, however many there are. */}
            <ol className="grid auto-cols-fr grid-flow-col gap-1.5">
              {steps.map((entry, position) => (
                <li
                  key={entry}
                  aria-current={entry === step ? "step" : undefined}
                  aria-label={labels[entry]}
                  className={cn(
                    "h-[3px]",
                    position <= index ? "bg-wv-accent" : "bg-wv-control",
                  )}
                />
              ))}
            </ol>
          </div>

          {screen()}

          {finishError ? (
            <div
              role="alert"
              className="border-t border-wv-hairline px-5 py-3 text-[12.5px] text-wv-error-text sm:px-7"
            >
              {finishError}
            </div>
          ) : null}
        </main>
      </div>
    </div>
  );
}

/* ------------------------------------------------------------ provider step */

function ProviderStep({
  savedConnections,
  onBack,
  onContinue,
}: {
  /** The proxies saved earlier in this setup, by their ids. */
  savedConnections: readonly number[];
  onBack: () => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  const [{ data, fetching }, reexecute] = useQuery<{ servers: SavedServer[] }>({
    query: SERVERS_QUERY,
    requestPolicy: "network-only",
  });
  const [{ data: connectionData, error: connectionError }] = useQuery<{
    proxyProfiles: ConnectionChoice[];
  }>({
    query: FIRST_RUN_CONNECTIONS_QUERY,
    requestPolicy: "network-only",
  });
  const [, addServer] = useMutation(ADD_SERVER_MUTATION);
  const [, testConnection] = useMutation(TEST_CONNECTION_MUTATION);
  const [form, setForm] = useState<ProviderForm>(NEW_PROVIDER);
  // Null until one is chosen: the default stands.
  const [chosen, setChosen] = useState<ChosenConnection | null>(null);
  const [addingAnother, setAddingAnother] = useState(false);
  const [testing, setTesting] = useState(false);
  const [testResult, setTestResult] = useState<TestResult | null>(null);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [confirmTrust, setConfirmTrust] =
    useState<ProviderForm["certificate"]>(null);

  const servers = data?.servers ?? [];
  const loaded = data !== undefined || !fetching;
  const editing = loaded && (servers.length === 0 || addingAnother);
  const offered = providerConnections(connectionData?.proxyProfiles ?? []);
  const connection =
    chosen ?? defaultProviderConnection(savedConnections, offered);
  // Until the saved proxies are read, nothing may dial: it could go direct unasked.
  const routeKnown = connectionData !== undefined;

  const patch = (next: Partial<ProviderForm>) => {
    setForm((current) => ({ ...current, ...next }));
    setTestResult(null);
    setError(null);
  };

  const input = (provider: ProviderForm = form) => ({
    host: normalizeHost(provider.host),
    port: provider.port,
    tls: provider.tls,
    username: provider.username.trim() || null,
    password: provider.password.trim() || null,
    connections: provider.connections,
    active: true,
    priority: 0,
    backfill: false,
    retentionDays: 0,
    tlsNameMismatchCertificateDerBase64:
      provider.certificate?.derBase64 ?? null,
    ...providerRoute(connection, offered),
  });

  const runTest = async (provider: ProviderForm = form) => {
    if (!normalizeHost(provider.host)) {
      setError(t("next.providers.hostRequired"));
      return;
    }
    setTesting(true);
    setTestResult(null);
    setError(null);
    const result = await testConnection({ input: input(provider) });
    setTesting(false);
    setTestResult(
      (result.data?.testConnection as TestResult | undefined) ??
        (result.error
          ? {
              success: false,
              message: errorMessage(result.error),
              latencyMs: null,
              adoptableTlsNameMismatchCertificate: null,
            }
          : null),
    );
  };

  const save = async () => {
    if (!normalizeHost(form.host)) {
      setError(t("next.providers.hostRequired"));
      return;
    }
    setSaving(true);
    setError(null);
    const result = await addServer({ input: input() });
    setSaving(false);
    if (result.error) {
      const message = errorMessage(result.error);
      if (
        form.tls &&
        !form.certificate &&
        result.error.graphQLErrors[0]?.extensions?.code === TLS_NAME_MISMATCH
      ) {
        // Show the certificate the way a test does, so it can be trusted here.
        await runTest();
        return;
      }
      setError(t("next.firstRun.provider.saveFailed", { message }));
      return;
    }
    setForm(NEW_PROVIDER);
    setChosen(null);
    setTestResult(null);
    setAddingAnother(false);
    reexecute({ requestPolicy: "network-only" });
  };

  const certificate = testResult?.adoptableTlsNameMismatchCertificate ?? null;

  const trust = () => {
    if (!confirmTrust) {
      return;
    }
    const next = { ...form, certificate: confirmTrust };
    setConfirmTrust(null);
    setForm(next);
    // Test again with the certificate, so the result shows whether it connects now.
    void runTest(next);
  };

  return (
    <>
      {testing ? (
        <WorkingOverlay label={t("next.providers.testing")} />
      ) : saving ? (
        // Saving tests the connection too, so it is as slow as a test.
        <WorkingOverlay label={t("next.providers.saving")} />
      ) : null}
      <StepBody
        title={t("next.firstRun.provider.title")}
        footer={
          editing ? (
            <>
              {servers.length > 0 ? (
                <SecondaryButton
                  onClick={() => {
                    setAddingAnother(false);
                    setForm(NEW_PROVIDER);
                    setChosen(null);
                    setTestResult(null);
                    setError(null);
                  }}
                >
                  {t("action.cancel")}
                </SecondaryButton>
              ) : (
                <SecondaryButton onClick={onBack} disabled={testing || saving}>
                  {t("next.firstRun.back")}
                </SecondaryButton>
              )}
              {/* Labels too long for one row put these below, still together. */}
              <div className="ml-auto flex flex-wrap items-center justify-end gap-3">
                {servers.length > 0 ? null : (
                  <SecondaryButton onClick={onContinue}>
                    {t("next.firstRun.provider.skip")}
                  </SecondaryButton>
                )}
                <SecondaryButton
                  icon="test"
                  onClick={() => void runTest()}
                  disabled={testing || saving || !routeKnown}
                >
                  {testing
                    ? t("next.providers.testing")
                    : t("next.providers.test")}
                </SecondaryButton>
                <PrimaryButton
                  icon="add"
                  onClick={() => void save()}
                  disabled={saving || !routeKnown || !normalizeHost(form.host)}
                >
                  {saving
                    ? t("next.firstRun.saving")
                    : t("next.firstRun.provider.save")}
                </PrimaryButton>
              </div>
            </>
          ) : (
            <>
              <SecondaryButton onClick={onBack}>
                {t("next.firstRun.back")}
              </SecondaryButton>
              <SecondaryButton
                icon="add"
                onClick={() => setAddingAnother(true)}
                disabled={!loaded}
              >
                {t("next.firstRun.provider.addAnother")}
              </SecondaryButton>
              <PrimaryButton
                onClick={onContinue}
                disabled={!loaded}
                className="ml-auto"
              >
                {t("next.firstRun.continue")}
              </PrimaryButton>
            </>
          )
        }
      >
        {!loaded ? (
          <div
            role="status"
            className="flex items-center gap-3 font-wv-mono text-[12px] text-wv-muted"
          >
            <LoadingMark className="h-5" />
          </div>
        ) : null}

        {servers.length > 0 ? (
          <div className="flex flex-col gap-2">
            <Eyebrow tone="rail">{t("next.firstRun.provider.saved")}</Eyebrow>
            <ul className="flex flex-col border border-wv-hairline wv-touch:rounded-wv-control">
              {servers.map((server) => (
                <li
                  key={server.id}
                  className="flex items-center gap-3 border-b border-wv-hairline px-3 py-2.5 last:border-b-0"
                >
                  <Square color={WV.green} />
                  <span className="min-w-0 flex-1 truncate font-wv-mono text-[12px] text-wv-fg">
                    {server.host}:{server.port}
                  </span>
                  <span className="font-wv-mono text-[11px] text-wv-muted">
                    {server.tls ? "TLS · " : ""}
                    {t("next.providers.connections")} {server.connections}
                  </span>
                </li>
              ))}
            </ul>
          </div>
        ) : null}

        {editing ? (
          <div className="flex flex-col gap-4">
            <div className="grid grid-cols-[minmax(0,1fr)_110px] gap-3">
              <FormField label={t("next.providers.host")}>
                <TextField
                  label={t("next.providers.host")}
                  value={form.host}
                  placeholder="news.example.com"
                  onChange={(host) => patch({ host, certificate: null })}
                  autoComplete="off"
                  autoFocus
                  className="w-full"
                />
              </FormField>
              <FormField label={t("next.providers.port")}>
                <NumberField
                  label={t("next.providers.port")}
                  value={form.port}
                  min={1}
                  max={65535}
                  onChange={(port) => patch({ port, certificate: null })}
                  className="w-full"
                />
              </FormField>
            </div>

            <div className="flex items-center justify-between gap-4 wv-touch:min-h-11">
              <span className="min-w-0 text-[12px] font-medium text-wv-secondary">
                {t("next.firstRun.provider.tls")}
              </span>
              <Toggle
                label={t("next.firstRun.provider.tls")}
                checked={form.tls}
                onChange={(tls) =>
                  patch({
                    tls,
                    // Only a default port follows the switch; a typed one stays.
                    port:
                      form.port === (form.tls ? 563 : 119)
                        ? tls
                          ? 563
                          : 119
                        : form.port,
                    certificate: null,
                  })
                }
              />
            </div>

            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <FormField
                label={`${t("next.providers.username")} (${t("next.common.optional")})`}
              >
                <TextField
                  label={t("next.providers.username")}
                  value={form.username}
                  onChange={(username) => patch({ username })}
                  secret
                  className="w-full"
                />
              </FormField>
              <FormField
                label={`${t("next.providers.password")} (${t("next.common.optional")})`}
              >
                <TextField
                  type="password"
                  label={t("next.providers.password")}
                  value={form.password}
                  onChange={(password) => patch({ password })}
                  className="w-full"
                />
              </FormField>
            </div>

            <FormField label={t("next.providers.connections")}>
              <NumberField
                label={t("next.providers.connections")}
                value={form.connections}
                min={1}
                max={200}
                onChange={(connections) => patch({ connections })}
              />
            </FormField>

            {offered.length > 0 ? (
              <FormField label={t("next.providers.connection")}>
                <ConnectionSelect
                  label={t("next.providers.connection")}
                  none={t("next.networking.route.direct")}
                  value={connection}
                  proxies={offered}
                  torrent={false}
                  disabled={testing || saving}
                  onChange={(next) => {
                    setChosen(next);
                    patch({});
                  }}
                  testId={firstRunIds.providerConnection}
                />
              </FormField>
            ) : null}

            {testResult ? (
              <TestOutcome
                t={t}
                result={testResult}
                host={form.host.trim()}
                trusted={form.certificate !== null}
                onTrust={
                  certificate
                    ? () =>
                        setConfirmTrust({
                          derBase64: certificate.derBase64,
                          fingerprint: certificate.sha256Fingerprint,
                          names: certificate.names,
                        })
                    : undefined
                }
              />
            ) : null}
            {form.certificate ? (
              <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-[12px] text-wv-muted">
                <span className="flex items-center gap-2">
                  <Icon name="trust" size={13} className="flex-none" />
                  {t("next.providers.certificateTrusted")}
                </span>
                <button
                  type="button"
                  onClick={() => patch({ certificate: null })}
                  className="cursor-pointer text-wv-secondary underline underline-offset-2 hover:text-wv-fg"
                >
                  {t("next.providers.forgetCertificate")}
                </button>
              </div>
            ) : null}
            {connectionError ? (
              <ErrorLine>{errorMessage(connectionError)}</ErrorLine>
            ) : null}
            {error ? <ErrorLine>{error}</ErrorLine> : null}
          </div>
        ) : null}
      </StepBody>
      <ConfirmDialog
        open={confirmTrust !== null}
        title={t("next.providers.trustTitle")}
        body={
          <span className="flex flex-col gap-2.5">
            <span>{t("next.providers.trustBody")}</span>
            <span className="flex flex-col gap-1 font-wv-mono text-[11px] break-all text-wv-muted">
              {confirmTrust?.names?.length ? (
                <span>
                  {t("next.providers.certNames", {
                    names: formatHostnames(confirmTrust.names),
                  })}
                </span>
              ) : null}
              <span>
                {t("next.providers.certFingerprint", {
                  fingerprint: confirmTrust?.fingerprint ?? "",
                })}
              </span>
            </span>
          </span>
        }
        confirmLabel={t("next.providers.trustConfirm")}
        onConfirm={trust}
        onDismiss={() => setConfirmTrust(null)}
      />
    </>
  );
}

function TestOutcome({
  t,
  result,
  host,
  trusted,
  onTrust,
}: {
  t: Translate;
  result: TestResult;
  host: string;
  trusted: boolean;
  onTrust?: () => void;
}) {
  // A certificate on offer is the whole story: say whose certificate it is
  // instead of repeating the server's failure above the same warning.
  const certificate = trusted
    ? null
    : result.adoptableTlsNameMismatchCertificate;
  return (
    <div
      role="status"
      className="flex flex-col gap-1.5 border border-wv-hairline bg-wv-input px-3 py-3 wv-touch:rounded-wv-control"
    >
      {certificate ? (
        <div className="flex items-start gap-[9px] text-[13px] leading-[1.45]">
          <Square color={WV.warn} className="mt-[6px] flex-none" />
          <span className="text-wv-warn">
            {certificate.names.length
              ? t("next.providers.certIssuedFor", {
                  names: formatHostnames(certificate.names),
                  host,
                })
              : t("next.providers.certMismatch")}
          </span>
        </div>
      ) : (
        <div className="flex items-center gap-[9px] text-[13px]">
          <Square color={result.success ? WV.green : WV.error} />
          <span
            className={result.success ? "text-wv-fg" : "text-wv-error-text"}
          >
            {result.message}
          </span>
        </div>
      )}
      {result.latencyMs === null ? null : (
        <div className="font-wv-mono text-[11.5px] text-wv-muted">
          {formatLatency(result.latencyMs)}
          {result.supportsPipelining
            ? ` · ${t("next.providers.pipelining")}`
            : ""}
        </div>
      )}
      {certificate ? (
        <div className="flex flex-col gap-2 pt-1.5">
          <span className="font-wv-mono text-[11px] break-all text-wv-muted">
            {t("next.providers.certFingerprint", {
              fingerprint: certificate.sha256Fingerprint,
            })}
          </span>
          <SecondaryButton
            icon="trust"
            onClick={onTrust}
            className="self-start"
          >
            {t("next.providers.trustCert")}
          </SecondaryButton>
        </div>
      ) : null}
    </div>
  );
}

/* ------------------------------------------------------------- folders step */

function useStorageCheck() {
  const [{ data }, reexecute] = useQuery<{
    systemInfo: { configuredStorage: StorageVolume[] };
  }>({
    query: SYSTEM_INFO_QUERY,
    requestPolicy: "network-only",
  });
  return {
    volumes: data?.systemInfo.configuredStorage ?? null,
    refresh: () => reexecute({ requestPolicy: "network-only" }),
  };
}

/**
 * How full the disks under folders picked on this step are, before they are
 * saved, so a folder on another disk shows that disk straight away.
 *
 * Best effort: a folder whose disk cannot be read, or does not answer in time,
 * just gets no pie, and nothing waits on the answer.
 */
function usePickedStorage(paths: readonly string[]): StorageVolume[] {
  const client = useClient();
  const [probed, setProbed] = useState<Record<string, StorageVolume>>({});
  const key = paths.join("\n");

  useEffect(() => {
    if (!key) {
      return;
    }
    let cancelled = false;
    const timer = window.setTimeout(() => {
      for (const path of key.split("\n")) {
        void client
          .query<{ pathStorage: StorageVolume }>(
            PATH_STORAGE_QUERY,
            { path },
            { requestPolicy: "network-only" },
          )
          .toPromise()
          .then((result) => {
            const storage = result.data?.pathStorage;
            if (!cancelled && storage?.capacity) {
              setProbed((previous) => ({
                ...previous,
                [path]: { ...storage, path },
              }));
            }
          })
          .catch(() => undefined);
      }
    }, 500);
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, [client, key]);

  return paths.flatMap((path) => (probed[path] ? [probed[path]] : []));
}

function FoldersStep({
  onBack,
  onContinue,
}: {
  onBack: () => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  const [{ data: settingsData }] = useQuery<FolderSettings>({
    query: SETTINGS_QUERY,
    requestPolicy: "network-only",
  });
  const [{ data: categoryData }, reexecuteCategories] = useQuery<{
    categories: Category[];
  }>({
    query: CATEGORIES_QUERY,
    requestPolicy: "network-only",
  });
  const [, updateSettings] = useMutation(UPDATE_SETTINGS_MUTATION);
  const [, addCategory] = useMutation(ADD_CATEGORY_MUTATION);
  const [, removeCategory] = useMutation(REMOVE_CATEGORY_MUTATION);
  const storage = useStorageCheck();
  // On touch the field itself shows where the files go by default.
  const touch = useTouchLayout();

  const [folders, setFolders] = useState<{
    intermediateDir: string;
    completeDir: string;
  } | null>(null);
  const [savingFolders, setSavingFolders] = useState(false);
  const [folderError, setFolderError] = useState<string | null>(null);
  const [categoryName, setCategoryName] = useState("");
  const [categoryDest, setCategoryDest] = useState("");
  const [categoryBusy, setCategoryBusy] = useState(false);
  const [categoryError, setCategoryError] = useState<string | null>(null);

  const settings = settingsData?.settings;
  useEffect(() => {
    if (settings && folders === null) {
      setFolders({
        intermediateDir: settings.intermediateDir ?? "",
        completeDir: settings.completeDir ?? "",
      });
    }
  }, [settings, folders]);

  const categories = [...(categoryData?.categories ?? [])].sort((left, right) =>
    left.name.localeCompare(right.name),
  );
  // A folder changed here stands in for the saved one until the step saves it.
  const edited = [
    {
      saved: settings?.intermediateDir ?? "",
      picked: folders?.intermediateDir.trim() ?? "",
    },
    {
      saved: settings?.completeDir ?? "",
      picked: folders?.completeDir.trim() ?? "",
    },
  ].filter(
    (folder) =>
      settings && folders && folder.picked && folder.picked !== folder.saved,
  );
  const pickedStorage = usePickedStorage(edited.map((folder) => folder.picked));
  const replaced = new Set(edited.map((folder) => folder.saved));
  const savedComplete = settings?.completeDir ?? "";
  if (replaced.has(savedComplete)) {
    // Categories without a destination of their own move with the completed folder.
    for (const category of categoryData?.categories ?? []) {
      if (!category.destDir) {
        replaced.add(`${savedComplete}/${category.name}`);
      }
    }
  }
  const volumes = storage.volumes
    ? [
        ...storage.volumes.filter(
          (volume) =>
            !(volume.labels.length === 1 && replaced.has(volume.path)),
        ),
        ...pickedStorage,
      ]
    : null;
  const dataDir = settings?.dataDir ?? "";
  const completeDir =
    folders?.completeDir.trim() || (dataDir ? `${dataDir}/complete` : "");

  const continueStep = async () => {
    if (!folders || !settings) {
      return;
    }
    const intermediateDir = folders.intermediateDir.trim();
    const completed = folders.completeDir.trim();
    if (
      intermediateDir !== (settings.intermediateDir ?? "") ||
      completed !== (settings.completeDir ?? "")
    ) {
      setSavingFolders(true);
      setFolderError(null);
      const result = await updateSettings({
        input: {
          intermediateDir: intermediateDir || null,
          completeDir: completed || null,
        },
      });
      setSavingFolders(false);
      if (result.error) {
        setFolderError(
          t("next.firstRun.folders.saveFailed", {
            message: errorMessage(result.error),
          }),
        );
        return;
      }
    }
    onContinue();
  };

  const add = async () => {
    const name = categoryName.trim();
    if (!name) {
      setCategoryError(t("next.categories.nameRequired"));
      return;
    }
    setCategoryBusy(true);
    setCategoryError(null);
    const result = await addCategory({
      input: { name, destDir: categoryDest.trim() || null, aliases: "" },
    });
    setCategoryBusy(false);
    if (result.error) {
      setCategoryError(
        t("next.firstRun.categories.saveFailed", {
          message: errorMessage(result.error),
        }),
      );
      return;
    }
    setCategoryName("");
    setCategoryDest("");
    reexecuteCategories({ requestPolicy: "network-only" });
    storage.refresh();
  };

  const remove = async (category: Category) => {
    setCategoryBusy(true);
    setCategoryError(null);
    const result = await removeCategory({ id: category.id });
    setCategoryBusy(false);
    if (result.error) {
      setCategoryError(
        t("next.firstRun.categories.saveFailed", {
          message: errorMessage(result.error),
        }),
      );
      return;
    }
    reexecuteCategories({ requestPolicy: "network-only" });
    storage.refresh();
  };

  return (
    <StepBody
      title={t("next.firstRun.folders.title")}
      footer={
        <>
          <SecondaryButton onClick={onBack}>
            {t("next.firstRun.back")}
          </SecondaryButton>
          <PrimaryButton
            onClick={() => void continueStep()}
            disabled={folders === null || savingFolders}
            className="ml-auto"
          >
            {savingFolders
              ? t("next.firstRun.saving")
              : t("next.firstRun.continue")}
          </PrimaryButton>
        </>
      }
    >
      {folders === null ? (
        <div role="status" className="flex items-center gap-3">
          <LoadingMark className="h-5" />
        </div>
      ) : (
        <div className="flex flex-col gap-4">
          <FormField
            label={t("next.general.workingDir")}
            help={t("next.general.workingDirHelp")}
          >
            <PathField
              label={t("next.general.workingDir")}
              value={folders.intermediateDir}
              placeholder={dataDir ? `${dataDir}/intermediate` : undefined}
              onChange={(intermediateDir) =>
                setFolders({ ...folders, intermediateDir })
              }
              className="w-full"
            />
          </FormField>
          <FormField
            label={t("next.general.completeDir")}
            help={t("next.general.completeDirHelp")}
          >
            <PathField
              label={t("next.general.completeDir")}
              value={folders.completeDir}
              placeholder={dataDir ? `${dataDir}/complete` : undefined}
              onChange={(next) => setFolders({ ...folders, completeDir: next })}
              className="w-full"
            />
          </FormField>
          {folderError ? <ErrorLine>{folderError}</ErrorLine> : null}
        </div>
      )}

      {volumes ? <StorageMounts volumes={volumes} /> : null}

      <div className="flex flex-col gap-3 border-t border-wv-hairline pt-5">
        <div className="flex flex-col gap-1.5">
          <Eyebrow tone="rail">{t("next.firstRun.categories.title")}</Eyebrow>
          <p className="text-[12.5px] leading-[1.55] text-wv-muted wv-touch:hidden">
            {t("next.firstRun.categories.body")}
          </p>
        </div>

        {categories.length === 0 ? (
          <div className="text-[12px] text-wv-muted">
            {t("next.categories.empty")}
          </div>
        ) : (
          <ul className="flex flex-col border border-wv-hairline wv-touch:rounded-wv-control">
            {categories.map((category) => (
              <li
                key={category.id}
                className="flex items-center gap-3 border-b border-wv-hairline px-3 py-2 last:border-b-0"
              >
                <span className="w-[110px] flex-none truncate text-[13px] font-medium text-wv-fg">
                  {category.name}
                </span>
                <span className="min-w-0 flex-1 truncate font-wv-mono text-[11.5px] text-wv-muted">
                  {category.destDir || `${completeDir}/${category.name}`}
                </span>
                <button
                  type="button"
                  aria-label={t("next.firstRun.categories.remove", {
                    name: category.name,
                  })}
                  title={t("next.firstRun.categories.remove", {
                    name: category.name,
                  })}
                  disabled={categoryBusy}
                  onClick={() => void remove(category)}
                  className="flex size-7 flex-none cursor-pointer items-center justify-center text-wv-muted hover:text-wv-error-text disabled:cursor-default wv-touch:size-11"
                >
                  <Icon name="remove" size={14} />
                </button>
              </li>
            ))}
          </ul>
        )}

        <div className="grid grid-cols-1 items-start gap-3 sm:grid-cols-[150px_minmax(0,1fr)]">
          <FormField label={t("next.categories.name")}>
            <TextField
              label={t("next.categories.name")}
              value={categoryName}
              placeholder="tv"
              onChange={(next) => {
                setCategoryName(next);
                setCategoryError(null);
              }}
              onKeyDown={(event) => {
                if (event.key === "Enter") {
                  void add();
                }
              }}
              className="w-full"
            />
          </FormField>
          <FormField
            label={`${t("next.categories.destination")} (${t("next.common.optional")})`}
            help={t("next.categories.destinationHelp", {
              path: `${completeDir || t("next.categories.completedFolder")}/${categoryName.trim() || t("next.categories.namePlaceholder")}`,
            })}
          >
            <PathField
              label={t("next.categories.destination")}
              value={categoryDest}
              placeholder={
                touch && completeDir
                  ? `${completeDir}/${categoryName.trim() || t("next.categories.namePlaceholder")}`
                  : undefined
              }
              onChange={setCategoryDest}
              className="w-full"
            />
          </FormField>
        </div>
        {categoryError ? <ErrorLine>{categoryError}</ErrorLine> : null}
        <SecondaryButton
          icon="add"
          onClick={() => void add()}
          disabled={categoryBusy || !categoryName.trim()}
          className="self-start"
        >
          {t("next.categories.add")}
        </SecondaryButton>
      </div>
    </StepBody>
  );
}

/* --------------------------------------------------------- performance step */

/**
 * Picks how hard Weaver may lean on this machine.
 *
 * The recommendation is pre-selected, and Continue confirms it: an operator
 * who skips the walk entirely leaves the choice unmade, which the daemon reads
 * as "run what this machine is recommended" all the same.
 */
function PerformanceStep({
  settings,
  onBack,
  onContinue,
}: {
  settings: HardwareProfileSettings | null;
  onBack: () => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  const [, setProfile] = useMutation(SET_HARDWARE_PROFILE_MUTATION);
  const [choice, setChoice] = useState<HardwareProfileName | null>(null);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const selected = settings ? (choice ?? initialProfile(settings)) : null;

  const save = async () => {
    if (!selected) {
      return;
    }
    setSaving(true);
    setError(null);
    const result = await setProfile({ profile: selected });
    setSaving(false);
    if (result.error) {
      setError(
        t("next.performance.saveFailed", {
          message: errorMessage(result.error),
        }),
      );
      return;
    }
    onContinue();
  };

  return (
    <StepBody
      title={t("next.performance.title")}
      body={t("next.performance.body")}
      footer={
        <>
          <SecondaryButton onClick={onBack} disabled={saving}>
            {t("next.firstRun.back")}
          </SecondaryButton>
          <PrimaryButton
            onClick={() => void save()}
            disabled={selected === null || saving}
            className="ml-auto"
          >
            {saving ? t("next.firstRun.saving") : t("next.firstRun.continue")}
          </PrimaryButton>
        </>
      }
    >
      {settings === null || selected === null ? (
        <div role="status" className="flex items-center gap-3">
          <LoadingMark className="h-5" />
        </div>
      ) : (
        <HardwareProfilePicker
          settings={settings}
          value={selected}
          onChange={setChoice}
          disabled={saving}
        />
      )}
      {error ? <ErrorLine>{error}</ErrorLine> : null}
    </StepBody>
  );
}

/* ------------------------------------------------------------- scripts step */

/** One interpreter: its name, and what it is run with. */
function InterpreterRow({
  label,
  children,
}: {
  label: string;
  children: ReactNode;
}) {
  return (
    <div className="flex min-w-0 flex-col gap-[7px] sm:flex-row sm:items-start sm:justify-between sm:gap-4">
      <span className="text-[12px] font-medium text-wv-secondary sm:pt-[9px]">
        {label}
      </span>
      {children}
    </div>
  );
}

/** What the scripts directory's confirmation goes on to do. */
type DirectoryAsk = "change" | "continue";

/** Picks what scripts run with and where they are read from. */
function ScriptsStep({
  held,
  onHold,
  onBack,
  onContinue,
}: {
  held: HeldImports;
  onHold: HoldImport;
  onBack: () => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  const [{ data }] = useQuery<{
    postProcessingSettings: ScriptSetup;
    scriptRuntimes: ScriptRuntime[];
  }>({
    query: FIRST_RUN_SCRIPTS_QUERY,
    requestPolicy: "network-only",
  });
  const [, saveSettings] = useMutation(SET_POST_PROCESSING_SETTINGS_MUTATION);
  const [, saveDirectory] = useMutation<{
    setPostProcessingScriptDirectory: ScriptSetup;
  }>(SET_POST_PROCESSING_SCRIPT_DIRECTORY_MUTATION);
  const runtimes = useScriptRuntimes({ runtimes: data?.scriptRuntimes });
  const imports = useClientImports(held, onHold);
  const importing =
    imports.usenet.working !== null || imports.torrents.working !== null;
  const passwordCheck = usePasswordCheck();

  // What a save answered with stands in for what was read before it.
  const [answered, setAnswered] = useState<ScriptSetup | null>(null);
  const [edited, setEdited] = useState<ScriptSetupForm | null>(null);
  const [asking, setAsking] = useState<DirectoryAsk | null>(null);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const saved = answered ?? data?.postProcessingSettings ?? null;
  const form = edited ?? (saved ? scriptSetupForm(saved) : null);

  /** Calls `then` once everything was saved; what was not stays in the form. */
  const send = async (
    { directory, input }: ScriptStepSaves,
    sent: ScriptSetupForm,
    then?: () => void,
  ): Promise<CheckedOutcome> => {
    setSaving(true);
    setError(null);
    let failed: CombinedError | undefined;
    let directorySaved = false;
    if (directory !== null) {
      const result = await saveDirectory({ directory });
      failed = result.error;
      const answer = result.data?.setPostProcessingScriptDirectory;
      if (!failed && answer) {
        directorySaved = true;
        setAnswered(answer);
        // Anything typed while it was on its way stays.
        setEdited((current) => ({
          ...(current ?? sent),
          scriptDirectory: answer.scriptDirectory,
        }));
      }
    }
    if (!failed && input !== null) {
      failed = (await saveSettings({ input })).error;
    }
    if (directorySaved) {
      // The imported scripts are looked for in the directory just saved.
      await imports.usenet.refresh();
      await imports.torrents.refresh();
    }
    setSaving(false);
    if (failed) {
      setError(
        t("next.firstRun.scripts.saveFailed", {
          message: refusalMessage(t, failed),
        }),
      );
      return needsPasswordCheck(failed) ? "password" : "done";
    }
    then?.();
    return "done";
  };

  const finish = (saves: ScriptStepSaves, sent: ScriptSetupForm) => {
    if (saves.directory === null && saves.input === null) {
      onContinue();
      return;
    }
    void passwordCheck.run(() => send(saves, sent, onContinue));
  };

  const leave = (exit: ScriptStepExit) => {
    if (!saved || !form) {
      // Nothing was read, so there is nothing to save either.
      onContinue();
      return;
    }
    const saves = scriptStepSaves(exit, saved, form);
    if (saves.directory !== null) {
      setAsking("continue");
      return;
    }
    finish(saves, form);
  };

  const confirmed = () => {
    setAsking(null);
    if (!saved || !form || asking === null) {
      return;
    }
    const saves = scriptStepSaves("continue", saved, form);
    switch (asking) {
      case "change":
        void passwordCheck.run(() =>
          send({ directory: saves.directory, input: null }, form),
        );
        return;
      case "continue":
        finish(saves, form);
        return;
    }
  };

  const patch = (next: Partial<ScriptSetupForm>) => {
    if (form) {
      setEdited({ ...form, ...next });
      setError(null);
    }
  };

  return (
    <>
      <StepBody
        title={t("next.settings.panel.scripts")}
        footer={
          <>
            <SecondaryButton
              onClick={onBack}
              disabled={saving || importing}
              testId={firstRunIds.scriptsBack}
            >
              {t("next.firstRun.back")}
            </SecondaryButton>
            <SecondaryButton
              onClick={() => leave("skip")}
              disabled={saving || importing}
              className="ml-auto"
              testId={firstRunIds.scriptsSkip}
            >
              {t("next.firstRun.skip")}
            </SecondaryButton>
            <PrimaryButton
              onClick={() => leave("continue")}
              disabled={form === null || saving || importing}
              testId={firstRunIds.scriptsContinue}
            >
              {saving ? t("next.firstRun.saving") : t("next.firstRun.continue")}
            </PrimaryButton>
          </>
        }
      >
        {saved === null || form === null ? (
          <div role="status" className="flex items-center gap-3">
            <LoadingMark className="h-5" />
          </div>
        ) : (
          <div className="flex flex-col gap-4">
            <InterpreterRow label="Python">
              <InterpreterField
                id="pythonInterpreter"
                label="Python"
                value={form.pythonInterpreter}
                placeholder="/usr/bin/python3"
                onChange={(next) => patch({ pythonInterpreter: next })}
                runtime="PYTHON"
                control={runtimes}
                testKey={firstRunIds.key}
              />
            </InterpreterRow>
            <InterpreterRow label="Go">
              <InterpreterField
                id="goInterpreter"
                label="Go"
                value={form.goInterpreter}
                placeholder="/usr/local/go/bin/go"
                onChange={(next) => patch({ goInterpreter: next })}
                runtime="GO"
                control={runtimes}
                testKey={firstRunIds.key}
              />
            </InterpreterRow>
            <InterpreterRow label="PowerShell">
              <TextField
                label="PowerShell"
                value={form.powershellInterpreter}
                placeholder="pwsh"
                onChange={(next) => patch({ powershellInterpreter: next })}
                className="w-[268px] max-w-full"
                testId={testIds.field(firstRunIds.key("powershellInterpreter"))}
              />
            </InterpreterRow>
            <InterpreterRow label="Batch">
              <TextField
                label="Batch"
                value={form.batchInterpreter}
                placeholder="cmd.exe"
                onChange={(next) => patch({ batchInterpreter: next })}
                className="w-[268px] max-w-full"
                testId={testIds.field(firstRunIds.key("batchInterpreter"))}
              />
            </InterpreterRow>
            <FormField label={t("next.postProcessing.directory")}>
              <ScriptDirectoryField
                value={form.scriptDirectory}
                saved={saved.scriptDirectory}
                busy={saving || importing}
                onChange={(next) => patch({ scriptDirectory: next })}
                onApply={() => setAsking("change")}
                testId={firstRunIds.key(jobIds.scriptDirectory)}
              />
            </FormField>
            {(["usenet", "torrents"] as const).map((slot) => (
              <ImportedScripts
                key={slot}
                slot={slot}
                control={imports[slot]}
                disabled={saving || importing}
              />
            ))}
          </div>
        )}
        {error ? <ErrorLine>{error}</ErrorLine> : null}
      </StepBody>
      <ScriptDirectoryConfirm
        open={asking !== null}
        directory={form?.scriptDirectory ?? ""}
        busy={saving}
        onConfirm={confirmed}
        onDismiss={() => setAsking(null)}
      />
      {passwordCheck.dialog}
      {imports.usenet.passwordCheck}
      {imports.torrents.passwordCheck}
    </>
  );
}

/* ---------------------------------------------------------------- done step */

function DoneStep({
  usenet,
  onBack,
  onOpen,
  finishing,
}: {
  /** Whether usenet is of interest: without it no provider is missed. */
  usenet: boolean;
  onBack: () => void;
  onOpen: () => void;
  finishing: boolean;
}) {
  const t = useTranslate();
  const [{ data: serverData }] = useQuery<{ servers: SavedServer[] }>({
    query: SERVERS_QUERY,
    requestPolicy: "network-only",
    pause: !usenet,
  });
  const [{ data: settingsData }] = useQuery<FolderSettings>({
    query: SETTINGS_QUERY,
    requestPolicy: "network-only",
  });
  const [{ data: categoryData }] = useQuery<{ categories: Category[] }>({
    query: CATEGORIES_QUERY,
    requestPolicy: "network-only",
  });
  const storage = useStorageCheck();

  const servers = serverData?.servers ?? [];
  const settings = settingsData?.settings;
  const categories = [...(categoryData?.categories ?? [])]
    .map((category) => category.name)
    .sort((left, right) => left.localeCompare(right));

  return (
    <StepBody
      title={t("next.firstRun.done.title")}
      body={t("next.firstRun.done.body")}
      footer={
        <>
          <SecondaryButton onClick={onBack} disabled={finishing}>
            {t("next.firstRun.back")}
          </SecondaryButton>
          <PrimaryButton
            onClick={onOpen}
            disabled={finishing}
            className="ml-auto"
          >
            {finishing
              ? t("next.firstRun.saving")
              : t("next.firstRun.done.open")}
          </PrimaryButton>
        </>
      }
    >
      <dl className="flex flex-col border border-wv-hairline wv-touch:rounded-wv-control">
        {usenet ? (
          <SummaryRow label={t("next.firstRun.done.providers")}>
            {serverData === undefined ? null : servers.length === 0 ? (
              <span className="text-wv-warn">
                {t("next.firstRun.done.noProvider")}
              </span>
            ) : (
              <span className="font-wv-mono text-[12px]">
                {servers
                  .map((server) => `${server.host}:${server.port}`)
                  .join(", ")}
              </span>
            )}
          </SummaryRow>
        ) : null}
        <SummaryRow label={t("next.general.workingDir")}>
          <span className="font-wv-mono text-[12px] break-all">
            {settings
              ? settings.intermediateDir || `${settings.dataDir}/intermediate`
              : null}
          </span>
        </SummaryRow>
        <SummaryRow label={t("next.general.completeDir")}>
          <span className="font-wv-mono text-[12px] break-all">
            {settings
              ? settings.completeDir || `${settings.dataDir}/complete`
              : null}
          </span>
        </SummaryRow>
        <SummaryRow label={t("next.firstRun.categories.title")}>
          {categoryData === undefined ? null : categories.length === 0 ? (
            <span className="text-wv-muted">
              {t("next.firstRun.done.categoriesNone")}
            </span>
          ) : (
            categories.join(", ")
          )}
        </SummaryRow>
      </dl>

      {storage.volumes ? <StorageMounts volumes={storage.volumes} /> : null}
    </StepBody>
  );
}

function SummaryRow({
  label,
  children,
}: {
  label: string;
  children: ReactNode;
}) {
  return (
    <div className="grid grid-cols-1 gap-1 border-b border-wv-hairline px-3 py-2.5 last:border-b-0 sm:grid-cols-[150px_minmax(0,1fr)] sm:gap-3">
      <dt className="text-[12px] text-wv-muted">{label}</dt>
      <dd className="min-w-0 text-[13px] text-wv-fg">{children}</dd>
    </div>
  );
}
