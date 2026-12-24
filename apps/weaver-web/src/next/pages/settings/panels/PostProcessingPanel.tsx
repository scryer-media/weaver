// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type MouseEvent,
} from "react";
import { useMutation, useQuery, type CombinedError } from "urql";
import {
  eventScriptDefaults,
  eventScriptOptions,
  eventScriptSection,
  type EventScriptOptions,
} from "@/next/components/EventScriptSettings";
import {
  DELETE_SCRIPT_INSTANCE_MUTATION,
  DISCOVERED_SCRIPTS_QUERY,
  POST_PROCESSING_SETTINGS_QUERY,
  REAPPLY_SCRIPT_HEADER_MUTATION,
  REORDER_SCRIPT_INSTANCES_MUTATION,
  SCRIPT_INSTANCES_QUERY,
  SERVER_PLATFORM_QUERY,
  SET_POST_PROCESSING_SCRIPT_DIRECTORY_MUTATION,
  SET_POST_PROCESSING_SETTINGS_MUTATION,
  SET_UP_SCRIPT_FROM_HEADER_MUTATION,
  UPDATE_SCRIPT_INSTANCE_MUTATION,
} from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { refusalMessage } from "@/lib/refusal";
import { Square } from "../../../components/chrome";
import { settingsIds, testIds } from "@/next/testids";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import {
  DangerButton,
  SecondaryButton,
  Toggle,
} from "../../../components/controls";
import { Icon, type IconName } from "../../../components/icons";
import { Cell } from "../../../components/rows";
import { EM_DASH } from "../../../data/format";
import { WV } from "../../../data/palette";
import {
  CONCURRENCY_MAX,
  interpreterForm,
  requiredSettingsInput,
  type ExecutionLimits,
  type InterpreterForm,
  type SavedInterpreters,
} from "../../../data/post-processing-settings";
import {
  categoryScoped,
  formatTimeout,
  groupInstances,
  inputFromInstance,
  readInstance,
  readScript,
  reorderedIds,
  triggerTitle,
  type AnsweredInstance,
  type AnsweredScript,
  type DiscoveredScript,
  type InstanceGroup,
  type ScriptInstance,
} from "../../../data/script-instances";
import {
  needsPasswordCheck,
  usePasswordCheck,
  type CheckedOutcome,
} from "../../../features/PasswordCheckDialog";
import {
  ScriptDirectoryConfirm,
  ScriptDirectoryField,
} from "../../../features/ScriptDirectory";
import {
  InterpreterField,
  useScriptRuntimes,
} from "../../../features/ScriptRuntimes";
import { useTouchLayout } from "../../../components/use-touch-layout";
import { countLabel } from "../../../i18n/labels";
import {
  PanelControls,
  SettingsBlocks,
  useDraft,
  usePanelState,
  usePanelStatus,
  type SettingsBlock,
  type SettingsTableRowModel,
} from "../framework";
import {
  ScriptInstanceEditor,
  type InstanceEditorTarget,
} from "./ScriptInstanceEditor";
import { ScriptTestDialog } from "./ScriptTestDialog";
import { jobIds } from "@/next/testids";

/**
 * Scripts: what weaver runs on a download and on the events around it.
 *
 * Configuration holds what applies to every script: the execution settings, a
 * draft behind the top bar's Save, and the scripts directory, destructive
 * enough to ask first. Jobs holds the instances, which are what runs: a
 * script wired to one trigger, with the inputs and run policy saved for it. A
 * script's header only offers a starting point for one, in its editor.
 */

/** When the instances that are not narrowed to a category run. */
type GlobalScriptsRun = "ALWAYS" | "ONLY_WITHOUT_CATEGORY_SCRIPTS";

interface PostProcessingSettings
  extends EventScriptOptions, ExecutionLimits, SavedInterpreters {
  scriptDirectory: string;
  unacceptableExtensions: string[];
  strictSecurityRefusesExecution: boolean;
  globalScriptsRun: GlobalScriptsRun;
  confineScripts: boolean;
  requireConfinement: boolean;
  confinementPaths: string[];
}

interface ExecutionForm
  extends EventScriptOptions, ExecutionLimits, InterpreterForm {
  globalScriptsRun: GlobalScriptsRun;
  confineScripts: boolean;
  requireConfinement: boolean;
  /** One folder to a line. */
  confinementPaths: string;
}

const DEFAULTS: ExecutionForm = {
  ...eventScriptDefaults,
  executionEnabled: false,
  globalScriptsRun: "ALWAYS",
  concurrency: 32,
  terminationGraceSeconds: 10,
  ...interpreterForm({}),
  confineScripts: true,
  requireConfinement: false,
  confinementPaths: "",
};

/** The folders in the form's text, one to a line. */
function folderLines(text: string): string[] {
  return text
    .split("\n")
    .map((line) => line.trim())
    .filter((line) => line !== "");
}

function errorText(error: CombinedError): string {
  return error.graphQLErrors[0]?.message ?? error.message;
}

/* ------------------------------------------------------------ configuration */

/** What applies to every script: whether and how they run, and where they are read from. */
export function ScriptConfigurationPanel() {
  const t = useTranslate();
  const [{ data, fetching }, reexecute] = useQuery<{
    postProcessingSettings: PostProcessingSettings;
  }>({
    query: POST_PROCESSING_SETTINGS_QUERY,
    requestPolicy: "cache-and-network",
  });
  const [{ data: server }] = useQuery<{
    platformNetworking: { platform: string };
  }>({ query: SERVER_PLATFORM_QUERY });
  const [saveState, saveSettings] = useMutation(
    SET_POST_PROCESSING_SETTINGS_MUTATION,
  );
  const [directoryState, saveDirectory] = useMutation(
    SET_POST_PROCESSING_SCRIPT_DIRECTORY_MUTATION,
  );

  const runtimes = useScriptRuntimes();
  const passwordCheck = usePasswordCheck();

  const [status, setStatus] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [directory, setDirectory] = useState<string | null>(null);
  const [confirmDirectory, setConfirmDirectory] = useState(false);

  const settings = data?.postProcessingSettings;

  const source = useMemo<ExecutionForm>(
    () =>
      settings
        ? {
            executionEnabled: settings.executionEnabled,
            globalScriptsRun: settings.globalScriptsRun,
            ...eventScriptOptions(settings),
            concurrency: settings.concurrency,
            terminationGraceSeconds: settings.terminationGraceSeconds,
            ...interpreterForm(settings),
            confineScripts: settings.confineScripts,
            requireConfinement: settings.requireConfinement,
            confinementPaths: settings.confinementPaths.join("\n"),
          }
        : DEFAULTS,
    [settings],
  );

  const draft = useDraft<ExecutionForm>(source, () => {
    setStatus(null);
    setError(null);
  });
  const values = draft.value ?? source;
  const patch = draft.set;

  usePanelState({
    dirty: draft.dirty,
    busy: saveState.fetching,
    status: error ?? status,
    failed: error !== null,
    revert: () => {
      setError(null);
      draft.revert();
    },
    save: () => {
      setError(null);
      void saveSettings({
        input: {
          ...eventScriptOptions(values),
          ...requiredSettingsInput(values),
          globalScriptsRun: values.globalScriptsRun,
          confineScripts: values.confineScripts,
          requireConfinement: values.requireConfinement,
          // Sent only when edited, so saving another setting never has the
          // kept folders checked again.
          ...(values.confinementPaths === source.confinementPaths
            ? {}
            : { confinementPaths: folderLines(values.confinementPaths) }),
        },
      }).then((result) => {
        if (result.error) {
          setError(errorText(result.error));
          return;
        }
        draft.markSaved();
        setStatus(t("next.settings.saved"));
        void reexecute({ requestPolicy: "network-only" });
      });
    },
  });

  const scriptDirectory = directory ?? settings?.scriptDirectory ?? "";

  const sendDirectory = async (value: string): Promise<CheckedOutcome> => {
    setError(null);
    const result = await saveDirectory({ directory: value });
    if (result.error) {
      setError(refusalMessage(t, result.error));
      return needsPasswordCheck(result.error) ? "password" : "done";
    }
    setDirectory(null);
    setStatus(t("next.postProcessing.directorySaved"));
    void reexecute({ requestPolicy: "network-only" });
    return "done";
  };

  const applyDirectory = () => {
    setConfirmDirectory(false);
    const value = scriptDirectory.trim();
    void passwordCheck.run(() => sendDirectory(value));
  };

  const blocks: SettingsBlock[] = [
    {
      kind: "section",
      id: "execution",
      title: t("next.postProcessing.execution"),
      note: settings?.strictSecurityRefusesExecution
        ? t("next.postProcessing.strictOn")
        : undefined,
      fields: [
        {
          id: "executionEnabled",
          label: t("next.postProcessing.runScripts"),
          help: t("next.postProcessing.runScriptsHelp"),
          control: {
            kind: "toggle",
            value: values.executionEnabled,
            onChange: (next) => patch({ executionEnabled: next }),
          },
        },
        {
          id: "globalScriptsRun",
          label: t("next.postProcessing.globalScriptsRun"),
          help: t("next.postProcessing.globalScriptsRunHelp"),
          control: {
            kind: "select",
            value: values.globalScriptsRun,
            className: "w-[340px] max-w-full",
            options: [
              { value: "ALWAYS", label: t("next.postProcessing.globalAlways") },
              {
                value: "ONLY_WITHOUT_CATEGORY_SCRIPTS",
                label: t("next.postProcessing.globalOnlyWithout"),
              },
            ],
            onChange: (next) =>
              patch({ globalScriptsRun: next as GlobalScriptsRun }),
          },
        },
        {
          id: "concurrency",
          label: t("next.postProcessing.concurrency"),
          help: t("next.postProcessing.concurrencyHelp"),
          control: {
            kind: "number",
            value: values.concurrency,
            min: 1,
            max: CONCURRENCY_MAX,
            onChange: (next) => patch({ concurrency: next }),
          },
        },
        {
          id: "terminationGraceSeconds",
          label: t("next.postProcessing.grace"),
          control: {
            kind: "number",
            value: values.terminationGraceSeconds,
            min: 0,
            max: 600,
            suffix: t("next.general.seconds"),
            onChange: (next) => patch({ terminationGraceSeconds: next }),
          },
        },
      ],
    },
    // Only Linux can sandbox a script.
    ...(server?.platformNetworking.platform === "linux"
      ? [
          {
            kind: "section",
            id: "sandbox",
            title: t("next.postProcessing.sandbox"),
            fields: [
              {
                id: "confineScripts",
                label: t("next.postProcessing.sandboxScripts"),
                control: {
                  kind: "toggle",
                  value: values.confineScripts,
                  // A sandbox that is off cannot be required.
                  onChange: (next) =>
                    patch(
                      next
                        ? { confineScripts: true }
                        : { confineScripts: false, requireConfinement: false },
                    ),
                },
              },
              {
                id: "requireConfinement",
                label: t("next.postProcessing.requireSandbox"),
                control: {
                  kind: "toggle",
                  value: values.requireConfinement,
                  disabled: !values.confineScripts,
                  onChange: (next) => patch({ requireConfinement: next }),
                },
              },
              {
                id: "confinementPaths",
                label: t("next.postProcessing.sandboxFolders"),
                keywords: values.confinementPaths,
                control: {
                  kind: "textarea",
                  value: values.confinementPaths,
                  disabled: !values.confineScripts,
                  rows: 3,
                  onChange: (next) => patch({ confinementPaths: next }),
                },
              },
            ],
          } satisfies SettingsBlock,
        ]
      : []),
    eventScriptSection(t, values, patch, source),
    {
      kind: "section",
      id: "interpreters",
      title: t("next.postProcessing.interpreters"),
      noteIsHelp: true,
      note: t("next.postProcessing.interpretersNote"),
      fields: [
        {
          id: "pythonInterpreter",
          label: "Python",
          keywords: values.pythonInterpreter,
          control: {
            kind: "custom",
            summary:
              values.pythonInterpreter ||
              runtimes.summary("PYTHON") ||
              "/usr/bin/python3",
            control: (
              <InterpreterField
                id="pythonInterpreter"
                label="Python"
                value={values.pythonInterpreter}
                placeholder="/usr/bin/python3"
                onChange={(next) => patch({ pythonInterpreter: next })}
                runtime="PYTHON"
                control={runtimes}
              />
            ),
          },
        },
        {
          id: "powershellInterpreter",
          label: "PowerShell",
          keywords: values.powershellInterpreter,
          control: {
            kind: "text",
            value: values.powershellInterpreter,
            placeholder: "pwsh",
            onChange: (next) => patch({ powershellInterpreter: next }),
          },
        },
        {
          id: "batchInterpreter",
          label: "Batch",
          keywords: values.batchInterpreter,
          control: {
            kind: "text",
            value: values.batchInterpreter,
            placeholder: "cmd.exe",
            onChange: (next) => patch({ batchInterpreter: next }),
          },
        },
        {
          id: "goInterpreter",
          label: "Go",
          keywords: values.goInterpreter,
          control: {
            kind: "custom",
            summary:
              values.goInterpreter ||
              runtimes.summary("GO") ||
              "/usr/local/go/bin/go",
            control: (
              <InterpreterField
                id="goInterpreter"
                label="Go"
                value={values.goInterpreter}
                placeholder="/usr/local/go/bin/go"
                onChange={(next) => patch({ goInterpreter: next })}
                runtime="GO"
                control={runtimes}
              />
            ),
          },
        },
      ],
    },
    {
      kind: "section",
      id: "directory",
      title: t("next.postProcessing.directory"),
      noteIsHelp: true,
      note: t("next.postProcessing.directoryNote"),
      fields: [
        {
          id: "scriptDirectory",
          label: t("next.postProcessing.directoryLabel"),
          help: t("next.postProcessing.directoryHelp"),
          keywords: scriptDirectory,
          control: {
            kind: "custom",
            summary: scriptDirectory,
            control: (
              <ScriptDirectoryField
                value={scriptDirectory}
                saved={settings?.scriptDirectory ?? ""}
                busy={directoryState.fetching}
                onChange={setDirectory}
                onApply={() => setConfirmDirectory(true)}
                testId={jobIds.scriptDirectory}
              />
            ),
          },
        },
      ],
    },
  ];

  return (
    <>
      <SettingsBlocks blocks={blocks} loading={fetching && !data} />

      <ScriptDirectoryConfirm
        open={confirmDirectory}
        directory={scriptDirectory}
        busy={directoryState.fetching}
        onConfirm={applyDirectory}
        onDismiss={() => setConfirmDirectory(false)}
      />
      {passwordCheck.dialog}
    </>
  );
}

/* ------------------------------------------------------------------ scripts */

interface InstancesData {
  postProcessingSettings: {
    scriptDirectory: string;
    globalScriptsRun: GlobalScriptsRun;
  };
  scriptInstances: AnsweredInstance[];
  categories: { id: number; name: string }[];
}

interface DiscoveredData {
  discoveredScripts: {
    scripts: AnsweredScript[];
    problems: { name: string; message: string }[];
  };
}

/** What a confirmation is asked for: both change what is saved in an instance for good. */
interface PendingConfirm {
  kind: "delete" | "reapply";
  instance: ScriptInstance;
}

const NO_INSTANCES: ScriptInstance[] = [];
const NO_SCRIPTS: DiscoveredScript[] = [];

/** One icon-only action at the end of a row; its title is its name. */
function RowAction({
  icon,
  title,
  disabled = false,
  onClick,
  testId,
}: {
  icon: IconName;
  title: string;
  disabled?: boolean;
  onClick: () => void;
  testId?: string;
}) {
  return (
    <SecondaryButton
      className="h-7 px-2"
      title={title}
      disabled={disabled}
      onClick={onClick}
      testId={testId}
    >
      <Icon name={icon} size={13} />
    </SecondaryButton>
  );
}

/**
 * The instances that run, by what starts them. The scripts themselves are not
 * listed here: one is chosen in the editor of a new instance.
 */
export function ScriptListPanel() {
  const t = useTranslate();
  const touch = useTouchLayout();
  const [{ data, fetching, error: instancesError }, reloadInstances] =
    useQuery<InstancesData>({
      query: SCRIPT_INSTANCES_QUERY,
      requestPolicy: "cache-and-network",
    });
  const [{ data: discovered, error: scriptsError }, reloadScripts] =
    useQuery<DiscoveredData>({
      query: DISCOVERED_SCRIPTS_QUERY,
      requestPolicy: "cache-and-network",
    });
  const [, updateInstance] = useMutation(UPDATE_SCRIPT_INSTANCE_MUTATION);
  const [, deleteInstance] = useMutation(DELETE_SCRIPT_INSTANCE_MUTATION);
  const [, reorderInstances] = useMutation<{
    reorderScriptInstances: AnsweredInstance[];
  }>(REORDER_SCRIPT_INSTANCES_MUTATION);
  const [, setUpFromHeader] = useMutation<{
    setUpScriptFromHeader: AnsweredInstance[];
  }>(SET_UP_SCRIPT_FROM_HEADER_MUTATION);
  const [, reapplyHeader] = useMutation(REAPPLY_SCRIPT_HEADER_MUTATION);

  const [status, setStatus] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [working, setWorking] = useState(false);
  const [editor, setEditor] = useState<{
    key: number;
    target: InstanceEditorTarget;
  } | null>(null);
  const [confirm, setConfirm] = useState<PendingConfirm | null>(null);
  const [confirmError, setConfirmError] = useState<string | null>(null);
  const [confirmBusy, setConfirmBusy] = useState(false);
  const [testing, setTesting] = useState<ScriptInstance | null>(null);
  // The order the daemon answered a reorder with stands in until the list is
  // read again, so a second move builds on the first rather than on the order
  // last fetched.
  const [reordered, setReordered] = useState<{
    base: ScriptInstance[] | undefined;
    value: ScriptInstance[];
  } | null>(null);

  const fetched = useMemo(
    () => data?.scriptInstances.map(readInstance),
    [data?.scriptInstances],
  );
  // The list as last read, for an answer that lands after a newer read than the one it was asked under.
  const fetchedRef = useRef(fetched);
  useLayoutEffect(() => {
    fetchedRef.current = fetched;
  }, [fetched]);
  const instances =
    reordered && reordered.base === fetched
      ? reordered.value
      : (fetched ?? NO_INSTANCES);
  const scripts = useMemo(
    () => discovered?.discoveredScripts.scripts.map(readScript) ?? NO_SCRIPTS,
    [discovered?.discoveredScripts.scripts],
  );
  const problems = discovered?.discoveredScripts.problems ?? [];
  const categories = useMemo(
    () =>
      (data?.categories ?? [])
        .map((category) => category.name)
        .sort((left, right) => left.localeCompare(right)),
    [data?.categories],
  );
  const groups = useMemo(() => groupInstances(instances), [instances]);

  const queryError = instancesError ?? scriptsError;
  const shownError = error ?? (queryError ? errorText(queryError) : null);
  usePanelStatus(shownError ?? status, shownError !== null);

  const refetchInstances = () =>
    void reloadInstances({ requestPolicy: "network-only" });

  const openEditor = (target: InstanceEditorTarget) => {
    setError(null);
    setStatus(null);
    setEditor((current) => ({ key: (current?.key ?? 0) + 1, target }));
  };

  const toggle = async (instance: ScriptInstance, enabled: boolean) => {
    setStatus(null);
    const result = await updateInstance({
      id: instance.id,
      input: inputFromInstance(instance, { enabled }),
    });
    setError(result.error ? errorText(result.error) : null);
    refetchInstances();
  };

  const move = async (instance: ScriptInstance, direction: -1 | 1) => {
    const order = reorderedIds(instances, instance.id, direction);
    if (!order) {
      return;
    }
    setWorking(true);
    setStatus(null);
    const result = await reorderInstances(order);
    setWorking(false);
    if (result.error) {
      setError(errorText(result.error));
    } else {
      setError(null);
      if (result.data) {
        setReordered({
          base: fetchedRef.current,
          value: result.data.reorderScriptInstances.map(readInstance),
        });
      }
    }
    refetchInstances();
  };

  /** Resolves to what went wrong, or null once the instances exist. */
  const setUp = async (script: DiscoveredScript): Promise<string | null> => {
    setWorking(true);
    setStatus(null);
    setError(null);
    const result = await setUpFromHeader({ script: script.name });
    setWorking(false);
    if (result.error) {
      return errorText(result.error);
    }
    setStatus(
      countLabel(
        t,
        "next.postProcessing.setUpDone",
        result.data?.setUpScriptFromHeader.length ?? 0,
        {
          name: script.displayName,
        },
      ),
    );
    refetchInstances();
    return null;
  };

  const ask = (pending: PendingConfirm) => {
    setConfirmError(null);
    setConfirm(pending);
  };

  const confirmed = async () => {
    if (!confirm) {
      return;
    }
    setConfirmBusy(true);
    const result =
      confirm.kind === "delete"
        ? await deleteInstance({ id: confirm.instance.id })
        : await reapplyHeader({ id: confirm.instance.id });
    setConfirmBusy(false);
    if (result.error) {
      setConfirmError(errorText(result.error));
      return;
    }
    setError(null);
    setStatus(
      t(
        confirm.kind === "delete"
          ? "next.postProcessing.instanceDeleted"
          : "next.postProcessing.reapplied",
        {
          name: confirm.instance.name,
        },
      ),
    );
    setConfirm(null);
    setEditor(null);
    refetchInstances();
  };

  // A control inside a row acts for itself; the row under it must not open as well.
  const own = {
    onClick: (event: MouseEvent) => event.stopPropagation(),
  };

  const instanceRow = (
    group: InstanceGroup,
    instance: ScriptInstance,
    index: number,
  ): SettingsTableRowModel => {
    const scoped = categoryScoped(instance.trigger);
    const everyCategory = t("next.postProcessing.everyCategory");
    const categoryText = instance.categories.join(", ");
    return {
      id: `i:${instance.id}`,
      searchText: `${instance.name} ${instance.script} ${categoryText} ${instance.scriptProblem ?? ""}`,
      touch: {
        name: instance.name,
        lines: [
          <span key="script" className="text-wv-secondary">
            {instance.script}
          </span>,
          [
            ...(scoped ? [categoryText || everyCategory] : []),
            t(
              instance.blocking
                ? "next.postProcessing.blocking"
                : "next.postProcessing.fireAndForget",
            ),
          ].join(" · "),
          ...(instance.scriptProblem
            ? [
                <span key="problem" className="text-wv-error-text">
                  {instance.scriptProblem}
                </span>,
              ]
            : []),
          ...(instance.headerDrift
            ? [
                <span key="drift" className="text-wv-warn">
                  {t("next.postProcessing.headerDrift")}
                </span>,
              ]
            : []),
        ],
        end: (
          <Toggle
            size="table"
            testId={settingsIds.ppJobEnabled}
            checked={instance.enabled}
            label={t("next.postProcessing.enabledFor", { name: instance.name })}
            onChange={(next) => void toggle(instance, next)}
          />
        ),
        actions: (
          <>
            {instance.headerDrift ? (
              <SecondaryButton
                icon="reset"
                testId={settingsIds.ppJobReapply}
                onClick={() => ask({ kind: "reapply", instance })}
              >
                {t("next.postProcessing.reapply")}
              </SecondaryButton>
            ) : null}
            <SecondaryButton
              icon="moveUp"
              testId={settingsIds.ppJobMoveUp}
              disabled={working || index === 0}
              onClick={() => void move(instance, -1)}
            >
              {t("next.postProcessing.moveUp")}
            </SecondaryButton>
            <SecondaryButton
              icon="moveDown"
              testId={settingsIds.ppJobMoveDown}
              disabled={working || index === group.instances.length - 1}
              onClick={() => void move(instance, 1)}
            >
              {t("next.postProcessing.moveDown")}
            </SecondaryButton>
            <SecondaryButton
              icon="test"
              testId={settingsIds.ppJobTest}
              onClick={() => {
                setError(null);
                setStatus(null);
                setTesting(instance);
              }}
            >
              {t("next.postProcessing.test")}
            </SecondaryButton>
            <DangerButton
              icon="remove"
              testId={settingsIds.ppJobDelete}
              onClick={() => ask({ kind: "delete", instance })}
            >
              {t("action.delete")}
            </DangerButton>
          </>
        ),
      },
      cells: [
        <div key="name" className="flex min-w-0 flex-col gap-1">
          <span className="flex min-w-0 items-center gap-[10px]">
            <Square
              color={
                instance.scriptProblem
                  ? WV.error
                  : instance.enabled
                    ? WV.accent
                    : WV.inert
              }
            />
            <span
              className="min-w-0 truncate text-[13px]"
              title={instance.name}
            >
              {instance.name}
            </span>
          </span>
          {instance.scriptProblem ? (
            <span className="pl-[17px] text-[11.5px] leading-[1.4] text-wv-error-text">
              {instance.scriptProblem}
            </span>
          ) : null}
          {instance.headerDrift ? (
            <span className="pl-[17px] text-[11.5px] leading-[1.4] text-wv-warn">
              {t("next.postProcessing.headerDrift")}
            </span>
          ) : null}
        </div>,
        <Cell
          key="script"
          mono
          className="text-wv-secondary"
          title={instance.script}
        >
          {instance.script}
        </Cell>,
        scoped ? (
          <Cell
            key="categories"
            className={
              instance.categories.length > 0
                ? "text-[12.5px] text-wv-secondary"
                : "text-[12.5px] text-wv-muted"
            }
            title={categoryText || everyCategory}
          >
            {categoryText || everyCategory}
          </Cell>
        ) : (
          <Cell key="categories" mono className="text-wv-faint">
            {EM_DASH}
          </Cell>
        ),
        <Cell key="runMode" className="text-[12.5px] text-wv-secondary">
          {t(
            instance.blocking
              ? "next.postProcessing.blocking"
              : "next.postProcessing.fireAndForget",
          )}
        </Cell>,
        <Cell key="timeout" mono className="text-wv-muted">
          {instance.timeoutSeconds === null
            ? t("next.postProcessing.timeoutDefault")
            : formatTimeout(instance.timeoutSeconds)}
        </Cell>,
        <span key="enabled" {...own}>
          <Toggle
            size="table"
            testId={settingsIds.ppJobEnabled}
            checked={instance.enabled}
            label={t("next.postProcessing.enabledFor", { name: instance.name })}
            onChange={(next) => void toggle(instance, next)}
          />
        </span>,
        <span
          key="actions"
          className="ml-auto flex items-center gap-1"
          {...own}
        >
          {instance.headerDrift ? (
            <RowAction
              icon="reset"
              title={t("next.postProcessing.reapply")}
              testId={settingsIds.ppJobReapply}
              onClick={() => ask({ kind: "reapply", instance })}
            />
          ) : null}
          <RowAction
            icon="moveUp"
            title={t("next.postProcessing.moveUp")}
            testId={settingsIds.ppJobMoveUp}
            disabled={working || index === 0}
            onClick={() => void move(instance, -1)}
          />
          <RowAction
            icon="moveDown"
            title={t("next.postProcessing.moveDown")}
            testId={settingsIds.ppJobMoveDown}
            disabled={working || index === group.instances.length - 1}
            onClick={() => void move(instance, 1)}
          />
          <RowAction
            icon="test"
            title={t("next.postProcessing.test")}
            testId={settingsIds.ppJobTest}
            onClick={() => {
              setError(null);
              setStatus(null);
              setTesting(instance);
            }}
          />
          <RowAction
            icon="remove"
            title={t("action.delete")}
            testId={settingsIds.ppJobDelete}
            onClick={() => ask({ kind: "delete", instance })}
          />
        </span>,
      ],
    };
  };

  // The feed group's note explains, so the touch layout leaves it out.
  const groupNote = (group: InstanceGroup): string | undefined =>
    group.trigger === "FEED" && !touch
      ? t("next.postProcessing.feedGroupNote")
      : undefined;

  const blocks: SettingsBlock[] = [
    {
      kind: "table",
      id: "instances",
      title: t("next.postProcessing.instances"),
      touchCards: true,
      noteIsHelp: true,
      // Which of the two holds is a setting, so the note says the one in force.
      note: t(
        data?.postProcessingSettings.globalScriptsRun ===
          "ONLY_WITHOUT_CATEGORY_SCRIPTS"
          ? "next.postProcessing.instancesNoteOnlyWithout"
          : "next.postProcessing.instancesNote",
      ),
      columns:
        "minmax(150px, 1.3fr) minmax(100px, 1fr) minmax(84px, 0.9fr) 136px 76px 72px 172px",
      columnsSm:
        "minmax(0, 1.3fr) minmax(0, 1fr) minmax(0, 0.9fr) 96px 64px 48px 172px",
      headers: [
        t("next.postProcessing.instanceName"),
        t("next.postProcessing.script"),
        t("next.postProcessing.categories"),
        t("next.postProcessing.runMode"),
        t("next.postProcessing.timeout"),
        t("next.postProcessing.enabled"),
        "",
      ],
      empty: t("next.postProcessing.noInstances"),
      add: {
        label: t("next.postProcessing.createInstance"),
        onClick: () => openEditor({ mode: "new" }),
      },
      onRowClick: (id) => {
        const instance = instances.find((entry) => `i:${entry.id}` === id);
        if (instance) {
          openEditor({ mode: "edit", instance });
        }
      },
      rows: [],
      groups: groups.map((group) => ({
        id: group.id,
        title: triggerTitle(t, group.trigger, group.queueEvent),
        note: groupNote(group),
        rows: group.instances.map((instance, index) =>
          instanceRow(group, instance, index),
        ),
      })),
    },
  ];

  const confirmBody = (text: string) => (
    <>
      {text}
      {confirmError ? (
        <span
          role="alert"
          className="mt-3 block text-[12.5px] text-wv-error-text"
        >
          {confirmError}
        </span>
      ) : null}
    </>
  );

  return (
    <>
      <PanelControls>
        <SecondaryButton
          icon="refresh"
          onClick={() => {
            refetchInstances();
            void reloadScripts({ requestPolicy: "network-only" });
          }}
        >
          {t("action.refresh")}
        </SecondaryButton>
      </PanelControls>

      <SettingsBlocks blocks={blocks} loading={fetching && !data} />

      {editor ? (
        <ScriptInstanceEditor
          key={editor.key}
          target={editor.target}
          scripts={scripts}
          problems={problems}
          instances={instances}
          categories={categories}
          onSaved={(saved, problem) => {
            setEditor(null);
            setError(problem ?? null);
            setStatus(saved);
            refetchInstances();
          }}
          onDismiss={() => setEditor(null)}
          onDelete={(instance) => ask({ kind: "delete", instance })}
          onReapply={(instance) => ask({ kind: "reapply", instance })}
          onSetUp={async (script) => {
            const problem = await setUp(script);
            if (problem === null) {
              setEditor(null);
            }
            return problem;
          }}
        />
      ) : null}

      <ConfirmDialog
        testId={testIds.dialog("pp-job-delete")}
        open={confirm?.kind === "delete"}
        title={t("next.postProcessing.deleteTitle")}
        note={confirm?.instance.name}
        busy={confirmBusy}
        confirmLabel={t("action.delete")}
        body={confirmBody(t("next.postProcessing.deleteBody"))}
        onConfirm={() => void confirmed()}
        onDismiss={() => setConfirm(null)}
      />
      <ConfirmDialog
        testId={testIds.dialog("pp-job-reapply")}
        open={confirm?.kind === "reapply"}
        title={t("next.postProcessing.reapply")}
        note={confirm?.instance.name}
        busy={confirmBusy}
        destructive={false}
        confirmLabel={t("next.postProcessing.reapply")}
        body={confirmBody(t("next.postProcessing.reapplyBody"))}
        onConfirm={() => void confirmed()}
        onDismiss={() => setConfirm(null)}
      />

      {testing ? (
        <ScriptTestDialog
          key={testing.id}
          instance={testing}
          onClose={() => setTesting(null)}
        />
      ) : null}
    </>
  );
}
