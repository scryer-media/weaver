// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useEffectEvent, useMemo, useRef, useState } from "react";
import { useClient, useMutation, useQuery } from "urql";
import {
  ACCESS_POLICY_QUERY,
  API_KEYS_QUERY,
  CHANGE_PASSWORD_MUTATION,
  CREATE_API_KEY_MUTATION,
  DELETE_API_KEY_MUTATION,
  DISABLE_LOGIN_MUTATION,
  ENABLE_LOGIN_MUTATION,
  HTTP_BIND_ADDRESS_QUERY,
  LOGIN_STATUS_QUERY,
  MCP_SERVER_QUERY,
  NETWORK_ACCESS_QUERY,
  PREVIEW_NETWORK_ACCESS_QUERY,
  SET_ACCESS_POLICY_MUTATION,
  SET_HTTP_BIND_ADDRESS_MUTATION,
  SET_MCP_ENABLED_MUTATION,
  UPDATE_NETWORK_ACCESS_MUTATION,
} from "@/graphql/queries";
import { authHeaders } from "@/graphql/client";
import { useTranslate } from "@/lib/context/translate-context";
import { noteLoginEnabled, useDeviceSession } from "@/lib/login-required";
import { signInActions } from "@/lib/sign-in-actions";
import {
  type ApiKeyScope,
  mintsOnArrival,
  takeApiKeyLink,
} from "@/lib/api-key-link";
import { copyText } from "@/lib/clipboard";
import type { AccessMode, PolicyMode } from "@/lib/setup-flow";
import { Square } from "../../../components/chrome";
import { TouchFact } from "../../../components/cards";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import { Dialog } from "../../../components/Dialog";
import { Icon } from "../../../components/icons";
import { RecordEditor } from "../../../components/RecordEditor";
import {
  DangerButton,
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "../../../components/controls";
import { Cell } from "../../../components/rows";
import { onTv } from "../../../components/tv-frame";
import { settingsIds, testIds } from "../../../testids";
import { WV } from "../../../data/palette";
import { formatDate } from "../../../data/format";
import {
  needsPasswordCheck,
  usePasswordCheck,
  type CheckedOutcome,
} from "../../../features/PasswordCheckDialog";
import {
  choiceControl,
  SettingsBlocks,
  usePanelState,
  type FieldSpec,
  type SettingsBlock,
} from "../framework";
import { useConnectedApps } from "./useConnectedApps";
import { useOneTimeCodes } from "./useOneTimeCodes";
import { usePasskeys } from "./usePasskeys";
import { useSingleSignOn } from "./useSingleSignOn";

/**
 * Security: who may reach this weaver, and with what.
 *
 * Weaver runs one of two access models. An install that requires sign-in
 * limits which networks may keep a remembered session and which proxies it
 * believes; an install on the older model picks a browser access policy and
 * may run without a login. Either way the stored settings are one draft behind
 * the top bar's Save. Everything else here is an action rather than a setting,
 * so it lives behind its own button, and a key can only be read once.
 *
 * On the sign-in model the server refuses security changes until the password
 * has been checked recently; every change runs through the password check,
 * which asks only when the server refuses.
 */

interface LoginStatus {
  enabled: boolean;
  username: string | null;
}

interface BindAddressStatus {
  address: string;
  storedAddress: string | null;
  source: "ENVIRONMENT" | "SETTING" | "DEFAULT";
  editable: boolean;
  exposedWithoutLogin: boolean;
  restartRequired: boolean;
  bindFallback: string | null;
}

interface AccessPolicyStatus {
  mode: PolicyMode | null;
  trustedNetworks: string[];
  editable: boolean;
  envPinned: boolean;
}

/** The MCP endpoint's switch; `editable` is false while WEAVER_MCP_ENABLED forces it. */
interface McpServerStatus {
  enabled: boolean;
  storedEnabled: boolean;
  editable: boolean;
}

interface NetworkAccessStatus {
  authenticatedAccess: boolean;
  trustedNetworks: string[];
  trustedProxies: string[];
  editable: boolean;
  envPinned: boolean;
  proxiesEditable: boolean;
  proxiesEnvPinned: boolean;
  rememberedPolicyValid: boolean;
  currentClient: {
    available: boolean;
    peer: string | null;
    resolvedClient: string | null;
    forwardingHeadersIgnored: boolean;
  };
  bindAddress: BindAddressStatus;
}

interface NetworkAccessPreview {
  trustedNetworks: string[];
  trustedProxies: string[];
  restartRequired: boolean;
  currentClientAllowed: boolean | null;
}

interface NetworkAccessInput {
  trustedNetworks: string[];
  trustedProxies: string[];
  bindAddress?: string;
}

interface ApiKey {
  id: number;
  name: string;
  scope: ApiKeyScope;
  createdAt: number;
  lastUsedAt: number | null;
}

/** Labels are translation keys, resolved when the panel renders. */
/** The mode the operator chose; null where the environment or an unknown word sets it. */
function chosenMode(policy: AccessPolicyStatus | undefined): AccessMode | null {
  const mode = policy?.mode ?? null;
  return mode === "ENVIRONMENT_PINNED" ? null : mode;
}

const ACCESS_MODES: { value: AccessMode; label: string }[] = [
  { value: "LOGIN_REQUIRED", label: "next.security.mode.required" },
  { value: "LOGIN_EXCEPT_LOCAL", label: "next.security.mode.exceptTrusted" },
  { value: "NO_LOGIN", label: "next.security.mode.noLogin" },
];

const KEY_SCOPES: { value: ApiKeyScope; label: string }[] = [
  { value: "READ", label: "next.security.scope.read" },
  { value: "CONTROL", label: "next.security.scope.control" },
  { value: "ADMIN", label: "next.security.scope.admin" },
];

function cleanMessage(message: string): string {
  return message.replace(/^\[GraphQL\]\s*/, "");
}

/** The entries of a one-per-line list, blank lines dropped. */
function lines(text: string): string[] {
  return text
    .split("\n")
    .map((line) => line.trim())
    .filter((line) => line.length > 0);
}

export function SecurityPanel() {
  const [{ data, error }, refetchNetwork] = useQuery<{
    networkAccess: NetworkAccessStatus;
  }>({
    query: NETWORK_ACCESS_QUERY,
    requestPolicy: "network-only",
  });
  if (error) {
    return (
      <p role="alert" className="p-6 text-wv-error-text">
        {cleanMessage(error.message)}
      </p>
    );
  }
  if (!data) return null;
  return (
    <SecurityPanelBody
      network={data.networkAccess}
      refetchNetwork={() => refetchNetwork({ requestPolicy: "network-only" })}
    />
  );
}

/**
 * Ends every session, this browser's too: "password" when the server wants a
 * recent password check first. Outside the panel, so the panel itself compiles.
 */
async function signOutEverywhere(): Promise<
  "signedOut" | "password" | "failed"
> {
  try {
    const response = await fetch(
      new URL("api/auth/signout-all", document.baseURI),
      {
        method: "POST",
        headers: { "Content-Type": "application/json", ...authHeaders() },
        credentials: "include",
      },
    );
    if (response.status === 428) return "password";
    return response.ok ? "signedOut" : "failed";
  } catch {
    return "failed";
  }
}

function SecurityPanelBody({
  network,
  refetchNetwork,
}: {
  network: NetworkAccessStatus;
  refetchNetwork: () => void;
}) {
  const t = useTranslate();
  const client = useClient();
  const authenticated = network.authenticatedAccess;
  const deviceSession = useDeviceSession();
  const passwordCheck = usePasswordCheck();
  const singleSignOn = useSingleSignOn(passwordCheck.run);
  const connectedApps = useConnectedApps(passwordCheck.run);
  const oneTimeCodes = useOneTimeCodes(passwordCheck.run);
  const passkeys = usePasskeys(passwordCheck.run);

  const [{ data: loginData, fetching: loginFetching }, refetchLogin] =
    useQuery<{ adminLoginStatus: LoginStatus }>({
      query: LOGIN_STATUS_QUERY,
      requestPolicy: "network-only",
    });
  // The sign-in model reports its listener with the rest of its network state.
  const [{ data: bindData, fetching: bindFetching }, refetchBind] = useQuery<{
    httpBindAddress: BindAddressStatus;
  }>({
    query: HTTP_BIND_ADDRESS_QUERY,
    requestPolicy: "network-only",
    pause: authenticated,
  });
  const [{ data: policyData, fetching: policyFetching }, refetchPolicy] =
    useQuery<{ accessPolicy: AccessPolicyStatus }>({
      query: ACCESS_POLICY_QUERY,
      requestPolicy: "network-only",
      pause: authenticated,
    });
  const [{ data: keysData, fetching: keysFetching }, refetchKeys] = useQuery<{
    apiKeys: ApiKey[];
  }>({
    query: API_KEYS_QUERY,
  });
  const [{ data: mcpData }] = useQuery<{ mcpServer: McpServerStatus }>({
    query: MCP_SERVER_QUERY,
    requestPolicy: "network-only",
  });

  const [, setBindAddress] = useMutation(SET_HTTP_BIND_ADDRESS_MUTATION);
  const [, setAccessPolicy] = useMutation(SET_ACCESS_POLICY_MUTATION);
  const [, updateNetworkAccess] = useMutation(UPDATE_NETWORK_ACCESS_MUTATION);
  const [, enableLogin] = useMutation(ENABLE_LOGIN_MUTATION);
  const [, disableLogin] = useMutation(DISABLE_LOGIN_MUTATION);
  const [, changePassword] = useMutation(CHANGE_PASSWORD_MUTATION);
  const [, createApiKey] = useMutation(CREATE_API_KEY_MUTATION);
  const [, deleteApiKey] = useMutation(DELETE_API_KEY_MUTATION);
  const [, setMcpEnabled] = useMutation<{ setMcpEnabled: McpServerStatus }>(
    SET_MCP_ENABLED_MUTATION,
  );

  const login = loginData?.adminLoginStatus;
  const loginEnabled = login?.enabled;

  // The shell's sign-out button follows the login this panel turns on and off.
  useEffect(() => {
    if (loginEnabled !== undefined) {
      noteLoginEnabled(loginEnabled);
    }
  }, [loginEnabled]);
  const bind = authenticated ? network.bindAddress : bindData?.httpBindAddress;
  const policy = policyData?.accessPolicy;
  const keys = keysData?.apiKeys ?? [];

  const [address, setAddress] = useState("");
  const [mode, setMode] = useState<AccessMode | null>(null);
  const [networks, setNetworks] = useState("");
  const [proxies, setProxies] = useState("");
  const [dirty, setDirty] = useState(false);
  // The switch's draft; null while it matches what is stored. The status a
  // save returns replaces the one the page loaded, so nothing is fetched twice.
  const [mcpDraft, setMcpDraft] = useState<boolean | null>(null);
  const [mcpSaved, setMcpSaved] = useState<McpServerStatus | null>(null);
  const [busy, setBusy] = useState(false);
  const [status, setStatus] = useState<string | null>(null);
  const [failed, setFailed] = useState(false);

  const storedNetworks = useMemo(
    () =>
      (authenticated
        ? network.trustedNetworks
        : (policy?.trustedNetworks ?? [])
      ).join("\n"),
    [authenticated, network.trustedNetworks, policy],
  );
  const storedProxies = useMemo(
    () => network.trustedProxies.join("\n"),
    [network.trustedProxies],
  );

  // The address draft mirrors the STORED value only: an empty box means "not
  // configured", and re-proposing the running address would let Save quietly
  // undo a deliberate clear.
  useEffect(() => {
    if (!dirty && bind) {
      setAddress(bind.storedAddress ?? "");
    }
  }, [bind, dirty]);

  useEffect(() => {
    if (dirty) {
      return;
    }
    setNetworks(storedNetworks);
    setProxies(storedProxies);
    if (policy) {
      setMode(chosenMode(policy));
    }
  }, [dirty, policy, storedNetworks, storedProxies]);

  const edit = (apply: () => void) => {
    apply();
    setDirty(true);
    setStatus(null);
    setFailed(false);
  };

  const mcp = mcpSaved ?? mcpData?.mcpServer;
  const mcpChanged =
    Boolean(mcp?.editable) &&
    mcpDraft !== null &&
    mcpDraft !== mcp?.storedEnabled;

  const editMcp = (next: boolean) => {
    setMcpDraft(next);
    setStatus(null);
    setFailed(false);
  };

  // Saves the switch when it changed: "skipped" when it did not.
  const saveMcp = async (): Promise<
    "saved" | "skipped" | "password" | "failed"
  > => {
    if (!mcpChanged || mcpDraft === null) return "skipped";
    const result = await setMcpEnabled({ enabled: mcpDraft });
    if (needsPasswordCheck(result.error)) return "password";
    if (result.error || !result.data) {
      fail(cleanMessage(result.error?.message ?? ""));
      return "failed";
    }
    setMcpSaved(result.data.setMcpEnabled);
    setMcpDraft(null);
    return "saved";
  };

  const saveMcpOnly = async (): Promise<CheckedOutcome> => {
    setBusy(true);
    setFailed(false);
    const outcome = await saveMcp();
    if (outcome === "password") {
      setBusy(false);
      return "password";
    }
    if (outcome !== "failed") {
      setBusy(false);
      setStatus(t("next.settings.saved"));
    }
    return "done";
  };

  const revert = () => {
    setMcpDraft(null);
    setAddress(bind?.storedAddress ?? "");
    setMode(chosenMode(policy));
    setNetworks(storedNetworks);
    setProxies(storedProxies);
    setDirty(false);
    setStatus(null);
    setFailed(false);
  };

  const fail = (message: string) => {
    setStatus(message);
    setFailed(true);
    setBusy(false);
  };

  /* -------------------------------------------- sign-in model: network */

  const networkInput = (): NetworkAccessInput => {
    // Both lists always go together: that is what repairs an invalid stored policy.
    const input: NetworkAccessInput = {
      trustedNetworks: lines(networks),
      trustedProxies: lines(proxies),
    };
    return bind?.editable &&
      address.trim() !== (bind.storedAddress ?? "").trim()
      ? { ...input, bindAddress: address.trim() }
      : input;
  };

  // A draft is checked as it is typed, so a malformed entry or a change that
  // would drop this browser's remembered session shows before Save.
  const [preview, setPreview] = useState<NetworkAccessPreview | null>(null);
  const [previewError, setPreviewError] = useState<string | null>(null);
  const draftKey =
    authenticated && dirty ? JSON.stringify(networkInput()) : null;
  useEffect(() => {
    setPreview(null);
    setPreviewError(null);
    if (draftKey === null) {
      return;
    }
    let cancelled = false;
    const timer = window.setTimeout(() => {
      void client
        .query<{ previewNetworkAccess: NetworkAccessPreview }>(
          PREVIEW_NETWORK_ACCESS_QUERY,
          {
            input: JSON.parse(draftKey) as NetworkAccessInput,
          },
          { requestPolicy: "network-only" },
        )
        .toPromise()
        .then((result) => {
          if (cancelled) return;
          if (result.error) {
            setPreviewError(cleanMessage(result.error.message));
          } else {
            setPreview(result.data?.previewNetworkAccess ?? null);
          }
        });
    }, 350);
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, [client, draftKey]);

  const [lockoutOpen, setLockoutOpen] = useState(false);

  const commitNetwork = async (): Promise<"done" | "password"> => {
    setBusy(true);
    setFailed(false);
    const mcpOutcome = await saveMcp();
    if (mcpOutcome === "password") {
      setBusy(false);
      return "password";
    }
    if (mcpOutcome === "failed") {
      return "done";
    }
    const result = await updateNetworkAccess({ input: networkInput() });
    if (needsPasswordCheck(result.error)) {
      setBusy(false);
      return "password";
    }
    if (result.error) {
      fail(cleanMessage(result.error.message));
      return "done";
    }
    setBusy(false);
    setDirty(false);
    setStatus(t("next.security.networkSaved"));
    refetchNetwork();
    return "done";
  };

  const saveNetwork = async () => {
    setBusy(true);
    setFailed(false);
    const result = await client
      .query<{ previewNetworkAccess: NetworkAccessPreview }>(
        PREVIEW_NETWORK_ACCESS_QUERY,
        {
          input: networkInput(),
        },
        { requestPolicy: "network-only" },
      )
      .toPromise();
    if (result.error) {
      fail(cleanMessage(result.error.message));
      return;
    }
    setBusy(false);
    if (result.data?.previewNetworkAccess.currentClientAllowed === false) {
      setLockoutOpen(true);
      return;
    }
    await passwordCheck.run(commitNetwork);
  };

  /* ----------------------------------------- older model: bind + policy */

  const saveLegacy = async (): Promise<"done" | "password"> => {
    setBusy(true);
    setFailed(false);
    const messages: string[] = [];
    const mcpOutcome = await saveMcp();
    if (mcpOutcome === "password") {
      setBusy(false);
      return "password";
    }
    if (mcpOutcome === "failed") {
      return "done";
    }
    if (bind?.editable && address.trim() !== (bind.storedAddress ?? "")) {
      const result = await setBindAddress({ address: address.trim() });
      if (needsPasswordCheck(result.error)) {
        setBusy(false);
        return "password";
      }
      if (result.error) {
        fail(cleanMessage(result.error.message));
        return "done";
      }
      messages.push(
        address.trim()
          ? t("next.security.listenSaved")
          : t("next.security.listenCleared"),
      );
      void refetchBind({ requestPolicy: "network-only" });
    }
    if (
      policy &&
      !policy.envPinned &&
      (mode !== chosenMode(policy) || networks !== storedNetworks)
    ) {
      const result = await setAccessPolicy({
        mode,
        trustedNetworks:
          mode === "LOGIN_EXCEPT_LOCAL" ? lines(networks) : undefined,
      });
      if (needsPasswordCheck(result.error)) {
        setBusy(false);
        return "password";
      }
      if (result.error) {
        fail(cleanMessage(result.error.message));
        return "done";
      }
      messages.push(t("next.security.policyApplied"));
      void refetchPolicy({ requestPolicy: "network-only" });
    }
    setBusy(false);
    setDirty(false);
    setStatus(messages.join(" · ") || t("next.settings.saved"));
    return "done";
  };

  usePanelState({
    dirty: dirty || mcpChanged,
    busy,
    status,
    failed,
    revert,
    save: () => {
      if (!authenticated) {
        void passwordCheck.run(saveLegacy);
      } else if (dirty) {
        void saveNetwork();
      } else {
        void passwordCheck.run(saveMcpOnly);
      }
    },
  });

  /* ------------------------------------------------------------- dialogs */

  const [enableOpen, setEnableOpen] = useState(false);
  const [enableForm, setEnableForm] = useState({
    username: "",
    password: "",
    confirm: "",
  });
  const [enableError, setEnableError] = useState<string | null>(null);

  const [passwordOpen, setPasswordOpen] = useState(false);
  const [passwordForm, setPasswordForm] = useState({
    current: "",
    next: "",
    confirm: "",
  });
  const [passwordError, setPasswordError] = useState<string | null>(null);

  const [disableOpen, setDisableOpen] = useState(false);
  const [signOutAllOpen, setSignOutAllOpen] = useState(false);
  const [signOutAllError, setSignOutAllError] = useState<string | null>(null);

  const [keyOpen, setKeyOpen] = useState(false);
  const [keyForm, setKeyForm] = useState<{
    name: string;
    scope: ApiKeyScope;
  }>({ name: "", scope: "CONTROL" });
  const [keyError, setKeyError] = useState<string | null>(null);
  const [createdKey, setCreatedKey] = useState<{
    name: string;
    scope: ApiKeyScope;
    rawKey: string;
  } | null>(null);
  const [copied, setCopied] = useState<"idle" | "copied" | "failed">("idle");
  const [removeKey, setRemoveKey] = useState<ApiKey | null>(null);
  const keyFieldRef = useRef<HTMLInputElement | null>(null);

  // A key can be read once, so the dialog opens with it selected: copying it is
  // the next keystroke, whether the dialog came from the form or a deep link.
  useEffect(() => {
    if (!createdKey) return;
    const frame = window.requestAnimationFrame(() => {
      keyFieldRef.current?.focus();
      keyFieldRef.current?.select();
    });
    return () => window.cancelAnimationFrame(frame);
  }, [createdKey]);

  // The key is selected either way: a copy the browser refuses leaves the
  // user's own copy keystroke as the next thing to do.
  const copyCreatedKey = async () => {
    if (!createdKey) return;
    const taken = await copyText(createdKey.rawKey);
    setCopied(taken ? "copied" : "failed");
    keyFieldRef.current?.focus();
    keyFieldRef.current?.select();
  };
  const copyLabel =
    copied === "copied"
      ? t("next.security.copied")
      : copied === "failed"
        ? t("next.security.copyFailed")
        : t("next.security.copyKey");

  const submitEnable = async (): Promise<"done" | "password"> => {
    if (enableForm.password !== enableForm.confirm) {
      setEnableError(t("next.security.passwordsMismatch"));
      return "done";
    }
    if (!enableForm.username.trim() || !enableForm.password) {
      setEnableError(t("next.security.credentialsRequired"));
      return "done";
    }
    setBusy(true);
    const result = await enableLogin({
      username: enableForm.username.trim(),
      password: enableForm.password,
    });
    setBusy(false);
    if (needsPasswordCheck(result.error)) return "password";
    if (result.error) {
      setEnableError(cleanMessage(result.error.message));
      return "done";
    }
    setEnableOpen(false);
    setEnableForm({ username: "", password: "", confirm: "" });
    void refetchLogin({ requestPolicy: "network-only" });
    return "done";
  };

  const submitPassword = async (): Promise<"done" | "password"> => {
    if (passwordForm.next !== passwordForm.confirm) {
      setPasswordError(t("next.security.passwordsMismatch"));
      return "done";
    }
    setBusy(true);
    const result = await changePassword({
      currentPassword: passwordForm.current,
      newPassword: passwordForm.next,
    });
    setBusy(false);
    if (needsPasswordCheck(result.error)) return "password";
    if (result.error) {
      setPasswordError(cleanMessage(result.error.message));
      return "done";
    }
    setPasswordOpen(false);
    setPasswordForm({ current: "", next: "", confirm: "" });
    return "done";
  };

  /**
   * Mint one key. Reports "failed" rather than "done" when the message it left
   * in `keyError` still needs somewhere to be read: the form dialog shows it,
   * a deep link has to open that dialog itself.
   */
  const mintKey = async (
    name: string,
    scope: ApiKeyScope,
  ): Promise<CheckedOutcome | "failed"> => {
    const trimmed = name.trim();
    if (!trimmed) {
      setKeyError(t("next.security.keyNameRequired"));
      return "failed";
    }
    setBusy(true);
    const result = await createApiKey({ name: trimmed, scope });
    setBusy(false);
    if (needsPasswordCheck(result.error)) return "password";
    if (result.error || !result.data?.createApiKey?.rawKey) {
      setKeyError(
        result.error
          ? cleanMessage(result.error.message)
          : t("next.security.keyCreateFailed"),
      );
      return "failed";
    }
    setKeyOpen(false);
    setCreatedKey({
      name: trimmed,
      scope,
      rawKey: result.data.createApiKey.rawKey,
    });
    setCopied("idle");
    setKeyForm({ name: "", scope: "CONTROL" });
    void refetchKeys({ requestPolicy: "network-only" });
    return "done";
  };

  const submitKey = async (): Promise<CheckedOutcome> => {
    const outcome = await mintKey(keyForm.name, keyForm.scope);
    return outcome === "password" ? "password" : "done";
  };

  // A deep link mints its key on arrival and opens the dialog with it already
  // selected, so whoever followed it lands on a key they can copy. The link is
  // consumed first: a reload must not quietly mint a second key. An install
  // that wants a recent password check asks for it here, then mints the key.
  // A link asking for an Admin key only fills the form, which waits for a click.
  const keyLinkSpent = useRef(false);
  // The link is read once on arrival, with whatever the panel holds then.
  const takeKeyLink = useEffectEvent(() => {
    if (keyLinkSpent.current) return;
    const { link, search } = takeApiKeyLink(window.location.search);
    if (!link) return;
    keyLinkSpent.current = true;
    window.history.replaceState(
      window.history.state,
      "",
      `${window.location.pathname}${search ? `?${search}` : ""}${window.location.hash}`,
    );

    setKeyError(null);
    if (!mintsOnArrival(link)) {
      setKeyForm({ name: link.name, scope: link.scope });
      setKeyOpen(true);
      return;
    }
    void passwordCheck.run(async () => {
      const outcome = await mintKey(link.name, link.scope);
      if (outcome === "failed") {
        // The panel itself has nowhere to show a key error, so the form opens
        // on the link's name and scope: the message is read there, and one
        // click tries again.
        setKeyForm({ name: link.name, scope: link.scope });
        setKeyOpen(true);
      }
      return outcome === "password" ? "password" : "done";
    });
  });
  useEffect(() => {
    takeKeyLink();
  }, []);

  const submitRemoveKey = async (key: ApiKey): Promise<"done" | "password"> => {
    setBusy(true);
    const result = await deleteApiKey({ id: key.id });
    setBusy(false);
    if (needsPasswordCheck(result.error)) return "password";
    setRemoveKey(null);
    void refetchKeys({ requestPolicy: "network-only" });
    return "done";
  };

  const submitDisable = async (): Promise<"done" | "password"> => {
    setBusy(true);
    const result = await disableLogin({});
    setBusy(false);
    if (needsPasswordCheck(result.error)) return "password";
    setDisableOpen(false);
    void refetchLogin({ requestPolicy: "network-only" });
    return "done";
  };

  const submitSignOutAll = async (): Promise<"done" | "password"> => {
    setBusy(true);
    setSignOutAllError(null);
    const outcome = await signOutEverywhere();
    if (outcome === "failed") {
      setSignOutAllError(t("next.security.signOutEverywhereFailed"));
    }
    setBusy(false);
    if (outcome === "password") return "password";
    if (outcome === "failed") return "done";
    // This browser's session went with the rest; the entry page asks it to sign in.
    window.location.assign(new URL(".", document.baseURI));
    return "done";
  };

  /* -------------------------------------------------------------- blocks */

  const listenField: FieldSpec = {
    id: "bindAddress",
    label: t("next.security.listenAddress"),
    help: bind?.editable
      ? undefined
      : t("next.security.listenPinnedHelp", {
          variable: "WEAVER_HTTP_BIND_ADDRESS",
        }),
    keywords: `${bind?.address ?? ""} bind interface host port`,
    control: bind?.editable
      ? {
          kind: "text",
          value: address,
          placeholder: t("next.security.listenPlaceholder", {
            address: "127.0.0.1",
          }),
          onChange: (next) => edit(() => setAddress(next)),
        }
      : { kind: "static", value: bind?.address ?? "—" },
  };

  // Locked to the forced value while WEAVER_MCP_ENABLED is set, as the other
  // environment-managed settings here are.
  const mcpField: FieldSpec = {
    id: "mcpEnabled",
    label: t("next.security.mcpEnabled"),
    help: mcp?.editable
      ? undefined
      : t("next.security.accessPinnedHelp", { variable: "WEAVER_MCP_ENABLED" }),
    keywords: "mcp agent model context protocol skills api key",
    control: {
      kind: "toggle",
      value: mcp?.editable
        ? (mcpDraft ?? mcp.storedEnabled)
        : (mcp?.enabled ?? false),
      disabled: !mcp?.editable,
      onChange: editMcp,
    },
  };

  const legacyAccessFields: FieldSpec[] = [
    listenField,
    {
      id: "accessMode",
      label: t("next.security.browserAccess"),
      help: policy?.envPinned
        ? t("next.security.accessPinnedHelp", {
            variable: "WEAVER_TRUSTED_CIDRS",
          })
        : undefined,
      keywords: "login policy trusted network cidr",
      control: policy?.envPinned
        ? {
            kind: "static",
            value: policy.trustedNetworks.join(", ") || t("next.job.none"),
          }
        : choiceControl({
            kind: "select",
            value: mode,
            options: ACCESS_MODES.map((option) => ({
              ...option,
              label: t(option.label),
            })),
            className: "min-w-0 sm:min-w-[320px]",
            onChange: (next) => edit(() => setMode(next)),
          }),
    },
    ...(!policy?.envPinned && mode === "LOGIN_EXCEPT_LOCAL"
      ? [
          {
            id: "trustedNetworks",
            label: t("next.security.trustedNetworks"),
            warning: t("next.security.trustedNetworksWarning"),
            keywords: "cidr subnet lan",
            control: {
              kind: "textarea" as const,
              value: networks,
              rows: 4,
              placeholder: "192.168.1.0/24",
              onChange: (next: string) => edit(() => setNetworks(next)),
            },
          },
        ]
      : []),
  ];

  const draftSummary = (() => {
    if (previewError) {
      return (
        <span className="text-wv-error-text [word-break:normal] break-words">
          {previewError}
        </span>
      );
    }
    if (!preview) {
      return (
        <span className="text-wv-muted">{t("next.security.checking")}</span>
      );
    }
    return (
      // Sentences, not an address: wrap between words.
      <span className="flex flex-col gap-1 [word-break:normal] break-words">
        <span>
          {t("next.security.draftResolves", {
            networks:
              preview.trustedNetworks.join(", ") ||
              t("next.security.anyClient"),
            proxies: preview.trustedProxies.join(", ") || t("next.job.none"),
          })}
        </span>
        {preview.restartRequired ? (
          <span className="text-wv-muted">
            {t("next.security.draftRestart")}
          </span>
        ) : null}
        {preview.currentClientAllowed === false ? (
          <span className="text-wv-warn">
            {t("next.security.draftLocksOut")}
          </span>
        ) : null}
      </span>
    );
  })();

  const connection = network.currentClient;
  const authenticatedAccessFields: FieldSpec[] = [
    listenField,
    // Only while the running listener and the saved one disagree.
    ...(bind?.restartRequired
      ? [
          {
            id: "listeningNow",
            label: t("next.security.listeningNow"),
            help: t("next.security.listenPending"),
            keywords: "bind listener running restart",
            control: { kind: "static" as const, value: bind.address },
          },
        ]
      : []),
    {
      id: "rememberedNetworks",
      label: t("next.security.rememberedNetworks"),
      help: network.editable
        ? undefined
        : t("next.security.accessPinnedHelp", {
            variable: "WEAVER_TRUSTED_CIDRS",
          }),
      keywords: "cidr subnet lan remember me session trusted networks",
      control: network.editable
        ? {
            kind: "textarea",
            value: networks,
            rows: 4,
            placeholder: "192.168.1.0/24",
            onChange: (next) => edit(() => setNetworks(next)),
          }
        : {
            kind: "static",
            value:
              network.trustedNetworks.join(", ") ||
              t("next.security.anyClient"),
          },
    },
    {
      id: "trustedProxies",
      label: t("next.security.trustedProxies"),
      help: network.proxiesEditable
        ? undefined
        : t("next.security.accessPinnedHelp", {
            variable: "WEAVER_TRUSTED_PROXIES",
          }),
      keywords: "reverse proxy forwarded x-forwarded-for headers",
      control: network.proxiesEditable
        ? {
            kind: "textarea",
            value: proxies,
            rows: 3,
            placeholder: "172.18.0.2",
            onChange: (next) => edit(() => setProxies(next)),
          }
        : {
            kind: "static",
            value: network.trustedProxies.join(", ") || t("next.job.none"),
          },
    },
    ...(dirty
      ? [
          {
            id: "draft",
            label: t("next.security.draft"),
            control: { kind: "static" as const, value: draftSummary },
          },
        ]
      : []),
    ...(connection.available
      ? [
          {
            id: "thisBrowser",
            label: t("next.security.thisBrowser"),
            help: connection.forwardingHeadersIgnored
              ? t("next.security.headersIgnored")
              : undefined,
            keywords: "peer client address ip",
            control: {
              kind: "static" as const,
              value: `${connection.peer ?? t("next.security.unknown")} → ${connection.resolvedClient ?? t("next.security.unknown")}`,
            },
          },
        ]
      : []),
  ];

  const scopeLabel = (scope: string) => {
    const entry = KEY_SCOPES.find((option) => option.value === scope);
    return entry ? t(entry.label) : scope;
  };

  const actions = signInActions(deviceSession, login?.enabled ?? false);
  const signInField: FieldSpec = authenticated
    ? {
        id: "password",
        label: t("next.security.password"),
        keywords: "password admin authentication sessions sign out",
        control: {
          kind: "custom",
          control: (
            // Two buttons are wider than a phone: the second wraps under the first there.
            <div className="flex min-w-0 flex-wrap items-center gap-3 sm:flex-nowrap">
              <SecondaryButton
                icon="password"
                onClick={() => setPasswordOpen(true)}
                testId={settingsIds.passwordChange}
              >
                {t("next.security.changePassword")}
              </SecondaryButton>
              {actions.signOutEverywhere ? (
                <DangerButton
                  icon="signOut"
                  testId={settingsIds.signOutEverywhere}
                  onClick={() => {
                    setSignOutAllError(null);
                    setSignOutAllOpen(true);
                  }}
                >
                  {t("next.security.signOutEverywhere")}
                </DangerButton>
              ) : null}
            </div>
          ),
        },
      }
    : {
        id: "loginEnabled",
        label: t("next.security.requireLogin"),
        help: login?.enabled
          ? undefined
          : t("next.security.requireLoginOffHelp"),
        keywords: "password admin authentication",
        control: {
          kind: "custom",
          control: login?.enabled ? (
            <>
              <SecondaryButton
                icon="password"
                onClick={() => setPasswordOpen(true)}
                testId={settingsIds.passwordChange}
              >
                {t("next.security.changePassword")}
              </SecondaryButton>
              <SecondaryButton
                icon="unlock"
                onClick={() => setDisableOpen(true)}
                testId={settingsIds.loginOff}
              >
                {t("next.security.turnOff")}
              </SecondaryButton>
            </>
          ) : (
            <PrimaryButton
              icon="lock"
              onClick={() => setEnableOpen(true)}
              testId={settingsIds.loginSetup}
            >
              {t("next.security.setUpLogin")}
            </PrimaryButton>
          ),
        },
      };

  const blocks: (SettingsBlock | null)[] = [
    ...(actions.password
      ? [
          {
            kind: "section" as const,
            id: "sign-in",
            title: t("next.security.signIn"),
            note: login?.enabled
              ? t("next.security.signedInAs", {
                  name: login.username ?? "admin",
                })
              : t("next.security.notConfigured"),
            fields: [signInField],
          },
        ]
      : []),
    login?.enabled ? oneTimeCodes.block : null,
    login?.enabled ? passkeys.block : null,
    singleSignOn.block,
    {
      kind: "section",
      id: "access",
      title: t("next.security.networkAccess"),
      fields: [
        ...(authenticated ? authenticatedAccessFields : legacyAccessFields),
        ...(mcp ? [mcpField] : []),
      ],
    },
    {
      kind: "table",
      id: "keys",
      title: t("next.security.apiKeys"),
      touchCards: true,
      wide: true,
      columns: "minmax(0, 1fr) 160px 150px 150px 92px",
      headers: [
        t("next.security.name"),
        t("next.security.scope"),
        t("next.security.created"),
        t("next.security.lastUsed"),
        "",
      ],
      empty: t("next.security.keysEmpty"),
      add: {
        label: t("next.security.addKey"),
        onClick: () => setKeyOpen(true),
      },
      rows: keys.map((key) => ({
        id: String(key.id),
        searchText: `${key.name} ${key.scope} ${scopeLabel(key.scope)}`,
        touch: {
          name: key.name,
          status: (
            <span data-testid={settingsIds.keyScope(key.scope)}>
              {scopeLabel(key.scope)}
            </span>
          ),
          lines: [
            <TouchFact
              key="created"
              label={t("next.security.created")}
              value={formatDate(key.createdAt)}
            />,
            <TouchFact
              key="used"
              label={t("next.security.lastUsed")}
              value={
                key.lastUsedAt
                  ? formatDate(key.lastUsedAt)
                  : t("next.security.never")
              }
            />,
          ],
          actions: (
            <SecondaryButton
              icon="remove"
              onClick={() => setRemoveKey(key)}
              testId={settingsIds.keyRevoke}
            >
              {t("next.security.revoke")}
            </SecondaryButton>
          ),
        },
        cells: [
          <Cell key="name">{key.name}</Cell>,
          <Cell
            key="scope"
            mono
            className="text-wv-secondary"
            testId={settingsIds.keyScope(key.scope)}
          >
            {scopeLabel(key.scope)}
          </Cell>,
          <Cell key="created" mono className="text-wv-muted">
            {formatDate(key.createdAt)}
          </Cell>,
          <Cell key="used" mono className="text-wv-muted">
            {key.lastUsedAt
              ? formatDate(key.lastUsedAt)
              : t("next.security.never")}
          </Cell>,
          <SecondaryButton
            icon="remove"
            key="revoke"
            className="h-7 px-2"
            onClick={() => setRemoveKey(key)}
            testId={settingsIds.keyRevoke}
          >
            {t("next.security.revoke")}
          </SecondaryButton>,
        ],
      })),
    },
    connectedApps.block,
  ];

  const banner = (text: string, color: string, tone: string) => (
    <div
      className={`flex flex-none items-center gap-[9px] border-b border-wv-hairline bg-wv-cell-hover px-4 py-3 text-[12.5px] sm:px-6 ${tone}`}
    >
      <Square color={color} />
      {text}
    </div>
  );

  return (
    <>
      {oneTimeCodes.problem
        ? banner(oneTimeCodes.problem, WV.error, "text-wv-error-text")
        : null}
      {passkeys.problem
        ? banner(passkeys.problem, WV.error, "text-wv-error-text")
        : null}
      {singleSignOn.problem
        ? banner(singleSignOn.problem, WV.error, "text-wv-error-text")
        : null}
      {connectedApps.problem
        ? banner(connectedApps.problem, WV.error, "text-wv-error-text")
        : null}
      {authenticated && !network.rememberedPolicyValid
        ? banner(
            t("next.security.policyInvalid"),
            WV.error,
            "text-wv-error-text",
          )
        : null}
      {bind?.bindFallback
        ? banner(bind.bindFallback, WV.warn, "text-wv-warn")
        : null}
      {!authenticated && bind?.exposedWithoutLogin && !login?.enabled
        ? banner(t("next.security.exposedWarning"), WV.warn, "text-wv-warn")
        : null}

      <SettingsBlocks
        blocks={blocks}
        loading={
          (loginFetching && !loginData) ||
          (!authenticated && bindFetching && !bindData) ||
          (!authenticated && policyFetching && !policyData) ||
          (keysFetching && !keysData)
        }
      />

      <RecordEditor
        open={enableOpen}
        testId={testIds.dialog("login-setup")}
        title={t("next.security.setUpLogin")}
        note={t("next.security.appliesImmediately")}
        error={enableError}
        busy={busy}
        saveLabel={t("next.security.turnOnLogin")}
        onSave={() => void passwordCheck.run(submitEnable)}
        onDismiss={() => setEnableOpen(false)}
        sections={[
          {
            id: "credentials",
            title: t("next.security.administrator"),
            fields: [
              {
                id: "username",
                label: t("next.security.username"),
                control: {
                  kind: "text",
                  mono: false,
                  secret: true,
                  value: enableForm.username,
                  onChange: (next) =>
                    setEnableForm((current) => ({
                      ...current,
                      username: next,
                    })),
                },
              },
              {
                id: "password",
                label: t("next.security.password"),
                control: {
                  kind: "text",
                  type: "password",
                  secret: true,
                  value: enableForm.password,
                  onChange: (next) =>
                    setEnableForm((current) => ({
                      ...current,
                      password: next,
                    })),
                },
              },
              {
                id: "confirm",
                label: t("next.security.repeatPassword"),
                control: {
                  kind: "text",
                  type: "password",
                  secret: true,
                  value: enableForm.confirm,
                  onChange: (next) =>
                    setEnableForm((current) => ({ ...current, confirm: next })),
                },
              },
            ],
          },
        ]}
      />

      <RecordEditor
        open={passwordOpen}
        testId={testIds.dialog("password-change")}
        title={t("next.security.changePassword")}
        error={passwordError}
        busy={busy}
        saveLabel={t("next.security.changePassword")}
        onSave={() => void passwordCheck.run(submitPassword)}
        onDismiss={() => setPasswordOpen(false)}
        sections={[
          {
            id: "password",
            title: t("next.security.password"),
            fields: [
              {
                id: "current",
                label: t("next.security.currentPassword"),
                control: {
                  kind: "text",
                  type: "password",
                  secret: true,
                  value: passwordForm.current,
                  onChange: (next) =>
                    setPasswordForm((current) => ({
                      ...current,
                      current: next,
                    })),
                },
              },
              {
                id: "next",
                label: t("next.security.newPassword"),
                warning: t("next.security.newPasswordWarning"),
                control: {
                  kind: "text",
                  type: "password",
                  secret: true,
                  value: passwordForm.next,
                  onChange: (next) =>
                    setPasswordForm((current) => ({ ...current, next })),
                },
              },
              {
                id: "confirm",
                label: t("next.security.repeatNewPassword"),
                control: {
                  kind: "text",
                  type: "password",
                  secret: true,
                  value: passwordForm.confirm,
                  onChange: (next) =>
                    setPasswordForm((current) => ({
                      ...current,
                      confirm: next,
                    })),
                },
              },
            ],
          },
        ]}
      />

      <RecordEditor
        open={keyOpen}
        testId={testIds.dialog("key-new")}
        title={t("next.security.newKey")}
        error={keyError}
        busy={busy}
        saveLabel={t("next.security.createKey")}
        onSave={() => void passwordCheck.run(submitKey)}
        onDismiss={() => setKeyOpen(false)}
        sections={[
          {
            id: "key",
            title: t("next.security.key"),
            fields: [
              {
                id: "name",
                label: t("next.security.name"),
                control: {
                  kind: "text",
                  mono: false,
                  value: keyForm.name,
                  onChange: (next) =>
                    setKeyForm((current) => ({ ...current, name: next })),
                },
              },
              {
                id: "scope",
                label: t("next.security.scope"),
                control: choiceControl({
                  kind: "select",
                  value: keyForm.scope,
                  options: KEY_SCOPES.map((option) => ({
                    ...option,
                    label: t(option.label),
                  })),
                  onChange: (next) =>
                    setKeyForm((current) => ({ ...current, scope: next })),
                }),
              },
            ],
          },
        ]}
      />

      <Dialog
        open={createdKey !== null}
        testId={testIds.dialog("key-created")}
        title={t("next.security.keyCreated")}
        note={
          createdKey
            ? `${createdKey.name} · ${scopeLabel(createdKey.scope)}`
            : undefined
        }
        width={560}
        onDismiss={() => setCreatedKey(null)}
        footer={
          <>
            {onTv() ? null : (
              <SecondaryButton
                icon={copied === "copied" ? "copied" : "copy"}
                onClick={() => void copyCreatedKey()}
              >
                {copyLabel}
              </SecondaryButton>
            )}
            <PrimaryButton
              onClick={() => setCreatedKey(null)}
              testId={settingsIds.keyCreatedDone}
            >
              {t("next.security.done")}
            </PrimaryButton>
          </>
        }
      >
        <div className="flex flex-col gap-3 px-4 sm:px-6 py-5">
          <div className="text-[13px] leading-[1.55] text-wv-secondary">
            {t("next.security.copyNow")}
          </div>
          <div className="relative w-full">
            <TextField
              ref={keyFieldRef}
              testId={settingsIds.keyCreatedValue}
              label={t("next.security.apiKey")}
              value={createdKey?.rawKey ?? ""}
              onChange={() => undefined}
              onFocus={() => keyFieldRef.current?.select()}
              secret
              className="w-full pr-10"
            />
            {onTv() ? null : (
              <button
                type="button"
                title={copyLabel}
                aria-label={copyLabel}
                onClick={() => void copyCreatedKey()}
                className="absolute inset-y-0 right-0 flex w-10 cursor-pointer items-center justify-center text-wv-dim hover:text-wv-fg"
              >
                <Icon
                  name={copied === "copied" ? "copied" : "copy"}
                  size={15}
                />
              </button>
            )}
          </div>
        </div>
      </Dialog>

      <ConfirmDialog
        open={disableOpen}
        testId={testIds.dialog("login-off")}
        title={t("next.security.turnOffTitle")}
        busy={busy}
        confirmLabel={t("next.security.turnOffLogin")}
        body={t("next.security.turnOffBody")}
        onConfirm={() => void passwordCheck.run(submitDisable)}
        onDismiss={() => setDisableOpen(false)}
      />

      <ConfirmDialog
        open={signOutAllOpen}
        testId={testIds.dialog("sign-out-everywhere")}
        title={t("next.security.signOutEverywhereTitle")}
        busy={busy}
        destructive
        confirmLabel={t("next.security.signOutEverywhere")}
        body={
          signOutAllError ? (
            <>
              {t("next.security.signOutEverywhereBody")}
              <span role="alert" className="mt-2 block text-wv-error-text">
                {signOutAllError}
              </span>
            </>
          ) : (
            t("next.security.signOutEverywhereBody")
          )
        }
        onConfirm={() => void passwordCheck.run(submitSignOutAll)}
        onDismiss={() => setSignOutAllOpen(false)}
      />

      <ConfirmDialog
        open={lockoutOpen}
        title={t("next.security.lockoutTitle")}
        busy={busy}
        confirmLabel={t("next.security.lockoutConfirm")}
        body={t("next.security.lockoutBody")}
        onConfirm={() => {
          setLockoutOpen(false);
          void passwordCheck.run(commitNetwork);
        }}
        onDismiss={() => setLockoutOpen(false)}
      />

      <ConfirmDialog
        open={removeKey !== null}
        testId={testIds.dialog("key-revoke")}
        title={t("next.security.revokeTitle")}
        note={removeKey?.name}
        busy={busy}
        confirmLabel={t("next.security.revokeKey")}
        body={t("next.security.revokeBody", {
          name: removeKey?.name ?? t("next.security.thisKey"),
        })}
        onConfirm={() => {
          if (removeKey) {
            void passwordCheck.run(() => submitRemoveKey(removeKey));
          }
        }}
        onDismiss={() => setRemoveKey(null)}
      />

      {oneTimeCodes.dialogs}
      {passkeys.dialogs}
      {singleSignOn.dialogs}
      {connectedApps.dialogs}
      {passwordCheck.dialog}
    </>
  );
}
