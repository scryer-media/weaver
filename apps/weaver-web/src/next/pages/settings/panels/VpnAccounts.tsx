// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState, type ReactNode } from "react";
import { useMutation, useQuery } from "urql";
import {
  CREATE_PROXIES_FROM_VPN_SERVERS_MUTATION,
  LINK_VPN_ACCOUNT_MUTATION,
  REFRESH_VPN_ACCOUNT_MUTATION,
  SIGN_IN_VPN_ACCOUNT_MUTATION,
  UNLINK_VPN_ACCOUNT_MUTATION,
  VPN_ACCOUNTS_QUERY,
  VPN_PROVIDERS_QUERY,
  VPN_SERVERS_QUERY,
  VPN_SERVER_COUNTRIES_QUERY,
  VPN_SERVER_VALUES_QUERY,
} from "@/graphql/vpn-accounts";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import {
  EMPTY_PICKER_FILTER,
  FLAG_FILTERS,
  MAX_VPN_SERVERS_PER_CREATE,
  TEXT_FILTERS,
  VPN_SERVER_PAGE,
  accountConfigProblems,
  clearsWithCountry,
  linkNeeds,
  pageRange,
  serverFilterInput,
  serverFlags,
  toggleServer,
  tunnelInputFromConfig,
  type VpnAccount,
  type VpnFlagFilter,
  type VpnPickerFilter,
  type VpnProvider,
  type VpnServer,
  type VpnSignInResult,
  type VpnTextFilter,
} from "@/lib/vpn-accounts";
import { parseWireguardConfig } from "@/lib/wireguard-config";
import { testIds } from "@/next/testids";
import { useNamedRefusal } from "../../../features/networking/refusal-names";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import {
  RecordEditor,
  type EditorSection,
} from "../../../components/RecordEditor";
import {
  CheckBox,
  DangerButton,
  PrimaryButton,
  SecondaryButton,
  Select,
  TextArea,
  TextField,
} from "../../../components/controls";
import { Cell } from "../../../components/rows";
import { RecordStatus, TouchFact } from "../../../components/cards";
import { WV } from "../../../data/palette";
import { formatDayClock } from "../../../data/format";
import type { FieldSpec, SettingsBlock } from "../framework";

/** The settings block id of the Provider accounts section. */
export const PROVIDER_ACCOUNTS_BLOCK = "providerAccounts";
/** The largest configuration read: no real one comes near it. */
const CONFIG_MAX = 65536;

const TEXT_FILTER_LABELS: Record<VpnTextFilter, string> = {
  COUNTRY: "next.vpn.country",
  REGION: "next.vpn.region",
  CITY: "next.vpn.city",
  ISP: "next.vpn.isp",
  CATEGORY: "next.vpn.category",
};

const FLAG_LABELS: Record<VpnFlagFilter, string> = {
  PORT_FORWARD: "next.vpn.flagPortForward",
  FREE: "next.vpn.flagFree",
  SECURE_CORE: "next.vpn.flagSecureCore",
  TOR: "next.vpn.flagTor",
  STREAM: "next.vpn.flagStream",
  OWNED: "next.vpn.flagOwned",
  DEDICATED: "next.vpn.flagDedicated",
};

/** Where to find the configuration to paste, in each provider's own terms. */
const providerHelp = (t: Translate, provider: VpnProvider["id"]) =>
  t(`next.vpn.providerHelp.${provider}`, {
    start: t("next.vpn.fromAccount"),
  });

function useProviders(): VpnProvider[] {
  const [{ data }] = useQuery<{ vpnProviders: VpnProvider[] }>({
    query: VPN_PROVIDERS_QUERY,
  });
  return data?.vpnProviders ?? [];
}

/**
 * The Provider accounts section: link an account, see its state and when its
 * list was last read, refresh it, sign it in again, unlink it. Proxies are
 * made from its servers in the proxy editor, not here.
 */
export function useProviderAccountsBlock({
  onChanged,
}: {
  /** An account was linked, refreshed or unlinked: proxies may have changed. */
  onChanged: () => void;
}): { block: SettingsBlock; dialogs: ReactNode } {
  const t = useTranslate();
  const namedRefusal = useNamedRefusal();
  const providers = useProviders();
  const [{ data, error }, reexecute] = useQuery<{
    vpnProviderAccounts: VpnAccount[];
  }>({ query: VPN_ACCOUNTS_QUERY });
  const [, refresh] = useMutation(REFRESH_VPN_ACCOUNT_MUTATION);
  const [{ fetching: unlinking }, unlink] = useMutation(
    UNLINK_VPN_ACCOUNT_MUTATION,
  );
  const [linking, setLinking] = useState<"new" | VpnAccount | null>(null);
  const [removing, setRemoving] = useState<VpnAccount | null>(null);
  const [busyId, setBusyId] = useState<number | null>(null);
  // Each account's last refresh in this session, in one sentence.
  const [notes, setNotes] = useState<Record<number, string>>({});

  const accounts = data?.vpnProviderAccounts ?? [];
  const providerOf = (account: VpnAccount) =>
    providers.find((provider) => provider.id === account.provider);
  const reload = () => {
    void reexecute({ requestPolicy: "network-only" });
    onChanged();
  };

  const runRefresh = async (account: VpnAccount) => {
    setBusyId(account.id);
    const result = await refresh({ accountId: account.id });
    setBusyId(null);
    const updated: number[] =
      result.data?.refreshVpnProviderAccount?.updatedProxyIds ?? [];
    setNotes((current) => ({
      ...current,
      [account.id]: result.error
        ? "" // replaced below once the sentence is known
        : updated.length > 0
          ? t("next.vpn.refreshedUpdated", { count: updated.length })
          : t("next.vpn.refreshed"),
    }));
    if (result.error) {
      const sentence = await namedRefusal(result.error);
      setNotes((current) => ({ ...current, [account.id]: sentence }));
    }
    reload();
  };

  const block: SettingsBlock = {
    kind: "table",
    id: PROVIDER_ACCOUNTS_BLOCK,
    title: t("next.vpn.accounts"),
    touchCards: true,
    noteIsHelp: true,
    note: t("next.vpn.accountsNote"),
    columns: "minmax(0, 1fr) 160px 170px 330px",
    headers: [
      t("next.vpn.account"),
      t("next.vpn.state"),
      t("next.vpn.lastRefreshed"),
      "",
    ],
    empty: t("next.vpn.empty"),
    failure: error
      ? {
          message: error.message,
          retry: {
            label: t("next.vpn.retry"),
            onClick: () => void reexecute({ requestPolicy: "network-only" }),
          },
        }
      : undefined,
    add: { label: t("next.vpn.link"), onClick: () => setLinking("new") },
    rows: accounts.map((account) => {
      const provider = providerOf(account);
      return {
        id: String(account.id),
        searchText: `${account.label} ${provider?.name ?? ""}`,
        touch: {
          name: account.label,
          status: (
            <RecordStatus color={account.state === "LINKED" ? WV.ok : WV.error}>
              {account.state === "LINKED"
                ? t("next.vpn.linked")
                : t("next.vpn.needsSignIn")}
            </RecordStatus>
          ),
          lines: [
            provider?.name ?? account.provider,
            ...(account.lastRefreshedAtEpochMs == null
              ? []
              : [
                  <TouchFact
                    key="refreshed"
                    label={t("next.vpn.lastRefreshed")}
                    value={formatDayClock(account.lastRefreshedAtEpochMs)}
                  />,
                ]),
            ...(notes[account.id] ? [notes[account.id]] : []),
          ],
          actions: (
            <>
              <SecondaryButton
                icon="refresh"
                disabled={busyId === account.id || account.state !== "LINKED"}
                onClick={() => void runRefresh(account)}
              >
                {t("next.vpn.refresh")}
              </SecondaryButton>
              {linkNeeds(provider).signIn ? (
                <SecondaryButton
                  icon="lock"
                  onClick={() => setLinking(account)}
                >
                  {t("next.vpn.signInAgain")}
                </SecondaryButton>
              ) : null}
              <DangerButton icon="remove" onClick={() => setRemoving(account)}>
                {t("next.vpn.unlink")}
              </DangerButton>
            </>
          ),
        },
        cells: [
          <span key="account" className="flex min-w-0 flex-col">
            <span className="min-w-0 truncate">{account.label}</span>
            <span className="truncate text-[11px] text-wv-muted">
              {provider?.name ?? account.provider}
            </span>
          </span>,
          <Cell
            key="state"
            className={
              account.state === "LINKED"
                ? "text-wv-secondary"
                : "text-wv-error-text"
            }
            title={
              account.state === "NEEDS_SIGN_IN"
                ? t("next.vpn.needsSignInHelp")
                : undefined
            }
          >
            {account.state === "LINKED"
              ? t("next.vpn.linked")
              : t("next.vpn.needsSignIn")}
            {notes[account.id] ? (
              <span className="block truncate text-[11px] text-wv-muted">
                {notes[account.id]}
              </span>
            ) : null}
          </Cell>,
          <Cell key="refreshed" mono className="text-wv-muted">
            {account.lastRefreshedAtEpochMs == null
              ? "—"
              : formatDayClock(account.lastRefreshedAtEpochMs)}
          </Cell>,
          <span
            key="actions"
            className="ml-auto flex flex-wrap items-center justify-end gap-2"
            onClick={(event) => event.stopPropagation()}
          >
            <SecondaryButton
              icon="refresh"
              className="h-7 px-2"
              disabled={busyId === account.id || account.state !== "LINKED"}
              onClick={() => void runRefresh(account)}
            >
              {t("next.vpn.refresh")}
            </SecondaryButton>
            {linkNeeds(provider).signIn ? (
              <SecondaryButton
                icon="lock"
                className="h-7 px-2"
                onClick={() => setLinking(account)}
              >
                {t("next.vpn.signInAgain")}
              </SecondaryButton>
            ) : null}
            <DangerButton
              icon="remove"
              className="h-7 px-2"
              onClick={() => setRemoving(account)}
            >
              {t("next.vpn.unlink")}
            </DangerButton>
          </span>,
        ],
      };
    }),
  };

  const dialogs = (
    <>
      {linking === null ? null : (
        <LinkAccountDialog
          providers={providers}
          account={linking === "new" ? null : linking}
          onClose={() => setLinking(null)}
          onDone={() => {
            setLinking(null);
            reload();
          }}
        />
      )}
      <ConfirmDialog
        open={removing !== null}
        title={t("next.vpn.unlink")}
        note={removing?.label}
        busy={unlinking}
        confirmLabel={t("next.vpn.unlink")}
        body={t("next.vpn.unlinkBody")}
        onConfirm={() => {
          if (removing) {
            void unlink({ accountId: removing.id }).then(async (result) => {
              if (result.error) {
                const sentence = await namedRefusal(result.error);
                setNotes((current) => ({
                  ...current,
                  [removing.id]: sentence,
                }));
              }
              setRemoving(null);
              reload();
            });
          }
        }}
        onDismiss={() => setRemoving(null)}
      />
    </>
  );

  return { block, dialogs };
}

/**
 * Link an account, or sign a linked one in again. A provider with no sign-in
 * takes its configuration alone; one with a sign-in also takes an email or a
 * username and a password, then a two-factor code or a verification when it
 * asks for one. One whose servers are given their keys takes no configuration.
 * What is typed to sign in is sent once and kept nowhere.
 */
function LinkAccountDialog({
  providers,
  account,
  onClose,
  onDone,
}: {
  providers: VpnProvider[];
  /** The account to sign in again, or null to link a new one. */
  account: VpnAccount | null;
  onClose: () => void;
  onDone: () => void;
}) {
  const t = useTranslate();
  const namedRefusal = useNamedRefusal();
  const [, link] = useMutation(LINK_VPN_ACCOUNT_MUTATION);
  const [, signInAgain] = useMutation(SIGN_IN_VPN_ACCOUNT_MUTATION);
  const [providerId, setProviderId] = useState<VpnProvider["id"] | "">(
    account?.provider ?? "",
  );
  const [label, setLabel] = useState("");
  const [config, setConfig] = useState("");
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [totp, setTotp] = useState("");
  const [totpAsked, setTotpAsked] = useState(false);
  const [verification, setVerification] = useState<{
    url: string;
    token: string;
    kind: string;
    methods: string[];
  } | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const fileRef = useRef<HTMLInputElement>(null);

  // A chosen file fills the box, where its problems show as a pasted one's do.
  const readConfigFile = async (file: File) => {
    setError(null);
    if (file.size > CONFIG_MAX) {
      setError(t("next.proxies.configTooLarge"));
      return;
    }
    try {
      setConfig(await file.text());
    } catch {
      setError(t("next.proxies.configUnreadable"));
    }
  };

  const provider = providers.find((entry) => entry.id === providerId);
  const needs = linkNeeds(provider);
  const signsIn = needs.signIn !== null;
  const byUsername = needs.signIn === "username";
  const configures = account === null && needs.configuration;
  const parsed = config.trim() ? parseWireguardConfig(config) : null;
  const configProblems =
    !configures || !config.trim()
      ? []
      : config.length > CONFIG_MAX
        ? [t("next.proxies.configTooLarge")]
        : parsed
          ? accountConfigProblems(parsed).map((problem) =>
              problem.kind === "missing"
                ? t("next.proxies.configMissing", {
                    key: problem.key,
                    section: problem.section,
                  })
                : problem.kind === "key"
                  ? t("next.proxies.configBadKey", { key: problem.key })
                  : problem.kind === "number"
                    ? t("next.proxies.configBadNumber", { key: problem.key })
                    : t("next.proxies.configBadEndpoint"),
            )
          : [t("next.proxies.configNotWireguard")];

  const handle = (result: VpnSignInResult) => {
    if (result.status === "DONE") {
      onDone();
      return;
    }
    if (result.status === "TOTP_REQUIRED") {
      setTotpAsked(true);
      setError(t("next.vpn.totpNeeded"));
      return;
    }
    setVerification({
      url: result.verificationUrl ?? "",
      token: result.verificationToken ?? "",
      kind: result.verificationMethods[0] ?? "",
      methods: result.verificationMethods,
    });
    setError(t("next.vpn.verificationNeeded"));
  };

  const save = async () => {
    if (!provider) {
      setError(t("next.vpn.providerRequired"));
      return;
    }
    if (configures && (!parsed || configProblems.length > 0)) {
      setError(configProblems[0] ?? t("next.vpn.configRequired"));
      return;
    }
    if (signsIn && (!email.trim() || !password)) {
      setError(
        t(
          byUsername
            ? "next.security.credentialsRequired"
            : "next.vpn.credentialsRequired",
        ),
      );
      return;
    }
    const signIn = signsIn
      ? {
          email: email.trim(),
          password,
          totp: totp.trim() || null,
          verificationToken: verification?.token || null,
          verificationKind: verification ? verification.kind || null : null,
        }
      : null;
    setBusy(true);
    setError(null);
    const result =
      account === null
        ? await link({
            input: {
              provider: provider.id,
              label: label.trim() || null,
              tunnel: configures ? tunnelInputFromConfig(parsed!) : null,
              signIn,
            },
          })
        : await signInAgain({ accountId: account.id, signIn });
    setBusy(false);
    if (result.error) {
      // The refusal's own sentence names an email.
      const refusedUsername =
        byUsername &&
        result.error.graphQLErrors[0]?.extensions?.code ===
          "VPN_SIGN_IN_REFUSED";
      setError(
        refusedUsername
          ? t("next.login.invalid")
          : await namedRefusal(result.error),
      );
      return;
    }
    const answer: VpnSignInResult | undefined =
      account === null
        ? result.data?.linkVpnProviderAccount
        : result.data?.signInVpnProviderAccount;
    if (answer) {
      handle(answer);
    }
  };

  const verificationLink =
    verification && /^https:\/\//i.test(verification.url)
      ? verification.url
      : null;

  const fields: FieldSpec[] = [
    account === null
      ? {
          id: "vpnProvider",
          label: t("next.vpn.provider"),
          help: provider ? providerHelp(t, provider.id) : undefined,
          control: {
            kind: "select",
            value: providerId,
            options: [
              ...(providerId === ""
                ? [{ value: "", label: t("next.vpn.chooseProvider") }]
                : []),
              ...providers.map((entry) => ({
                value: entry.id,
                label: entry.name,
              })),
            ],
            onChange: (next) => {
              setProviderId(next as VpnProvider["id"]);
              setTotpAsked(false);
              setVerification(null);
              setError(null);
            },
          },
        }
      : {
          id: "vpnAccount",
          label: t("next.vpn.account"),
          control: { kind: "static", value: account.label },
        },
    ...(account === null
      ? [
          {
            id: "vpnLabel",
            label: t("next.vpn.label"),
            help: t("next.vpn.labelHelp"),
            control: {
              kind: "text" as const,
              mono: false,
              value: label,
              placeholder: provider?.name,
              onChange: setLabel,
            },
          },
        ]
      : []),
    ...(configures
      ? [
          {
            id: "vpnConfig",
            label: t("next.vpn.config"),
            help: t("next.vpn.configHelp"),
            stacked: true,
            control: {
              kind: "custom" as const,
              control: (
                <div className="flex flex-col items-start gap-2">
                  <TextArea
                    label={t("next.vpn.config")}
                    secret
                    rows={8}
                    value={config}
                    className="w-full"
                    placeholder={
                      "[Interface]\nPrivateKey = …\nAddress = 10.2.0.2/32\n\n[Peer]\nPublicKey = …\nEndpoint = …:51820"
                    }
                    onChange={setConfig}
                    testId={testIds.field("vpnConfig")}
                  />
                  <input
                    ref={fileRef}
                    type="file"
                    accept=".conf,.txt,text/plain"
                    aria-label={t("next.vpn.chooseConfig")}
                    className="hidden"
                    onChange={(event) => {
                      const file = event.target.files?.[0];
                      // Cleared so the same file, corrected, can be chosen again.
                      event.target.value = "";
                      if (file) {
                        void readConfigFile(file);
                      }
                    }}
                  />
                  <SecondaryButton
                    icon="chooseFile"
                    onClick={() => fileRef.current?.click()}
                  >
                    {t("next.vpn.chooseConfig")}
                  </SecondaryButton>
                </div>
              ),
            },
          },
        ]
      : []),
  ];

  const signInFields: FieldSpec[] = signsIn
    ? [
        {
          id: "vpnEmail",
          label: t(byUsername ? "next.proxies.username" : "next.vpn.email"),
          control: {
            kind: "text",
            mono: false,
            secret: true,
            value: email,
            onChange: setEmail,
          },
        },
        {
          id: "vpnPassword",
          label: t("next.vpn.password"),
          control: {
            kind: "text",
            type: "password",
            secret: true,
            value: password,
            onChange: setPassword,
          },
        },
        ...(totpAsked
          ? [
              {
                id: "vpnTotp",
                label: t("next.vpn.totp"),
                control: {
                  kind: "text" as const,
                  secret: true,
                  value: totp,
                  className: "w-[110px]",
                  onChange: (next: string) =>
                    setTotp(next.replace(/\D/g, "").slice(0, 6)),
                },
              },
            ]
          : []),
        ...(verification
          ? [
              {
                id: "vpnVerification",
                label: t("next.vpn.verification"),
                control: {
                  kind: "custom" as const,
                  control: verificationLink ? (
                    <a
                      href={verificationLink}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="text-wv-accent underline"
                    >
                      {t("next.vpn.openVerification")}
                    </a>
                  ) : (
                    "—"
                  ),
                },
              },
              {
                id: "vpnVerificationToken",
                label: t("next.vpn.verificationToken"),
                control: {
                  kind: "text" as const,
                  secret: true,
                  value: verification.token,
                  onChange: (next: string) =>
                    setVerification((current) =>
                      current ? { ...current, token: next.trim() } : current,
                    ),
                },
              },
              {
                id: "vpnVerificationKind",
                label: t("next.vpn.verificationKind"),
                control: {
                  kind: "select" as const,
                  value: verification.kind,
                  options: verification.methods.map((method) => ({
                    value: method,
                    label: method,
                  })),
                  onChange: (next: string) =>
                    setVerification((current) =>
                      current ? { ...current, kind: next } : current,
                    ),
                },
              },
            ]
          : []),
      ]
    : [];

  const sections: EditorSection[] = [
    {
      id: "vpnLink",
      title: account === null ? t("next.vpn.link") : t("next.vpn.signInAgain"),
      fields,
      body:
        configProblems.length === 0 ? undefined : (
          <ul
            role="alert"
            className="flex flex-col gap-1 px-4 pb-3 text-[12.5px] leading-[1.5] text-wv-error-text sm:px-6"
          >
            {configProblems.map((problem) => (
              <li key={problem}>{problem}</li>
            ))}
          </ul>
        ),
    },
    ...(signsIn
      ? [
          {
            id: "vpnSignIn",
            title: t("next.vpn.signIn"),
            note: t("next.vpn.signInNote"),
            fields: signInFields,
          },
        ]
      : []),
  ];

  return (
    <RecordEditor
      open
      title={account === null ? t("next.vpn.link") : t("next.vpn.signInAgain")}
      note={account === null ? undefined : (provider?.name ?? account.provider)}
      width={620}
      sections={sections}
      error={error}
      busy={busy}
      saveLabel={
        account === null ? t("next.vpn.linkAction") : t("next.vpn.signInAction")
      }
      onSave={() => void save()}
      onDismiss={onClose}
    />
  );
}

/**
 * Pick servers from a linked account and make a WireGuard proxy of each:
 * the account (skipped when there is one), the filters its provider offers,
 * a page of servers, then the chosen ones together. The daemon makes the
 * proxies; the browser sends only the chosen servers.
 */
export function VpnServerPicker({
  accounts,
  onCreated,
}: {
  accounts: readonly Pick<VpnAccount, "id" | "label" | "provider">[];
  /** The proxies were made. */
  onCreated: () => void;
}) {
  const t = useTranslate();
  const namedRefusal = useNamedRefusal();
  const providers = useProviders();
  const [accountId, setAccountId] = useState<number | null>(
    accounts.length === 1 ? (accounts[0]?.id ?? null) : null,
  );
  const [filter, setFilter] = useState<VpnPickerFilter>(EMPTY_PICKER_FILTER);
  const [nameDraft, setNameDraft] = useState("");
  const [offset, setOffset] = useState(0);
  const [selected, setSelected] = useState<string[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [{ fetching: creating }, create] = useMutation(
    CREATE_PROXIES_FROM_VPN_SERVERS_MUTATION,
  );

  const account = accounts.find((entry) => entry.id === accountId) ?? null;
  const provider = providers.find((entry) => entry.id === account?.provider);
  const supported = provider?.filters ?? [];
  const input = serverFilterInput(filter, supported);
  const [{ data, fetching, error: listError }] = useQuery<{
    vpnProviderServers: { total: number; items: VpnServer[] };
  }>({
    query: VPN_SERVERS_QUERY,
    variables: {
      accountId: accountId ?? 0,
      filter: input,
      limit: VPN_SERVER_PAGE,
      offset,
    },
    pause: accountId === null || !provider,
  });
  const servers = data?.vpnProviderServers.items ?? [];
  const total = data?.vpnProviderServers.total ?? 0;
  const range = pageRange(offset, servers.length, total);

  const narrow = (next: VpnPickerFilter) => {
    setFilter(next);
    setOffset(0);
  };
  const setText = (kind: VpnTextFilter, value: string) => {
    const text = { ...filter.text, [kind]: value };
    if (kind === "COUNTRY") {
      for (const other of TEXT_FILTERS) {
        if (clearsWithCountry(other)) delete text[other];
      }
    }
    narrow({ ...filter, text });
  };
  const commitName = () => {
    if (nameDraft.trim() !== filter.name.trim()) {
      narrow({ ...filter, name: nameDraft });
    }
  };

  const confirm = async () => {
    if (accountId === null || selected.length === 0) return;
    setError(null);
    const result = await create({ accountId, endpoints: selected });
    if (result.error) {
      setError(await namedRefusal(result.error));
      return;
    }
    onCreated();
  };

  return (
    <div className="flex flex-col gap-3">
      {accounts.length > 1 ? (
        <Select
          label={t("next.vpn.account")}
          value={accountId === null ? "" : String(accountId)}
          placeholder={t("next.vpn.chooseAccount")}
          options={accounts.map((entry) => ({
            value: String(entry.id),
            label: entry.label,
          }))}
          onChange={(next) => {
            setAccountId(Number(next));
            setFilter(EMPTY_PICKER_FILTER);
            setNameDraft("");
            setOffset(0);
            setSelected([]);
          }}
          className="w-full"
        />
      ) : null}
      {account && provider ? (
        <>
          <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
            {TEXT_FILTERS.filter((kind) => supported.includes(kind)).map(
              (kind) => (
                <TextFilterSelect
                  key={kind}
                  accountId={account.id}
                  kind={kind}
                  country={filter.text.COUNTRY}
                  value={filter.text[kind] ?? ""}
                  label={t(TEXT_FILTER_LABELS[kind])}
                  onChange={(next) => setText(kind, next)}
                />
              ),
            )}
            {supported.includes("NAME") ? (
              <TextField
                label={t("next.vpn.name")}
                placeholder={t("next.vpn.name")}
                mono={false}
                value={nameDraft}
                onChange={setNameDraft}
                onBlur={commitName}
                onKeyDown={(event) => {
                  if (event.key === "Enter") commitName();
                }}
                className="w-full"
              />
            ) : null}
          </div>
          {FLAG_FILTERS.some((flag) => supported.includes(flag)) ? (
            <div className="flex flex-wrap gap-x-4 gap-y-2 text-[12.5px]">
              {FLAG_FILTERS.filter((flag) => supported.includes(flag)).map(
                (flag) => {
                  const on = filter.flags.includes(flag);
                  return (
                    <label key={flag} className="flex items-center gap-2">
                      <CheckBox
                        checked={on}
                        label={t(FLAG_LABELS[flag])}
                        onChange={(next) =>
                          narrow({
                            ...filter,
                            flags: next
                              ? [...filter.flags, flag]
                              : filter.flags.filter((entry) => entry !== flag),
                          })
                        }
                      />
                      <span className="text-wv-secondary">
                        {t(FLAG_LABELS[flag])}
                      </span>
                    </label>
                  );
                },
              )}
            </div>
          ) : null}
          <div
            role="group"
            aria-label={t("next.vpn.servers")}
            className="flex max-h-[320px] flex-col overflow-y-auto border border-wv-hairline"
          >
            {listError ? (
              <div className="px-3 py-3 text-[12.5px] text-wv-error-text">
                {listError.message}
              </div>
            ) : servers.length === 0 ? (
              <div className="px-3 py-3 text-[12.5px] text-wv-muted">
                {fetching ? t("next.common.loading") : t("next.vpn.noServers")}
              </div>
            ) : (
              servers.map((server) => {
                const on = selected.includes(server.endpoint);
                const full =
                  !on && selected.length >= MAX_VPN_SERVERS_PER_CREATE;
                return (
                  <label
                    key={server.endpoint}
                    className="flex items-center gap-3 border-b border-wv-hairline px-3 py-2 text-[12.5px] last:border-b-0"
                  >
                    <CheckBox
                      checked={on}
                      disabled={full}
                      label={t("next.common.selectItem", {
                        name: server.name,
                      })}
                      onChange={() =>
                        setSelected((current) =>
                          toggleServer(current, server.endpoint),
                        )
                      }
                    />
                    <span className="flex min-w-0 flex-1 flex-col">
                      <span className="truncate text-wv-fg">{server.name}</span>
                      <span className="truncate text-[11px] text-wv-muted">
                        {[server.country, server.city]
                          .filter(Boolean)
                          .join(" · ")}
                      </span>
                    </span>
                    <span className="flex flex-wrap justify-end gap-1 text-[10.5px] text-wv-muted">
                      {serverFlags(server).map((flag) => (
                        <span
                          key={flag}
                          className="border border-wv-hairline px-1"
                        >
                          {t(FLAG_LABELS[flag])}
                        </span>
                      ))}
                    </span>
                  </label>
                );
              })
            )}
          </div>
          <div className="flex flex-wrap items-center justify-between gap-2 text-[12px] text-wv-muted">
            <span>{total > 0 ? t("next.vpn.pageRange", range) : null}</span>
            <span className="flex gap-2">
              <SecondaryButton
                icon="previous"
                className="h-7 px-2"
                disabled={offset === 0}
                onClick={() => setOffset(Math.max(0, offset - VPN_SERVER_PAGE))}
              >
                {t("next.vpn.previousPage")}
              </SecondaryButton>
              <SecondaryButton
                icon="next"
                className="h-7 px-2"
                disabled={offset + servers.length >= total}
                onClick={() => setOffset(offset + VPN_SERVER_PAGE)}
              >
                {t("next.vpn.nextPage")}
              </SecondaryButton>
            </span>
          </div>
          {error === null ? null : (
            <div
              role="alert"
              className="text-[12.5px] leading-[1.5] text-wv-error-text"
            >
              {error}
            </div>
          )}
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="text-[12px] text-wv-muted">
              {t("next.vpn.selected", {
                count: selected.length,
                max: MAX_VPN_SERVERS_PER_CREATE,
              })}
            </span>
            <PrimaryButton
              icon="add"
              disabled={selected.length === 0 || creating}
              onClick={() => void confirm()}
            >
              {t("next.vpn.create")}
            </PrimaryButton>
          </div>
        </>
      ) : null}
    </div>
  );
}

/** One text filter, offering the values the account's servers have. */
function TextFilterSelect({
  accountId,
  kind,
  country,
  value,
  label,
  onChange,
}: {
  accountId: number;
  kind: VpnTextFilter;
  /** The country chosen, which narrows the regions and cities offered. */
  country: string | undefined;
  value: string;
  label: string;
  onChange: (next: string) => void;
}) {
  const t = useTranslate();
  const isCountry = kind === "COUNTRY";
  const [{ data: countries }] = useQuery<{
    vpnServerCountries: { name: string; servers: number }[];
  }>({
    query: VPN_SERVER_COUNTRIES_QUERY,
    variables: { accountId },
    pause: !isCountry,
  });
  const [{ data: values }] = useQuery<{
    vpnServerAttributeValues: { value: string; servers: number }[];
  }>({
    query: VPN_SERVER_VALUES_QUERY,
    variables: {
      accountId,
      attribute: kind,
      country: clearsWithCountry(kind) ? (country ?? null) : null,
    },
    pause: isCountry,
  });
  const choices = isCountry
    ? (countries?.vpnServerCountries ?? []).map((entry) => ({
        value: entry.name,
        servers: entry.servers,
      }))
    : (values?.vpnServerAttributeValues ?? []);
  return (
    <Select
      label={label}
      value={value}
      options={[
        { value: "", label: `${label}: ${t("next.vpn.any")}` },
        ...choices.map((choice) => ({
          value: choice.value,
          label: `${choice.value} (${choice.servers})`,
        })),
      ]}
      onChange={onChange}
      className="w-full"
    />
  );
}
