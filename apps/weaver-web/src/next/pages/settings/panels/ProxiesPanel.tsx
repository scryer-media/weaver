// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useId, useRef, useState } from "react";
import { useNavigate } from "react-router";
import { torrentsAvailable } from "@/next/data/torrents-shown";
import { useTorrentsState } from "@/next/data/use-torrents-shown";
import { useMutation, useQuery } from "urql";
import {
  DELETE_PROXY_MUTATION,
  I2P_SUPPORT_QUERY,
  PROXY_PROFILES_QUERY,
  RESET_PROXY_TRUST_MUTATION,
  SAVE_PROXY_MUTATION,
} from "@/graphql/proxies";
import {
  VPN_LINKED_ACCOUNTS_QUERY,
  VPN_PROXY_ORIGINS_QUERY,
} from "@/graphql/vpn-accounts";
import {
  proxyOrigins,
  type ProxyOrigin,
  type VpnAccount,
  type VpnProxyLink,
} from "@/lib/vpn-accounts";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { i2pModeChoices, i2pProxyInput, tunnelRanges } from "@/lib/i2p";
import {
  I2P_DEFAULT_TUNNELS,
  I2P_SAM_PORT,
  proxyLabel,
  proxyLabels,
  type I2pMode,
  type I2pTunnels,
  type ProxyKind,
  type ProxyProfile,
} from "@/lib/proxies";
import {
  MAX_DNS_SERVERS,
  SYSTEM_DNS_PROFILE_ID,
  dnsProfileName,
  isIpv4,
  isIpv6,
} from "@/lib/dns";
import { settingsIds, testIds } from "@/next/testids";
import { cn } from "@/lib/utils";
import { useNamedRefusal } from "../../../features/networking/refusal-names";
import { TestViaDialog } from "../../../features/networking/TestViaDialog";
import { useProxyNameProfiles } from "../../../features/networking/dns-choices";
import {
  WIREGUARD_KEY,
  parseWireguardConfig,
  stripConfigAssignment,
  wireguardConfigProblems,
  type WireguardConfigProblem,
} from "@/lib/wireguard-config";
import { Square } from "../../../components/chrome";
import { RecordStatus } from "../../../components/cards";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import {
  RecordEditor,
  type EditorSection,
} from "../../../components/RecordEditor";
import {
  DangerButton,
  SecondaryButton,
  Segmented,
  TextArea,
  TextField,
} from "../../../components/controls";
import { Cell } from "../../../components/rows";
import { WV } from "../../../data/palette";
import {
  SettingsBlocks,
  type FieldControl,
  type FieldSpec,
  type SettingsBlock,
} from "../framework";
import {
  PROVIDER_ACCOUNTS_BLOCK,
  VpnServerPicker,
  useProviderAccountsBlock,
} from "./VpnAccounts";

/**
 * Proxies: the tunnels a provider or a feed may be routed through.
 *
 * Secrets are write-only — the daemon reports only whether it holds one — so
 * every secret field is blank on open and an untouched field is never sent. A
 * stored optional secret can be cleared, which sends `null` for it.
 * A WireGuard profile starts from a configuration file, uploaded or pasted,
 * which is how anyone actually has these details to hand, or from an empty
 * form. SSH signs in with an Ed25519 or ML-DSA key and nothing else, so it
 * has no password.
 */

const SECRET_KEYS = [
  "username",
  "password",
  "privateKey",
  "passphrase",
  "presharedKey",
] as const;
type SecretKey = (typeof SECRET_KEYS)[number];

interface ProxyForm {
  name: string;
  kind: ProxyKind;
  enabled: boolean;
  host: string;
  port: number;
  /** WireGuard: the tunnel's own DNS servers, one per line. */
  dnsServers: string;
  /** The proxy name profile that finds this proxy's address when it is a name; 0 is System. */
  dnsProfileId: number;
  addresses: string;
  peerPublicKey: string;
  mtu: string;
  keepaliveSeconds: string;
  natpmp: boolean;
  forwardedPort: string;
  timeoutSeconds: number;
  /** I2P: the tunnels the router builds. */
  i2p: I2pTunnels;
  /** I2P: which router the proxy uses. */
  i2pMode: I2pMode;
  /** A string replaces the stored secret, `null` clears it, absent keeps it. */
  secrets: Partial<Record<SecretKey, string | null>>;
}

const KINDS: { value: string; label: string }[] = (
  [
    "WIRE_GUARD",
    "SOCKS5",
    "HTTP_CONNECT",
    "HTTP3_CONNECT",
    "SSH",
    "I2P",
  ] as ProxyKind[]
).map((kind) => ({ value: kind, label: proxyLabels[kind] }));

const DEFAULT_PORTS: Record<ProxyKind, number> = {
  HTTP_CONNECT: 3128,
  HTTP3_CONNECT: 443,
  SOCKS5: 1080,
  SSH: 22,
  WIRE_GUARD: 51820,
  I2P: I2P_SAM_PORT,
};

const MTU_DEFAULT = 1280;
/** The daemon accepts a connect timeout of 1–300 seconds. */
const TIMEOUT_MAX = 300;
const KEEPALIVE_DEFAULT = 25;
/** The largest configuration read: no real one comes near it. */
const CONFIG_MAX = 65536;
/** Where a WireGuard profile's details come from; "account" makes proxies from a linked provider account's servers. */
type WireguardStart = "upload" | "paste" | "manual" | "account";
const CONFIG_KEYS = {
  privateKey: ["privatekey"],
  presharedKey: ["presharedkey"],
  peerPublicKey: ["publickey", "peerpublickey"],
  endpoint: ["endpoint"],
  mtu: ["mtu"],
  keepalive: ["persistentkeepalive", "keepalive"],
  list: ["address", "addresses", "dns"],
} as const;

const NEW_PROXY: ProxyForm = {
  name: "",
  kind: "WIRE_GUARD",
  enabled: true,
  host: "",
  port: DEFAULT_PORTS.WIRE_GUARD,
  dnsServers: "",
  dnsProfileId: SYSTEM_DNS_PROFILE_ID,
  addresses: "",
  peerPublicKey: "",
  mtu: "",
  keepaliveSeconds: "",
  natpmp: false,
  forwardedPort: "",
  timeoutSeconds: 30,
  i2p: I2P_DEFAULT_TUNNELS,
  i2pMode: "EXTERNAL",
  secrets: {},
};

/** One entry per line or comma; a pasted `Address = …` line counts as its value. */
function splitList(value: string): string[] {
  return value
    .split(/\r?\n/)
    .flatMap((line) =>
      stripConfigAssignment(line, CONFIG_KEYS.list).split(/[\s,]+/),
    )
    .filter(Boolean);
}

/** A number out of a pasted `MTU = 1280` line, or out of a bare `1280`. */
function digits(value: string, keys: readonly string[]): string {
  return stripConfigAssignment(value, keys).replace(/\D/g, "");
}

function splitEndpoint(raw: string): { host: string; port?: number } {
  const value = stripConfigAssignment(raw, CONFIG_KEYS.endpoint);
  const match = /^(?:\[([^\]]+)\]|([^:\s]+))(?::(\d+))?$/.exec(value);
  return match
    ? {
        host: match[1] ?? match[2] ?? value,
        port: match[3] ? Number(match[3]) : undefined,
      }
    : { host: value };
}

function formFor(profile: ProxyProfile): ProxyForm {
  return {
    name: profile.name,
    kind: profile.kind,
    enabled: profile.enabled,
    host: profile.host,
    port: profile.port,
    dnsServers: profile.dnsServers.join("\n"),
    dnsProfileId: profile.dnsProfileId ?? SYSTEM_DNS_PROFILE_ID,
    addresses: profile.tunnelAddresses.join("\n"),
    peerPublicKey: profile.peerPublicKey ?? "",
    mtu: profile.mtu ? String(profile.mtu) : "",
    keepaliveSeconds:
      profile.keepaliveSeconds == null ? "" : String(profile.keepaliveSeconds),
    natpmp: profile.natpmp,
    forwardedPort:
      profile.forwardedPort == null ? "" : String(profile.forwardedPort),
    timeoutSeconds: profile.timeoutSeconds,
    i2p: profile.i2p ?? I2P_DEFAULT_TUNNELS,
    i2pMode: profile.i2pMode ?? "EXTERNAL",
    secrets: {},
  };
}

/** A line copied out of a configuration is worth as much as the bare value. */
function normalized(form: ProxyForm): ProxyForm {
  if (form.kind !== "WIRE_GUARD") {
    return form;
  }
  const endpoint = splitEndpoint(form.host);
  const secrets = { ...form.secrets };
  for (const key of ["privateKey", "presharedKey"] as const) {
    const value = secrets[key];
    if (typeof value === "string") {
      const bare = stripConfigAssignment(value, CONFIG_KEYS[key]);
      if (bare) {
        secrets[key] = bare;
      } else {
        delete secrets[key];
      }
    }
  }
  return {
    ...form,
    host: endpoint.host,
    port: endpoint.port ?? form.port,
    peerPublicKey: stripConfigAssignment(
      form.peerPublicKey,
      CONFIG_KEYS.peerPublicKey,
    ),
    secrets,
  };
}

function wireguardProblem(
  t: Translate,
  form: ProxyForm,
  profile: ProxyProfile | null,
): string | null {
  const privateKey = form.secrets.privateKey ?? "";
  if (!privateKey && !profile?.hasPrivateKey) {
    return t("next.proxies.needsPrivateKey");
  }
  const keys: [string, string][] = [
    ["next.proxies.malformedPrivateKey", privateKey],
    ["next.proxies.malformedPeerKey", form.peerPublicKey],
    ["next.proxies.malformedPresharedKey", form.secrets.presharedKey ?? ""],
  ];
  const malformed = keys.find(([, key]) => key && !WIREGUARD_KEY.test(key));
  if (malformed) {
    return t(malformed[0]);
  }
  if (!form.peerPublicKey) {
    return t("next.proxies.needsPeerKey");
  }
  if (splitList(form.addresses).length === 0) {
    return t("next.proxies.needsAddress");
  }
  const dnsServers = splitList(form.dnsServers);
  if (dnsServers.length > MAX_DNS_SERVERS) {
    return t("next.dns.tooMany", { count: MAX_DNS_SERVERS });
  }
  if (dnsServers.some((server) => !isIpv4(server) && !isIpv6(server))) {
    return t("next.proxies.tunnelDnsBad");
  }
  return null;
}

type ProxyOriginsData = {
  vpnProviderAccounts: { id: number; label: string }[];
  vpnProxyLinks: VpnProxyLink[];
};

/** Which proxies were made from a linked account's servers, and whether each server is still listed. */
function useProxyOrigins() {
  const [{ data }, reexecute] = useQuery<ProxyOriginsData>({
    query: VPN_PROXY_ORIGINS_QUERY,
  });
  const origins = data
    ? proxyOrigins(data.vpnProviderAccounts, data.vpnProxyLinks)
    : new Map<number, ProxyOrigin>();
  return {
    origins,
    reload: () => void reexecute({ requestPolicy: "network-only" }),
  };
}

/** A proxy's account and server, and the flag when its server is no longer listed. */
function OriginLine({ t, origin }: { t: Translate; origin: ProxyOrigin }) {
  return (
    <span className="block truncate text-[11px]">
      {t("next.vpn.originValue", {
        account: origin.account,
        server: origin.server ?? "—",
      })}
      {origin.listed ? null : (
        <span className="ml-2 text-wv-error-text">
          {t("next.vpn.notListed")}
        </span>
      )}
    </span>
  );
}

function proxyInput(form: ProxyForm) {
  // An I2P proxy takes no credentials: anything typed under another type stays unsent.
  const secrets = form.kind === "I2P" ? {} : { ...form.secrets };
  if (form.kind === "SSH") {
    // Typed while the profile was still another type; SSH takes none.
    delete secrets.password;
  }
  return {
    name: form.name.trim(),
    kind: form.kind,
    enabled: form.enabled,
    ...(form.kind === "I2P"
      ? i2pProxyInput(form.i2pMode, form.host, form.port, form.i2p)
      : { host: form.host.trim(), port: form.port }),
    dnsServers: form.kind === "WIRE_GUARD" ? splitList(form.dnsServers) : [],
    dnsProfileId: form.dnsProfileId,
    tunnelAddresses: splitList(form.addresses),
    peerPublicKey: form.peerPublicKey || null,
    mtu: Number(form.mtu || MTU_DEFAULT),
    keepaliveSeconds: Number(form.keepaliveSeconds || KEEPALIVE_DEFAULT),
    natpmp: form.kind === "WIRE_GUARD" && form.natpmp,
    forwardedPort:
      form.kind === "WIRE_GUARD" && !form.natpmp && form.forwardedPort
        ? Number(form.forwardedPort)
        : null,
    timeoutSeconds: form.timeoutSeconds,
    ...secrets,
  };
}

/** The built-in I2P router's own settings page. */
const I2P_ROUTER_PAGE = "/settings/torrents/i2p";

/**
 * Opens the router's page, which is there only while the server has
 * torrents; `null` while it has none, where nothing leads to it.
 */
function useOpenRouter(): (() => void) | null {
  const navigate = useNavigate();
  const there = torrentsAvailable(useTorrentsState());
  return there ? () => void navigate(I2P_ROUTER_PAGE) : null;
}

export function ProxiesPanel({ onChanged }: { onChanged?: () => void }) {
  const t = useTranslate();
  const [{ data, fetching }, reexecute] = useQuery<{
    proxyProfiles: ProxyProfile[];
  }>({
    query: PROXY_PROFILES_QUERY,
  });
  const [editingId, setEditingId] = useState<number | "new" | null>(null);
  const openRouter = useOpenRouter();
  const [testingId, setTestingId] = useState<number | null>(null);
  const [removing, setRemoving] = useState<ProxyProfile | null>(null);
  const [removeError, setRemoveError] = useState<string | null>(null);
  const [{ fetching: removeBusy }, deleteProxy] = useMutation(
    DELETE_PROXY_MUTATION,
  );
  const namedRefusal = useNamedRefusal();
  const { origins, reload: reloadOrigins } = useProxyOrigins();
  const changed = () => {
    void reexecute({ requestPolicy: "network-only" });
    reloadOrigins();
    onChanged?.();
  };
  const accounts = useProviderAccountsBlock({ onChanged: changed });
  // Each proxy's last test in this session, in one sentence.
  const [health, setHealth] = useState<Record<number, string>>({});

  const profiles = data?.proxyProfiles ?? [];
  // Profile names are read only when a proxy follows one other than System.
  const dnsNames = useProxyNameProfiles(
    profiles.some((profile) => profile.dnsProfileId !== SYSTEM_DNS_PROFILE_ID),
  );
  const foundWithName = (id: number) =>
    dnsNames?.find((choice) => choice.id === id)?.name ??
    t("next.proxies.dnsProfileNumber", { id });
  const endpoint = (profile: ProxyProfile) =>
    profile.i2pMode === "BUILT_IN"
      ? t("next.proxies.i2pModeBuiltIn")
      : `${profile.host}:${profile.port}`;
  const editing =
    typeof editingId === "number"
      ? (profiles.find((profile) => profile.id === editingId) ?? null)
      : null;

  const blocks: SettingsBlock[] = [
    {
      kind: "table",
      id: "proxies",
      title: t("next.settings.panel.proxies"),
      touchCards: true,
      columns: "minmax(0, 1fr) 150px minmax(0, 1fr) minmax(0, 1fr) 240px",
      headers: [
        t("next.proxies.name"),
        t("next.proxies.type"),
        t("next.proxies.endpoint"),
        t("next.proxies.lastTest"),
        "",
      ],
      empty: t("next.proxies.empty"),
      add: { label: t("next.proxies.add"), onClick: () => setEditingId("new") },
      onRowClick: (id) => {
        const profile = profiles.find((entry) => String(entry.id) === id);
        if (profile) {
          setEditingId(profile.id);
        }
      },
      rows: profiles.map((profile) => ({
        id: String(profile.id),
        searchText: `${profile.name} ${proxyLabel(t, profile)} ${profile.host}`,
        touch: {
          name: profile.name,
          status: (
            <RecordStatus color={profile.enabled ? WV.ok : WV.inert}>
              {health[profile.id] ??
                (profile.enabled
                  ? t("next.networking.enabled")
                  : t("next.networking.disabled"))}
            </RecordStatus>
          ),
          lines: [
            `${proxyLabel(t, profile)} · ${endpoint(profile)}`,
            ...(profile.dnsProfileId === SYSTEM_DNS_PROFILE_ID
              ? []
              : [
                  <span
                    key="dns"
                    data-testid={settingsIds.proxyDnsProfile(profile.id)}
                  >
                    {t("next.proxies.dnsProfileDetail", {
                      name: foundWithName(profile.dnsProfileId),
                    })}
                  </span>,
                ]),
            ...(origins.has(profile.id)
              ? [
                  <OriginLine
                    key="origin"
                    t={t}
                    origin={origins.get(profile.id)!}
                  />,
                ]
              : []),
          ],
          actions: (
            <>
              <SecondaryButton
                icon="test"
                onClick={() => setTestingId(profile.id)}
              >
                {t("next.proxies.testVia")}
              </SecondaryButton>
              <DangerButton icon="remove" onClick={() => setRemoving(profile)}>
                {t("next.common.remove")}
              </DangerButton>
            </>
          ),
        },
        cells: [
          <span key="name" className="flex min-w-0 items-center gap-[10px]">
            <Square color={profile.enabled ? WV.ok : WV.inert} />
            <span className="min-w-0 truncate">{profile.name}</span>
          </span>,
          <Cell key="kind" className="text-wv-secondary">
            {proxyLabel(t, profile)}
          </Cell>,
          <Cell key="host" mono className="text-wv-muted">
            {endpoint(profile)}
            {profile.dnsProfileId === SYSTEM_DNS_PROFILE_ID ? null : (
              <span
                className="block truncate text-[11px]"
                data-testid={settingsIds.proxyDnsProfile(profile.id)}
              >
                {t("next.proxies.dnsProfileDetail", {
                  name: foundWithName(profile.dnsProfileId),
                })}
              </span>
            )}
            {origins.has(profile.id) ? (
              <OriginLine t={t} origin={origins.get(profile.id)!} />
            ) : null}
          </Cell>,
          <Cell
            key="health"
            mono
            className="text-wv-muted"
            title={health[profile.id]}
          >
            {health[profile.id] ?? "—"}
          </Cell>,
          <span
            key="actions"
            className="ml-auto flex flex-wrap items-center justify-end gap-2"
            onClick={(event) => event.stopPropagation()}
          >
            <SecondaryButton
              icon="test"
              className="h-7 px-2"
              onClick={() => setTestingId(profile.id)}
            >
              {t("next.proxies.testVia")}
            </SecondaryButton>
            <SecondaryButton
              icon="edit"
              className="h-7 px-2"
              onClick={() => setEditingId(profile.id)}
            >
              {t("next.common.edit")}
            </SecondaryButton>
            <DangerButton
              icon="remove"
              className="h-7 px-2"
              onClick={() => setRemoving(profile)}
            >
              {t("next.common.remove")}
            </DangerButton>
          </span>,
        ],
      })),
    },
    // Trust, identity and history outlive the last proxy using this router.
    ...(openRouter ? [routerBlock(openRouter)] : []),
    accounts.block,
  ];

  function routerBlock(open: () => void) {
    return {
      kind: "custom" as const,
      id: "i2p-router",
      title: t("next.i2p.shared"),
      searchText: `I2P DNS ${t("next.i2p.list")} ${t("next.i2p.relay")}`,
      body: (
        <div className="flex flex-wrap items-center justify-between gap-3 px-4 py-3 sm:px-6">
          <span className="text-[13px] text-wv-secondary">
            {t("next.i2p.list")} · {t("next.bandwidth.limits")} ·{" "}
            {t("next.i2p.relay")}
          </span>
          <SecondaryButton
            testId={testIds.tableAction("i2p-router")}
            icon="edit"
            onClick={open}
          >
            {t("next.common.edit")}
          </SecondaryButton>
        </div>
      ),
    };
  }

  return (
    <>
      <SettingsBlocks blocks={blocks} loading={fetching && !data} />
      {accounts.dialogs}

      {editingId === null ? null : (
        <ProxyEditor
          key={editingId}
          id={editingId}
          profile={editing}
          origin={
            typeof editingId === "number" ? origins.get(editingId) : undefined
          }
          onClose={() => setEditingId(null)}
          onChanged={changed}
          onBuiltIn={() => {
            setEditingId(null);
            openRouter?.();
          }}
          onShowAccounts={() => {
            setEditingId(null);
            document
              .querySelector(
                `[data-testid="${testIds.section(PROVIDER_ACCOUNTS_BLOCK)}"]`,
              )
              ?.scrollIntoView({ behavior: "smooth", block: "start" });
          }}
        />
      )}

      {testingId === null ? null : (
        <TestViaDialog
          key={testingId}
          subject={{ proxy: testingId }}
          onTested={(summary) =>
            setHealth((current) => ({ ...current, [testingId]: summary }))
          }
          onClose={() => setTestingId(null)}
        />
      )}

      <ConfirmDialog
        open={removing !== null}
        title={t("next.proxies.remove")}
        note={removing?.name}
        busy={removeBusy}
        confirmLabel={t("next.proxies.remove")}
        body={
          <>
            {t("next.proxies.removeBody")}
            {removeError === null ? null : (
              <span
                role="alert"
                className="mt-3 block text-[12.5px] text-wv-error-text"
              >
                {removeError}
              </span>
            )}
          </>
        }
        onConfirm={() => {
          if (removing) {
            void deleteProxy({ id: removing.id }).then(async (result) => {
              if (result.error) {
                setRemoveError(await namedRefusal(result.error));
                return;
              }
              setRemoving(null);
              setRemoveError(null);
              changed();
            });
          }
        }}
        onDismiss={() => {
          setRemoving(null);
          setRemoveError(null);
        }}
      />
    </>
  );
}

/**
 * A stored proxy's editor, opened by its id from outside the proxies table:
 * a proxy picked in the network flow. It reads the profiles itself, because
 * an editor needs more of a profile than a diagram does.
 */
export function ProxyEditorFor({
  id,
  onClose,
  onChanged,
}: {
  id: number;
  onClose: () => void;
  onChanged: () => void;
}) {
  const [{ data }, reexecute] = useQuery<{ proxyProfiles: ProxyProfile[] }>({
    query: PROXY_PROFILES_QUERY,
  });
  const { origins } = useProxyOrigins();
  const openRouter = useOpenRouter();
  const profile = data?.proxyProfiles.find((candidate) => candidate.id === id);
  return profile ? (
    <ProxyEditor
      id={id}
      profile={profile}
      origin={origins.get(id)}
      onClose={onClose}
      onBuiltIn={() => {
        onClose();
        openRouter?.();
      }}
      onChanged={() => {
        void reexecute({ requestPolicy: "network-only" });
        onChanged();
      }}
    />
  ) : null;
}

/**
 * One proxy in its editor, mounted while it is open: a stored profile's, or a
 * new one's.
 */
export function ProxyEditor({
  id: editingId,
  profile: editing,
  origin,
  onClose,
  onChanged,
  onSaved,
  onShowAccounts,
  onBuiltIn,
  helperLines = true,
}: {
  id: number | "new";
  /** The stored profile, or null for a proxy that has not been saved yet. */
  profile: ProxyProfile | null;
  /** The linked account and server the proxy was made from, if it was. */
  origin?: ProxyOrigin;
  onClose: () => void;
  /** A save, a removal, or a forgotten host key has landed. */
  onChanged: () => void;
  /** The proxies a save made or changed, by their ids. */
  onSaved?: (ids: number[]) => void;
  /** Leave the editor for the Provider accounts section, where none is linked yet. */
  onShowAccounts?: () => void;
  onBuiltIn?: () => void;
  /** Whether the fields carry the sentences that explain them. */
  helperLines?: boolean;
}) {
  const t = useTranslate();
  const helper = (line: string) => (helperLines ? line : undefined);
  const [, saveProxy] = useMutation<{ saveProxyProfile: { id: number } }>(
    SAVE_PROXY_MUTATION,
  );
  const namedRefusal = useNamedRefusal();
  const [, deleteProxy] = useMutation(DELETE_PROXY_MUTATION);
  const [, resetTrust] = useMutation(RESET_PROXY_TRUST_MUTATION);
  const dnsChoices = useProxyNameProfiles();
  // Only a new proxy can be made from a linked account's servers.
  const [{ data: linked }] = useQuery<{
    vpnProviderAccounts: Pick<VpnAccount, "id" | "label" | "provider">[];
  }>({ query: VPN_LINKED_ACCOUNTS_QUERY, pause: editingId !== "new" });
  const linkedAccounts = linked?.vpnProviderAccounts ?? [];

  const [form, setForm] = useState<ProxyForm>(() =>
    editing ? formFor(editing) : NEW_PROXY,
  );
  const [{ data: support }] = useQuery<{
    i2pRouterStatus: { supported: boolean };
  }>({ query: I2P_SUPPORT_QUERY, pause: form.kind !== "I2P" });
  // A stored profile opens on its details; a new one on the file most people have them in.
  const [start, setStart] = useState<WireguardStart>(
    editing ? "manual" : "upload",
  );
  const [dragging, setDragging] = useState(false);
  const fileNameId = useId();
  const [configText, setConfigText] = useState("");
  const [fileName, setFileName] = useState<string | null>(null);
  const [fileProblems, setFileProblems] = useState<string[]>([]);
  const fileRef = useRef<HTMLInputElement>(null);
  const [note, setNote] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [confirmRemove, setConfirmRemove] = useState<ProxyProfile | null>(null);
  const [confirmTrust, setConfirmTrust] = useState<ProxyProfile | null>(null);

  const patch = (next: Partial<ProxyForm>) =>
    setForm((current) => ({ ...current, ...next }));
  const setSecret = (key: SecretKey, value: string) =>
    setForm((current) => {
      const secrets = { ...current.secrets };
      if (value) {
        secrets[key] = value;
      } else {
        delete secrets[key];
      }
      return { ...current, secrets };
    });
  const setCleared = (key: SecretKey, cleared: boolean) =>
    setForm((current) => {
      const secrets = { ...current.secrets };
      if (cleared) {
        secrets[key] = null;
      } else {
        delete secrets[key];
      }
      return { ...current, secrets };
    });

  /** A secret the daemon holds: blank keeps it, a value replaces it, Clear removes it. */
  const storedSecret = (
    key: SecretKey,
    label: string,
    options: { password?: boolean; multiline?: boolean } = {},
  ): FieldControl => {
    const cleared = form.secrets[key] === null;
    const value = form.secrets[key] ?? "";
    const placeholder = cleared
      ? t("next.proxies.clearedPlaceholder")
      : "••••••••";
    return {
      kind: "custom",
      control: (
        <div className="flex items-start justify-end gap-2">
          {options.multiline ? (
            <TextArea
              label={label}
              value={value}
              rows={3}
              placeholder={placeholder}
              secret
              className="w-[190px]"
              onChange={(next) => setSecret(key, next)}
            />
          ) : (
            <TextField
              label={label}
              value={value}
              type={options.password ? "password" : "text"}
              secret
              placeholder={placeholder}
              className="w-[190px] max-w-full"
              onChange={(next) => setSecret(key, next)}
            />
          )}
          <SecondaryButton onClick={() => setCleared(key, !cleared)}>
            {cleared
              ? t("next.proxies.keepStored")
              : t("next.proxies.clearStored")}
          </SecondaryButton>
        </div>
      ),
    };
  };
  const storedHelp = (key: SecretKey) =>
    form.secrets[key] === null
      ? t("next.proxies.storedCleared")
      : t("next.proxies.storedKeep");

  const describeProblem = (problem: WireguardConfigProblem) =>
    problem.kind === "missing"
      ? t("next.proxies.configMissing", {
          key: problem.key,
          section: problem.section,
        })
      : problem.kind === "key"
        ? t("next.proxies.configBadKey", { key: problem.key })
        : problem.kind === "number"
          ? t("next.proxies.configBadNumber", { key: problem.key })
          : t("next.proxies.configBadEndpoint");

  /** Everything wrong with a configuration, in the order its keys are written. */
  const configProblems = (text: string): string[] => {
    if (text.length > CONFIG_MAX) {
      return [t("next.proxies.configTooLarge")];
    }
    const parsed = parseWireguardConfig(text);
    return parsed
      ? wireguardConfigProblems(parsed).map(describeProblem)
      : [t("next.proxies.configNotWireguard")];
  };

  /**
   * Fill the form from a `wg-quick` configuration that has nothing wrong with
   * it, and open the form for it to be checked.
   *
   * Only what the file names is written, so what it leaves out keeps what the
   * form held, and whatever the file carried that a tunnel proxy has no use
   * for is reported rather than silently dropped.
   */
  const applyConfig = (text: string) => {
    const parsed = parseWireguardConfig(text);
    if (!parsed) {
      return;
    }
    const endpoint = parsed.endpoint ? splitEndpoint(parsed.endpoint) : null;
    const keepalive = /^off$/i.test(parsed.tunnelKeepaliveSeconds)
      ? "0"
      : parsed.tunnelKeepaliveSeconds;
    setError(null);
    setForm((current) => ({
      ...current,
      kind: "WIRE_GUARD",
      host: endpoint?.host || current.host,
      port: endpoint?.port ?? current.port,
      addresses: parsed.tunnelAddresses || current.addresses,
      // The tunnel's DNS servers answer inside it, so they are asked through it.
      ...(parsed.tunnelDnsServers
        ? { dnsServers: splitList(parsed.tunnelDnsServers).join("\n") }
        : {}),
      peerPublicKey: parsed.peerPublicKey || current.peerPublicKey,
      mtu: digits(parsed.tunnelMtu, CONFIG_KEYS.mtu) || current.mtu,
      keepaliveSeconds:
        digits(keepalive, CONFIG_KEYS.keepalive) || current.keepaliveSeconds,
      ...(parsed.natpmp === null ? {} : { natpmp: parsed.natpmp }),
      secrets: {
        ...current.secrets,
        ...(parsed.privateKey ? { privateKey: parsed.privateKey } : {}),
        ...(parsed.presharedKey ? { presharedKey: parsed.presharedKey } : {}),
      },
    }));
    setNote(
      [
        t("next.proxies.configFilled"),
        ...(parsed.peerCount > 1
          ? [t("next.proxies.configPeers", { count: parsed.peerCount })]
          : []),
        ...(parsed.ignored.length
          ? [
              t("next.proxies.configIgnored", {
                fields: parsed.ignored.join(", "),
              }),
            ]
          : []),
        ...(parsed.natpmp === true ? [t("next.proxies.configNatpmpOn")] : []),
        ...(parsed.natpmp === false ? [t("next.proxies.configNatpmpOff")] : []),
        ...(parsed.moderateNat === true
          ? [t("next.proxies.configModerateNat")]
          : []),
      ].join(" "),
    );
    setConfigText("");
    setFileName(null);
    setFileProblems([]);
    setStart("manual");
  };

  const readFile = async (file: File) => {
    setFileName(file.name);
    setFileProblems([]);
    if (file.size > CONFIG_MAX) {
      setFileProblems([t("next.proxies.configTooLarge")]);
      return;
    }
    let content: string;
    try {
      content = await file.text();
    } catch {
      setFileProblems([t("next.proxies.configUnreadable")]);
      return;
    }
    const problems = configProblems(content);
    if (problems.length > 0) {
      setFileProblems(problems);
      return;
    }
    applyConfig(content);
  };

  const pasteProblems = configText.trim() ? configProblems(configText) : [];
  const pasteReady = configText.trim() !== "" && pasteProblems.length === 0;

  const save = async () => {
    const clean = normalized(form);
    if (!clean.name.trim()) {
      setError(t("next.proxies.nameRequired"));
      return;
    }
    if (!builtIn && !clean.host.trim()) {
      setError(t("next.proxies.hostRequired"));
      return;
    }
    if (builtIn) {
      // A mode switch or a changed length can invalidate an existing spread.
      // Keep the operator's values visible until they choose replacements.
      for (const key of [
        "inboundLength",
        "outboundLength",
        "inboundLengthVariance",
        "outboundLengthVariance",
      ] as const) {
        const { min, max } = ranges[key];
        if (clean.i2p[key] < min || clean.i2p[key] > max) {
          const code = key.endsWith("Variance")
            ? "next.refusal.PROXY_I2P_VARIANCE_RANGE"
            : "next.refusal.PROXY_I2P_LENGTH_RANGE";
          setError(t(code, { min, max }));
          return;
        }
      }
    }
    if (clean.kind === "WIRE_GUARD") {
      const problem = wireguardProblem(t, clean, editing);
      if (problem) {
        setError(problem);
        return;
      }
    }
    setBusy(true);
    const result = await saveProxy({
      id: editingId === "new" ? null : editingId,
      input: proxyInput(clean),
    });
    if (result.error) {
      const sentence = await namedRefusal(result.error);
      setBusy(false);
      setError(sentence);
      return;
    }
    setBusy(false);
    const saved = result.data?.saveProxyProfile;
    if (saved) onSaved?.([saved.id]);
    if (builtIn && editing?.i2pMode !== "BUILT_IN" && onBuiltIn) onBuiltIn();
    else onClose();
    onChanged();
  };

  const isWireguard = form.kind === "WIRE_GUARD";
  const isSsh = form.kind === "SSH";
  const isI2p = form.kind === "I2P";
  const builtIn = isI2p && form.i2pMode === "BUILT_IN";
  const supported = support?.i2pRouterStatus.supported;
  /** A WireGuard profile's details stay shut until it is known where they come from. */
  const detailsOpen = !isWireguard || start === "manual";

  const endpointFields: FieldSpec[] = [
    {
      id: "host",
      label: isWireguard ? t("next.proxies.endpoint") : t("next.proxies.host"),
      help: isWireguard ? helper(t("next.proxies.endpointHelp")) : undefined,
      control: {
        kind: "text",
        value: form.host,
        onChange: (next) => patch({ host: next }),
      },
    },
    {
      id: "port",
      label: t("next.proxies.port"),
      control: {
        kind: "number",
        value: form.port,
        min: 1,
        max: 65535,
        onChange: (next) => patch({ port: next }),
      },
    },
    {
      id: "proxyDnsProfile",
      label: builtIn ? "DNS · HTTPS" : t("next.proxies.dnsProfile"),
      help: builtIn ? undefined : helper(t("next.proxies.dnsProfileHelp")),
      control: {
        kind: "select",
        value: String(form.dnsProfileId),
        // Until the profiles are read, the saved choice is the only one shown.
        options: dnsChoices
          ? dnsChoices.map((choice) => ({
              value: String(choice.id),
              label: dnsProfileName(t, choice, "PROXY_NAME"),
            }))
          : [{ value: String(form.dnsProfileId), label: "…" }],
        onChange: (next) => patch({ dnsProfileId: Number(next) }),
      },
    },
  ];

  const connectionFields: FieldSpec[] = [
    {
      id: "name",
      label: t("next.proxies.name"),
      control: {
        kind: "text",
        mono: false,
        value: form.name,
        onChange: (next) => patch({ name: next }),
      },
    },
    {
      id: "kind",
      label: t("next.proxies.type"),
      // The daemon keeps a profile's type for life; another type is another profile.
      help: editing ? t("next.proxies.typeLocked") : undefined,
      control: editing
        ? { kind: "static", value: proxyLabels[form.kind] }
        : {
            kind: "select",
            value: form.kind,
            options: KINDS,
            onChange: (next) =>
              patch({
                kind: next as ProxyKind,
                port: DEFAULT_PORTS[next as ProxyKind],
              }),
          },
    },
    ...(origin
      ? [
          {
            id: "vpnOrigin",
            label: t("next.vpn.origin"),
            control: {
              kind: "static" as const,
              value: <OriginLine t={t} origin={origin} />,
            },
          },
        ]
      : []),
    ...(isI2p
      ? [
          {
            id: "i2pMode",
            label: t("next.proxies.i2pMode"),
            control: {
              kind:
                builtIn && !supported
                  ? ("segmented" as const)
                  : ("select" as const),
              value: form.i2pMode,
              options: i2pModeChoices(form.i2pMode, supported).map(
                (option) => ({
                  ...option,
                  label:
                    option.value === "EXTERNAL"
                      ? t("next.proxies.i2pModeExternal")
                      : t("next.proxies.i2pModeBuiltIn"),
                }),
              ),
              onChange: (next: string) =>
                patch({
                  i2pMode: next as I2pMode,
                  ...(next === "EXTERNAL" && !form.port
                    ? { port: I2P_SAM_PORT }
                    : {}),
                }),
            },
          },
        ]
      : []),
    // A WireGuard endpoint is one of the details its configuration carries,
    // so it sits with them; a built-in I2P router has none.
    ...(isWireguard
      ? []
      : builtIn
        ? endpointFields.filter((field) => field.id === "proxyDnsProfile")
        : endpointFields),
    {
      id: "timeoutSeconds",
      label: t("next.proxies.timeout"),
      control: {
        kind: "number",
        value: form.timeoutSeconds,
        min: 1,
        max: TIMEOUT_MAX,
        onChange: (next) => patch({ timeoutSeconds: next }),
        suffix: t("next.general.seconds"),
      },
    },
    {
      id: "enabled",
      label: t("next.proxies.enabled"),
      control: {
        kind: "toggle",
        value: form.enabled,
        onChange: (next) => patch({ enabled: next }),
      },
    },
  ];

  const credentialFields: FieldSpec[] = isWireguard
    ? [
        ...endpointFields,
        {
          id: "privateKey",
          label: t("next.proxies.privateKey"),
          help: editing?.hasPrivateKey
            ? t("next.proxies.storedKeep")
            : undefined,
          control: {
            kind: "text",
            type: "password",
            value: form.secrets.privateKey ?? "",
            placeholder: editing?.hasPrivateKey ? "••••••••" : "",
            onChange: (next) => setSecret("privateKey", next),
          },
        },
        {
          id: "peerPublicKey",
          label: t("next.proxies.peerPublicKey"),
          control: {
            kind: "text",
            value: form.peerPublicKey,
            onChange: (next) => patch({ peerPublicKey: next }),
          },
        },
        {
          id: "presharedKey",
          label: t("next.proxies.presharedKey"),
          help: editing?.hasPresharedKey
            ? storedHelp("presharedKey")
            : t("next.proxies.optional"),
          control: editing?.hasPresharedKey
            ? storedSecret("presharedKey", t("next.proxies.presharedKey"), {
                password: true,
              })
            : {
                kind: "text",
                type: "password",
                value: form.secrets.presharedKey ?? "",
                onChange: (next) => setSecret("presharedKey", next),
              },
        },
        {
          id: "addresses",
          label: t("next.proxies.addresses"),
          help: helper(t("next.proxies.addressesHelp")),
          control: {
            kind: "textarea",
            value: form.addresses,
            rows: 2,
            onChange: (next) => patch({ addresses: next }),
          },
        },
        {
          id: "dnsServers",
          label: t("next.proxies.tunnelDns"),
          help: helper(t("next.proxies.tunnelDnsHelp")),
          control: {
            kind: "textarea",
            value: form.dnsServers,
            rows: 2,
            onChange: (next) => patch({ dnsServers: next }),
          },
        },
        {
          id: "mtu",
          label: "MTU",
          help: helper(t("next.proxies.mtuHelp", { value: MTU_DEFAULT })),
          control: {
            kind: "text",
            value: form.mtu,
            className: "w-[110px]",
            onChange: (next) => patch({ mtu: next }),
          },
        },
        {
          id: "keepaliveSeconds",
          label: t("next.proxies.keepalive"),
          help: helper(
            t("next.proxies.keepaliveHelp", { seconds: KEEPALIVE_DEFAULT }),
          ),
          control: {
            kind: "text",
            value: form.keepaliveSeconds,
            className: "w-[110px]",
            onChange: (next) => patch({ keepaliveSeconds: next }),
          },
        },
        {
          id: "natpmp",
          label: t("next.proxies.natpmp"),
          control: {
            kind: "toggle",
            value: form.natpmp,
            onChange: (next) => patch({ natpmp: next }),
          },
        },
        // The gateway picks the port under NAT-PMP: there is none to give.
        ...(form.natpmp
          ? []
          : [
              {
                id: "forwardedPort",
                label: t("next.proxies.forwardedPort"),
                control: {
                  kind: "text" as const,
                  value: form.forwardedPort,
                  className: "w-[110px]",
                  onChange: (next: string) =>
                    patch({ forwardedPort: digits(next, []).slice(0, 5) }),
                },
              },
            ]),
      ]
    : [
        {
          id: "username",
          label: t("next.proxies.username"),
          help: editing?.hasUsername
            ? storedHelp("username")
            : isSsh
              ? undefined
              : t("next.proxies.optional"),
          control: editing?.hasUsername
            ? storedSecret("username", t("next.proxies.username"))
            : {
                kind: "text",
                secret: true,
                value: form.secrets.username ?? "",
                onChange: (next) => setSecret("username", next),
              },
        },
        // SSH signs in with its key alone: there is no password to give it.
        ...(isSsh
          ? []
          : [
              {
                id: "password",
                label: t("next.proxies.password"),
                help: editing?.hasPassword
                  ? storedHelp("password")
                  : t("next.proxies.optional"),
                control: editing?.hasPassword
                  ? storedSecret("password", t("next.proxies.password"), {
                      password: true,
                    })
                  : {
                      kind: "text" as const,
                      type: "password" as const,
                      value: form.secrets.password ?? "",
                      onChange: (next: string) => setSecret("password", next),
                    },
              },
            ]),
        ...(isSsh
          ? [
              {
                id: "privateKey",
                label: t("next.proxies.privateKey"),
                help: editing?.hasPrivateKey
                  ? `${t("next.proxies.sshKeyHelp")} ${storedHelp("privateKey")}`
                  : helper(t("next.proxies.sshKeyHelp")),
                control: editing?.hasPrivateKey
                  ? storedSecret("privateKey", t("next.proxies.privateKey"), {
                      multiline: true,
                    })
                  : {
                      kind: "textarea" as const,
                      secret: true,
                      value: form.secrets.privateKey ?? "",
                      rows: 3,
                      onChange: (next: string) => setSecret("privateKey", next),
                    },
              },
              {
                id: "passphrase",
                label: t("next.proxies.passphrase"),
                help: editing?.hasPassphrase
                  ? storedHelp("passphrase")
                  : t("next.proxies.optional"),
                control: editing?.hasPassphrase
                  ? storedSecret("passphrase", t("next.proxies.passphrase"), {
                      password: true,
                    })
                  : {
                      kind: "text" as const,
                      type: "password" as const,
                      value: form.secrets.passphrase ?? "",
                      onChange: (next: string) => setSecret("passphrase", next),
                    },
              },
            ]
          : []),
      ];

  const ranges = tunnelRanges(form.i2pMode, form.i2p);
  const i2pField = (key: keyof I2pTunnels, label: string): FieldSpec => ({
    id: key,
    label,
    control: {
      kind: "number",
      value: form.i2p[key],
      min: ranges[key].min,
      max: ranges[key].max,
      onChange: (next) =>
        setForm((current) => ({
          ...current,
          i2p: { ...current.i2p, [key]: next },
        })),
    },
  });
  const i2pFields: FieldSpec[] = [
    i2pField("inboundQuantity", t("next.proxies.i2pInboundQuantity")),
    i2pField("outboundQuantity", t("next.proxies.i2pOutboundQuantity")),
    i2pField("inboundLength", t("next.proxies.i2pInboundLength")),
    i2pField("outboundLength", t("next.proxies.i2pOutboundLength")),
    i2pField("inboundLengthVariance", t("next.proxies.i2pInboundVariance")),
    i2pField("outboundLengthVariance", t("next.proxies.i2pOutboundVariance")),
  ];

  const problemList = (problems: readonly string[]) =>
    problems.length === 0 ? null : (
      <ul
        role="alert"
        className="flex flex-col gap-1 text-[12.5px] leading-[1.5] text-wv-error-text"
      >
        {problems.map((problem) => (
          <li key={problem}>{problem}</li>
        ))}
      </ul>
    );

  const fromAccountOffered = editingId === "new" && linkedAccounts.length > 0;
  const startBody = (
    <div className="flex flex-none flex-col gap-3 border-b border-wv-hairline px-4 py-4 sm:px-6">
      <Segmented
        label={t("next.proxies.wgStart")}
        value={start}
        // Labels wrap inside their segment; four options sit two to a row.
        className={cn(
          "w-full [&>button]:h-auto [&>button]:min-h-8 [&>button]:justify-center [&>button]:py-1 [&>button]:text-center [&>button]:whitespace-normal",
          fromAccountOffered
            ? "grid grid-cols-2 [&>button:nth-child(n+3)]:border-t [&>button:nth-child(odd)]:border-l-0"
            : "[&>button]:flex-auto",
        )}
        options={[
          { value: "upload", label: t("next.proxies.wgUpload") },
          { value: "paste", label: t("next.proxies.wgPaste") },
          { value: "manual", label: t("next.proxies.wgManual") },
          ...(fromAccountOffered
            ? [{ value: "account", label: t("next.vpn.fromAccount") }]
            : []),
        ]}
        onChange={(next) => setStart(next as WireguardStart)}
      />
      {editingId === "new" && linked && linkedAccounts.length === 0 ? (
        <div className="flex flex-wrap items-center gap-2 text-[12px] leading-[1.45] text-wv-muted">
          {helperLines ? <span>{t("next.vpn.linkFirst")}</span> : null}
          {onShowAccounts ? (
            <SecondaryButton
              icon="go"
              className="h-7 px-2"
              onClick={onShowAccounts}
            >
              {t("next.vpn.accounts")}
            </SecondaryButton>
          ) : null}
        </div>
      ) : null}
      {start === "account" ? (
        <VpnServerPicker
          accounts={linkedAccounts}
          onCreated={(ids) => {
            onSaved?.(ids);
            onClose();
            onChanged();
          }}
        />
      ) : null}
      {start === "upload" ? (
        <>
          <input
            ref={fileRef}
            type="file"
            accept=".conf,.txt,text/plain"
            aria-label={t("next.proxies.configLabel")}
            className="hidden"
            onChange={(event) => {
              const file = event.target.files?.[0];
              // Cleared so the same file, corrected, can be chosen again.
              event.target.value = "";
              if (file) {
                void readFile(file);
              }
            }}
          />
          <button
            type="button"
            // The file last read is described, not named, so the target keeps one name.
            aria-label={t("next.proxies.wgDropZone")}
            aria-describedby={fileName === null ? undefined : fileNameId}
            onClick={() => fileRef.current?.click()}
            onDragOver={(event) => {
              event.preventDefault();
              setDragging(true);
            }}
            onDragLeave={() => setDragging(false)}
            onDrop={(event) => {
              event.preventDefault();
              setDragging(false);
              const file = event.dataTransfer.files[0];
              if (file) {
                void readFile(file);
              }
            }}
            className={cn(
              "flex h-[104px] flex-none cursor-pointer flex-col items-center justify-center gap-2 border border-dashed px-4 text-[13px]",
              dragging
                ? "border-wv-accent bg-wv-selected text-wv-strong"
                : "border-wv-control bg-wv-input text-wv-muted hover:border-wv-control-hover-strong",
            )}
          >
            <span className="font-medium text-wv-fg">
              {t("next.proxies.wgDropZone")}
            </span>
            {fileName === null ? null : (
              <span
                id={fileNameId}
                className="max-w-full truncate font-wv-mono text-[11px] text-wv-faint"
              >
                {fileName}
              </span>
            )}
          </button>
          {problemList(fileProblems)}
        </>
      ) : null}
      {start === "paste" ? (
        <>
          <TextArea
            label={t("next.proxies.configLabel")}
            value={configText}
            rows={9}
            secret
            className="w-full"
            placeholder={
              "[Interface]\nPrivateKey = …\nAddress = 10.6.0.2/32\n\n[Peer]\nPublicKey = …\nEndpoint = vpn.example.com:51820"
            }
            onChange={setConfigText}
          />
          {problemList(pasteProblems)}
          <div className="flex justify-end">
            <SecondaryButton
              icon="inspectFile"
              onClick={() => applyConfig(configText)}
              disabled={!pasteReady}
            >
              {t("next.proxies.parse")}
            </SecondaryButton>
          </div>
        </>
      ) : null}
      {start === "manual" && note !== null ? (
        <div className="text-[12px] leading-[1.45] text-wv-muted">{note}</div>
      ) : null}
    </div>
  );

  // Proxies made from an account's servers take the editor's defaults: the
  // picker is all that is asked.
  const fromAccount = isWireguard && start === "account";
  const sections: EditorSection[] = [
    ...(fromAccount
      ? []
      : [
          {
            id: "connection",
            title: t("next.proxies.connection"),
            fields: connectionFields,
          },
        ]),
    ...(isWireguard
      ? [
          {
            id: "start",
            title: t("next.proxies.wgStart"),
            fields: [],
            body: startBody,
          },
        ]
      : []),
    ...(isI2p
      ? [
          {
            id: "i2pTunnels",
            title: t("next.proxies.i2pTunnels"),
            fields: i2pFields,
          },
        ]
      : detailsOpen
        ? [
            {
              id: "credentials",
              title: isWireguard
                ? t("next.proxies.tunnel")
                : t("next.proxies.credentials"),
              noteIsHelp: true,
              note: helper(t("next.proxies.secretsNote")),
              fields: credentialFields,
            },
          ]
        : []),
  ];

  return (
    <>
      <RecordEditor
        open
        title={
          editingId === "new"
            ? t("next.proxies.add")
            : (editing?.name ?? t("next.proxies.proxy"))
        }
        note={editingId === "new" ? undefined : proxyLabels[form.kind]}
        testId={testIds.dialog("proxy")}
        width={620}
        sections={sections}
        error={
          builtIn && supported === false
            ? t("next.refusal.I2P_BUILTIN_UNAVAILABLE")
            : error
        }
        busy={busy}
        saveDisabled={!detailsOpen || (builtIn && !supported)}
        onSave={() => void save()}
        onDismiss={onClose}
        onDelete={editing ? () => setConfirmRemove(editing) : undefined}
        deleteLabel={t("next.proxies.remove")}
        extraActions={
          editing?.hostKeyFingerprint ? (
            <SecondaryButton
              icon="forget"
              onClick={() => setConfirmTrust(editing)}
            >
              {t("next.proxies.forgetHostKey")}
            </SecondaryButton>
          ) : null
        }
      />

      <ConfirmDialog
        open={confirmRemove !== null}
        title={t("next.proxies.remove")}
        note={confirmRemove?.name}
        busy={busy}
        confirmLabel={t("next.proxies.remove")}
        body={t("next.proxies.removeBody")}
        onConfirm={() => {
          if (confirmRemove) {
            void deleteProxy({ id: confirmRemove.id }).then(() => {
              setConfirmRemove(null);
              onClose();
              onChanged();
            });
          }
        }}
        onDismiss={() => setConfirmRemove(null)}
      />

      <ConfirmDialog
        open={confirmTrust !== null}
        title={t("next.proxies.forgetHostKey")}
        note={confirmTrust?.name}
        busy={busy}
        confirmLabel={t("next.proxies.forgetKey")}
        body={t("next.proxies.forgetBody")}
        onConfirm={() => {
          if (confirmTrust) {
            void resetTrust({ id: confirmTrust.id }).then(() => {
              setConfirmTrust(null);
              onChanged();
            });
          }
        }}
        onDismiss={() => setConfirmTrust(null)}
      />
    </>
  );
}
