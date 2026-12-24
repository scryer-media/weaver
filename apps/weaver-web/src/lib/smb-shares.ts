// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

export const DEFAULT_SMB_PORT = 445;

/** A saved SMB share. Its password is never read back, only whether it has one. */
export interface SmbShare {
  id: number;
  name: string;
  host: string;
  port: number;
  share: string;
  username: string;
  domain: string;
  hasPassword: boolean;
  requireEncryption: boolean;
  verifyUploads: boolean;
}

/** Where an SMB server answers. */
export interface SmbAddress {
  host: string;
  port: number;
}

/** What keeps a typed address from being one. */
export type SmbAddressProblem = "MISSING" | "HOST" | "PORT";

type ParsedSmbAddress =
  { ok: true; address: SmbAddress } | { ok: false; problem: SmbAddressProblem };

const isIpv6 = (host: string): boolean =>
  // The zone names an interface of this machine, and is no part of the address.
  URL.canParse(`http://[${host.replace(/%[\w.-]+$/, "")}]/`);

const smbPort = (text: string): number | null => {
  const port = /^\d{1,5}$/.test(text) ? Number(text) : 0;
  return port >= 1 && port <= 65535 ? port : null;
};

/** A typed address: `host`, `host:port`, `[v6]:port`, or an IPv6 address by itself. */
export function parseSmbAddress(text: string): ParsedSmbAddress {
  const typed = text.trim();
  if (typed === "") return { ok: false, problem: "MISSING" };
  if (isIpv6(typed))
    return { ok: true, address: { host: typed, port: DEFAULT_SMB_PORT } };
  const bracketed = /^\[([^\]]+)\](?::(.*))?$/.exec(typed);
  const [, host, portText] =
    bracketed ?? /^([^\s:/\\[\]@?#]+)(?::([^:/\\]*))?$/.exec(typed) ?? [];
  if (host === undefined || (bracketed !== null && !isIpv6(host)))
    return { ok: false, problem: "HOST" };
  const port = portText === undefined ? DEFAULT_SMB_PORT : smbPort(portText);
  return port === null
    ? { ok: false, problem: "PORT" }
    : { ok: true, address: { host, port } };
}

/** An address as it is typed and shown: with its port only where that is not the usual one. */
export const smbAddress = ({ host, port }: SmbAddress): string =>
  port === DEFAULT_SMB_PORT
    ? host
    : `${host.includes(":") ? `[${host}]` : host}:${port}`;

const ADDRESS_PROBLEM_KEYS: Record<SmbAddressProblem, string> = {
  MISSING: "next.refusal.PROXY_ENDPOINT_INVALID",
  HOST: "next.refusal.PROXY_ENDPOINT_INVALID",
  PORT: "next.torrents.portInvalid",
};

/** Where the sentence for a refused address lives in the dictionary. */
export const addressProblemKey = (problem: SmbAddressProblem): string =>
  ADDRESS_PROBLEM_KEYS[problem];

export interface SmbShareForm {
  name: string;
  /** As typed: the host, and its port where that is not the usual one. */
  address: string;
  share: string;
  username: string;
  domain: string;
  /** Empty keeps the saved one. */
  password: string;
  requireEncryption: boolean;
  verifyUploads: boolean;
}

export const NEW_SMB_SHARE: SmbShareForm = {
  name: "",
  address: "",
  share: "",
  username: "",
  domain: "",
  password: "",
  requireEncryption: false,
  verifyUploads: true,
};

export const smbShareForm = (share: SmbShare): SmbShareForm => ({
  name: share.name,
  address: smbAddress(share),
  share: share.share,
  username: share.username,
  domain: share.domain,
  password: "",
  requireEncryption: share.requireEncryption,
  verifyUploads: share.verifyUploads,
});

/** The form as a save of the share at `address` sends it: an empty password is left out, which keeps the saved one. */
export const smbShareInput = (
  { password, address: _, ...form }: SmbShareForm,
  { host, port }: SmbAddress,
) => ({
  ...form,
  name: form.name.trim(),
  host,
  port,
  share: form.share.trim(),
  username: form.username.trim(),
  domain: form.domain.trim(),
  ...(password === "" ? {} : { password }),
});
export type SmbShareInput = ReturnType<typeof smbShareInput>;

/** What a test of a share, or a listing of a server's shares, came to. */
export type SmbShareOutcome =
  | "OK"
  | "ROUTE_DOWN"
  | "SHARE_UNREACHABLE"
  | "SHARE_FULL"
  | "QUOTA_FULL"
  | "SHARE_BUSY"
  | "SIGN_IN_REFUSED"
  | "SESSION_REFUSED"
  | "ACCESS_DENIED"
  | "ENCRYPTION_UNAVAILABLE"
  | "ENCRYPTION_REQUIRED"
  | "SHARE_NOT_FOUND"
  | "TAMPERED"
  | "PROTOCOL_ERROR";

export type SmbSearchOutcome =
  "OK" | "ROUTE_DOWN" | "ROUTE_CANNOT_DISCOVER" | "SOCKET_REFUSED";

/** Where the sentence for an outcome lives in the dictionary. */
export const outcomeKey = (outcome: SmbShareOutcome | SmbSearchOutcome) =>
  `next.shares.outcome.${outcome}`;

export interface SmbShareTestResult {
  outcome: SmbShareOutcome;
  freeBytes: number | null;
  totalBytes: number | null;
}

export interface SmbHostShares {
  outcome: SmbShareOutcome;
  shares: string[];
}

export interface SmbServerFound {
  id: number;
  addresses: string[];
  port: number;
  name: string | null;
  workgroup: string | null;
  domain: string | null;
  via: ("MDNS" | "WS_DISCOVERY")[];
}

export interface SmbServerSearch {
  state: "IDLE" | "RUNNING" | "DONE";
  outcome: SmbSearchOutcome | null;
  servers: SmbServerFound[];
  dropped: number;
}

/** A saved share by its id, or a server and the account to ask it with. */
export type SmbHostSharesInput =
  | { shareId: number }
  | {
      host: string;
      port: number;
      username: string;
      domain: string;
      password: string;
    };

/** The host a found server is saved under: the address that answered, IPv4 first. */
export const foundHost = (server: SmbServerFound): string =>
  server.addresses.find((address) => !address.includes(":")) ??
  server.addresses[0] ??
  server.name ??
  "";

/** The address a found server is saved under. */
export const foundAddress = (server: SmbServerFound): string =>
  smbAddress({ host: foundHost(server), port: server.port });

/** What a server is called while `address` is typed: the name it was found under, until another address is. */
export const serverName = (
  address: string,
  found: SmbServerFound | null,
): string => {
  const typed = address.trim();
  return found !== null && typed === foundAddress(found)
    ? (found.name ?? typed)
    : typed;
};

/** What a share picked from a server's list is saved with, over the server and account it was listed with. */
export const pickedShare = (
  server: string,
  share: string,
): Pick<
  SmbShareForm,
  "name" | "share" | "requireEncryption" | "verifyUploads"
> => ({
  name: `${server} ${share}`,
  share,
  requireEncryption: true,
  verifyUploads: true,
});

/** The first field a sign-in still needs something typed in, or null once it has them all. */
export const signInNeeds = (
  form: SmbShareForm,
): "address" | "username" | "password" | null =>
  form.address.trim() === ""
    ? "address"
    : form.username.trim() === ""
      ? "username"
      : form.password === ""
        ? "password"
        : null;

/** Where a saved share is, as a row under its name. */
export const sharePlace = ({
  share,
  ...address
}: Pick<SmbShare, "host" | "port" | "share">): string =>
  `${smbAddress(address)} · ${share}`;

/**
 * What to ask for a server's shares with, or null while the form does not
 * say enough. A saved share whose server and account are as saved is asked by
 * its id, with its saved password; that password goes to no other server, so
 * a form that names another needs its own. A listing cannot hold its
 * connection to encryption, so a form that requires it asks for none.
 */
export function hostSharesInput(
  form: SmbShareForm,
  saved: SmbShare | null,
): SmbHostSharesInput | null {
  const parsed = parseSmbAddress(form.address);
  if (!parsed.ok) return null;
  const { host, port, username, domain, requireEncryption } = smbShareInput(
    form,
    parsed.address,
  );
  if (requireEncryption || username === "") return null;
  if (form.password !== "")
    return { host, port, username, domain, password: form.password };
  return saved?.hasPassword &&
    saved.host === host &&
    saved.port === port &&
    saved.username === username &&
    saved.domain === domain &&
    !saved.requireEncryption
    ? { shareId: saved.id }
    : null;
}

/** Where on a share a job's files were sent. */
export interface OutputShare {
  host: string;
  share: string;
  path: string;
}

/** The place as a file manager takes it: `\\host\share\path`. */
export const shareLocation = ({ host, share, path }: OutputShare): string =>
  `\\\\${[host, share, ...path.split("/")]
    .filter((part) => part !== "")
    .join("\\")}`;

/** Where on a share a category's jobs are sent. */
export interface ShareDestination {
  shareId: number;
  /** Relative to the share; empty is its root. */
  folder: string;
}

/** The destination as a save sends it; no share chosen keeps the jobs on this machine. */
export const shareDestInput = (
  shareId: string,
  folder: string,
): ShareDestination | null =>
  shareId === "" ? null : { shareId: Number(shareId), folder: folder.trim() };

/** What a field for the folder on a chosen share is called: the share's name, then `folder`, the word for one. */
export const shareFolderLabel = (
  folder: string,
  shareId: string,
  shares: readonly Pick<SmbShare, "id" | "name">[],
): string =>
  [shares.find((share) => String(share.id) === shareId)?.name, folder]
    .filter((part) => part !== undefined)
    .join(" · ");

/** The destination by its share's name, or its number while the shares are not read. */
export const shareDestText = (
  { shareId, folder }: ShareDestination,
  shares: readonly Pick<SmbShare, "id" | "name">[],
): string =>
  [shares.find((share) => share.id === shareId)?.name ?? `#${shareId}`, folder]
    .filter((part) => part !== "")
    .join("/");
