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

export interface SmbShareForm {
  name: string;
  host: string;
  port: number;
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
  host: "",
  port: DEFAULT_SMB_PORT,
  share: "",
  username: "",
  domain: "",
  password: "",
  requireEncryption: false,
  verifyUploads: true,
};

export const smbShareForm = (share: SmbShare): SmbShareForm => ({
  name: share.name,
  host: share.host,
  port: share.port,
  share: share.share,
  username: share.username,
  domain: share.domain,
  password: "",
  requireEncryption: share.requireEncryption,
  verifyUploads: share.verifyUploads,
});

/** The form as a save sends it: an empty password is left out, which keeps the saved one. */
export const smbShareInput = ({ password, ...form }: SmbShareForm) => ({
  ...form,
  name: form.name.trim(),
  host: form.host.trim(),
  share: form.share.trim(),
  username: form.username.trim(),
  domain: form.domain.trim(),
  ...(password === "" ? {} : { password }),
});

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

/** What a server is called while `host` is typed: the name it was found under, until another host is. */
export const serverName = (
  host: string,
  found: SmbServerFound | null,
): string => {
  const typed = host.trim();
  return found !== null && typed === foundHost(found)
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

/** The first field a sign-in still needs, or null once it has them all. */
export const signInNeeds = (
  form: SmbShareForm,
): "host" | "username" | "password" | null =>
  form.host.trim() === ""
    ? "host"
    : form.username.trim() === ""
      ? "username"
      : form.password === ""
        ? "password"
        : null;

/** Where a saved share is, as a row under its name. */
export const sharePlace = ({
  host,
  share,
}: Pick<SmbShare, "host" | "share">): string => `${host} · ${share}`;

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
  const { host, port, username, domain, requireEncryption } =
    smbShareInput(form);
  if (requireEncryption || host === "" || username === "") return null;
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

/** The destination by its share's name, or its number while the shares are not read. */
export const shareDestText = (
  { shareId, folder }: ShareDestination,
  shares: readonly Pick<SmbShare, "id" | "name">[],
): string =>
  [shares.find((share) => share.id === shareId)?.name ?? `#${shareId}`, folder]
    .filter((part) => part !== "")
    .join("/");
