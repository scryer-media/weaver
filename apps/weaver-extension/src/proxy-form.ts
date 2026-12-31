// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  parseHost,
  validPort,
  type Login,
  type ProxyAddress,
} from "./hosts.ts";

/** The proxy part of the options page: what is typed, and what it means. */

export const DEFAULT_PORT = 4444;

/** A Weaver on this machine: what the switch starts on when nothing is typed. */
export const LOCAL_PROXY = { host: "127.0.0.1", port: DEFAULT_PORT } as const;

export interface ProxyFields {
  host: string;
  port: string;
  username: string;
  /** Empty keeps the password held, for the same host and username. */
  password: string;
}

export type ProxyField = keyof ProxyFields;
export type FieldFault = "required" | "invalid";
export type FieldFaults = Partial<Record<ProxyField, FieldFault>>;

export interface HeldProxy {
  address: ProxyAddress | null;
  login: Login | null;
}

export type CheckedProxy =
  | { kind: "ok"; address: ProxyAddress | null; login: Login | null }
  | { kind: "faults"; faults: FieldFaults };

function checkPort(typed: string): number | null {
  const text = typed.trim();
  if (text === "") return DEFAULT_PORT;
  const port = /^\d{1,5}$/.test(text) ? Number(text) : 0;
  return validPort(port) ? port : null;
}

/**
 * `linked` leaves host and port out: they are the linked Weaver's, and the
 * manual ones stay as they are held.
 */
export function checkProxyFields(
  fields: ProxyFields,
  held: HeldProxy,
  linked: boolean,
): CheckedProxy {
  const faults: FieldFaults = {};
  const username = fields.username.trim();

  const host = linked ? null : parseHost(fields.host);
  const port = linked ? null : checkPort(fields.port);
  if (!linked) {
    if (fields.host.trim() === "") faults.host = "required";
    else if (host === null) faults.host = "invalid";
    if (port === null) faults.port = "invalid";
  }

  let login: Login | null = null;
  // The colon ends the name in what is sent (RFC 7617).
  if (/[:\p{Cc}]/u.test(username)) faults.username = "invalid";
  if (/\p{Cc}/u.test(fields.password)) faults.password = "invalid";
  if (username === "") {
    if (fields.password !== "") faults.username = "required";
  } else if (fields.password !== "") {
    login = { username, password: fields.password };
  } else if (
    held.login?.username === username &&
    // A held password never follows to another host.
    (linked || host === held.address?.host)
  ) {
    login = held.login;
  } else {
    faults.password = "required";
  }

  if (Object.keys(faults).length > 0) return { kind: "faults", faults };
  const address =
    host !== null && port !== null ? { host, port } : held.address;
  return { kind: "ok", address, login };
}

export interface Prefill {
  host: string | null;
  port: string | null;
  username: string | null;
}

const MAX_PREFILL = 256;

/** `#host=…&port=…&user=…` of the page's address. Never a password. */
export function parsePrefill(hash: string): Prefill | null {
  const params = new URLSearchParams(hash.replace(/^#/, ""));
  const read = (name: string) => {
    const value = params.get(name)?.trim() ?? "";
    return value === "" || value.length > MAX_PREFILL ? null : value;
  };
  const prefill = {
    host: read("host"),
    port: read("port"),
    username: read("user"),
  };
  return Object.values(prefill).some((value) => value !== null)
    ? prefill
    : null;
}
