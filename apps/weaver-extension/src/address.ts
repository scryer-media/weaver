// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** Where a Weaver is, as its operator types it. */
export interface WeaverAddress {
  /** Scheme, host, port and base path, without a slash at the end. */
  base: string;
  origin: string;
  basePath: string;
}

export function parseAddress(typed: string): WeaverAddress | null {
  const text = typed.trim();
  if (text === "") return null;
  const address = /^[a-z][a-z0-9+.-]*:\/\//i.test(text)
    ? text
    : `http://${text}`;
  if (!URL.canParse(address)) return null;
  const url = new URL(address);
  if (!isWeb(url) || url.username !== "" || url.password !== "") return null;
  const basePath = url.pathname.replace(/\/+$/, "");
  return { base: `${url.origin}${basePath}`, origin: url.origin, basePath };
}

/** Whether `address` is a page of the Weaver at `base`: its port and path too. */
export function isPageOf(base: string, address: string): boolean {
  const weaver = parseAddress(base);
  if (weaver === null || !URL.canParse(address)) return false;
  const { origin, pathname } = new URL(address);
  return (
    origin === weaver.origin &&
    (pathname === weaver.basePath || pathname.startsWith(`${weaver.basePath}/`))
  );
}

export function isWeb(url: URL): boolean {
  return url.protocol === "http:" || url.protocol === "https:";
}

/** The permission a web address needs. It cannot name a port. */
export function sitePattern(address: string): string | null {
  if (!URL.canParse(address)) return null;
  const url = new URL(address);
  // Its own scheme: the browser grants one only within a pattern the manifest
  // lists, and that lists `http` and `https` apart.
  return isWeb(url) ? `${url.protocol}//${url.hostname}/*` : null;
}
