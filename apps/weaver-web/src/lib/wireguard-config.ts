// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

function stripTrailingComment(line: string): string {
  for (let index = 0; index < line.length; index += 1) {
    const character = line[index];
    if (
      (character === "#" || character === ";") &&
      (index === 0 || /\s/.test(line[index - 1] ?? ""))
    ) {
      return line.slice(0, index).trimEnd();
    }
  }
  return line;
}

/**
 * What one `wg-quick` configuration says, in the shape of the proxy draft's
 * own fields so the editor can fill itself from it.
 *
 * An operator is handed a `.conf` file by their VPN provider or their own
 * server. Retyping eight fields out of it is exactly the kind of transcription
 * that produces a key with a missing character and an evening of debugging, so
 * the file is read here instead.
 */
export type WireguardConfigImport = {
  /** `[Peer] Endpoint`, as written: the scheme is supplied when it is stored. */
  endpoint: string;
  /** `[Interface] PrivateKey`. */
  privateKey: string;
  /** `[Peer] PublicKey`. */
  peerPublicKey: string;
  /** `[Peer] PresharedKey`, when the server uses one. */
  presharedKey: string;
  /** `[Interface] Address`, one entry per line. */
  tunnelAddresses: string;
  /** `[Interface] DNS`, one entry per line. */
  tunnelDnsServers: string;
  /** `[Interface] MTU`. */
  tunnelMtu: string;
  /** `[Peer] PersistentKeepalive`. */
  tunnelKeepaliveSeconds: string;
  /**
   * Keys that are WireGuard's but not a Weaver tunnel's, in the order they
   * appeared. Reported rather than silently dropped: an operator who wrote
   * `AllowedIPs = 10.0.0.0/24` deserves to know it did not survive.
   */
  ignored: string[];
  /** How many `[Peer]` sections the file had. Only the first is imported. */
  peerCount: number;
  /**
   * What the provider's generator said of the tunnel in comment lines, `null`
   * where it said nothing. Proton VPN writes `# NAT-PMP (Port Forwarding) = on`
   * and `# Moderate NAT = off` under `[Interface]`; no other key is read.
   */
  natpmp: boolean | null;
  moderateNat: boolean | null;
};

/**
 * Keys a `wg` configuration legitimately carries that a Weaver tunnel has no
 * use for.
 *
 * `AllowedIPs` is the interesting one: this tunnel is only ever dialled *into*,
 * so the engine routes every destination to the peer and the file's own value
 * cannot narrow that. `ListenPort` is ours to choose because nothing dials us,
 * and the script hooks belong to `wg-quick`, which is not running here.
 */
const IGNORED_CONFIG_KEYS = new Set([
  "allowedips",
  "listenport",
  "table",
  "fwmark",
  "preup",
  "postup",
  "predown",
  "postdown",
  "saveconfig",
]);

const EMPTY_IMPORT: WireguardConfigImport = {
  endpoint: "",
  privateKey: "",
  peerPublicKey: "",
  presharedKey: "",
  tunnelAddresses: "",
  tunnelDnsServers: "",
  tunnelMtu: "",
  tunnelKeepaliveSeconds: "",
  ignored: [],
  peerCount: 0,
  natpmp: null,
  moderateNat: null,
};

/** A whole-line comment of the form `# Key = on` or `# Key = off`. */
const HINT = /^\s*[#;]\s*(.+?)\s*=\s*(on|off)\s*$/i;

/**
 * Read a pasted or uploaded `wg-quick` configuration.
 *
 * Deliberately tolerant: keys are resolved by name rather than by section, so
 * a fragment with no `[Interface]` header reads as well as a whole file, and a
 * section header is only consulted to know which `[Peer]` we are inside.
 * Returns `null` when nothing in the text was recognisable, which is how the
 * caller tells "not a WireGuard configuration" from "a sparse one".
 */
export function parseWireguardConfig(
  text: string,
): WireguardConfigImport | null {
  const result: WireguardConfigImport = { ...EMPTY_IMPORT, ignored: [] };
  const addresses: string[] = [];
  const dnsServers: string[] = [];
  const ignored = new Set<string>();
  let recognised = false;
  let inPeer = false;

  for (const rawLine of text.split(/\r?\n/)) {
    const hint = HINT.exec(rawLine);
    if (hint) {
      const on = (hint[2] ?? "").toLowerCase() === "on";
      const name = (hint[1] ?? "").toLowerCase();
      // A hint alone does not make the text a configuration.
      if (name === "nat-pmp (port forwarding)") result.natpmp ??= on;
      if (name === "moderate nat") result.moderateNat ??= on;
      continue;
    }
    const line = stripTrailingComment(rawLine).trim();
    if (line === "") {
      continue;
    }
    const section = /^\[\s*([A-Za-z]+)\s*\]$/.exec(line);
    if (section) {
      inPeer = (section[1] ?? "").toLowerCase() === "peer";
      if (inPeer) {
        result.peerCount += 1;
      }
      continue;
    }
    const separator = line.indexOf("=");
    if (separator === -1) {
      continue;
    }
    const key = line.slice(0, separator).trim().toLowerCase();
    const value = line.slice(separator + 1).trim();
    if (value === "") {
      continue;
    }
    if (IGNORED_CONFIG_KEYS.has(key)) {
      ignored.add(line.slice(0, separator).trim());
      continue;
    }
    // Only the first peer is imported: one proxy is one tunnel to one peer.
    const isLaterPeer = inPeer && result.peerCount > 1;
    switch (key) {
      case "privatekey":
        recognised = true;
        if (!isLaterPeer) result.privateKey ||= value;
        break;
      case "address":
        recognised = true;
        if (!isLaterPeer) addresses.push(value);
        break;
      case "dns":
        recognised = true;
        if (!isLaterPeer) dnsServers.push(value);
        break;
      case "mtu":
        recognised = true;
        if (!isLaterPeer) result.tunnelMtu ||= value;
        break;
      case "publickey":
        recognised = true;
        if (!isLaterPeer) result.peerPublicKey ||= value;
        break;
      case "presharedkey":
        recognised = true;
        if (!isLaterPeer) result.presharedKey ||= value;
        break;
      case "endpoint":
        recognised = true;
        if (!isLaterPeer) result.endpoint ||= value;
        break;
      case "persistentkeepalive":
        recognised = true;
        // `0` is a value: it switches keepalive off.
        if (!isLaterPeer && result.tunnelKeepaliveSeconds === "") {
          result.tunnelKeepaliveSeconds = value;
        }
        break;
      default:
        break;
    }
  }

  if (!recognised) {
    return null;
  }
  result.tunnelAddresses = joinConfigList(addresses);
  result.tunnelDnsServers = joinConfigList(dnsServers);
  result.ignored = [...ignored];
  return result;
}

/**
 * One entry per line, from however many comma-separated lines the file used.
 * A repeated `Address =` and a single comma-separated one mean the same list.
 */
function joinConfigList(values: readonly string[]): string {
  return values
    .flatMap((value) => value.split(","))
    .map((entry) => entry.trim())
    .filter((entry) => entry !== "")
    .join("\n");
}

/**
 * Take the value out of a `Key = value` line when the key is one this field
 * answers to, and hand back anything else untouched, so a line copied out of a
 * configuration is worth exactly as much as the bare value.
 *
 * Matching the key by name is what makes this safe: a base64 key ends in `=` as
 * well, but `xJ4…` is not an attribute name, so such a value is kept whole. A
 * multi-line value is a PEM block rather than an assignment, and is returned as
 * it arrived.
 */
export function stripConfigAssignment(
  raw: string,
  keys: readonly string[],
): string {
  const trimmed = raw.trim();
  if (trimmed.includes("\n")) {
    return trimmed;
  }
  const value = stripTrailingComment(trimmed);
  const separator = value.indexOf("=");
  if (separator === -1) {
    return value;
  }
  const name = value.slice(0, separator).trim().toLowerCase();
  return keys.includes(name) ? value.slice(separator + 1).trim() : value;
}

/** A WireGuard key as `wg genkey` prints it: 32 bytes of base64. */
export const WIREGUARD_KEY = /^[A-Za-z0-9+/]{43}=$/;

/** What stops a configuration from being a tunnel, named by the key at fault. */
export type WireguardConfigProblem =
  | { kind: "missing"; key: string; section: "Interface" | "Peer" }
  | { kind: "key"; key: string }
  | { kind: "endpoint" }
  | { kind: "number"; key: string };

function validPort(port: string): boolean {
  return /^\d{1,5}$/.test(port) && Number(port) >= 1 && Number(port) <= 65535;
}

/**
 * Everything a whole configuration must have to become a tunnel, checked at
 * once so one reading lists every fault. A fragment still parses, because a
 * field of the form answers to a single pasted line; it is a file handed over
 * whole that has to stand on its own.
 */
export function wireguardConfigProblems(
  config: WireguardConfigImport,
): WireguardConfigProblem[] {
  const problems: WireguardConfigProblem[] = [];
  const key = (
    name: string,
    section: "Interface" | "Peer",
    value: string,
    required: boolean,
  ) => {
    if (value === "") {
      if (required) problems.push({ kind: "missing", key: name, section });
    } else if (!WIREGUARD_KEY.test(value)) {
      problems.push({ kind: "key", key: name });
    }
  };
  key("PrivateKey", "Interface", config.privateKey, true);
  if (config.tunnelAddresses === "") {
    problems.push({ kind: "missing", key: "Address", section: "Interface" });
  }
  if (config.tunnelMtu !== "" && !/^\d+$/.test(config.tunnelMtu)) {
    problems.push({ kind: "number", key: "MTU" });
  }
  key("PublicKey", "Peer", config.peerPublicKey, true);
  key("PresharedKey", "Peer", config.presharedKey, false);
  if (config.endpoint === "") {
    problems.push({ kind: "missing", key: "Endpoint", section: "Peer" });
  } else {
    const endpoint = /^(?:\[[^\]\s]+\]|[^:\s]+):(.+)$/.exec(config.endpoint);
    if (!endpoint || !validPort(endpoint[1] ?? "")) {
      problems.push({ kind: "endpoint" });
    }
  }
  // `off` is how wg-quick writes a keepalive that is switched off.
  if (!/^(\d+|off)$/i.test(config.tunnelKeepaliveSeconds || "0")) {
    problems.push({ kind: "number", key: "PersistentKeepalive" });
  }
  return problems;
}
