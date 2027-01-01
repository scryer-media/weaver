// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * The `data-testid`s of the networking pages: the speed test and the route flow.
 *
 * An ID names the part an element plays, never what it says: a wording change
 * must not move one. Keyed builders take the product's own key (a leg position,
 * a rung index, a proxy or egress id, a run id, a status or phase the daemon
 * reports, a table's own key), never its caption.
 *
 * The end-to-end suite keeps a copy of everything between the markers in its
 * own package, and a check that the two stay equal.
 */

// testids:begin
/** The networking pages. */
export const networkIds = {
  // Networking -> Speed test: what to run.
  speedConsumer: "speed-consumer",
  speedKind: "speed-kind",
  speedProvider: "speed-provider",
  speedServer: "speed-server",
  speedCustomUrl: "speed-custom-url",
  speedNzb: "speed-nzb",
  speedNzbUrl: "speed-nzb-url",
  speedConnections: "speed-connections",
  speedMaxDuration: "speed-max-duration",
  speedRun: "speed-run",
  speedRefusal: "speed-refusal",

  // A run as it goes, keyed by the phase word the daemon reports.
  speedProgress: "speed-progress",
  speedPhase: (phase: string) => `speed-phase-${phase}`,
  speedCancel: "speed-cancel",

  // A run as it ended, keyed by the run's status.
  speedResult: "speed-result",
  speedOutcome: (status: string) => `speed-outcome-${status}`,
  speedRunStatus: (status: string) => `speed-run-status-${status}`,
  speedRunFinished: /^speed-run-status-(COMPLETED|CANCELLED|FAILED)$/,

  // Comparing two runs.
  speedCompare: "speed-compare",
  speedCompareRun: (runId: number) => `speed-compare-run-${runId}`,

  // The small tables inside a run, keyed by the table and the column's own key.
  speedTable: (table: string) => `speed-table-${table}`,
  speedTableRow: (table: string) => `speed-table-${table}-row`,
  speedTableCell: (table: string, column: string) => `speed-table-${table}-${column}`,

  // A run's row in the runs table.
  /** The kind cell, by what the run measured with (bandwidth-provider, bandwidth-custom, usenet-sab, usenet-file, usenet-url, torrent). */
  speedRunKind: (kind: string) => `speed-run-kind-${kind}`,
  /** One thing a run had down, by its key (leg-<position>, rung-<leg>-<rung>, egress-<id>, proxy-<id>; zero-based). */
  speedRunDown: (part: string) => `speed-run-down-${part}`,

  // The route flow: the diagram, and each box's state keyed by what it stands for.
  flowDiagram: "flow-diagram",
  /** The box of a way out, by its id, or of a consumer, by its key, that opens its editor. */
  flowBox: (kind: "egress" | "endpoint", key: number | string) => `flow-box-${kind}-${key}`,
  flowEgress: (egressId: number, state: string) => `flow-egress-${egressId}-${state}`,
  flowLeg: (position: number, state: string) => `flow-leg-${position}-${state}`,
  flowRung: (leg: number, rung: number, state: string) => `flow-rung-${leg}-${rung}-${state}`,
  flowDirect: (leg: number, state: string) => `flow-direct-${leg}-${state}`,
  /** A leg's public address line, and its button that asks for it, by consumer key and position. */
  flowPublicAddress: (consumer: string, position: number) => `flow-public-${consumer}-${position}`,
  flowPublicCheck: (consumer: string, position: number) => `flow-public-check-${consumer}-${position}`,
  /** At touch width: the section of proxies the drawn routes share, and one proxy's card, by what it stands for (PROXY:<id>, POOL:<id>, CHAIN:<id>><id>, KILL_SWITCH). Its rows are flowRung. */
  flowProxies: "flow-proxies",
  flowProxy: (key: string) => `flow-proxy-${key}`,
  /** Any egress or rung box drawn down. */
  flowBoxDown: /^flow-(egress|rung)-.+-DOWN$/,

  // The Up/Down switch on a box, keyed by what it takes down, and each of its sides.
  legSwitch: (position: number) => `flow-switch-leg-${position}`,
  rungSwitch: (leg: number, rung: number) => `flow-switch-rung-${leg}-${rung}`,
  proxySwitch: (proxyId: number) => `flow-switch-proxy-${proxyId}`,
  egressSwitch: (egressId: number) => `flow-switch-egress-${egressId}`,
  switchSide: (switchId: string, side: "up" | "down") => `${switchId}-${side}`,

  // Networking -> DNS: a server list's capability test, and each server's result by form row and probe.
  dnsTestCapabilities: "action-dnsTestCapabilities",
  dnsTestRun: "dns-test-run",
  dnsCapabilities: "table-dnsCapabilities",
  dnsServerResult: (row: number, probe: string) => `result-dnsServer-${row}-${probe}`,

  // A route's editor: a leg's egress by the leg's position, Save, and the refusal line.
  routeLegEgress: (leg: number) => `route-leg-${leg}-egress`,
  routeSave: "route-save",
  routeError: "route-error",
} as const;
// testids:end
