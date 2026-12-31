// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/// Where this install runs, as the server names it.
export const DEPLOYMENTS = ["native", "docker", "container"] as const;
export type Deployment = (typeof DEPLOYMENTS)[number];

/// The server's value as it arrives: lower case from `/api/auth/status`,
/// upper case as a GraphQL enum. None for a value this build does not know.
export function deploymentFrom(value: unknown): Deployment | null {
  if (typeof value !== "string") return null;
  const name = value.toLowerCase();
  return DEPLOYMENTS.find((deployment) => deployment === name) ?? null;
}

/// The operating system under this install, as the server names it.
export const OPERATING_SYSTEMS = ["linux", "macos", "windows"] as const;
export type OperatingSystem = (typeof OPERATING_SYSTEMS)[number];

/// None for `unknown` and for a value this build does not know.
export function operatingSystemFrom(value: unknown): OperatingSystem | null {
  if (typeof value !== "string") return null;
  const name = value.toLowerCase();
  return OPERATING_SYSTEMS.find((system) => system === name) ?? null;
}

/// True for a deployment whose network exposure its runtime decides, not
/// Weaver: the bind address is namespace-local and published ports are what
/// the operator actually controls.
export function isContainerDeployment(
  deployment: Deployment | null | undefined,
): boolean {
  switch (deployment) {
    case "docker":
    case "container":
      return true;
    case "native":
    case null:
    case undefined:
      return false;
  }
}
