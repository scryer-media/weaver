// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** A file's path below `folder`; where it is not below it, its own name. */
export function pathBelow(
  folder: string | null,
  file: { path: string; name: string },
): string {
  const root = folder?.replace(/[\\/]+$/, "");
  return root !== undefined &&
    file.path.startsWith(root) &&
    /^[\\/]+[^\\/]/.test(file.path.slice(root.length))
    ? file.path.slice(root.length).replace(/^[\\/]+/, "")
    : file.name;
}
