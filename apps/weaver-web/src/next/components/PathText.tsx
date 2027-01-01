// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** The folders and the file of a path, each with the separator after it. */
function names(path: string): string[] {
  return path.match(/^[\\/]*[^\\/]*[\\/]*|[^\\/]+[\\/]*/g) ?? [path];
}

/**
 * A path that wraps between its names. A name is cut only when it is alone on
 * its line and still wider than it.
 */
export function PathText({ path }: { path: string }) {
  return names(path).map((name, index) => (
    <span
      key={index}
      className="inline-block max-w-full [overflow-wrap:anywhere] whitespace-pre-wrap"
    >
      {name}
    </span>
  ));
}

/** A sentence that names a path, which wraps between the path's names. */
export function TextWithPath({ text, path }: { text: string; path: string }) {
  const at = text.indexOf(path);
  if (at < 0) return text;
  return (
    <>
      {text.slice(0, at)}
      <PathText path={path} />
      {text.slice(at + path.length)}
    </>
  );
}
