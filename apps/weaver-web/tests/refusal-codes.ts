// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const source = readFileSync(
  new URL(
    "../../../server/crates/weaver-server-db/src/persistence/refusal_code.rs",
    import.meta.url,
  ),
  "utf8",
);

/** The codes of one of the server's enums, by the name of each variant. */
export function serverCodes(type: string): Map<string, string> {
  const head =
    type === "RefusalCode" ? "refusal_codes! {" : `codes! { ${type}:`;
  const start = source.indexOf(`\n${head}\n`);
  assert.notEqual(start, -1, `${type} was not found`);
  const body = source.slice(start, source.indexOf("\n}", start));
  const codes = new Map(
    [...body.matchAll(/^ {4}(\w+) =>\s+"([A-Z0-9_]+)",$/gm)].map(
      ([, name, code]) => [name!, code!],
    ),
  );
  assert.ok(codes.size > 0, `the codes of ${type} were not found`);
  return codes;
}
