// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { cp, mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { crc32, deflateRawSync } from "node:zlib";
import { build } from "esbuild";
import { manifest } from "../src/manifest.ts";

/** Builds `dist/<browser>/`, which loads unpacked, and `dist/<browser>.zip`. */

const root = join(import.meta.dirname, "..");
const dist = join(root, "dist");
const { version } = JSON.parse(
  await readFile(join(root, "package.json"), "utf8"),
);

/** One zip file of `folder`, the same for the same content. */
async function zip(folder) {
  const names = (
    await readdir(folder, { recursive: true, withFileTypes: true })
  )
    .filter((entry) => entry.isFile())
    .map((entry) => join(entry.parentPath, entry.name))
    .sort();
  const parts = [];
  const directory = [];
  let offset = 0;
  for (const file of names) {
    const name = Buffer.from(
      file.slice(folder.length + 1).replaceAll("\\", "/"),
    );
    const data = await readFile(file);
    const packed = deflateRawSync(data, { level: 9 });
    const fields = Buffer.alloc(26);
    fields.writeUInt16LE(20, 0); // version needed
    fields.writeUInt16LE(0x0800, 2); // names are UTF-8
    fields.writeUInt16LE(8, 4); // deflate
    fields.writeUInt32LE(0x00210000, 6); // 1 January 1980
    fields.writeUInt32LE(crc32(data), 10);
    fields.writeUInt32LE(packed.length, 14);
    fields.writeUInt32LE(data.length, 18);
    fields.writeUInt16LE(name.length, 22);
    parts.push(Buffer.from("PK\x03\x04", "latin1"), fields, name, packed);
    const tail = Buffer.alloc(14);
    tail.writeUInt32LE(offset, 10);
    directory.push(
      Buffer.from("PK\x01\x02\x14\x00", "latin1"),
      fields,
      tail,
      name,
    );
    offset += 30 + name.length + packed.length;
  }
  const entries = Buffer.concat(directory);
  const end = Buffer.alloc(22);
  end.write("PK\x05\x06", 0, "latin1");
  end.writeUInt16LE(names.length, 8);
  end.writeUInt16LE(names.length, 10);
  end.writeUInt32LE(entries.length, 12);
  end.writeUInt32LE(offset, 16);
  return Buffer.concat([...parts, entries, end]);
}

await rm(dist, { recursive: true, force: true });
for (const target of ["chrome", "firefox"]) {
  const out = join(dist, target);
  await mkdir(out, { recursive: true });
  await build({
    entryPoints: [
      "background",
      "popup",
      "options",
      "ask-page",
      "catch-clicks",
      "mark-page",
    ].map((name) => join(root, "src", `${name}.ts`)),
    outdir: out,
    bundle: true,
    format: "iife",
    target: target === "chrome" ? "chrome123" : "firefox128",
    define: { __TARGET__: JSON.stringify(target) },
    logLevel: "warning",
  });
  await cp(join(root, "static"), out, { recursive: true });
  await cp(join(root, "icons"), join(out, "icons"), { recursive: true });
  await cp(join(root, "fonts"), join(out, "fonts"), { recursive: true });
  await cp(join(root, "_locales"), join(out, "_locales"), { recursive: true });
  await writeFile(
    join(out, "manifest.json"),
    `${JSON.stringify(manifest(target, version), null, 2)}\n`,
  );
  await writeFile(join(dist, `${target}.zip`), await zip(out));
}
