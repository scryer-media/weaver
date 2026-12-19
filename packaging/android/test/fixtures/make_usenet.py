#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""Builds a local usenet fixture for the on-device download check.

Writes into <out>:
  payload/          the original files (the expected result after unpack)
  release/          the posted files: a 7z volume set and its PAR2 set
  articles/         one file per article, named by its Message-ID as e2e-nntp stores it
  <name>.nzb        the NZB that lists every article, including the withheld ones
  expected.json     name, size and SHA-256 of each payload file

Some articles of one 7z volume are left out of articles/ so the download has
to repair that volume from PAR2 before it unpacks.

Usage: make_usenet.py <out> [--name NAME] [--size-mib N] [--withhold N] [--seed S]
Needs 7zz (or 7z) and par2 on PATH.
"""
import argparse
import binascii
import hashlib
import json
import os
import random
import shutil
import subprocess
import sys
import urllib.parse
from pathlib import Path
from xml.sax.saxutils import escape, quoteattr

LINE = 128
ARTICLE_BYTES = 512 * 1024
GROUP = "alt.binaries.weaver.test"
POSTER = "Weaver Test <poster@weaver.test>"


def yenc_encode(data: bytes) -> bytes:
    out = bytearray()
    column = 0
    for byte in data:
        value = (byte + 42) & 0xFF
        escape_it = value in (0x00, 0x0A, 0x0D, 0x3D)
        if not escape_it and value in (0x09, 0x20) and (column == 0 or column == LINE - 1):
            escape_it = True
        if not escape_it and value == 0x2E and column == 0:
            escape_it = True
        if escape_it:
            out += b"=" + bytes([(value + 64) & 0xFF])
            column += 2
        else:
            out.append(value)
            column += 1
        if column >= LINE:
            out += b"\r\n"
            column = 0
    if column:
        out += b"\r\n"
    return bytes(out)


def articles_for(path: Path, file_index: int, total_files: int, tag: str):
    data = path.read_bytes()
    parts = max(1, -(-len(data) // ARTICLE_BYTES))
    whole_crc = binascii.crc32(data) & 0xFFFFFFFF
    for number in range(1, parts + 1):
        begin = (number - 1) * ARTICLE_BYTES
        chunk = data[begin:begin + ARTICLE_BYTES]
        message_id = f"{tag}.{file_index}.{number}@weaver.test"
        subject = f'[{file_index}/{total_files}] - "{path.name}" yEnc ({number}/{parts})'
        body = (
            f"=ybegin part={number} total={parts} line={LINE} size={len(data)} name={path.name}\r\n"
            f"=ypart begin={begin + 1} end={begin + len(chunk)}\r\n"
        ).encode()
        body += yenc_encode(chunk)
        trailer = f"=yend size={len(chunk)} part={number} pcrc32={binascii.crc32(chunk) & 0xFFFFFFFF:08x}"
        if number == parts:
            trailer += f" crc32={whole_crc:08x}"
        body += trailer.encode() + b"\r\n"
        headers = (
            f"From: {POSTER}\r\nNewsgroups: {GROUP}\r\nSubject: {subject}\r\n"
            f"Message-ID: <{message_id}>\r\nDate: Mon, 14 Dec 2026 12:00:00 +0000\r\n"
        ).encode()
        yield number, message_id, subject, headers + b"\r\n" + body, len(body)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out")
    parser.add_argument("--name", default="Weaver Android Test")
    parser.add_argument("--size-mib", type=int, default=24)
    parser.add_argument("--withhold", type=int, default=3, help="articles left out of one volume")
    parser.add_argument("--seed", type=int, default=20261214)
    args = parser.parse_args()

    seven = shutil.which("7zz") or shutil.which("7z")
    par2 = shutil.which("par2")
    if not seven or not par2:
        sys.exit("7zz (or 7z) and par2 must be on PATH")

    out = Path(args.out).resolve()
    if out.exists():
        shutil.rmtree(out)
    payload, release, articles = out / "payload", out / "release", out / "articles"
    for directory in (payload, release, articles):
        directory.mkdir(parents=True)

    rng = random.Random(args.seed)
    files = {
        f"{args.name}.mkv": rng.randbytes(args.size_mib * 1024 * 1024),
        "notes.txt": ("Weaver Android fixture\n" * 2000).encode(),
    }
    for name, data in files.items():
        (payload / name).write_bytes(data)

    stem = args.name.replace(" ", ".")
    subprocess.run([seven, "a", "-t7z", "-mx=0", "-v8m", "-bso0", "-bsp0", str(release / f"{stem}.7z"),
                    *files], cwd=payload, check=True)
    volumes = sorted(release.glob(f"{stem}.7z.*"))
    subprocess.run([par2, "create", "-q", "-q", "-r20", "-n3", str(release / f"{stem}.par2"),
                    *[str(v) for v in volumes]], check=True)
    posted = sorted(p for p in release.iterdir() if p.is_file())

    tag = hashlib.sha256(f"{args.name}:{args.seed}".encode()).hexdigest()[:16]
    damaged = volumes[len(volumes) // 2]
    nzb_files = []
    withheld = []
    for index, path in enumerate(posted, start=1):
        segments = []
        subject = None
        for number, message_id, part_subject, article, body_bytes in articles_for(path, index, len(posted), tag):
            subject = subject or part_subject
            segments.append((number, body_bytes, message_id))
            if path == damaged and 1 < number <= 1 + args.withhold:
                withheld.append(message_id)
                continue
            (articles / message_id).write_bytes(article)
        nzb_files.append((subject, segments))

    lines = ['<?xml version="1.0" encoding="utf-8"?>',
             '<!DOCTYPE nzb PUBLIC "-//newzBin//DTD NZB 1.1//EN" "http://www.newzbin.com/DTD/nzb/nzb-1.1.dtd">',
             '<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">',
             f'  <head><meta type="title">{escape(args.name)}</meta></head>']
    for subject, segments in nzb_files:
        lines.append(f'  <file poster={quoteattr(POSTER)} date="1797249600" subject={quoteattr(subject)}>')
        lines.append(f"    <groups><group>{GROUP}</group></groups>")
        lines.append("    <segments>")
        for number, size, message_id in segments:
            lines.append(f'      <segment bytes="{size}" number="{number}">{escape(message_id)}</segment>')
        lines.append("    </segments>")
        lines.append("  </file>")
    lines.append("</nzb>")
    nzb = out / f"{args.name}.nzb"
    nzb.write_text("\n".join(lines) + "\n")

    expected = {
        "name": args.name,
        "nzb": str(nzb),
        "withheld_articles": withheld,
        "damaged_volume": damaged.name,
        "files": [{"name": name, "size": len(data), "sha256": hashlib.sha256(data).hexdigest()}
                  for name, data in files.items()],
    }
    (out / "expected.json").write_text(json.dumps(expected, indent=2) + "\n")
    print(json.dumps({"nzb": str(nzb), "articles": len(os.listdir(articles)), "withheld": len(withheld)}))


main()
