#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""Checks a running local NNTP server against a fixture from make_usenet.py:
every article it should hold decodes to the bytes of its posted file, and every
withheld article is answered 430.

Usage: check_nntp.py <fixture-dir> <host:port> <user> <password-file>
"""
import binascii
import json
import re
import socket
import sys
import xml.etree.ElementTree as ET
from pathlib import Path


def yenc_decode(lines):
    out = bytearray()
    for line in lines:
        if line.startswith((b"=ybegin", b"=ypart", b"=yend")):
            continue
        escaped = False
        for byte in line:
            if escaped:
                out.append((byte - 64 - 42) & 0xFF)
                escaped = False
            elif byte == 0x3D:
                escaped = True
            else:
                out.append((byte - 42) & 0xFF)
    return bytes(out)


class Client:
    def __init__(self, address, user, password):
        host, port = address.rsplit(":", 1)
        self.sock = socket.create_connection((host, int(port)))
        self.file = self.sock.makefile("rb")
        self.line()
        self.command(f"AUTHINFO USER {user}")
        code = self.command(f"AUTHINFO PASS {password}")
        if not code.startswith("281"):
            sys.exit(f"login refused: {code}")

    def line(self):
        return self.file.readline().rstrip(b"\r\n")

    def command(self, text):
        self.sock.sendall(text.encode() + b"\r\n")
        return self.line().decode()

    def body(self, message_id):
        status = self.command(f"BODY <{message_id}>")
        if not status.startswith("222"):
            return status, None
        lines = []
        while (line := self.line()) != b".":
            lines.append(line[1:] if line.startswith(b"..") else line)
        return status, lines


def main():
    fixture, address, user, password_file = sys.argv[1:5]
    fixture = Path(fixture)
    expected = json.loads((fixture / "expected.json").read_text())
    withheld = set(expected["withheld_articles"])
    client = Client(address, user, Path(password_file).read_text().strip())
    ns = {"n": "http://www.newzbin.com/DTD/2003/nzb"}
    root = ET.parse(expected["nzb"]).getroot()
    failures = 0
    for entry in root.findall("n:file", ns):
        name = re.search(r'"([^"]+)"', entry.get("subject")).group(1)
        original = (fixture / "release" / name).read_bytes()
        rebuilt = bytearray(len(original))
        for segment in entry.findall("n:segments/n:segment", ns):
            message_id = segment.text
            status, lines = client.body(message_id)
            if message_id in withheld:
                if not status.startswith("430"):
                    print(f"FAIL {message_id} should be missing, got {status}")
                    failures += 1
                continue
            if lines is None:
                print(f"FAIL {message_id}: {status}")
                failures += 1
                continue
            part = re.search(rb"begin=(\d+) end=(\d+)", lines[1])
            begin, end = int(part.group(1)), int(part.group(2))
            data = yenc_decode(lines)
            crc = re.search(rb"pcrc32=([0-9a-f]{8})", lines[-1]).group(1)
            if len(data) != end - begin + 1 or f"{binascii.crc32(data) & 0xFFFFFFFF:08x}".encode() != crc:
                print(f"FAIL {message_id}: decoded part does not match its trailer")
                failures += 1
            rebuilt[begin - 1:end] = data
        if not any(segment.text in withheld for segment in entry.findall("n:segments/n:segment", ns)):
            if bytes(rebuilt) != original:
                print(f"FAIL {name}: reassembled file differs")
                failures += 1
    client.command("QUIT")
    print("nntp fixture ok" if not failures else f"nntp fixture: {failures} failures")
    sys.exit(1 if failures else 0)


main()
