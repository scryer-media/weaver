#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
"""Send one test-control command to the local e2e-nntp server.

    nntp_control.py <host:port> <user> <password-file> CHAOS "slow_body=1500"
    nntp_control.py <host:port> <user> <password-file> CHAOS "hold_ids=<id>"
    nntp_control.py <host:port> <user> <password-file> CHAOS off

Prints the server's answer and exits non-zero unless it is a 2xx line.
"""
import socket
import sys


def main():
    host, port = sys.argv[1].rsplit(":", 1)
    user, password = sys.argv[2], open(sys.argv[3]).read().strip()
    command = " ".join(sys.argv[4:])
    with socket.create_connection((host, int(port))) as sock:
        reader = sock.makefile("rb")

        def line():
            return reader.readline().decode().rstrip("\r\n")

        def send(text):
            sock.sendall(text.encode() + b"\r\n")
            return line()

        line()
        if not send(f"AUTHINFO USER {user}").startswith("381"):
            sys.exit("user refused")
        if not send(f"AUTHINFO PASS {password}").startswith("281"):
            sys.exit("password refused")
        answer = send(command)
        print(answer)
        send("QUIT")
        sys.exit(0 if answer.startswith("2") else 1)


main()
