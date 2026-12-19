// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Command ptr-tools holds the private-tracker rig's helpers:
//
//	ptr-tools torrentgen  writes a deterministic payload and one private
//	                      .torrent per announce URL (same info dict, so the
//	                      same infohash for every client).
//	ptr-tools sniff       reads every frame in its network namespace and logs
//	                      each BitTorrent peer connection's handshake: plaintext
//	                      or not, reserved bits, the BEP 10 extension handshake
//	                      `m` dict, and any ut_pex message, one JSON line each.
//	ptr-tools probe       sends one plaintext handshake to a peer from inside
//	                      the network it runs in and prints what came back.
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: ptr-tools torrentgen|sniff|probe [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "torrentgen":
		err = runTorrentgen(os.Args[2:])
	case "sniff":
		err = runSniff(os.Args[2:])
	case "probe":
		err = runProbe(os.Args[2:])
	default:
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "ptr-tools:", err)
		os.Exit(1)
	}
}
