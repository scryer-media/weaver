// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
)

const (
	btProtocolHeader = "\x13BitTorrent protocol"
	// probePeerID is the rig's probe peer id (20 bytes).
	probePeerID = "-PT0001-ptrprobe0001"
)

// probeReport is what the probe prints: the bytes the peer sent back, hex,
// and how the read ended. The rig judges them.
type probeReport struct {
	Bytes string `json:"bytes"`
	// End is "eof", "timeout", "" when a whole handshake came back, or the
	// read error's text.
	End string `json:"end"`
}

// runProbe sends one plaintext BitTorrent handshake for -infohash to -addr
// from inside the network it runs in, and reads until a whole handshake came
// back or the peer closed.
func runProbe(args []string) error {
	fs := flag.NewFlagSet("probe", flag.ContinueOnError)
	addr := fs.String("addr", "", "peer address host:port")
	infoHash := fs.String("infohash", "", "40 hex chars")
	if err := fs.Parse(args); err != nil {
		return err
	}
	hash, err := hex.DecodeString(*infoHash)
	if err != nil || len(hash) != 20 {
		return fmt.Errorf("-infohash %q", *infoHash)
	}
	conn, err := net.Dial("tcp", *addr)
	if err != nil {
		return fmt.Errorf("probe dial %s: %w", *addr, err)
	}
	defer conn.Close()
	report := probeHandshake(conn, hash)
	return json.NewEncoder(os.Stdout).Encode(report)
}

// probeHandshake writes the handshake on conn and reports what came back.
func probeHandshake(conn io.ReadWriter, hash []byte) probeReport {
	msg := append([]byte(btProtocolHeader), make([]byte, 8)...)
	msg = append(msg, hash...)
	msg = append(msg, []byte(probePeerID)...)
	if _, err := conn.Write(msg); err != nil {
		return probeReport{End: "write: " + err.Error()}
	}
	buf := make([]byte, 0, 68)
	chunk := make([]byte, 68)
	var readErr error
	for len(buf) < 68 {
		n, err := conn.Read(chunk[:68-len(buf)])
		buf = append(buf, chunk[:n]...)
		if err != nil {
			readErr = err
			break
		}
	}
	report := probeReport{Bytes: hex.EncodeToString(buf)}
	var ne net.Error
	switch {
	case readErr == nil:
	case errors.Is(readErr, io.EOF):
		report.End = "eof"
	case errors.As(readErr, &ne) && ne.Timeout():
		report.End = "timeout"
	default:
		report.End = readErr.Error()
	}
	return report
}
