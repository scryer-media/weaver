// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package main

import (
	"bytes"
	"encoding/hex"
	"io"
	"testing"
)

// scriptedPeer answers the probe with fixed bytes, then EOF.
type scriptedPeer struct {
	wrote bytes.Buffer
	back  *bytes.Reader
}

func (p *scriptedPeer) Write(b []byte) (int, error) { return p.wrote.Write(b) }
func (p *scriptedPeer) Read(b []byte) (int, error)  { return p.back.Read(b) }

func TestProbeHandshakeReportsAWholeHandshake(t *testing.T) {
	hash := bytes.Repeat([]byte{0xab}, 20)
	answer := append([]byte(btProtocolHeader), 0, 0, 0, 0, 0, 0x10, 0, 0)
	answer = append(answer, hash...)
	answer = append(answer, []byte("-WV0001-abcdefghijkl")...)
	peer := &scriptedPeer{back: bytes.NewReader(answer)}
	report := probeHandshake(peer, hash)
	if report.End != "" || report.Bytes != hex.EncodeToString(answer) {
		t.Fatalf("report %+v", report)
	}
	sent := peer.wrote.Bytes()
	if len(sent) != 68 || string(sent[:20]) != btProtocolHeader || !bytes.Equal(sent[28:48], hash) || string(sent[48:]) != probePeerID {
		t.Fatalf("handshake sent %x", sent)
	}
}

func TestProbeHandshakeReportsACloseBeforeAnyByte(t *testing.T) {
	peer := &scriptedPeer{back: bytes.NewReader(nil)}
	report := probeHandshake(peer, bytes.Repeat([]byte{1}, 20))
	if report.End != "eof" || report.Bytes != "" {
		t.Fatalf("report %+v", report)
	}
	_ = io.EOF
}
