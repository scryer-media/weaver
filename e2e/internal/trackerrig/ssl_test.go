// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"encoding/pem"
	"os"
	"strings"
	"testing"
)

func TestSameCertificateComparesDER(t *testing.T) {
	p, err := writePKI(t.TempDir(), sslTorrentName)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(p.Peers["seeder"].Cert)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(raw)
	// qBittorrent's layout: CRLF line ends, no trailing newline.
	relaid := strings.TrimSpace(strings.ReplaceAll(string(pem.EncodeToMemory(block)), "\n", "\r\n"))
	if !sameCertificate(relaid, string(raw)) {
		t.Error("the same certificate in another PEM layout differs")
	}
	other, err := os.ReadFile(p.Peers["leecher"].Cert)
	if err != nil {
		t.Fatal(err)
	}
	if sameCertificate(string(other), string(raw)) || sameCertificate("", "") {
		t.Error("different or absent certificates compare the same")
	}
}

func TestTLSHellosNameTheTorrentToTheSeeder(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef01234567"
	seeder := "10.89.0.2:19683"
	lines := []sniffLine{
		{Kind: "tls", TLS: "client_hello", SNI: strings.ToUpper(hash), Conn: "a", Dst: seeder},
		{Kind: "tls", TLS: "server_hello", Conn: "b", Dst: seeder},
		{Kind: "tls", TLS: "client_hello", SNI: "another", Conn: "c", Dst: seeder},
		{Kind: "tls", TLS: "client_hello", SNI: hash, Conn: "d", Dst: "10.89.0.3:19684"},
	}
	got := tlsHellos(lines, hash)
	if len(got) != 1 || !got["a"] {
		t.Errorf("hellos %v, want only a", got)
	}
}
