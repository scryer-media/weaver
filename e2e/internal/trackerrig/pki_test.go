// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"encoding/asn1"
	"encoding/pem"
	"math/big"
	"testing"
)

func TestFFDHE2048IsTheSafePrimeGroup(t *testing.T) {
	raw, err := dhParamsPEM()
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(raw)
	if block == nil || block.Type != "DH PARAMETERS" {
		t.Fatalf("PEM %q", raw)
	}
	var params struct{ P, G *big.Int }
	if rest, err := asn1.Unmarshal(block.Bytes, &params); err != nil || len(rest) != 0 {
		t.Fatalf("PKCS #3: %v, %d trailing bytes", err, len(rest))
	}
	q := new(big.Int).Rsh(params.P, 1)
	if params.P.BitLen() != 2048 || params.G.Int64() != 2 || !params.P.ProbablyPrime(32) || !q.ProbablyPrime(32) {
		t.Fatalf("p is %d bits, g %v: not a 2048-bit safe prime with generator 2", params.P.BitLen(), params.G)
	}
}

func TestPKILeavesVerifyUnderTheirRootOnly(t *testing.T) {
	const name = "ptr-ssl-64MiB.bin"
	p, err := writePKI(t.TempDir(), name)
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range sslPeers {
		if err := verifyLeaf(p.CA, p.Peers[role].Cert, name); err != nil {
			t.Errorf("%s under the local root: %v", role, err)
		}
		if err := verifyLeaf(p.ForeignCA, p.Peers[role].Cert, name); err == nil {
			t.Errorf("%s verified under the foreign root", role)
		}
		if err := verifyLeaf(p.CA, p.Peers[role].Cert, "other.bin"); err == nil {
			t.Errorf("%s verified for another torrent name", role)
		}
	}
	if err := verifyLeaf(p.CA, p.Peers["leecher-foreign"].Cert, name); err == nil {
		t.Error("the foreign leaf verified under the local root")
	}
	if err := verifyLeaf(p.ForeignCA, p.Peers["leecher-foreign"].Cert, name); err != nil {
		t.Errorf("the foreign leaf under its own root: %v", err)
	}
}
