// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"bytes"
	"crypto/sha256"
	"os"
	"strings"
	"testing"
)

func TestEncodeSortsKeys(t *testing.T) {
	got := string(Encode(map[string]any{"b": 1, "a": []any{"x", int64(2)}, "c": []byte{0}}))
	if got != "d1:al1:xi2ee1:bi1e1:c1:\x00e" {
		t.Fatalf("encoded %q", got)
	}
}

func TestMerkleFile(t *testing.T) {
	block := bytes.Repeat([]byte{7}, blockSize)
	root, _ := merkleFile(block, 2*blockSize)
	if want := sha256.Sum256(block); !bytes.Equal(root, want[:]) {
		t.Fatal("a one-block file's root is not the block's hash")
	}
	// Four blocks in two pieces of two blocks: the piece layer is each
	// piece's root, and the file root is the hash of the two.
	data := bytes.Repeat([]byte{1, 2, 3, 4}, blockSize)
	root, layer := merkleFile(data, 2*blockSize)
	if len(layer) != 64 {
		t.Fatalf("piece layer of %d bytes, want 64", len(layer))
	}
	if want := sha256.Sum256(layer); !bytes.Equal(root, want[:]) {
		t.Fatal("the root is not the hash of the piece layer")
	}
	// Three blocks pad to four with zero hashes.
	three := data[:3*blockSize]
	root3, _ := merkleFile(three, 4*blockSize)
	h := func(b []byte) []byte { s := sha256.Sum256(b); return s[:] }
	left := h(append(h(three[:blockSize]), h(three[blockSize:2*blockSize])...))
	right := h(append(h(three[2*blockSize:]), make([]byte, 32)...))
	if !bytes.Equal(root3, h(append(left, right...))) {
		t.Fatal("padding leaves are not zero hashes")
	}
}

func TestBuildFormats(t *testing.T) {
	dir := t.TempDir()
	files := []FileSpec{{Path: "a.bin", Size: 40 << 10}, {Path: "sub/b.bin", Size: 70 << 10}}
	for _, format := range []Format{V1, V2, Hybrid} {
		fix, err := Build(dir, Spec{Name: "t-" + string(format), Format: format, Piece: 32 << 10, Files: files, Announce: "http://tracker:8080/announce", Seed: "s"})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(fix.TorrentPath)
		if err != nil {
			t.Fatal(err)
		}
		text := string(raw)
		switch format {
		case V1:
			if fix.V1Hash == "" || fix.V2Hash != "" || fix.ClientHash() != fix.V1Hash || strings.Contains(text, "piece layers") || fix.PieceCount != 4 {
				t.Errorf("v1: %+v", fix)
			}
		case V2:
			if fix.V1Hash != "" || fix.ClientHash() != fix.V2Hash[:40] || len(fix.AnnounceHashes()) != 1 || !strings.Contains(text, "12:piece layers") || strings.Contains(text, "6:pieces") {
				t.Errorf("v2: %+v", fix)
			}
		case Hybrid:
			// a.bin pads to 64 KiB: 64 + 70 KiB is five 32 KiB pieces.
			if fix.V1Hash == "" || fix.V2Hash == "" || !strings.Contains(text, "4:.pad") || fix.PieceCount != 5 {
				t.Errorf("hybrid: %+v", fix)
			}
			// qBittorrent lists a hybrid under its truncated v2 hash
			// (libtorrent's get_best), never its v1 hash.
			if got := fix.ClientHash(); got != fix.V2Hash[:40] || got == fix.V1Hash {
				t.Errorf("hybrid: client hash %s, want the truncated v2 %s", got, fix.V2Hash[:40])
			}
			if got := fix.AnnounceHashes(); len(got) != 2 || got[0] != fix.V1Hash || got[1] != fix.V2Hash[:40] {
				t.Errorf("hybrid: announce hashes %v", got)
			}
			if got := fix.PieceOf(1, 0); got != 2 {
				t.Errorf("hybrid: b.bin starts in piece %d, want 2", got)
			}
		}
		if !strings.HasPrefix(fix.Magnet(), "magnet:?xt=urn:") {
			t.Errorf("magnet %s", fix.Magnet())
		}
	}
	a, _ := os.ReadFile(dir + "/t-v1/a.bin")
	if len(a) != 40<<10 || bytes.Equal(a, make([]byte, len(a))) {
		t.Fatal("payload not written")
	}
}
