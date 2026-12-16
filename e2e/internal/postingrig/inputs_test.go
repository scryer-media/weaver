// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"archive/tar"
	"bytes"
	"io"
	"testing"
)

func readTar(t *testing.T, data []byte) (map[string][]byte, map[string]bool) {
	t.Helper()
	files, dirs := map[string][]byte{}, map[string]bool{}
	r := tar.NewReader(bytes.NewReader(data))
	for {
		h, err := r.Next()
		if err == io.EOF {
			return files, dirs
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeDir {
			dirs[h.Name] = true
			continue
		}
		body, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		files[h.Name] = body
	}
}

func TestTarballKeepsRawNames(t *testing.T) {
	for _, set := range []inputSet{notUTF8Set(), controlCharSet(), collisionSet()} {
		data, err := set.tarball("base", "seed")
		if err != nil {
			t.Fatalf("%s: %v", set.Picked, err)
		}
		files, _ := readTar(t, data)
		for _, f := range set.Files {
			name := "base/" + set.Picked + "/" + f.Rel
			if set.Single {
				name = "base/" + set.Picked
			}
			got, ok := files[name]
			if !ok {
				t.Fatalf("%s: %q not in the tarball (have %q)", set.Picked, name, keys(files))
			}
			if !bytes.Equal(got, f.bytes("seed")) {
				t.Fatalf("%s: %q bytes differ", set.Picked, name)
			}
		}
	}
}

func TestTarballCarriesTreesAndEmptyFolders(t *testing.T) {
	set := emptySet()
	data, err := set.tarball("b", "s")
	if err != nil {
		t.Fatal(err)
	}
	files, dirs := readTar(t, data)
	for _, d := range set.EmptyDirs {
		if !dirs["b/"+set.Picked+"/"+d+"/"] {
			t.Fatalf("empty folder %q missing: %v", d, dirs)
		}
	}
	for _, f := range set.Files {
		if _, ok := files["b/"+set.Picked+"/"+f.Rel]; !ok {
			t.Fatalf("%q missing", f.Rel)
		}
	}
	single := rawFileSet()
	data, err = single.tarball("b", "s")
	if err != nil {
		t.Fatal(err)
	}
	files, _ = readTar(t, data)
	if len(files["b/"+single.Picked]) != int(single.Files[0].Size) {
		t.Fatalf("single file: %v", keys(files))
	}
}

func TestInputsAreSeeded(t *testing.T) {
	set := treeSet()
	a, b := set.payloadHashes("one"), set.payloadHashes("one")
	c := set.payloadHashes("two")
	for rel, sum := range a {
		if b[rel] != sum {
			t.Fatalf("%s: the same seed gave other bytes", rel)
		}
		if c[rel] == sum {
			t.Fatalf("%s: another seed gave the same bytes", rel)
		}
	}
	meta := metadataSet()
	if n := len(meta.payloadHashes("x")); n != len(meta.Files)-4 {
		t.Fatalf("metadata set: %d payload files of %d", n, len(meta.Files))
	}
}

func keys[V any](m map[string]V) []string { return sortedKeys(m) }
