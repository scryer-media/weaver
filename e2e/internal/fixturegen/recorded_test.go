// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package fixturegen

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/corpus"
)

const recordedClipPath = "testdata/single-mkv/test-media.mkv"

// writeRecordedLedger ledgers one clip copy with the digest of `recorded`
// and writes `onDisk` at its path.
func writeRecordedLedger(t *testing.T, root string, recorded, onDisk []byte) {
	t.Helper()
	const zero = "0000000000000000000000000000000000000000000000000000000000000000"
	mustWrite(t, filepath.Join(root, "test-corpus/toolchains.json"), `{
  "schema_version": 1,
  "docker_base": "debian:bookworm-slim@sha256:`+zero+`",
  "rar_writers": [{"id": "rarlab-7.23", "image": "weaver-e2e-rarlab:7.23"}],
  "par2_generator": {"id": "par2cmdline-turbo-1.4.0"}
}`)
	mustWrite(t, filepath.Join(root, "test-corpus/sources.json"), `{
  "schema_version": 1,
  "toolchains": "test-corpus/toolchains.json",
  "generators": {"fixturegen": {"path": "cmd/fixturegen", "toolchains": ["rarlab-7.23"]}},
  "files": [
    {"path":"`+recordedClipPath+`","size":`+itoa(len(recorded))+`,"blake3":"`+corpus.DigestBytes(recorded)+`","format":"mkv","source":{"kind":"generated","generator":"fixturegen","toolchains":["rarlab-7.23"]}}
  ]
}`)
	mustWrite(t, corpus.HostPath(root, recordedClipPath), string(onDisk))
}

// recordedClipCache holds one clip artifact whose build stands in for an
// encode: it writes its own bytes unless the clip is already in place, as
// Clip does, and counts the encodes it ran.
func recordedClipCache(root string, encodes *int) *ArtifactCache {
	clip := Artifact{
		Name:     "clip",
		Files:    []string{"sample.mkv"},
		Recorded: map[string]string{"sample.mkv": recordedClipPath},
		Build: func(_ context.Context, env *Env) error {
			destination := env.OutputPath("sample.mkv")
			if _, err := os.Stat(destination); err == nil {
				return nil
			}
			*encodes++
			return os.WriteFile(destination, []byte("this machine's encode"), 0o644)
		},
	}
	return NewArtifactCache(filepath.Join(root, "artifacts"), map[string]Artifact{"clip": clip}).
		WithBuildIdentity(Lock{}, root)
}

// A clip whose recorded copy matches the ledger is taken from it, so a
// machine whose encoder writes other bytes still builds the corpus's bytes.
func TestArtifactTakesAClipFromItsRecordedCopy(t *testing.T) {
	root := t.TempDir()
	canonical := []byte("the canonical encode")
	writeRecordedLedger(t, root, canonical, canonical)
	encodes := 0
	path, err := recordedClipCache(root, &encodes).Path(context.Background(), &Env{Root: root}, "clip")
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(canonical) || encodes != 0 {
		t.Fatalf("got %q after %d encode(s), want the recorded copy and no encode", got, encodes)
	}
}

// A recorded copy that differs from its ledger entry is never used.
func TestArtifactEncodesWhenTheRecordedCopyDiffers(t *testing.T) {
	root := t.TempDir()
	writeRecordedLedger(t, root, []byte("the canonical encode"), []byte("a stale copy"))
	encodes := 0
	path, err := recordedClipCache(root, &encodes).Path(context.Background(), &Env{Root: root}, "clip")
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "this machine's encode" || encodes != 1 {
		t.Fatalf("got %q after %d encode(s), want one encode", got, encodes)
	}
}
