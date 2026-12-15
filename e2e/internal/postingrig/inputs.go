// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/fixturegen"
)

// inputFile is one file of a case's inputs. Its bytes come from the
// harness's seeded generator, so every run posts the same bytes; Literal
// replaces them for the few files whose content is the point.
type inputFile struct {
	// Rel is the path below the picked input, '/'-separated, raw bytes: a
	// name may hold a control character or bytes that are not UTF-8.
	Rel     string
	Size    int64
	Literal []byte
	// Payload marks a file a download must deliver: an operating system's
	// own file is left out by the poster and is not.
	Payload bool
}

// inputSet is what a case picks to post: one folder holding Files and
// EmptyDirs, or, with Single, one file.
type inputSet struct {
	Picked    string
	Files     []inputFile
	EmptyDirs []string
	Single    bool
}

func (f inputFile) bytes(seed string) []byte {
	if f.Literal != nil {
		return f.Literal
	}
	return fixturegen.PatternBytes(seed+"/"+f.Rel, int(f.Size))
}

// payloadHashes is, per input that a download must deliver, the SHA-256 of
// its bytes.
func (s inputSet) payloadHashes(seed string) map[string]string {
	out := map[string]string{}
	for _, f := range s.Files {
		if !f.Payload {
			continue
		}
		sum := sha256.Sum256(f.bytes(seed))
		out[f.Rel] = hex.EncodeToString(sum[:])
	}
	return out
}

// totalBytes is the bytes of every file in the set.
func (s inputSet) totalBytes() int64 {
	var n int64
	for _, f := range s.Files {
		if f.Literal != nil {
			n += int64(len(f.Literal))
		} else {
			n += f.Size
		}
	}
	return n
}

// tarball writes the set under base/<picked> as a tar stream. The files
// reach the containers through `tar -x`, so a name the host's filesystem
// would refuse still lands as its raw bytes on the container's own.
func (s inputSet) tarball(base, seed string) ([]byte, error) {
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	stamp := time.Unix(1_700_000_000, 0).UTC()
	dirs := map[string]bool{}
	addDir := func(dir string) error {
		var parts []string
		for _, part := range strings.Split(dir, "/") {
			parts = append(parts, part)
			name := strings.Join(parts, "/")
			if name == "" || dirs[name] {
				continue
			}
			dirs[name] = true
			if err := w.WriteHeader(&tar.Header{Typeflag: tar.TypeDir, Name: name + "/", Mode: 0o755, ModTime: stamp, Format: tar.FormatPAX}); err != nil {
				return err
			}
		}
		return nil
	}
	root := base
	if !s.Single {
		root = path.Join(base, s.Picked)
	}
	if err := addDir(root); err != nil {
		return nil, err
	}
	for _, dir := range s.EmptyDirs {
		if err := addDir(path.Join(root, dir)); err != nil {
			return nil, err
		}
	}
	files := append([]inputFile(nil), s.Files...)
	sort.Slice(files, func(i, j int) bool { return files[i].Rel < files[j].Rel })
	for _, f := range files {
		name := path.Join(root, f.Rel)
		if s.Single {
			name = path.Join(base, s.Picked)
		}
		if err := addDir(path.Dir(name)); err != nil {
			return nil, err
		}
		data := f.bytes(seed)
		// USTAR names are bytes; PAX would re-encode a name that is not
		// UTF-8, so a raw name stays in the plain header when it fits.
		format := tar.FormatPAX
		if !utf8Valid(name) {
			format = tar.FormatGNU
		}
		if err := w.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: name, Mode: 0o644, Size: int64(len(data)), ModTime: stamp, Format: format}); err != nil {
			return nil, fmt.Errorf("tar %q: %w", name, err)
		}
		if _, err := w.Write(data); err != nil {
			return nil, err
		}
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func utf8Valid(s string) bool { return strings.ToValidUTF8(s, "�") == s }

// ---- the sets the cases post ----

func payload(rel string, size int64) inputFile {
	return inputFile{Rel: rel, Size: size, Payload: true}
}

// rawFileSet is one file picked on its own.
func rawFileSet() inputSet {
	return inputSet{Picked: "pg-raw.bin", Single: true, Files: []inputFile{payload("pg-raw.bin", 1_250_000)}}
}

// treeSet is a folder of files in two levels of folders.
func treeSet() inputSet {
	return inputSet{Picked: "pg-tree", Files: []inputFile{
		payload("top.bin", 420_000),
		payload("disc1/a.bin", 380_000),
		payload("disc1/deep/b.bin", 150_000),
		payload("disc2/c.txt", 64_000),
	}}
}

// recoverySet is three files whose sizes put one recovery block's worth of
// damage within any recovery amount and a whole file beyond it. At the
// gate's 128 KiB articles they are 20, 2 and 2 blocks; the PAR2 curve,
// ceil(1.2*s/log2 s) recovery blocks for s input blocks, gives 24 blocks 8
// recovery blocks, well short of the large file. They carry a type people
// open, so the two small files left whole are a usable delivery.
func recoverySet() inputSet {
	return inputSet{Picked: "pg-recover", Files: []inputFile{
		payload("one.mkv", 2_600_000),
		payload("two.mkv", 200_000),
		payload("three.mkv", 150_000),
	}}
}

// twoParentsSet has the same bare name under two folders, posted with a
// PAR2 set that keeps both folders.
func twoParentsSet() inputSet {
	return inputSet{Picked: "pg-parents", Files: []inputFile{
		payload("left/same.bin", 300_000),
		payload("right/same.bin", 310_000),
	}}
}

// metadataSet carries an operating system's own files beside the payload.
func metadataSet() inputSet {
	return inputSet{Picked: "pg-meta", Files: []inputFile{
		payload("movie.bin", 500_000),
		{Rel: ".DS_Store", Literal: []byte("Bud1\x00\x00\x00\x01")},
		{Rel: "Thumbs.db", Literal: []byte("thumbs")},
		{Rel: "._movie.bin", Literal: []byte("\x00\x05\x16\x07appledouble")},
		{Rel: "sub/desktop.ini", Literal: []byte("[.ShellClassInfo]\r\n")},
		payload("sub/extra.bin", 200_000),
	}}
}

// emptySet holds an empty file and an empty folder beside a payload.
func emptySet() inputSet {
	return inputSet{Picked: "pg-empty", Files: []inputFile{
		payload("data.bin", 300_000),
		{Rel: "empty.bin", Literal: []byte{}, Payload: true},
	}, EmptyDirs: []string{"nothing-here"}}
}

// controlCharSet has a name with a control character.
func controlCharSet() inputSet {
	return inputSet{Picked: "pg-ctrl", Files: []inputFile{payload("bell\x07name.bin", 260_000)}}
}

// notUTF8Set has a name whose bytes are not UTF-8.
func notUTF8Set() inputSet {
	return inputSet{Picked: "pg-latin1", Files: []inputFile{payload("caf\xe9-\xff\xfe.bin", 270_000)}}
}

// collisionSet has two names that clean to the same name.
func collisionSet() inputSet {
	return inputSet{Picked: "pg-collide", Files: []inputFile{
		payload("a\x01b.bin", 210_000),
		payload("a_b.bin", 220_000),
	}}
}

// laneSet is many small articles, so a job spends many POSTs.
func laneSet() inputSet {
	return inputSet{Picked: "pg-lanes", Files: []inputFile{
		payload("lane-a.bin", 900_000),
		payload("lane-b.bin", 700_000),
	}}
}

// smallSet is the default for fault, check and server cases.
func smallSet() inputSet {
	return inputSet{Picked: "pg-small", Files: []inputFile{
		payload("small-a.bin", 400_000),
		payload("small-b.bin", 300_000),
	}}
}

// oneArticleSet is one file of one article.
func oneArticleSet() inputSet {
	return inputSet{Picked: "pg-one", Files: []inputFile{payload("one-article.bin", 60_000)}}
}

// largeSet runs long enough to pause, cancel or restart mid-post.
func largeSet() inputSet {
	return inputSet{Picked: "pg-large", Files: []inputFile{
		payload("large-a.bin", 6_000_000),
		payload("large-b.bin", 5_000_000),
	}}
}
