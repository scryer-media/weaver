// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"archive/tar"
	"archive/zip"
	"compress/bzip2"
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/fixturegen"
)

// The archives Go writes hold every NZB and every loose file under its
// archive name. The xz and 7z ones come from the pinned 7-Zip and are
// checked by the flow itself.
func TestNzbArchiveKindsWrittenInGoHoldEveryMember(t *testing.T) {
	// The xz member comes from the pinned 7-Zip; here a copy stands in.
	compress := compressNzbArchiveXz
	t.Cleanup(func() { compressNzbArchiveXz = compress })
	compressNzbArchiveXz = func(_ context.Context, env *fixturegen.Env, source, destination string) error {
		body, err := os.ReadFile(filepath.Join(env.Work, "stage", filepath.FromSlash(source)))
		if err != nil {
			return err
		}
		return os.WriteFile(destination, body, 0o644)
	}
	for _, kind := range nzbArchiveKinds {
		if kind.Slug == "txz" || kind.Slug == "7z" {
			continue
		}
		t.Run(kind.Slug, func(t *testing.T) {
			env := &fixturegen.Env{Work: t.TempDir()}
			nzbs, loose := nzbArchiveMembers(kind.Slug)
			members, err := stageNzbArchiveMembers(context.Background(), env, nzbs, loose)
			if err != nil {
				t.Fatal(err)
			}
			destination := filepath.Join(t.TempDir(), kind.Archive)
			if err := kind.Write(context.Background(), env, destination, members); err != nil {
				t.Fatal(err)
			}
			got := archiveNames(t, kind.Slug, destination)
			want := append(slices.Clone(nzbs), loose...)
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("%s holds %v, want %v", kind.Archive, got, want)
			}
		})
	}
}

func archiveNames(t *testing.T, slug, archive string) []string {
	t.Helper()
	if slug == "zip" {
		reader, err := zip.OpenReader(archive)
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()
		var names []string
		for _, file := range reader.File {
			names = append(names, file.Name)
		}
		return names
	}
	file, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var stream io.Reader = file
	switch slug {
	case "tgz":
		gz, err := gzip.NewReader(file)
		if err != nil {
			t.Fatal(err)
		}
		stream = gz
	case "tbz2":
		stream = bzip2.NewReader(file)
	}
	var names []string
	reader := tar.NewReader(stream)
	for {
		header, err := reader.Next()
		if err == io.EOF {
			return names
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, header.Name)
	}
}

// The dialog shows a compressed NZB without its compression suffix.
func TestNzbArchiveShownNameDropsTheCompressionSuffix(t *testing.T) {
	for member, want := range map[string]string{
		"a-one.nzb": "a-one.nzb", "a-four.nzb.gz": "a-four.nzb", "a-five.nzb.zst": "a-five.nzb", "nested/a-six.nzb.xz": "a-six.nzb",
	} {
		if got := nzbArchiveShownName(member); got != want {
			t.Fatalf("%s shows as %s, want %s", member, got, want)
		}
	}
}
