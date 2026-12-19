// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"

	"github.com/scryer-media/weaver/e2e/internal/fixturegen"
)

// The Add dialog's archive fixtures: one archive of each type it opens, each
// holding NZBs, one of them in a folder, beside loose files that are not
// NZBs. Each run of the flow builds them into its own fixtures directory;
// they are not committed. Go writes the zip and the tars, the pinned 7-Zip the xz and the
// 7z. The browser flow reads the manifest.

const nzbArchiveFlow = "ui-ingress-automation"

func nzbArchiveFixturesRoot() string { return filepath.Join(fixturesDir(), "nzb-archives") }

// nzbArchiveFixture is one archive and the names the dialog must and must not
// show for it.
type nzbArchiveFixture struct {
	Archive string   `json:"archive"`
	NZBs    []string `json:"nzbs"`
	Loose   []string `json:"loose"`
}

type nzbArchiveManifest struct {
	Archives []nzbArchiveFixture `json:"archives"`
}

// nzbArchiveKind writes one archive of `members`, staged under `stage`, to
// `destination`.
type nzbArchiveKind struct {
	Slug    string
	Archive string
	Write   func(ctx context.Context, env *fixturegen.Env, destination string, members []fixturegen.Member) error
}

var nzbArchiveKinds = []nzbArchiveKind{
	{Slug: "zip", Archive: "e2e-archive-zip.zip", Write: func(_ context.Context, _ *fixturegen.Env, destination string, members []fixturegen.Member) error {
		return fixturegen.WriteZip(destination, members, "")
	}},
	{Slug: "tar", Archive: "e2e-archive-tar.tar", Write: func(_ context.Context, _ *fixturegen.Env, destination string, members []fixturegen.Member) error {
		return fixturegen.WriteTar(destination, nil, members)
	}},
	{Slug: "tgz", Archive: "e2e-archive-tgz.tar.gz", Write: func(_ context.Context, env *fixturegen.Env, destination string, members []fixturegen.Member) error {
		tarball, err := writeStageTar(env, members)
		if err != nil {
			return err
		}
		return fixturegen.WriteGzip(destination, tarball, "")
	}},
	{Slug: "tbz2", Archive: "e2e-archive-tbz2.tar.bz2", Write: func(_ context.Context, env *fixturegen.Env, destination string, members []fixturegen.Member) error {
		tarball, err := writeStageTar(env, members)
		if err != nil {
			return err
		}
		return fixturegen.WriteBzip2(destination, tarball)
	}},
	{Slug: "txz", Archive: "e2e-archive-txz.tar.xz", Write: func(ctx context.Context, env *fixturegen.Env, destination string, members []fixturegen.Member) error {
		if _, err := writeStageTar(env, members); err != nil {
			return err
		}
		return sevenZipInto(ctx, env, destination, fixturegen.SevenZipSpec{Format: "xz", Members: []string{nzbArchiveTarName}})
	}},
	{Slug: "7z", Archive: "e2e-archive-7z.7z", Write: func(ctx context.Context, env *fixturegen.Env, destination string, members []fixturegen.Member) error {
		names := make([]string, 0, len(members))
		for _, member := range members {
			names = append(names, member.Name)
		}
		return sevenZipInto(ctx, env, destination, fixturegen.SevenZipSpec{Members: names, Deterministic: true})
	}},
}

// nzbArchiveTarName is the tar the compressed tars wrap, beside the members
// in the stage directory.
const nzbArchiveTarName = "members.tar"

func writeStageTar(env *fixturegen.Env, members []fixturegen.Member) (string, error) {
	tarball := filepath.Join(env.Work, "stage", nzbArchiveTarName)
	return tarball, fixturegen.WriteTar(tarball, nil, members)
}

// sevenZipInto has the pinned 7-Zip write the archive into the env's output
// directory, then moves it to destination. Its xz writer refuses the
// timestamp switches deterministic mode adds, so only the 7z asks for it.
func sevenZipInto(ctx context.Context, env *fixturegen.Env, destination string, spec fixturegen.SevenZipSpec) error {
	spec.Archive = filepath.Base(destination)
	if err := env.SevenZip(ctx, spec); err != nil {
		return err
	}
	return os.Rename(filepath.Join(env.Work, "out", spec.Archive), destination)
}

// nzbArchiveMembers are the files one archive holds: three NZBs, one in a
// folder, and loose files the dialog must not list, among them names that
// mention an NZB without being one.
func nzbArchiveMembers(slug string) (nzbs, loose []string) {
	prefix := "e2e-archive-" + slug
	nzbs = []string{prefix + "-one.nzb", prefix + "-two.nzb", "nested/" + prefix + "-three.nzb"}
	loose = []string{"readme.txt", "release.nfo", "cover.jpg", "nested/notes.txt", prefix + "-list.nzb.txt", prefix + ".nzb.par2"}
	return nzbs, loose
}

// nzbArchiveDocument is a one-file NZB whose article no server holds; the
// flow adds its jobs paused.
func nzbArchiveDocument(name string) []byte {
	return fmt.Appendf(nil, `<?xml version="1.0" encoding="UTF-8"?>
<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <file poster="weaver-e2e" date="1700000000" subject="%[1]s.bin">
    <groups><group>alt.binaries.test</group></groups>
    <segments><segment bytes="1024" number="1">%[1]s@weaver-e2e.invalid</segment></segments>
  </file>
</nzb>
`, name)
}

// buildNzbArchiveFixtures writes every archive and the manifest under
// nzbArchiveFixturesRoot, replacing what an earlier run left.
func buildNzbArchiveFixtures(ctx context.Context) error {
	root := nzbArchiveFixturesRoot()
	if err := os.RemoveAll(root); err != nil {
		return err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	harness := e2eDir()
	lock, err := fixturegen.LoadLock(harness)
	if err != nil {
		return err
	}
	docker := &fixturegen.Docker{Root: harness}
	workRoot := filepath.Join(root, ".work")
	defer os.RemoveAll(workRoot)

	manifest := nzbArchiveManifest{}
	for _, kind := range nzbArchiveKinds {
		env := &fixturegen.Env{Root: harness, Work: filepath.Join(workRoot, kind.Slug), Slug: kind.Slug, Lock: lock, Docker: docker}
		nzbs, loose := nzbArchiveMembers(kind.Slug)
		members, err := stageNzbArchiveMembers(env, nzbs, loose)
		if err != nil {
			return fmt.Errorf("stage %s: %w", kind.Archive, err)
		}
		if err := kind.Write(ctx, env, filepath.Join(root, kind.Archive), members); err != nil {
			return fmt.Errorf("write %s: %w", kind.Archive, err)
		}
		fixture := nzbArchiveFixture{Archive: kind.Archive}
		for _, name := range nzbs {
			fixture.NZBs = append(fixture.NZBs, path.Base(name))
		}
		for _, name := range loose {
			fixture.Loose = append(fixture.Loose, path.Base(name))
		}
		manifest.Archives = append(manifest.Archives, fixture)
	}
	encoded, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(root, "manifest.json"), append(encoded, '\n'), 0o644)
}

// stageNzbArchiveMembers writes the members into the env's stage directory,
// where 7-Zip reads them by their archive names.
func stageNzbArchiveMembers(env *fixturegen.Env, nzbs, loose []string) ([]fixturegen.Member, error) {
	stage := filepath.Join(env.Work, "stage")
	if err := os.MkdirAll(filepath.Join(env.Work, "out"), 0o755); err != nil {
		return nil, err
	}
	members := make([]fixturegen.Member, 0, len(nzbs)+len(loose))
	write := func(name string, body []byte) error {
		source := filepath.Join(stage, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(source), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(source, body, 0o644); err != nil {
			return err
		}
		members = append(members, fixturegen.Member{Name: name, Source: source})
		return nil
	}
	for _, name := range nzbs {
		if err := write(name, nzbArchiveDocument(path.Base(name))); err != nil {
			return nil, err
		}
	}
	for _, name := range loose {
		if err := write(name, fmt.Appendf(nil, "loose file %s, not an NZB\n", name)); err != nil {
			return nil, err
		}
	}
	return members, nil
}
