// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// taggedSource makes a repository with one commit tagged v1 and returns its
// path and that commit.
func taggedSource(t *testing.T) (source, commit string) {
	t.Helper()
	source = filepath.Join(t.TempDir(), "source.git")
	if out, err := exec.Command("git", "init", "--quiet", "--bare", source).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, out)
	}
	load := exec.Command("git", "-C", source, "fast-import", "--quiet")
	load.Stdin = strings.NewReader("commit refs/tags/v1\ncommitter Fixture <fixture@example.invalid> 0 +0000\ndata 0\nM 100644 inline README\ndata 5\nhello\n")
	if out, err := load.CombinedOutput(); err != nil {
		t.Fatalf("git fast-import: %v: %s", err, out)
	}
	out, err := exec.Command("git", "-C", source, "rev-parse", "refs/tags/v1").Output()
	if err != nil {
		t.Fatalf("git rev-parse: %v", err)
	}
	return source, strings.TrimSpace(string(out))
}

func TestMissingCloneIsFetchedAtItsPin(t *testing.T) {
	t.Setenv("PTR_VENDOR_DIR", "")
	source, commit := taggedSource(t)
	r := &rig{repo: t.TempDir()}
	b := imageBuild{tag: "img:local", vendor: "Tracker", rev: "v1", source: source, commit: commit}

	if !r.fetchesClone(b) {
		t.Fatal("a missing clone with a known source is not fetched")
	}
	if err := r.fetchClone(context.Background(), b); err != nil {
		t.Fatal(err)
	}
	if err := r.checkClone(context.Background(), b); err != nil {
		t.Fatalf("the fetched clone cannot be built: %v", err)
	}
	if r.fetchesClone(b) {
		t.Fatal("a clone that is there is fetched again")
	}
}

func TestFetchAtAnotherCommitLeavesNoClone(t *testing.T) {
	t.Setenv("PTR_VENDOR_DIR", "")
	source, commit := taggedSource(t)
	r := &rig{repo: t.TempDir()}
	want := strings.Repeat("0", 40)
	b := imageBuild{tag: "img:local", vendor: "Tracker", rev: "v1", source: source, commit: want}

	err := r.fetchClone(context.Background(), b)
	if err == nil || !strings.Contains(err.Error(), commit) || !strings.Contains(err.Error(), want) {
		t.Fatalf("error %v, want both commits named", err)
	}
	entries, err := os.ReadDir(r.vendorDir())
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("a refused fetch left %v", entries)
	}
}

// A directory the operator names is theirs: a clone missing from it is
// reported, not fetched into it. Neither is one with no known source.
func TestCloneIsNotFetchedElsewhere(t *testing.T) {
	t.Setenv("PTR_VENDOR_DIR", t.TempDir())
	r := &rig{repo: t.TempDir()}
	b := imageBuild{vendor: "Tracker", rev: "v1", source: "source", commit: "commit"}
	if r.fetchesClone(b) {
		t.Fatal("fetches into PTR_VENDOR_DIR")
	}
	t.Setenv("PTR_VENDOR_DIR", "")
	b.source = ""
	if r.fetchesClone(b) {
		t.Fatal("fetches a clone with no source")
	}
}

// Every image a full run prepares can be built on a machine with no clones.
func TestUnit3dClonesHaveAPinnedSource(t *testing.T) {
	for _, b := range profiles["private-tracker-unit3d"].imageBuilds {
		if !strings.HasPrefix(b.source, "https://") || !commitPin.MatchString(b.commit) {
			t.Errorf("%s: source %q, commit %q", b.tag, b.source, b.commit)
		}
	}
}
