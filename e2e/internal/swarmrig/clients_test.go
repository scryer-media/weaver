// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"path/filepath"
	"testing"
)

// rqbit writes each file at output_folder/<path in the torrent>, so the
// folder the rig sends must put the files where place and hashesIn keep
// them under the same folder: <folder>/<name> for one file,
// <folder>/<name>/<path> for several.
func TestRqbitAddQueryFolderMatchesPlace(t *testing.T) {
	one := &Fixture{Spec: Spec{Name: "solo.bin", Files: []FileSpec{{Path: "solo.bin", Size: 1}}}}
	two := &Fixture{Spec: Spec{Name: "rqbit-seeds", Files: twoFiles(1, 2)}}
	for _, c := range []struct {
		fix    *Fixture
		folder string
		want   string
	}{
		{one, "/payload", "/payload"},
		{one, "/payload/from-weaver", "/payload/from-weaver"},
		{two, "/payload", "/payload/rqbit-seeds"},
		{two, "/payload/from-weaver", "/payload/from-weaver/rqbit-seeds"},
	} {
		q := rqbitAddQuery(c.fix, c.folder, nil)
		if got := q.Get("output_folder"); got != c.want {
			t.Errorf("%s under %s: output_folder %q, want %q", c.fix.Spec.Name, c.folder, got, c.want)
		}
		if q.Get("overwrite") != "true" {
			t.Errorf("%s: overwrite %q, want true", c.fix.Spec.Name, q.Get("overwrite"))
		}
		if q.Has("initial_peers") {
			t.Errorf("%s: initial_peers sent with no peer", c.fix.Spec.Name)
		}
		// Where rqbit writes each file, and where hashesIn reads it, for
		// the same folder on the host side.
		host := filepath.Join("/run/rqbit", filepath.FromSlash(c.folder[len("/payload"):]))
		for _, f := range c.fix.Spec.Files {
			written := filepath.Join("/run/rqbit", filepath.FromSlash(q.Get("output_folder")[len("/payload"):]), filepath.FromSlash(f.Path))
			read := filepath.Join(host, c.fix.Spec.Name)
			if len(c.fix.Spec.Files) > 1 {
				read = filepath.Join(read, filepath.FromSlash(f.Path))
			}
			if written != read {
				t.Errorf("%s under %s: rqbit writes %s, the rig reads %s", c.fix.Spec.Name, c.folder, written, read)
			}
		}
	}
}

func TestRqbitAddQueryInitialPeers(t *testing.T) {
	fix := &Fixture{Spec: Spec{Name: "x", Files: twoFiles(1, 2)}}
	q := rqbitAddQuery(fix, "/payload", []string{"10.0.0.2:6881", "10.0.0.3:6881"})
	if got := q.Get("initial_peers"); got != "10.0.0.2:6881,10.0.0.3:6881" {
		t.Errorf("initial_peers %q", got)
	}
}
