// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"path/filepath"
	"sort"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/gqlcheck"
)

// Every operation the upload stages send is one the schema in this tree
// answers, and every TorrentJobInput they build is one it takes.
func TestUploadOperationsMatchTheSchema(t *testing.T) {
	root, err := repoRoot()
	if err != nil {
		t.Fatal(err)
	}
	schema, err := gqlcheck.Load(filepath.Join(root, "..", "api", "graphql", "schema.graphql"))
	if err != nil {
		t.Fatal(err)
	}
	ops := uploadOperations()
	names := make([]string, 0, len(ops))
	for name := range ops {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if err := schema.Check(ops[name]); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, c := range uploadCases() {
		if err := schema.CheckVariable("TorrentJobInput!", c.input()); err != nil {
			t.Errorf("case %s: %v", c.Label, err)
		}
	}
	for _, rf := range createRefusals() {
		if err := schema.CheckVariable("TorrentJobInput!", rf.Input); err != nil {
			t.Errorf("refusal %s: %v", rf.Label, err)
		}
	}
	tracker := uploadCase{Source: uploadRoot + "/seed-plain.bin", Format: "V1", Private: true, TorrentSrc: "UNIT3D", StartSeeding: true,
		Trackers: [][]string{{"http://unit3d-proxy:6969/announce/x"}}}
	if err := schema.CheckVariable("TorrentJobInput!", tracker.input()); err != nil {
		t.Errorf("tracker case: %v", err)
	}
}
