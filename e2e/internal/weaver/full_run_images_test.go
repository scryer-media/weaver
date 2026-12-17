// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
)

// The full run checks the rig images for exactly the phases whose flows run
// them, and the UNIT3D images built from vendored clones only for the
// phases that run the UNIT3D tracker.
func TestFullPhasesThatRunTheTrackerRigImages(t *testing.T) {
	want := map[string][2]bool{
		"tracker-unit3d": {true, true},
		"torrent-upload": {true, true},
		"swarm-public":   {true, false},
		"swarm-i2p":      {true, false},
	}
	for _, def := range fullPhaseDefinitions {
		phase := &fullPhaseContext{Command: def.command, Args: def.args}
		needed, vendored := fullPhaseRigImages(phase)
		expect := want[def.slug]
		if needed != expect[0] || vendored != expect[1] {
			t.Errorf("%s: needed %v vendored %v, want %v %v", def.slug, needed, vendored, expect[0], expect[1])
		}
		delete(want, def.slug)
	}
	for slug := range want {
		t.Errorf("no full phase %s", slug)
	}

	// A whole release gate runs the UNIT3D flows.
	if needed, vendored := fullPhaseRigImages(&fullPhaseContext{Command: "release-gate"}); !needed || !vendored {
		t.Fatalf("the default release gate: needed %v vendored %v", needed, vendored)
	}
	// The Ocelot flow keeps its own check (amd64 engines, extended runs).
	if needed, _ := fullPhaseRigImages(&fullPhaseContext{Command: "release-gate", Args: []string{"tracker-ocelot"}}); needed {
		t.Fatal("the Ocelot flow's images are checked by the full run")
	}
	if needed, _ := fullPhaseRigImages(&fullPhaseContext{Command: "release-gate", Args: []string{"no-such-flow"}}); needed {
		t.Fatal("an unknown mode needs rig images")
	}
}

// The image check reads the base file with the tracker rig's: every service
// the Podman overlay names is then one the files define.
func TestFullRunRigComposeFilesDefineEveryOverlayService(t *testing.T) {
	files := fullRunRigComposeFiles(e2eDir())
	if len(files) == 0 || filepath.Base(files[0]) != "docker-compose.yml" {
		t.Fatalf("the base file is not first: %v", files)
	}
	defined := map[string]bool{}
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, service := range containerengine.ParseComposeLayout(raw).Services {
			defined[service] = true
		}
	}
	base, err := os.ReadFile(filepath.Join(e2eDir(), "docker-compose.yml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, service := range containerengine.ParseComposeLayout(base).Services {
		if !defined[service] {
			t.Errorf("the overlay names %s, which the image check's files do not define", service)
		}
	}
}
