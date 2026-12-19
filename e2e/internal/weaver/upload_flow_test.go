// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/gqlcheck"
)

func TestTorrentUploadFlowIsRegistered(t *testing.T) {
	all, err := resolveWeaverReleaseGateSpecs("all")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(all, func(spec weaverReleaseFlowSpec) bool { return spec.Name == torrentUploadFlow }) {
		t.Fatal("torrent-upload is not in the default set")
	}
	spec, ok := weaverReleaseFlowSpecFor(torrentUploadFlow)
	if !ok {
		t.Fatal("torrent-upload is not registered")
	}
	if spec.Kind != weaverReleaseFlowCommand || spec.Env[trackerProfileEnv] != "private-tracker-unit3d" {
		t.Fatalf("kind %s, profile %q", spec.Kind, spec.Env[trackerProfileEnv])
	}
	if !slices.Equal(spec.ComposeFiles, []string{"docker-compose.private-tracker.yml"}) || !slices.Contains(spec.Artifacts, "upload") {
		t.Fatalf("compose %v, artifacts %v", spec.ComposeFiles, spec.Artifacts)
	}
	if !slices.Equal(spec.Datastores, []weaverDatastore{weaverDatastoreSQLite}) {
		t.Fatalf("datastores %v", spec.Datastores)
	}
	if !usesTrackerRig(torrentUploadFlow) || isTrackerFlow(torrentUploadFlow) {
		t.Fatal("torrent-upload must use the rig without being a tracker flow")
	}
}

func TestTorrentUploadPhaseLayersTheRig(t *testing.T) {
	spec, _ := weaverReleaseFlowSpecFor(torrentUploadFlow)
	root := t.TempDir()
	phase := &weaverReleasePhase{Flow: spec.Name, Datastore: "sqlite", Project: "weaver-e2e-test-upload", RootDir: root,
		RunDir: filepath.Join(root, "run"), ComposeOverride: filepath.Join(root, "network.compose.override.yml"), Spec: spec}
	if err := os.WriteFile(phase.ComposeOverride, []byte("networks:\n  default: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeTrackerFlowOverride(phase); err != nil {
		t.Fatal(err)
	}
	env := phase.env()
	if env["PTR_RUN_DIR"] != filepath.Join(phase.RunDir, "ptr") {
		t.Fatalf("PTR_RUN_DIR = %q", env["PTR_RUN_DIR"])
	}
	if !strings.Contains(env["COMPOSE_FILE"], "docker-compose.private-tracker.yml") {
		t.Fatalf("COMPOSE_FILE = %q", env["COMPOSE_FILE"])
	}
}

func TestUploadKeyMutationsMatchTheSchema(t *testing.T) {
	schema, err := gqlcheck.Load(filepath.Join(weaverRepoRoot(), "api", "graphql", "schema.graphql"))
	if err != nil {
		t.Fatal(err)
	}
	for _, scope := range []string{"CONTROL", "READ"} {
		if err := schema.Check(uploadKeyMutation(scope)); err != nil {
			t.Errorf("%s: %v", scope, err)
		}
	}
}
