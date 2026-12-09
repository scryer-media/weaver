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

func TestTrackerFlowsAreRegistered(t *testing.T) {
	all, err := resolveWeaverReleaseGateSpecs("all")
	if err != nil {
		t.Fatal(err)
	}
	inAll := func(name string) bool {
		return slices.ContainsFunc(all, func(spec weaverReleaseFlowSpec) bool { return spec.Name == name })
	}
	if !inAll("tracker-unit3d") {
		t.Fatal("tracker-unit3d is not in the default set")
	}
	if inAll("tracker-ocelot") {
		t.Fatal("tracker-ocelot is in the default set; it runs only when named")
	}
	for name, profile := range map[string]string{
		"tracker-unit3d": "private-tracker-unit3d",
		"tracker-ocelot": "private-tracker-ocelot",
	} {
		spec, ok := weaverReleaseFlowSpecFor(name)
		if !ok {
			t.Fatalf("%s is not registered", name)
		}
		if !isTrackerFlow(name) || spec.Kind != weaverReleaseFlowCommand {
			t.Fatalf("%s: kind %s, tracker flow %v", name, spec.Kind, isTrackerFlow(name))
		}
		if spec.Env[trackerProfileEnv] != profile {
			t.Fatalf("%s runs profile %q, want %q", name, spec.Env[trackerProfileEnv], profile)
		}
		if !slices.Equal(spec.ComposeFiles, []string{"docker-compose.private-tracker.yml"}) {
			t.Fatalf("%s layers %v", name, spec.ComposeFiles)
		}
		if !slices.Contains(spec.Services, "weaver") {
			t.Fatalf("%s does not start the Weaver under test", name)
		}
	}
}

func TestTrackerFlowPhaseLayersTheRigBesideWeaver(t *testing.T) {
	spec, _ := weaverReleaseFlowSpecFor("tracker-unit3d")
	root := t.TempDir()
	phase := &weaverReleasePhase{
		Flow:            spec.Name,
		Datastore:       "sqlite",
		Project:         "weaver-e2e-test-tracker",
		RootDir:         root,
		RunDir:          filepath.Join(root, "run"),
		ComposeOverride: filepath.Join(root, "network.compose.override.yml"),
		Spec:            spec,
	}
	if err := os.WriteFile(phase.ComposeOverride, []byte("networks:\n  default: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeTrackerFlowOverride(phase); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(phase.ComposeOverride)
	if err != nil {
		t.Fatal(err)
	}
	override := string(raw)
	for _, want := range []string{"  weaver:\n", `WEAVER_E2E_LOCAL_TRACKERS: "1"`, "dht.transmissionbt.com:127.0.0.1"} {
		if !strings.Contains(override, want) {
			t.Fatalf("override lacks %q:\n%s", want, override)
		}
	}
	env := phase.env()
	files := strings.Split(env["COMPOSE_FILE"], string(os.PathListSeparator))
	if len(files) != 3 || filepath.Base(files[1]) != "docker-compose.private-tracker.yml" || files[2] != phase.ComposeOverride {
		t.Fatalf("COMPOSE_FILE = %v", files)
	}
	if env["PTR_RUN_DIR"] != filepath.Join(phase.RunDir, "ptr") {
		t.Fatalf("PTR_RUN_DIR = %q", env["PTR_RUN_DIR"])
	}
}

func TestEngineArchIsAMD64(t *testing.T) {
	for arch, want := range map[string]bool{"x86_64": true, "amd64": true, "aarch64": false, "arm64": false, "": false} {
		if got := engineArchIsAMD64(arch); got != want {
			t.Fatalf("engineArchIsAMD64(%q) = %v, want %v", arch, got, want)
		}
	}
}

// The torrent settings the tracker flows send are ones the schema in this
// tree takes.
func TestTrackerFlowTorrentSettingsMatchTheSchema(t *testing.T) {
	schema, err := gqlcheck.Load(filepath.Join(weaverRepoRoot(), "api", "graphql", "schema.graphql"))
	if err != nil {
		t.Fatal(err)
	}
	if err := schema.Check(trackerFlowTorrentSettings); err != nil {
		t.Fatal(err)
	}
	if err := schema.CheckVariable("GeneralSettingsInput!", trackerFlowTorrentSettingsInput()); err != nil {
		t.Fatal(err)
	}
}
