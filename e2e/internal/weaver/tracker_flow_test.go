// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"context"
	"errors"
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

// Once a stage fails, the stages after it are reported as skipped and never
// run, and the flow fails naming both.
func TestTrackerStagesStopAtTheFirstFailure(t *testing.T) {
	var ran []string
	stage := func(name string, err error) trackerStage {
		return trackerStage{name, func() error { ran = append(ran, name); return err }}
	}
	stages := []trackerStage{
		stage("tracker-smoke", nil),
		stage("tracker-weaver", errors.New("checks failed")),
		stage("tracker-seedgoals-ratio", nil),
		stage("tracker-seedgoals-seedtime", nil),
	}
	results, err := runTrackerStages(context.Background(), "tracker-unit3d", stages, func(_ string, run func() error) error { return run() })
	if !slices.Equal(ran, []string{"tracker-smoke", "tracker-weaver"}) {
		t.Fatalf("ran %v", ran)
	}
	var got []string
	for _, r := range results {
		got = append(got, r.Stage+"="+r.Status)
	}
	want := []string{"tracker-smoke=passed", "tracker-weaver=failed", "tracker-seedgoals-ratio=skipped", "tracker-seedgoals-seedtime=skipped"}
	if !slices.Equal(got, want) {
		t.Fatalf("results %v, want %v", got, want)
	}
	if err == nil || !strings.Contains(err.Error(), "tracker-weaver: checks failed") ||
		!strings.Contains(err.Error(), "skipped after tracker-weaver failed: tracker-seedgoals-ratio, tracker-seedgoals-seedtime") {
		t.Fatalf("err = %v", err)
	}
}

// A first stage that fails skips every other stage.
func TestTrackerStagesSkipAllAfterTheSmokeFails(t *testing.T) {
	calls := 0
	stages := []trackerStage{
		{"tracker-smoke", func() error { calls++; return errors.New("compose up: exit status 1") }},
		{"tracker-weaver", func() error { calls++; return nil }},
	}
	results, err := runTrackerStages(context.Background(), "f", stages, func(_ string, run func() error) error { return run() })
	if calls != 1 || results[1].Status != "skipped" || err == nil {
		t.Fatalf("calls %d, results %+v, err %v", calls, results, err)
	}
}

// Stages that all pass leave the flow passing.
func TestTrackerStagesAllPass(t *testing.T) {
	stages := []trackerStage{{"a", func() error { return nil }}, {"b", func() error { return nil }}}
	results, err := runTrackerStages(context.Background(), "f", stages, func(_ string, run func() error) error { return run() })
	if err != nil || len(results) != 2 || results[0].Status != "passed" || results[1].Status != "passed" {
		t.Fatalf("results %+v, err %v", results, err)
	}
}

// A flow whose context has ended runs no further stage.
func TestTrackerStagesSkipOnceTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	stages := []trackerStage{
		{"a", func() error { cancel(); return nil }},
		{"b", func() error { t.Fatal("b ran"); return nil }},
	}
	results, err := runTrackerStages(ctx, "f", stages, func(_ string, run func() error) error { return run() })
	if results[0].Status != "passed" || results[1].Status != "skipped" || err == nil {
		t.Fatalf("results %+v, err %v", results, err)
	}
}

// The tracker rig's teardown order comes from this table: the rig's
// namespace-sharing sidecar is in it, under the service it joins.
func TestTrackerRigCaptureSharesTheLeechersNamespace(t *testing.T) {
	if composeNetworkNamespaceParents["ptr-capture"] != "qbittorrent-leecher" {
		t.Fatalf("ptr-capture's parent is %q", composeNetworkNamespaceParents["ptr-capture"])
	}
}

// The rig's key is ADMIN, and its answer is read without the body reaching
// an error.
func TestTrackerRigKey(t *testing.T) {
	schema, err := gqlcheck.Load(filepath.Join(weaverRepoRoot(), "api", "graphql", "schema.graphql"))
	if err != nil {
		t.Fatal(err)
	}
	if err := schema.Check(trackerRigKeyMutation); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(trackerRigKeyMutation, "scope: ADMIN") {
		t.Fatalf("mutation %s", trackerRigKeyMutation)
	}
	key, err := parseTrackerRigKey(200, []byte(`{"data":{"createApiKey":{"rawKey":"wk_abc"}}}`))
	if err != nil || key != "wk_abc" {
		t.Fatalf("key %q, err %v", key, err)
	}
	for status, body := range map[int]string{
		401: `{"code":"AUTHENTICATION_REQUIRED","error":"authentication required"}`,
		200: `{"data":null,"errors":[{"message":"forbidden"}]}`,
		502: `{"data":{"createApiKey":{"rawKey":"wk_leak"}}}`,
	} {
		_, err := parseTrackerRigKey(status, []byte(body))
		if err == nil || strings.Contains(err.Error(), "wk_") {
			t.Fatalf("HTTP %d: err %v", status, err)
		}
	}
}
