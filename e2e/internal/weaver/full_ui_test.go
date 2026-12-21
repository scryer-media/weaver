// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
)

func TestPruneFullRunBundles(t *testing.T) {
	root := t.TempDir()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	paths := make(map[string]string)
	// Names intentionally disagree with start order. The live and failed-cleanup
	// runs are older than the retention window and must still survive.
	for index, name := range []string{"live", "cleanup-error", "z-old", "c-third", "b-second", "a-current"} {
		path := filepath.Join(root, "weaver-e2e-full-"+name)
		paths[name] = path
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatal(err)
		}
		manifest := fullRunManifest{OwnerPID: index + 1, StartedAt: base.Add(time.Duration(index) * time.Hour), TempRoot: path,
			Phases: []fullRunPhaseEntry{{Name: name}}}
		body, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, "full-run.json"), body, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, "evidence.log"), []byte(name), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cleanupErr := errors.New("cleanup failed")
	var cleaned []string
	err := pruneFullRunBundles(root, func(pid int) bool { return pid == 1 || pid == 6 }, func(phase *fullPhaseContext) error {
		cleaned = append(cleaned, phase.Name)
		if phase.Name == "cleanup-error" {
			return cleanupErr
		}
		return nil
	})
	if !errors.Is(err, cleanupErr) {
		t.Fatalf("error = %v, want cleanup failure", err)
	}
	// Dead owners inside the retention window still lose their stacks.
	if strings.Join(cleaned, ",") != "b-second,c-third,z-old,cleanup-error" {
		t.Fatalf("unexpected cleanup: %v", cleaned)
	}
	for name, path := range paths {
		body, err := os.ReadFile(filepath.Join(path, "evidence.log"))
		if name == "z-old" {
			if !os.IsNotExist(err) {
				t.Fatalf("old bundle still exists: %v", err)
			}
		} else if err != nil || string(body) != name {
			t.Fatalf("retained %s evidence changed: %q, %v", name, body, err)
		}
	}

	// A retained bundle is torn down once; a failed cleanup is retried.
	cleaned = nil
	err = pruneFullRunBundles(root, func(pid int) bool { return pid == 1 || pid == 6 }, func(phase *fullPhaseContext) error {
		cleaned = append(cleaned, phase.Name)
		return nil
	})
	if err != nil {
		t.Fatalf("second prune: %v", err)
	}
	if strings.Join(cleaned, ",") != "cleanup-error" {
		t.Fatalf("unexpected second cleanup: %v", cleaned)
	}
}

func TestPruneFullRunBundlesKeepsRequestedStacksWhileRetained(t *testing.T) {
	root := t.TempDir()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	manifests := []fullRunManifest{
		{OwnerPID: 1, StartedAt: base.Add(4 * time.Hour), Phases: []fullRunPhaseEntry{{Name: "kept"}}, KeepStacks: true},
		{OwnerPID: 2, StartedAt: base.Add(3 * time.Hour), Phases: []fullRunPhaseEntry{{Name: "released"}}, StacksReleased: true},
		{OwnerPID: 3, StartedAt: base.Add(2 * time.Hour), Phases: []fullRunPhaseEntry{{Name: "third"}}, StacksReleased: true},
		{OwnerPID: 4, StartedAt: base.Add(1 * time.Hour), Phases: []fullRunPhaseEntry{{Name: "old-kept"}}, KeepStacks: true},
		{OwnerPID: 5, StartedAt: base, Phases: []fullRunPhaseEntry{{Name: "old-released"}}, StacksReleased: true},
	}
	paths := make(map[string]string)
	for _, manifest := range manifests {
		name := manifest.Phases[0].Name
		path := filepath.Join(root, "weaver-e2e-full-"+name)
		paths[name] = path
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, "full-run.json"), body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var cleaned []string
	err := pruneFullRunBundles(root, func(int) bool { return false }, func(phase *fullPhaseContext) error {
		cleaned = append(cleaned, phase.Name)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(cleaned, ",") != "old-kept" {
		t.Fatalf("unexpected cleanup: %v", cleaned)
	}
	for name, path := range paths {
		_, err := os.Stat(path)
		if strings.HasPrefix(name, "old-") {
			if !os.IsNotExist(err) {
				t.Fatalf("%s bundle still exists: %v", name, err)
			}
		} else if err != nil {
			t.Fatalf("%s bundle removed: %v", name, err)
		}
	}
}

func TestUnfinishedReleaseFlowProjects(t *testing.T) {
	runDir := t.TempDir()
	for slug, status := range map[string]weaverReleasePhaseStatus{
		"running-flow": {Project: "weaver-e2e-1-running-flow", Status: "running"},
		"passed-flow":  {Project: "weaver-e2e-2-passed-flow", Status: "passed"},
		"failed-flow":  {Project: "weaver-e2e-3-failed-flow", Status: "failed"},
	} {
		dir := filepath.Join(runDir, "release-gate", "20260101-000000", slug)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(status)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "status.json"), body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	projects, errs := unfinishedReleaseFlowProjects(runDir)
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if strings.Join(projects, ",") != "weaver-e2e-1-running-flow" {
		t.Fatalf("projects = %v", projects)
	}
	if projects, errs := unfinishedReleaseFlowProjects(""); len(projects) != 0 || len(errs) != 0 {
		t.Fatalf("empty run dir = %v, %v", projects, errs)
	}
}

func TestFullSeedJobsOverrideDefaultsWhenUnset(t *testing.T) {
	t.Setenv("E2E_SEED_JOBS", "")

	got, ok := fullSeedJobsOverride()
	if !ok {
		t.Fatalf("expected full suite to provide a default seed worker override")
	}
	if got != defaultFullSeedJobs {
		t.Fatalf("expected default full seed jobs %q, got %q", defaultFullSeedJobs, got)
	}
}

func TestFullSeedJobsOverrideRespectsExplicitParentSetting(t *testing.T) {
	t.Setenv("E2E_SEED_JOBS", "5")

	if got, ok := fullSeedJobsOverride(); ok {
		t.Fatalf("expected no override when parent sets E2E_SEED_JOBS, got %q", got)
	}
}

func TestCountPreseedableFixturesDeduplicatesProfiles(t *testing.T) {
	phases := []*fullPhaseContext{
		{SeedProfile: "functional"},
		{SeedProfile: "functional"},
		{SeedProfile: "restart"},
		{SeedProfile: "chaos", SkipSeed: true},
	}

	got, err := countPreseedableFixtures(phases)
	if err != nil {
		t.Fatalf("count preseedable fixtures: %v", err)
	}
	want := len(fixtureSlugsForSeedProfile("functional")) + len(fixtureSlugsForSeedProfile("restart"))
	if got != want {
		t.Fatalf("preseedable fixture count = %d, want %d", got, want)
	}
}

func TestNewFullPreseedBootstrapUsesDedicatedStackAndSharedFixtures(t *testing.T) {
	tempRoot := t.TempDir()
	fixturesRoot := filepath.Join(tempRoot, "preseeded", "functional", "fixtures")
	source := &fullPhaseContext{
		Datastore: "sqlite",
		Project:   "e2e-functional-sqlite",
		RuntimePorts: runtimePortState{
			NNTPPort:           1119,
			NNTPTLSPort:        1563,
			NNTP2Port:          2119,
			ToxiproxyAPIPort:   8474,
			ToxiproxyNNTP1Port: 3119,
			ToxiproxyNNTP2Port: 4119,
			WeaverPort:         9090,
			PostgresPort:       5432,
			NzbgetPort:         6789,
			SabnzbdPort:        8085,
			LocalWeaverPort:    19090,
		},
	}

	bootstrap, err := newFullPreseedBootstrap(tempRoot, "functional", source, fixturesRoot)
	if err != nil {
		t.Fatalf("create pre-seed bootstrap: %v", err)
	}
	if bootstrap.Project == source.Project {
		t.Fatalf("bootstrap reused source project %q", source.Project)
	}
	if bootstrap.FixturesDir != fixturesRoot {
		t.Fatalf("bootstrap fixtures = %q, want %q", bootstrap.FixturesDir, fixturesRoot)
	}
	if bootstrap.RuntimePorts != source.RuntimePorts {
		t.Fatalf("bootstrap runtime ports = %#v, want %#v", bootstrap.RuntimePorts, source.RuntimePorts)
	}
	if _, err := os.Stat(bootstrap.RunDir); err != nil {
		t.Fatalf("bootstrap run directory: %v", err)
	}
	if _, err := os.Stat(bootstrap.FixturesDir); err != nil {
		t.Fatalf("bootstrap fixture directory: %v", err)
	}
	stored, err := loadRuntimePortState(bootstrap.RuntimePortsFile)
	if err != nil {
		t.Fatalf("read bootstrap runtime ports: %v", err)
	}
	if stored != source.RuntimePorts {
		t.Fatalf("stored bootstrap runtime ports = %#v, want %#v", stored, source.RuntimePorts)
	}
}

func TestFullPhaseEnvKeepsRestartSeedRetries(t *testing.T) {
	t.Setenv("E2E_SEED_JOBS", "")
	t.Setenv("E2E_RESTART_PROFILE", "")

	phase := &fullPhaseContext{
		Command:          "restart-all",
		Project:          "test-project",
		SeedProfile:      "restart",
		FixturesDir:      "/tmp/fixtures",
		RunDir:           "/tmp/run",
		RuntimePortsFile: "/tmp/runtime-ports.json",
	}

	env := phase.env()
	if got := env["E2E_SEED_JOBS"]; got != defaultFullSeedJobs {
		t.Fatalf("expected restart phase seed jobs %q, got %q", defaultFullSeedJobs, got)
	}
	if got := env["E2E_SEED_RETRIES"]; got != "5" {
		t.Fatalf("expected restart phase seed retries 5, got %q", got)
	}
	if got := env["E2E_RESTART_PROFILE"]; got != "hardened" {
		t.Fatalf("expected default restart profile hardened, got %q", got)
	}
	if got := env[nntpSeedImageCaptureEnv]; got != "0" {
		t.Fatalf("expected full runner to own NNTP cache warming, got child capture setting %q", got)
	}
}

func TestContainerRestartPhaseClearsFixedEncryptionKey(t *testing.T) {
	phase := &fullPhaseContext{Command: "container-restart"}

	env := phase.env()
	if value, ok := env["E2E_WEAVER_ENCRYPTION_KEY"]; !ok || value != "" {
		t.Fatalf("container restart phase encryption key override = %q, present=%v; want explicit empty value", value, ok)
	}
}

func TestFullPhaseLocalWeaverImageRequirements(t *testing.T) {
	for _, command := range []string{"container-restart", "release-gate"} {
		if !fullPhaseNeedsLocalWeaverImage(&fullPhaseContext{Command: command}) {
			t.Fatalf("phase %q must wait for the shared local Weaver image", command)
		}
	}
	for _, command := range []string{"test-all", "chaos-test", "tcp-chaos", "restart-all"} {
		if fullPhaseNeedsLocalWeaverImage(&fullPhaseContext{Command: command}) {
			t.Fatalf("native phase %q must not trigger a Docker Weaver build", command)
		}
	}
}

func TestFullSuitePreparesOneSharedWeaverImage(t *testing.T) {
	phases := []*fullPhaseContext{
		{Command: "container-restart"},
		{Command: "release-gate"},
		{Command: "test-all"},
	}
	calls := 0
	images := startFullRunImages(phases, func() error {
		calls++
		return nil
	}, nil)
	if images == nil {
		t.Fatal("container-backed phases did not start shared image preparation")
	}
	for _, phase := range phases {
		if err := images.await(phase); err != nil {
			t.Fatalf("%s image waiter: %v", phase.Command, err)
		}
	}
	if calls != 1 {
		t.Fatalf("prepared local Weaver image %d times, want 1", calls)
	}

	calls = 0
	if images := startFullRunImages(
		[]*fullPhaseContext{{Command: "test-all"}},
		func() error { calls++; return nil },
		nil,
	); images != nil {
		t.Fatal("native-only phase selection unexpectedly prepared a Docker image")
	}
	if calls != 0 {
		t.Fatalf("native-only phase selection prepared local Weaver image %d times", calls)
	}
	// Nothing to prepare: no phase waits.
	var none *fullRunImages
	if err := none.await(&fullPhaseContext{Command: "test-all"}); err != nil {
		t.Fatal(err)
	}
}

// Every phase, whether it uses the images or not, waits until the shared
// preparation has ended before it starts its stack.
func TestEveryFullPhaseWaitsForTheSharedImages(t *testing.T) {
	phases := []*fullPhaseContext{{Command: "release-gate"}, {Command: "test-all"}, {Command: "filesystem"}}
	release := make(chan struct{})
	images := startFullRunImages(phases, func() error {
		<-release
		return nil
	}, nil)
	waited := make(chan *fullPhaseContext, len(phases))
	for _, phase := range phases {
		go func() {
			if err := images.await(phase); err != nil {
				t.Errorf("%s: %v", phase.Command, err)
			}
			waited <- phase
		}()
	}
	select {
	case phase := <-waited:
		t.Fatalf("%s went on while the images were still being prepared", phase.Command)
	default:
	}
	close(release)
	for range phases {
		<-waited
	}
}

// A failed preparation fails only the phases that use what failed; the
// others run.
func TestFailedImagePreparationFailsOnlyThePhasesThatUseIt(t *testing.T) {
	weaverPhase := &fullPhaseContext{Command: "container-restart"}
	rigPhase := &fullPhaseContext{Command: "release-gate", Args: []string{"tracker-unit3d"}}
	plainGate := &fullPhaseContext{Command: "release-gate", Args: []string{"torrents"}}
	native := &fullPhaseContext{Command: "test-all"}
	phases := []*fullPhaseContext{weaverPhase, rigPhase, plainGate, native}

	images := startFullRunImages(phases, func() error { return errors.New("buildkit failed") }, func() error { return nil })
	for _, phase := range []*fullPhaseContext{weaverPhase, rigPhase, plainGate} {
		if err := images.await(phase); err == nil || !strings.Contains(err.Error(), "prepare local Weaver image: buildkit failed") {
			t.Fatalf("%v: %v", phase.Args, err)
		}
	}
	if err := images.await(native); err != nil {
		t.Fatalf("a native phase failed with the image: %v", err)
	}

	images = startFullRunImages(phases, func() error { return nil }, func() error { return errors.New("no clone") })
	if err := images.await(rigPhase); err == nil || !strings.Contains(err.Error(), "prepare tracker rig images: no clone") {
		t.Fatalf("rig phase: %v", err)
	}
	for _, phase := range []*fullPhaseContext{weaverPhase, plainGate, native} {
		if err := images.await(phase); err != nil {
			t.Fatalf("%s %v failed with the rig images: %v", phase.Command, phase.Args, err)
		}
	}

	// Rig images alone, with no phase needing the Weaver image, still gate.
	built := false
	images = startFullRunImages([]*fullPhaseContext{native}, func() error { t.Fatal("prepared the Weaver image"); return nil }, func() error { built = true; return nil })
	if images == nil {
		t.Fatal("rig images to build started no preparation")
	}
	if err := images.await(native); err != nil || !built {
		t.Fatalf("await %v, built %v", err, built)
	}
}

func TestRecordPhaseSetupFailurePersistsDiagnosticArtifacts(t *testing.T) {
	root := t.TempDir()
	phase := &fullPhaseContext{
		Name:             "Container Restart",
		Command:          "container-restart",
		Datastore:        "sqlite",
		Project:          "test-project",
		RootDir:          root,
		RunDir:           filepath.Join(root, "run"),
		RuntimePortsFile: filepath.Join(root, "runtime-ports.env"),
		LogTail:          &lineTail{},
	}
	startedAt := time.Now().Add(-2 * time.Second)
	setupErr := errors.New("prepare local Weaver image: fixture build failed")

	result := recordPhaseSetupFailure(phase, phase.Command, startedAt, setupErr)
	if !errors.Is(result.Err, setupErr) {
		t.Fatalf("result error = %v", result.Err)
	}
	if result.Duration < time.Second {
		t.Fatalf("result duration = %s, want setup wait", result.Duration)
	}

	logPath := filepath.Join(root, phase.Command+".log")
	logBody, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read setup failure log: %v", err)
	}
	if string(logBody) != setupErr.Error()+"\n" {
		t.Fatalf("setup failure log = %q", logBody)
	}

	statusPath := filepath.Join(root, phase.Command+".status.json")
	statusBody, err := os.ReadFile(statusPath)
	if err != nil {
		t.Fatalf("read setup failure status: %v", err)
	}
	var status phaseRunStatus
	if err := json.Unmarshal(statusBody, &status); err != nil {
		t.Fatalf("decode setup failure status: %v", err)
	}
	if status.Status != "fail" || status.Error != setupErr.Error() {
		t.Fatalf("setup failure status = %q error = %q", status.Status, status.Error)
	}
	if status.LastLogLine != setupErr.Error() || status.LogPath != logPath {
		t.Fatalf("setup failure diagnostic pointers = %#v", status)
	}
	if status.Duration != result.Duration || !status.StartedAt.Equal(startedAt) {
		t.Fatalf("setup failure timing = %s from %s", status.Duration, status.StartedAt)
	}
}

func TestFullPhaseContextsIncludeContainerAndManagedRestarts(t *testing.T) {
	tempRoot := t.TempDir()
	phases, err := newFullPhaseContexts(tempRoot)
	if err != nil {
		t.Fatalf("newFullPhaseContexts: %v", err)
	}

	type phaseKey struct {
		name      string
		command   string
		datastore string
		skipSeed  bool
	}
	got := make([]phaseKey, 0, len(phases))
	for _, phase := range phases {
		got = append(got, phaseKey{
			name:      phase.Name,
			command:   phase.Command,
			datastore: phase.Datastore,
			skipSeed:  phase.SkipSeed,
		})
		if !hasPathPrefix(phase.RootDir, tempRoot) {
			t.Fatalf("phase %s root %q is outside temp root %q", phase.Name, phase.RootDir, tempRoot)
		}
	}

	want := []phaseKey{
		{name: "Functional SQLite", command: "test-all", datastore: "sqlite"},
		{name: "Functional Postgres", command: "test-all", datastore: "postgres"},
		{name: "Restart Postgres", command: "restart-all", datastore: "postgres"},
		{name: "Restart SQLite", command: "restart-all", datastore: "sqlite"},
		{name: "Posting Gate", command: "posting", datastore: "sqlite", skipSeed: true},
		{name: "Filesystem Gate", command: "filesystem", datastore: "sqlite", skipSeed: true},
		{name: "TCP Chaos", command: "tcp-chaos", datastore: "sqlite"},
		{name: "NNTP Chaos", command: "chaos-test", datastore: "sqlite"},
		{name: "Adversarial Archives", command: "adversarial", datastore: "sqlite"},
		{name: "Adaptive Dispatch", command: "adaptive-dispatch", datastore: "sqlite"},
		{name: "TLS NNTP", command: "tls-test", datastore: "sqlite"},
		{name: "Container Restart", command: "container-restart", datastore: "sqlite", skipSeed: true},
		{name: "Product Behavior Gate", command: "release-gate", datastore: "sqlite", skipSeed: true},
		{name: "Torrents", command: "release-gate", datastore: "sqlite", skipSeed: true},
		{name: "UNIT3D Tracker", command: "release-gate", datastore: "sqlite", skipSeed: true},
		{name: "Public Swarm", command: "release-gate", datastore: "sqlite", skipSeed: true},
		{name: "I2P Swarm", command: "release-gate", datastore: "sqlite", skipSeed: true},
		{name: "WebTorrent", command: "release-gate", datastore: "sqlite", skipSeed: true},
		{name: "Torrent Upload", command: "release-gate", datastore: "sqlite", skipSeed: true},
	}
	if len(got) != len(want) {
		t.Fatalf("expected %d phases, got %d: %#v", len(want), len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("phase %d mismatch: got %#v want %#v", i, got[i], want[i])
		}
	}
}

// The functional filter is the fast iteration loop: SQLite alone, Postgres
// deliberately left to the full gate.
func TestFunctionalFullPhaseContextsRunOnlyFunctionalSQLite(t *testing.T) {
	tempRoot := t.TempDir()
	phases, err := newFullPhaseContextsFor(tempRoot, functionalFullPhase)
	if err != nil {
		t.Fatalf("newFullPhaseContextsFor: %v", err)
	}

	type phaseKey struct {
		name        string
		command     string
		seedProfile string
		datastore   string
	}
	got := make([]phaseKey, 0, len(phases))
	for _, phase := range phases {
		got = append(got, phaseKey{
			name:        phase.Name,
			command:     phase.Command,
			seedProfile: phase.SeedProfile,
			datastore:   phase.Datastore,
		})
		if !hasPathPrefix(phase.RootDir, tempRoot) {
			t.Fatalf("phase %s root %q is outside temp root %q", phase.Name, phase.RootDir, tempRoot)
		}
	}

	want := []phaseKey{
		{name: "Functional SQLite", command: "test-all", seedProfile: "functional", datastore: "sqlite"},
	}
	if len(got) != len(want) {
		t.Fatalf("expected %d functional phases, got %d: %#v", len(want), len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("functional phase %d mismatch: got %#v want %#v", i, got[i], want[i])
		}
	}
}

func TestFullPhaseContextsPreassignUniqueRuntimePorts(t *testing.T) {
	tempRoot := t.TempDir()
	phases, err := newFullPhaseContextsFor(tempRoot, functionalFullPhase)
	if err != nil {
		t.Fatalf("newFullPhaseContextsFor: %v", err)
	}

	seen := make(map[int]string)
	for _, phase := range phases {
		if err := validateRuntimePortState(phase.RuntimePorts); err != nil {
			t.Fatalf("phase %s has invalid runtime ports: %v", phase.Name, err)
		}
		for _, assignment := range runtimePortAssignments(&phase.RuntimePorts) {
			if prior := seen[*assignment.value]; prior != "" {
				t.Fatalf(
					"runtime port %d reused by %s/%s and %s/%s",
					*assignment.value,
					prior,
					assignment.name,
					phase.Name,
					assignment.name,
				)
			}
			seen[*assignment.value] = phase.Name
		}

		persisted, err := loadRuntimePortState(phase.RuntimePortsFile)
		if err != nil {
			t.Fatalf("load %s runtime ports: %v", phase.Name, err)
		}
		if persisted != phase.RuntimePorts {
			t.Fatalf("phase %s runtime ports file mismatch: got %#v want %#v", phase.Name, persisted, phase.RuntimePorts)
		}

		env := phase.env()
		if got := env["E2E_NNTP_PORT"]; got != runtimePortEnvValues(phase.RuntimePorts)["E2E_NNTP_PORT"] {
			t.Fatalf("phase %s child env missing preassigned NNTP port: got %q", phase.Name, got)
		}
	}
}

func TestPostgresFullPhaseEnvConfiguresWeaverDatastoreAndComposeDB(t *testing.T) {
	t.Setenv("E2E_SEED_JOBS", "")
	t.Setenv("E2E_WEAVER_POSTGRES_DB", "")
	t.Setenv("E2E_WEAVER_POSTGRES_USER", "")
	t.Setenv("E2E_WEAVER_POSTGRES_PASSWORD", "")

	phase := &fullPhaseContext{
		Command:          "test-all",
		Datastore:        "postgres",
		Project:          "test-project",
		SeedProfile:      "functional",
		FixturesDir:      "/tmp/fixtures",
		RunDir:           "/tmp/run",
		RuntimePortsFile: "/tmp/runtime-ports.json",
	}

	env := phase.env()
	if got := env["E2E_WEAVER_DATASTORE"]; got != "postgres" {
		t.Fatalf("expected postgres datastore env, got %q", got)
	}
	if got := env["E2E_WEAVER_POSTGRES_DB"]; got != "weaver" {
		t.Fatalf("expected Weaver Postgres DB env, got %q", got)
	}
	if got := env["E2E_WEAVER_POSTGRES_USER"]; got != "weaver" {
		t.Fatalf("expected Weaver Postgres user env, got %q", got)
	}
	if got := env["E2E_WEAVER_POSTGRES_PASSWORD"]; got != "weaver-pass" {
		t.Fatalf("expected Weaver Postgres password env, got %q", got)
	}
}

func TestDockerComposePublishesPostgresRuntimePort(t *testing.T) {
	versionCmd := containerengine.Command("compose", "version")
	if output, err := versionCmd.CombinedOutput(); err != nil {
		t.Skipf("docker compose unavailable: %v: %s", err, strings.TrimSpace(string(output)))
	}

	const sentinelPort = "65432"
	ports := dockerComposePostgresPorts(t, map[string]string{"E2E_WEAVER_POSTGRES_PORT": sentinelPort})
	if !hasDockerComposePort(ports, sentinelPort, 5432) {
		t.Fatalf("expected weaver-postgres to publish host port %s to target 5432, got %#v", sentinelPort, ports)
	}

	ports = dockerComposePostgresPorts(t, map[string]string{"E2E_WEAVER_POSTGRES_PORT": ""})
	if !hasDockerComposePort(ports, "0", 5432) {
		t.Fatalf("expected weaver-postgres to default to a dynamic host port for target 5432, got %#v", ports)
	}
}

type dockerComposePort struct {
	Published string `json:"published"`
	Target    int    `json:"target"`
}

func dockerComposePostgresPorts(t *testing.T, overrides map[string]string) []dockerComposePort {
	t.Helper()

	cmd := containerengine.Command("compose", "config", "--format", "json")
	cmd.Dir = e2eDir()
	cmd.Env = composeTestEnv(overrides)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker compose config: %v\n%s", err, strings.TrimSpace(string(output)))
	}

	var config struct {
		Services map[string]struct {
			Ports []dockerComposePort `json:"ports"`
		} `json:"services"`
	}
	if err := json.Unmarshal(output, &config); err != nil {
		t.Fatalf("parse docker compose config: %v\n%s", err, strings.TrimSpace(string(output)))
	}

	postgres, ok := config.Services["weaver-postgres"]
	if !ok {
		t.Fatalf("weaver-postgres service missing from docker compose config")
	}
	return postgres.Ports
}

func composeTestEnv(overrides map[string]string) []string {
	filtered := make(map[string]struct{}, len(overrides))
	for key := range overrides {
		filtered[key] = struct{}{}
	}

	env := make([]string, 0, len(os.Environ())+len(overrides))
	for _, entry := range os.Environ() {
		key, _, ok := strings.Cut(entry, "=")
		if ok {
			if _, overridden := filtered[key]; overridden {
				continue
			}
		}
		env = append(env, entry)
	}
	for key, value := range overrides {
		env = append(env, key+"="+value)
	}
	return env
}

func hasDockerComposePort(ports []dockerComposePort, published string, target int) bool {
	for _, port := range ports {
		if port.Published == published && port.Target == target {
			return true
		}
	}
	return false
}

func TestNNTPChaosUsesCompactRepresentativeFixtureProfile(t *testing.T) {
	seedSlugs := fixtureSlugsForSeedProfile("chaos")
	if got, want := len(chaosFixtureSlugs), 8; got != want {
		t.Fatalf("expected two four-job NNTP chaos batches, got %d fixtures: %v", got, chaosFixtureSlugs)
	}
	for _, required := range []string{
		"single-mkv",
		"rar5-multivolume",
		"rar4-encrypted",
		"7z-encrypted",
		"par2-repair",
		"split-7z",
		"obfuscated-rar",
		"large-segments",
	} {
		if !containsString(chaosFixtureSlugs, required) {
			t.Fatalf("NNTP chaos profile is missing representative fixture %q: %v", required, chaosFixtureSlugs)
		}
	}
	if !containsString(seedSlugs, chaosStatProbeSlug) {
		t.Fatalf("expected chaos seed profile to include STAT probe fixture %q", chaosStatProbeSlug)
	}
	if got, want := len(seedSlugs), 9; got != want {
		t.Fatalf("expected NNTP chaos seed profile to include eight workload fixtures plus STAT probe, got %d: %v", got, seedSlugs)
	}
	if containsString(chaosFixtureSlugs, chaosStatProbeSlug) {
		t.Fatalf("expected STAT probe fixture %q to stay out of the success chaos workload", chaosStatProbeSlug)
	}
}

func TestTCPChaosUsesHalfSizedRepresentativeFixtureProfile(t *testing.T) {
	seedSlugs := fixtureSlugsForSeedProfile("tcp-chaos")
	if len(seedSlugs) != 8 {
		t.Fatalf("expected two four-job TCP chaos batches per round, got %d fixtures: %v", len(seedSlugs), seedSlugs)
	}
	for _, required := range []string{
		"single-mkv",
		"rar5-multivolume",
		"rar4-encrypted",
		"7z-encrypted",
		"par2-repair",
		"split-7z",
		"obfuscated-rar",
		"large-segments",
	} {
		if !containsString(seedSlugs, required) {
			t.Fatalf("TCP chaos profile is missing representative fixture %q: %v", required, seedSlugs)
		}
	}
	if containsString(seedSlugs, chaosStatProbeSlug) {
		t.Fatalf("TCP chaos profile must not seed NNTP STAT-only probe %q", chaosStatProbeSlug)
	}

	for _, phase := range fullPhaseDefinitions {
		if phase.command == "tcp-chaos" && phase.seedProfile != "tcp-chaos" {
			t.Fatalf("TCP chaos full phase uses seed profile %q", phase.seedProfile)
		}
	}
}

// Adaptive dispatch shares the TCP chaos profile, so a full run hands both
// phases one preseeded NZB tree. Reseeding there rewrote large-segments.nzb
// while TCP chaos was submitting it, and Weaver saw an NZB with no files.
func TestAdaptiveDispatchDoesNotReseedPreseededFixtures(t *testing.T) {
	shared := false
	for _, phase := range fullPhaseDefinitions {
		if phase.command == "adaptive-dispatch" && phase.seedProfile == "tcp-chaos" {
			shared = true
		}
	}
	if !shared {
		t.Fatalf("adaptive-dispatch no longer shares the tcp-chaos profile; revisit this guard")
	}

	t.Setenv(nntpSeedImageActiveEnv, "1")
	if adaptiveDispatchSeedsOwnFixture() {
		t.Fatalf("adaptive-dispatch must not reseed a preseeded corpus")
	}
	t.Setenv(nntpSeedImageActiveEnv, "0")
	if !adaptiveDispatchSeedsOwnFixture() {
		t.Fatalf("standalone adaptive-dispatch without a preseeded image must seed its scenario")
	}
}

func TestFullDashboardAlignsProgressBarsForDatastorePhaseNames(t *testing.T) {
	phaseNames := []string{
		"Functional SQLite",
		"Functional Postgres",
		"NNTP Chaos",
		"TCP Chaos",
		"Restart SQLite",
		"Restart Postgres",
	}
	dashboard := &fullDashboard{
		start: time.Unix(0, 0),
		seed: dashboardBar{
			Label:   "Seeding",
			Current: 218,
			Total:   218,
			Status:  "pass",
			Detail:  "Functional Postgres: zstd-single",
		},
		phases: make(map[string]*dashboardBar, len(phaseNames)),
		order:  append([]string(nil), phaseNames...),
	}
	for _, name := range phaseNames {
		dashboard.phases[name] = &dashboardBar{
			Label:  name,
			Status: "seeding",
			Detail: "zstd-single",
		}
	}

	frame := dashboard.buildFrameLocked()
	barColumn := -1
	checked := 0
	for _, line := range strings.Split(frame, "\n") {
		if !strings.Contains(line, "]") {
			continue
		}
		column := strings.Index(line, "[")
		if column < 0 {
			continue
		}
		if barColumn < 0 {
			barColumn = column
		} else if column != barColumn {
			t.Fatalf("progress bar column mismatch: got %d want %d in line %q", column, barColumn, line)
		}
		checked++
	}
	if checked != len(phaseNames)+1 {
		t.Fatalf("expected %d dashboard bars, checked %d in frame:\n%s", len(phaseNames)+1, checked, frame)
	}
}

func containsString(values []string, needle string) bool {
	for _, value := range values {
		if value == needle {
			return true
		}
	}
	return false
}

func hasPathPrefix(path, prefix string) bool {
	rel, err := filepath.Rel(prefix, path)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func TestFullDashboardRendersOneBarPerReleaseGateFlow(t *testing.T) {
	const phase = "Product Behavior Gate"
	dashboard := newFullDashboard("weaver e2e full", []string{phase}, 0)

	dashboard.updatePhase(phase, progressEvent{Kind: "phase_total", Total: 3, Detail: "release flows"})
	for _, flow := range []string{"ui-post-processing/sqlite", "ui-post-processing/postgres", "ui-security/sqlite"} {
		dashboard.updatePhase(phase, progressEvent{Kind: "flow_pending", Name: flow, Detail: "queued"})
	}

	// Every flow gets its own bar as soon as the gate announces the set, before
	// any of them have started.
	frame := dashboard.buildFrameLocked()
	for _, flow := range []string{"ui-post-processing/sqlite", "ui-post-processing/postgres", "ui-security/sqlite"} {
		if !strings.Contains(frame, flow) {
			t.Fatalf("expected a bar for flow %q in frame:\n%s", flow, frame)
		}
	}

	dashboard.updatePhase(phase, progressEvent{Kind: "flow_start", Name: "ui-post-processing/sqlite", Detail: "running"})
	dashboard.updatePhase(phase, progressEvent{Kind: "flow_done", Status: "pass", Name: "ui-post-processing/sqlite", Detail: "1m47s"})
	dashboard.updatePhase(phase, progressEvent{Kind: "flow_done", Status: "fail", Name: "ui-security/sqlite", Detail: "42s"})

	passed := dashboard.flows[phase]["ui-post-processing/sqlite"]
	if passed.Status != "pass" || passed.Current != passed.Total {
		t.Fatalf("finished flow bar not filled: %+v", passed)
	}
	if failed := dashboard.flows[phase]["ui-security/sqlite"]; failed.Status != "fail" {
		t.Fatalf("failed flow bar status = %q, want fail", failed.Status)
	}
	if pending := dashboard.flows[phase]["ui-post-processing/postgres"]; pending.Status != "waiting" {
		t.Fatalf("untouched flow bar status = %q, want waiting", pending.Status)
	}

	// The indented flow labels must not break bar alignment.
	frame = dashboard.buildFrameLocked()
	barColumn := -1
	bars := 0
	for _, line := range strings.Split(frame, "\n") {
		// Skip the title and blank lines, which carry no bar.
		if !strings.Contains(line, "]") {
			continue
		}
		column := strings.Index(line, "[")
		if column < 0 {
			continue
		}
		if barColumn < 0 {
			barColumn = column
		} else if column != barColumn {
			t.Fatalf("progress bar column mismatch: got %d want %d in line %q", column, barColumn, line)
		}
		bars++
	}
	// seed + phase + three flows
	if bars != 5 {
		t.Fatalf("expected 5 bars, got %d in frame:\n%s", bars, frame)
	}
}

// The pre-seed bootstrap reuses each phase's reserved ports before the real
// phases start, so phase port isolation must still be explicit in the plan.
func TestFullPhasesHaveIsolatedPortsAndProfiles(t *testing.T) {
	tempRoot := t.TempDir()
	phases, err := newFullPhaseContexts(tempRoot)
	if err != nil {
		t.Fatalf("build phases: %v", err)
	}

	bySlug := map[string]*fullPhaseContext{}
	for _, phase := range phases {
		bySlug[phase.Slug] = phase
	}

	for slug, profile := range map[string]string{
		"functional-sqlite":   "functional",
		"functional-postgres": "functional",
		"nntp-chaos":          "chaos",
		"tcp-chaos":           "tcp-chaos",
		"tls-nntp":            "functional",
		"adaptive-dispatch":   "tcp-chaos",
		"adversarial":         "adversarial",
		"restart-sqlite":      "restart",
		"restart-postgres":    "restart",
	} {
		phase, ok := bySlug[slug]
		if !ok {
			t.Fatalf("missing %s phase", slug)
		}
		if phase.SkipSeed {
			t.Fatalf("%s unexpectedly skips pre-seeding", phase.Name)
		}
		if phase.SeedProfile != profile {
			t.Fatalf("%s seed profile = %q, want %q", phase.Name, phase.SeedProfile, profile)
		}
		if got, want := phase.env()["NNTP_PORT"], strconv.Itoa(phase.RuntimePorts.NNTPPort); got != want {
			t.Fatalf("%s NNTP_PORT = %q, want its own port %q", phase.Name, got, want)
		}
	}
}

// The seeding bootstrap runs against the base article store — seeding is what
// bakes the corpus into an image — so building its environment must never take
// the pinned-image branch. Getting this wrong is not a wrong image: it is a
// `log.Fatalf` seconds into a cold run, which is how it escaped the first time.
//
// It must still get the overlay flag, though, and that is the *second* thing
// this test exists for. The flag drives the preseeded-nntp compose overlay,
// whose `volumes: !override` keeps articles in the container layer instead of a
// /data volume — without it the capture commit refuses, having nothing but an
// empty store to bake. Exempting the bootstrap from the whole block rather than
// from the pin alone cost a run that died at 3m56s with "primary NNTP cache
// source still mounts /data"; asserting the flag here would have made that a
// red test instead.
func TestSeedBootstrapEnvIsExemptFromTheImagePin(t *testing.T) {
	profile := "seed-bootstrap-exemption"
	set := nntpSeedImageSet{
		Profile:     profile,
		Fingerprint: "deadbeef",
		Primary:     "weaver-e2e-nntp:does-not-exist-primary",
		Backup:      "weaver-e2e-nntp:does-not-exist-backup",
	}
	// A pin naming images that do not exist is exactly the cold-cache shape the
	// loud failure is for. The bootstrap must not reach it.
	recordPreseededImageSet(profile, set)
	t.Cleanup(func() {
		preseededImageSetsMu.Lock()
		delete(preseededImageSets, profile)
		preseededImageSetsMu.Unlock()
	})

	bootstrap := &fullPhaseContext{
		Command:          "seed-all",
		Project:          "test-project-preseed",
		SeedProfile:      profile,
		FixturesDir:      "/tmp/fixtures",
		RunDir:           "/tmp/run",
		RuntimePortsFile: "/tmp/runtime-ports.json",
		SeedBootstrap:    true,
	}

	env := bootstrap.env()

	if got, ok := env["E2E_NNTP_IMAGE"]; ok {
		t.Fatalf("seeding bootstrap must not be pinned to a pre-seeded image, got %q", got)
	}
	if got, ok := env["E2E_NNTP2_IMAGE"]; ok {
		t.Fatalf("seeding bootstrap must not be pinned to a backup image, got %q", got)
	}
	if got := env[nntpSeedImageActiveEnv]; got != "1" {
		t.Fatalf(
			"seeding bootstrap needs the preseeded-nntp overlay or its capture commit bakes an empty store; %s=%q",
			nntpSeedImageActiveEnv, got)
	}
}

// The other half of the same ordering rule: nothing is recorded until the
// images exist, so an unrecorded profile must reach the recompute branch rather
// than fail against a pin that was never built.
//
// The assertion is that `env()` *returns*. The failure mode being guarded
// against is `log.Fatalf`, which takes the process with it — so arriving at the
// line after the call is the whole proof, and there is nothing further to
// compare.
//
// Deliberately no assertion about which image the recompute chose. That branch
// consults the real docker store: on a machine holding corpus images for the
// current fingerprint — the normal state between runs — `ready()` is true and
// pinning the image is exactly the cross-run cache hit worth keeping. Asserting
// its absence would pass on a cold machine and fail on a warm one.
func TestUnrecordedProfileFallsThroughToRecompute(t *testing.T) {
	// A real profile name: resolving an unknown one is itself fatal, so the
	// thing under test has to be "recorded or not", not "valid or not".
	profile := "chaos"
	if _, ok := preseededImageSet(profile); ok {
		t.Fatalf("profile %q should not be recorded", profile)
	}

	phase := &fullPhaseContext{
		Command:          "test-all",
		Project:          "test-project",
		SeedProfile:      profile,
		FixturesDir:      "/tmp/fixtures",
		RunDir:           "/tmp/run",
		RuntimePortsFile: "/tmp/runtime-ports.json",
	}

	env := phase.env()

	// Whatever the store held, the two image names travel together: the
	// recompute branch sets both or neither, and half a pin would point the
	// primary and backup at different corpora.
	_, primary := env["E2E_NNTP_IMAGE"]
	_, backup := env["E2E_NNTP2_IMAGE"]
	if primary != backup {
		t.Fatalf("image env must be set as a pair, got primary=%v backup=%v", primary, backup)
	}
}

func TestFullPhaseJobsBoundsTheRequestedWidth(t *testing.T) {
	tests := []struct {
		name       string
		value      string
		phaseCount int
		want       int
	}{
		{name: "default", value: "", phaseCount: 8, want: defaultFullPhaseJobs},
		{name: "fewer phases than the default", value: "", phaseCount: 2, want: 2},
		{name: "operator width", value: "6", phaseCount: 8, want: 6},
		{name: "width above the phase count", value: "20", phaseCount: 8, want: 8},
		{name: "width below one", value: "0", phaseCount: 8, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("E2E_FULL_PHASE_JOBS", tt.value)
			if got := fullPhaseJobs(tt.phaseCount); got != tt.want {
				t.Fatalf("fullPhaseJobs(%d) = %d, want %d", tt.phaseCount, got, tt.want)
			}
		})
	}
}

func TestFullPhaseJobsCountsTheGateSlot(t *testing.T) {
	phaseCount := len(fullPhaseDefinitions)
	tests := []struct {
		value       string
		wantSuites  int
		wantGeneral int
	}{
		{value: "", wantSuites: defaultFullPhaseJobs, wantGeneral: defaultFullPhaseJobs - 1},
		{value: "1", wantSuites: 1, wantGeneral: 1},
		{value: "2", wantSuites: 2, wantGeneral: 1},
		{value: "3", wantSuites: 3, wantGeneral: 2},
		{value: "8", wantSuites: 8, wantGeneral: 7},
	}
	for _, tt := range tests {
		t.Run("E2E_FULL_PHASE_JOBS="+tt.value, func(t *testing.T) {
			t.Setenv("E2E_FULL_PHASE_JOBS", tt.value)
			if got := fullPhaseJobs(phaseCount); got != tt.wantSuites {
				t.Fatalf("fullPhaseJobs(%d) = %d, want %d", phaseCount, got, tt.wantSuites)
			}
			if got := fullGeneralPhaseJobs(phaseCount); got != tt.wantGeneral {
				t.Fatalf("fullGeneralPhaseJobs(%d) = %d, want %d", phaseCount, got, tt.wantGeneral)
			}
			slots := newFullPhaseSlots(phaseCount)
			if got := cap(slots.general); got != tt.wantGeneral {
				t.Fatalf("general slots = %d, want %d", got, tt.wantGeneral)
			}
			if got, want := cap(slots.gate), 1; got != want {
				t.Fatalf("gate slots = %d, want %d", got, want)
			}
		})
	}
}

func TestFullPhaseSlotsRunTheGateBesideThreeSuites(t *testing.T) {
	t.Setenv("E2E_FULL_PHASE_JOBS", "")
	slots := newFullPhaseSlots(len(fullPhaseDefinitions))

	gate := &fullPhaseContext{Name: "Product Behavior Gate", Command: "release-gate"}
	first := &fullPhaseContext{Name: "Functional SQLite", Command: "test-all"}
	second := &fullPhaseContext{Name: "NNTP Chaos", Command: "chaos-test"}
	third := &fullPhaseContext{Name: "TCP Chaos", Command: "tcp-chaos"}
	fourth := &fullPhaseContext{Name: "TLS NNTP", Command: "tls-test"}

	tryTake := func(phase *fullPhaseContext) bool {
		select {
		case slots.slotFor(phase) <- struct{}{}:
			return true
		default:
			return false
		}
	}

	if !tryTake(first) || !tryTake(second) || !tryTake(third) {
		t.Fatal("three suites must start together under the default width")
	}
	if tryTake(fourth) {
		t.Fatal("a fourth suite started while three held the general slots")
	}
	if !tryTake(gate) {
		t.Fatal("the gate waited behind the suites instead of taking its own slot")
	}
	if got := len(slots.general); got != 3 {
		t.Fatalf("general slots held = %d after the gate started, want 3", got)
	}
	// A torrent flow with a row of its own waits for a general slot like
	// any other suite, not beside the gate.
	for _, name := range fullOwnRowReleaseFlows {
		flow := &fullPhaseContext{Name: name, Command: "release-gate", Args: []string{name}}
		if slots.slotFor(flow) != slots.general {
			t.Fatalf("torrent flow %s does not wait on the general slots", name)
		}
		if tryTake(flow) {
			t.Fatalf("torrent flow %s started while three suites held the general slots", name)
		}
	}
	if tryTake(gate) {
		t.Fatal("the gate's slot admitted a second gate")
	}

	// The first suite finishes and frees its slot; the fourth takes it.
	<-slots.slotFor(first)
	if !tryTake(fourth) {
		t.Fatal("the fourth suite did not start after a general slot came free")
	}
}

func TestFullPhasesStartFunctionalFirstThenSlowestFirst(t *testing.T) {
	want := []string{
		"Functional SQLite",
		"Functional Postgres",
		"Restart Postgres",
		"Restart SQLite",
		"Posting Gate",
		"Filesystem Gate",
		"TCP Chaos",
		"NNTP Chaos",
		"Adversarial Archives",
		"Adaptive Dispatch",
		"TLS NNTP",
		"Container Restart",
		"Product Behavior Gate",
		"Torrents",
		"UNIT3D Tracker",
		"Public Swarm",
		"I2P Swarm",
		"WebTorrent",
		"Torrent Upload",
	}
	got := make([]string, 0, len(fullPhaseDefinitions))
	for _, def := range fullPhaseDefinitions {
		got = append(got, def.name)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("full phase order = %q, want %q", got, want)
	}
}

func TestFullPhaseQueuesKeepTheListedOrderPerPool(t *testing.T) {
	t.Setenv("E2E_FULL_PHASE_JOBS", "")
	slots := newFullPhaseSlots(len(fullPhaseDefinitions))
	phases := make([]*fullPhaseContext, 0, len(fullPhaseDefinitions))
	for _, def := range fullPhaseDefinitions {
		phases = append(phases, &fullPhaseContext{Name: def.name, Command: def.command})
	}

	queues := slots.queues(phases)
	if len(queues) != 2 {
		t.Fatalf("queues = %d pools, want the general pool and the gate's", len(queues))
	}
	names := func(queue []*fullPhaseContext) []string {
		out := make([]string, 0, len(queue))
		for _, phase := range queue {
			out = append(out, phase.Name)
		}
		return out
	}
	gates := []string{"Product Behavior Gate", "Torrents", "UNIT3D Tracker", "Public Swarm", "I2P Swarm", "WebTorrent", "Torrent Upload"}
	if got := names(queues[slots.gate]); !slices.Equal(got, gates) {
		t.Fatalf("gate queue = %q, want the release gates %q", got, gates)
	}
	general := names(queues[slots.general])
	var want []string
	for _, phase := range phases {
		if phase.Command != "release-gate" {
			want = append(want, phase.Name)
		}
	}
	if !slices.Equal(general, want) {
		t.Fatalf("general queue = %q, want the listed order %q", general, want)
	}
}

// The torrent flows split out of the Product Behavior Gate run their
// datastores at once, and the gate keeps the rest of the ten.
func TestFullRunSetsTenReleaseFlowsUnlessTheOperatorSetsAWidth(t *testing.T) {
	t.Setenv("E2E_WEAVER_RELEASE_GATE_JOBS", "")
	want := map[string]string{
		"Product Behavior Gate": "3",
		"Torrents":              "2",
		"UNIT3D Tracker":        "1",
		"Public Swarm":          "1",
		"I2P Swarm":             "1",
		"WebTorrent":            "1",
		"Torrent Upload":        "1",
	}
	total := 0
	for _, def := range fullPhaseDefinitions {
		if def.command != "release-gate" {
			continue
		}
		phase := &fullPhaseContext{Name: def.name, Command: def.command, Args: def.args, RunDir: t.TempDir()}
		got := phase.env()["E2E_WEAVER_RELEASE_GATE_JOBS"]
		if got != want[def.name] {
			t.Fatalf("%s release-gate jobs = %q, want %q", def.name, got, want[def.name])
		}
		jobs, _ := strconv.Atoi(got)
		total += jobs
	}
	if total != fullRunReleaseGateJobs {
		t.Fatalf("release-gate jobs total %d, want %d", total, fullRunReleaseGateJobs)
	}

	phase := &fullPhaseContext{Name: "Release Gate", Command: "release-gate", RunDir: t.TempDir()}

	t.Setenv("E2E_WEAVER_RELEASE_GATE_JOBS", "12")
	if got, ok := phase.env()["E2E_WEAVER_RELEASE_GATE_JOBS"]; ok {
		t.Fatalf("release-gate jobs = %q, want the operator's width left in place", got)
	}
}

// recordingWriter keeps each Write call separately so a test can count them.
type recordingWriter struct {
	writes []string
}

func (w *recordingWriter) Write(p []byte) (int, error) {
	w.writes = append(w.writes, string(p))
	return len(p), nil
}

func TestFramePainterRewritesOnlyChangedRowsInOneWrite(t *testing.T) {
	out := &recordingWriter{}
	painter := framePainter{out: out}

	painter.paint("title   elapsed 9s\n\nSeeding [##  ] 1/2\nPhase A [    ] 0/1\n")
	if len(out.writes) != 1 {
		t.Fatalf("first frame took %d writes, want 1", len(out.writes))
	}
	want := "\x1b[H\x1b[J" +
		"\x1b[1;1Htitle   elapsed 9s\x1b[K" +
		"\x1b[2;1H\x1b[K" +
		"\x1b[3;1HSeeding [##  ] 1/2\x1b[K" +
		"\x1b[4;1HPhase A [    ] 0/1\x1b[K" +
		"\x1b[5;1H"
	if out.writes[0] != want {
		t.Fatalf("first frame bytes:\n got %q\nwant %q", out.writes[0], want)
	}

	// An unchanged frame writes nothing at all.
	painter.paint("title   elapsed 9s\n\nSeeding [##  ] 1/2\nPhase A [    ] 0/1\n")
	if len(out.writes) != 1 {
		t.Fatalf("unchanged frame wrote %q", out.writes[1:])
	}

	// A tick that moves only the clock rewrites only the title row, with no
	// screen clear before it.
	painter.paint("title   elapsed 10s\n\nSeeding [##  ] 1/2\nPhase A [    ] 0/1\n")
	if len(out.writes) != 2 {
		t.Fatalf("clock tick took %d writes, want 1", len(out.writes)-1)
	}
	if got, want := out.writes[1], "\x1b[1;1Htitle   elapsed 10s\x1b[K\x1b[5;1H"; got != want {
		t.Fatalf("clock tick bytes:\n got %q\nwant %q", got, want)
	}

	// A frame that grows by a row paints the changed row and the new one.
	painter.paint("title   elapsed 10s\n\nSeeding [####] 2/2\nPhase A [    ] 0/1\n  flow [    ] 0/1\n")
	if got, want := out.writes[2], "\x1b[3;1HSeeding [####] 2/2\x1b[K\x1b[5;1H  flow [    ] 0/1\x1b[K\x1b[6;1H"; got != want {
		t.Fatalf("growing frame bytes:\n got %q\nwant %q", got, want)
	}

	// A frame that shrinks blanks the rows it no longer uses.
	painter.paint("title   elapsed 10s\n\nSeeding [####] 2/2\n")
	if got, want := out.writes[3], "\x1b[4;1H\x1b[K\x1b[5;1H\x1b[K\x1b[4;1H"; got != want {
		t.Fatalf("shrinking frame bytes:\n got %q\nwant %q", got, want)
	}

	if len(out.writes) != 4 {
		t.Fatalf("got %d writes for 4 changed frames", len(out.writes))
	}
	for i, write := range out.writes[1:] {
		if strings.Contains(write, "\x1b[J") || strings.Contains(write, "\x1b[2J") {
			t.Fatalf("write %d after the first clears the screen: %q", i+1, write)
		}
	}
}

func TestFullDashboardFrameCarriesNoScreenClear(t *testing.T) {
	dashboard := &fullDashboard{
		start:  time.Now(),
		seed:   dashboardBar{Label: "Seeding", Total: 1, Status: "running"},
		phases: map[string]*dashboardBar{"Phase A": {Label: "Phase A", Status: "waiting"}},
		order:  []string{"Phase A"},
	}
	frame := dashboard.buildFrameLocked()
	if strings.Contains(frame, "\x1b[J") || strings.Contains(frame, "\x1b[H") {
		t.Fatalf("frame text carries a clear or cursor-home: %q", frame)
	}
}

// Each torrent flow runs alone in a gate of its own, the Product Behavior
// Gate runs the default set without them, ui-torrents included, and each
// gate takes its subnets from its own second octet.
func TestFullRunSplitsTheTorrentFlowsIntoGatesOfTheirOwn(t *testing.T) {
	octets := map[string]bool{}
	var product []weaverReleaseFlowSpec
	for _, def := range fullPhaseDefinitions {
		if def.command != "release-gate" {
			continue
		}
		if len(def.args) != 1 {
			t.Fatalf("%s args = %q, want one mode", def.name, def.args)
		}
		specs, err := resolveWeaverReleaseGateSpecs(def.args[0])
		if err != nil {
			t.Fatalf("%s: %v", def.name, err)
		}
		if def.name == "Product Behavior Gate" {
			product = specs
			continue
		}
		if len(specs) != 1 || !slices.Contains(fullOwnRowReleaseFlows, specs[0].Name) {
			t.Fatalf("%s runs %d flows, want one torrent flow", def.name, len(specs))
		}
		octet := def.extraEnv[weaverReleaseNetworkOctetsEnv]
		if octet == "" || octets[octet] {
			t.Fatalf("%s subnet octet %q is missing or shared", def.name, octet)
		}
		octets[octet] = true
	}
	names := make([]string, 0, len(product))
	for _, spec := range product {
		names = append(names, spec.Name)
	}
	for _, name := range fullOwnRowReleaseFlows {
		if slices.Contains(names, name) {
			t.Fatalf("the Product Behavior Gate still runs %s", name)
		}
	}
	if !slices.Contains(names, "ui-torrents") {
		t.Fatalf("the Product Behavior Gate lost ui-torrents: %q", names)
	}
	if got, want := len(product)+len(fullOwnRowReleaseFlows), len(weaverReleaseDefaultSpecs(nil)); got != want {
		t.Fatalf("split gates run %d flows, want the default set's %d", got, want)
	}
	if _, err := resolveWeaverReleaseGateSpecs("all-except=no-such-flow"); err == nil {
		t.Fatal("an unknown flow to leave out was accepted")
	}

	t.Setenv(weaverReleaseNetworkOctetsEnv, "244")
	for _, subnet := range weaverReleaseNetworkCandidates(nil) {
		if !strings.HasPrefix(subnet, "10.244.") {
			t.Fatalf("candidate %s is off the phase's octet", subnet)
		}
	}
}
