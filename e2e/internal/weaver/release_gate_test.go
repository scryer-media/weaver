// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestWeaverPlaywrightAuditUsesOwnedProject(t *testing.T) {
	var gotCommand *exec.Cmd
	var gotSummary string
	err := runWeaverPlaywrightAuditWith(func(cmd *exec.Cmd, summary string) error {
		gotCommand = cmd
		gotSummary = summary
		return nil
	})
	if err != nil {
		t.Fatalf("run Weaver Playwright audit: %v", err)
	}
	if gotCommand == nil {
		t.Fatal("Weaver Playwright audit did not execute a command")
	}
	if want := []string{"npm", "run", "audit"}; !slices.Equal(gotCommand.Args, want) {
		t.Fatalf("Weaver Playwright audit args = %q, want %q", gotCommand.Args, want)
	}
	if want := filepath.Join(e2eDir(), "playwright-weaver"); gotCommand.Dir != want {
		t.Fatalf("Weaver Playwright audit dir = %q, want %q", gotCommand.Dir, want)
	}
	if gotSummary != "npm run audit (Weaver Playwright)" {
		t.Fatalf("Weaver Playwright audit summary = %q", gotSummary)
	}
}

func TestWebTorrentGate(t *testing.T) {
	flow, ok := weaverReleaseFlowSpecFor("webtorrent")
	if !ok || !slices.Equal(flow.ComposeFiles, []string{"docker-compose.webtorrent.yml"}) ||
		!slices.Contains(flow.Services, "wt-tracker") || !slices.Contains(flow.Artifacts, "webtorrent") {
		t.Fatalf("missing isolated WebTorrent flow: %+v", flow)
	}
	if !slices.Contains(fullOwnRowReleaseFlows, flow.Name) {
		t.Fatal("WebTorrent would run twice in the full gate")
	}
}

func TestWeaverReleaseFlowRegistryIsUniqueAndSelectable(t *testing.T) {
	if len(weaverReleaseFlowSpecs) == 0 {
		t.Fatal("Weaver release flow registry is empty")
	}

	seen := make(map[string]struct{}, len(weaverReleaseFlowSpecs))
	for _, want := range weaverReleaseFlowSpecs {
		if want.Name == "" {
			t.Fatal("registered Weaver release flow has an empty name")
		}
		if _, duplicate := seen[want.Name]; duplicate {
			t.Fatalf("duplicate Weaver release flow %q", want.Name)
		}
		seen[want.Name] = struct{}{}

		got, ok := weaverReleaseFlowSpecFor(want.Name)
		if !ok {
			t.Fatalf("registered Weaver release flow %q is not individually selectable", want.Name)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("selected Weaver release flow %q = %#v, want %#v", want.Name, got, want)
		}
		if want.Timeout <= 0 {
			t.Fatalf("registered Weaver release flow %q has no timeout", want.Name)
		}
		if len(want.Artifacts) == 0 {
			t.Fatalf("registered Weaver release flow %q has no artifact contract", want.Name)
		}
		if want.Kind != weaverReleaseFlowCommand {
			if !slices.Contains(want.Services, "weaver") {
				t.Fatalf("registered Weaver release flow %q does not start Weaver", want.Name)
			}
			for _, specFile := range weaverReleaseFlowSpecFiles(want) {
				specPath := filepath.Join(weaverE2ETestRoot(t), "playwright-weaver", "tests", specFile)
				if _, err := os.Stat(specPath); err != nil {
					t.Fatalf("registered Weaver release flow %q has no Playwright spec %s: %v", want.Name, specPath, err)
				}
			}
		}

		resolved, err := resolveWeaverReleaseGateSpecs(want.Name)
		if err != nil {
			t.Fatalf("resolve Weaver release flow %q: %v", want.Name, err)
		}
		if len(resolved) != 1 || resolved[0].Name != want.Name {
			t.Fatalf("resolved Weaver release flow %q = %#v", want.Name, resolved)
		}
	}

	all, err := resolveWeaverReleaseGateSpecs("all")
	if err != nil {
		t.Fatalf("resolve all Weaver release flows: %v", err)
	}
	wantAll := 0
	for _, spec := range weaverReleaseFlowSpecs {
		if !spec.ExtendedOnly {
			wantAll++
		}
	}
	if len(all) != wantAll {
		t.Fatalf("all resolved %d Weaver flows, want %d", len(all), wantAll)
	}
	for _, spec := range all {
		if _, ok := seen[spec.Name]; !ok {
			t.Fatalf("all contains unregistered Weaver flow %q", spec.Name)
		}
		if spec.ExtendedOnly {
			t.Fatalf("all contains extended-only Weaver flow %q", spec.Name)
		}
	}

	matrix, err := resolveWeaverReleaseGateSpecs("datastore-matrix")
	if err != nil {
		t.Fatalf("resolve Weaver datastore matrix: %v", err)
	}
	if !reflect.DeepEqual(matrix, all) {
		t.Fatalf("datastore-matrix and all resolved different flow registries")
	}
	if _, err := resolveWeaverReleaseGateSpecs("not-a-weaver-flow"); err == nil {
		t.Fatal("unknown Weaver release flow unexpectedly resolved")
	}
}

func TestWeaverIngressFlowUsesDefaultPrivateRSSAccess(t *testing.T) {
	const key = "WEAVER_RSS_ALLOW_PRIVATE_NETWORK"
	if value, configured := ingressReleaseFlow().Env[key]; configured {
		t.Fatalf("ui-ingress-automation unexpectedly overrides %s with %q", key, value)
	}
}

func TestWeaverIngressFlowUsesOnlyTheRSSFixture(t *testing.T) {
	spec := ingressReleaseFlow()
	want := []string{"nntp", "nntp2", "weaver", "rss-fixture"}
	if !slices.Equal(spec.Services, want) {
		t.Fatalf("ingress services = %v, want %v", spec.Services, want)
	}
}

func TestWeaverReleaseConsoleReopensLatestRun(t *testing.T) {
	root := t.TempDir()
	t.Setenv("E2E_WEAVER_RELEASE_GATE_ROOT", root)
	runDir := filepath.Join(root, "run-1")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest := weaverReleaseManifest{
		Version: 1,
		Mode:    "all",
		Status:  "passed",
		RunDir:  runDir,
		Phases: []*weaverReleasePhase{
			{
				Flow:      "ui-settings-crud",
				Datastore: "sqlite",
				RootDir:   filepath.Join(runDir, "ui-settings-crud-sqlite"),
			},
		},
	}
	if err := writeWeaverReleaseJSON(filepath.Join(runDir, "release-gate.json"), manifest); err != nil {
		t.Fatal(err)
	}
	if err := writeWeaverReleaseLatestPointer(runDir); err != nil {
		t.Fatal(err)
	}
	resolved, err := resolveWeaverReleaseConsoleRunDir("latest")
	if err != nil {
		t.Fatal(err)
	}
	if resolved != runDir {
		t.Fatalf("latest console run = %q, want %q", resolved, runDir)
	}

	request := httptest.NewRequest(http.MethodGet, "/", nil)
	response := httptest.NewRecorder()
	weaverReleaseConsoleHandler(runDir).ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("console status = %d, body: %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "ui-settings-crud / sqlite") {
		t.Fatalf("console body does not index flow: %s", response.Body.String())
	}
}

func TestWeaverReleaseArtifactIndex(t *testing.T) {
	root := t.TempDir()
	phase := &weaverReleasePhase{
		Flow:         "ui-security",
		RootDir:      root,
		ArtifactsDir: filepath.Join(root, "artifacts"),
	}
	if err := os.MkdirAll(filepath.Join(phase.ArtifactsDir, "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(phase.ArtifactsDir, "nested", "trace.zip"), []byte("trace"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeWeaverReleaseArtifactIndex(phase); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(phase.ArtifactsDir, "artifact-index.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "artifacts/nested/trace.zip") {
		t.Fatalf("artifact index does not include nested trace: %s", body)
	}
}

func TestWeaverReleaseTimingThresholdStartsAfterThreeBaselines(t *testing.T) {
	t.Setenv("E2E_WEAVER_RELEASE_GATE_ROOT", t.TempDir())
	t.Setenv("E2E_WEAVER_RELEASE_GATE_MAX_MINUTES", "45")
	for run := 1; run <= 3; run++ {
		if err := recordWeaverReleaseTimingBaseline(46 * time.Minute); err != nil {
			t.Fatalf("baseline run %d enforced too early: %v", run, err)
		}
	}
	if err := recordWeaverReleaseTimingBaseline(46 * time.Minute); err == nil {
		t.Fatal("fourth over-threshold release run was not rejected")
	}
}

func TestWeaverReleaseFlowDatastoreMatrix(t *testing.T) {
	backupDirections := map[string][2]string{
		"ui-backup-restore-sqlite-to-sqlite":     {"sqlite", "sqlite"},
		"ui-backup-restore-sqlite-to-postgres":   {"sqlite", "postgres"},
		"ui-backup-restore-postgres-to-sqlite":   {"postgres", "sqlite"},
		"ui-backup-restore-postgres-to-postgres": {"postgres", "postgres"},
	}

	for _, spec := range weaverReleaseFlowSpecs {
		if direction, backup := backupDirections[spec.Name]; backup {
			if len(spec.Datastores) != 1 || string(spec.Datastores[0]) != direction[1] {
				t.Fatalf("%s target datastores = %v, want [%s]", spec.Name, spec.Datastores, direction[1])
			}
			if got := spec.Env["E2E_WEAVER_BACKUP_SOURCE_DATASTORE"]; got != direction[0] {
				t.Fatalf("%s source datastore = %q, want %q", spec.Name, got, direction[0])
			}
			if got := spec.Env["E2E_WEAVER_BACKUP_TARGET_DATASTORE"]; got != direction[1] {
				t.Fatalf("%s target datastore env = %q, want %q", spec.Name, got, direction[1])
			}
			continue
		}

		switch spec.Name {
		case "adaptive-dispatch", "advanced-networking-no-net-raw", "advanced-networking-extended", "scheduling-dst",
			"tracker-unit3d", "tracker-ocelot", "swarm-public", "swarm-i2p", "webtorrent", "torrent-upload":
			if !reflect.DeepEqual(spec.Datastores, []weaverDatastore{weaverDatastoreSQLite}) {
				t.Fatalf("%s datastores = %v, want SQLite only", spec.Name, spec.Datastores)
			}
		default:
			if !reflect.DeepEqual(spec.Datastores, releaseDatastoreMatrix()) {
				t.Fatalf("%s datastores = %v, want SQLite and PostgreSQL", spec.Name, spec.Datastores)
			}
		}
	}

	for name := range backupDirections {
		if _, ok := weaverReleaseFlowSpecFor(name); !ok {
			t.Fatalf("backup direction %q is not registered", name)
		}
	}
}

func TestWeaverReleasePhasesHaveIndependentOwnership(t *testing.T) {
	runDir := t.TempDir()
	specs, err := resolveWeaverReleaseGateSpecs("all")
	if err != nil {
		t.Fatal(err)
	}
	phases, err := newWeaverReleasePhases(runDir, specs)
	if errors.Is(err, syscall.EPERM) {
		t.Skipf("runtime-port reservation is not permitted in this sandbox: %v", err)
	}
	if err != nil {
		t.Fatalf("create Weaver release phases: %v", err)
	}

	const wantPhaseCount = 70
	if len(phases) != wantPhaseCount {
		t.Fatalf("release phase count = %d, want %d", len(phases), wantPhaseCount)
	}

	projects := make(map[string]struct{}, len(phases))
	ownedPaths := make(map[string]struct{}, len(phases)*5)
	ports := make(map[int]string, len(phases)*14)
	for _, phase := range phases {
		assertUniqueReleaseValue(t, projects, phase.Project, "Compose project")
		for label, path := range map[string]string{
			"root":         phase.RootDir,
			"run":          phase.RunDir,
			"fixtures":     phase.FixturesDir,
			"artifacts":    phase.ArtifactsDir,
			"runtime-port": phase.RuntimePortsFile,
		} {
			assertUniqueReleaseValue(t, ownedPaths, path, label+" path")
			relative, err := filepath.Rel(runDir, path)
			if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
				t.Fatalf("%s path %q escapes release run %q", label, path, runDir)
			}
		}
		for _, assignment := range runtimePortAssignments(&phase.RuntimePorts) {
			if previous, duplicate := ports[*assignment.value]; duplicate {
				t.Fatalf("runtime port %d for %s/%s is already owned by %s", *assignment.value, phase.Flow, assignment.name, previous)
			}
			ports[*assignment.value] = phase.Flow + "/" + phase.Datastore + "/" + assignment.name
		}
	}
}

func TestWeaverReleaseGateJobsClamp(t *testing.T) {
	tests := []struct {
		name      string
		value     string
		flowCount int
		want      int
	}{
		{name: "default", value: "", flowCount: 20, want: 8},
		{name: "lower-bound", value: "0", flowCount: 20, want: 1},
		{name: "upper-bound", value: "99", flowCount: 20, want: 16},
		{name: "flow-count", value: "12", flowCount: 3, want: 3},
		{name: "invalid-uses-default", value: "invalid", flowCount: 20, want: 8},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("E2E_WEAVER_RELEASE_GATE_JOBS", tt.value)
			if got := weaverReleaseGateJobs(tt.flowCount); got != tt.want {
				t.Fatalf("weaverReleaseGateJobs(%d) = %d, want %d", tt.flowCount, got, tt.want)
			}
		})
	}
}

func TestWeaverCleanupUsesExactComposeProject(t *testing.T) {
	t.Setenv("E2E_PROJECT", "weaver-release-flow-a")
	gotA := dockerComposeArgs("down", "-v", "--remove-orphans")
	wantA := []string{"compose", "-p", "weaver-release-flow-a", "down", "-v", "--remove-orphans"}
	if !slices.Equal(gotA, wantA) {
		t.Fatalf("flow A cleanup args = %q, want %q", gotA, wantA)
	}

	t.Setenv("E2E_PROJECT", "weaver-release-flow-b")
	gotB := dockerComposeArgs("down", "-v", "--remove-orphans")
	wantB := []string{"compose", "-p", "weaver-release-flow-b", "down", "-v", "--remove-orphans"}
	if !slices.Equal(gotB, wantB) {
		t.Fatalf("flow B cleanup args = %q, want %q", gotB, wantB)
	}
	if slices.Equal(gotA, gotB) {
		t.Fatal("independent Weaver flows resolved identical cleanup targets")
	}
}

func TestComposeRestartWaitsForAGracefulStop(t *testing.T) {
	t.Setenv("E2E_PROJECT", "weaver-release-restart")
	got := dockerComposeRestartArgs("weaver")
	want := []string{"compose", "-p", "weaver-release-restart", "restart", "--timeout", "10", "weaver"}
	if !slices.Equal(got, want) {
		t.Fatalf("restart args = %q, want %q", got, want)
	}
}

func TestPreseededNntpComposeArgsUseTheNoVolumeOverride(t *testing.T) {
	t.Setenv("E2E_PROJECT", "weaver-seeded-images")
	t.Setenv(nntpSeedImageActiveEnv, "1")
	got := dockerComposeArgs("up", "-d", "nntp", "nntp2")
	want := []string{
		"compose", "-p", "weaver-seeded-images",
		"-f", filepath.Join(e2eDir(), "docker-compose.yml"),
		"-f", filepath.Join(e2eDir(), "docker-compose.preseeded-nntp.yml"),
		"up", "-d", "nntp", "nntp2",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("pre-seeded image compose args = %q, want %q", got, want)
	}
}

func TestWeaverReleaseCleanupRejectsMissingExactProject(t *testing.T) {
	t.Setenv("E2E_PROJECT", "")
	err := cleanupExactWeaverReleaseProject()
	if err == nil || !strings.Contains(err.Error(), "E2E_PROJECT is required") {
		t.Fatalf("cleanup without an exact project returned %v", err)
	}
}

func TestWeaverEncryptionKeyFaultSpecsAreExactAndComplete(t *testing.T) {
	specs := weaverEncryptionKeyFaultSpecs()
	if got, want := len(specs), 3; got != want {
		t.Fatalf("encryption key fault count = %d, want %d", got, want)
	}
	wantStages := []string{"missing", "corrupt", "unreadable"}
	for index, spec := range specs {
		if spec.Stage != wantStages[index] {
			t.Fatalf("encryption key fault %d stage = %q, want %q", index, spec.Stage, wantStages[index])
		}
		if !strings.Contains(spec.MutationScript, "/data/encryption.key") {
			t.Fatalf("encryption key fault %s does not target the exact key path", spec.Stage)
		}
		if len(spec.ExpectedLogMarkers) == 0 {
			t.Fatalf("encryption key fault %s has no fail-closed log oracle", spec.Stage)
		}
	}
}

func TestParseWeaverContainerRuntimeState(t *testing.T) {
	tests := []struct {
		name   string
		output string
		want   weaverContainerRuntimeState
	}{
		{
			name:   "failed startup",
			output: "exited\tunhealthy\n",
			want:   weaverContainerRuntimeState{Status: "exited", Health: "unhealthy"},
		},
		{
			name:   "exited without health",
			output: "exited\t\n",
			want:   weaverContainerRuntimeState{Status: "exited"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseWeaverContainerRuntimeState(tt.output)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("runtime state = %+v, want %+v", got, tt.want)
			}
		})
	}
	if _, err := parseWeaverContainerRuntimeState("\t\n"); err == nil {
		t.Fatal("empty runtime state unexpectedly parsed")
	}
}

func TestParseAndValidateWeaverEncryptionKeyFaultStates(t *testing.T) {
	const original = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	const corrupt = "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"

	missing, err := parseWeaverEncryptionKeyVolumeState("missing\n")
	if err != nil {
		t.Fatal(err)
	}
	if err := validateWeaverEncryptionKeyFaultState("missing", original, missing); err != nil {
		t.Fatal(err)
	}

	corruptState, err := parseWeaverEncryptionKeyVolumeState(
		"present\n" + corrupt + "  /data/encryption.key\n600\n",
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateWeaverEncryptionKeyFaultState("corrupt", original, corruptState); err != nil {
		t.Fatal(err)
	}

	unreadable, err := parseWeaverEncryptionKeyVolumeState(
		"present\n" + original + "  /data/encryption.key\n0\n",
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateWeaverEncryptionKeyFaultState("unreadable", original, unreadable); err != nil {
		t.Fatal(err)
	}
	if err := validateWeaverEncryptionKeyFaultState("unreadable", original, corruptState); err == nil {
		t.Fatal("wrong unreadable-key fingerprint and mode unexpectedly validated")
	}
}

func TestWeaverCoverageLedgerOwnersAreRegistered(t *testing.T) {
	type coverageEntry struct {
		Name      string `json:"name"`
		Path      string `json:"path"`
		Owner     string `json:"owner"`
		Oracle    string `json:"oracle"`
		Rationale string `json:"rationale"`
	}
	var ledger struct {
		Version   int             `json:"version"`
		Routes    []coverageEntry `json:"routes"`
		Mutations []coverageEntry `json:"mutations"`
		Behaviors []coverageEntry `json:"behaviors"`
	}
	body, err := os.ReadFile(filepath.Join(weaverE2ETestRoot(t), "playwright-weaver", "coverage-ledger.v1.json"))
	if err != nil {
		t.Fatalf("read Weaver coverage ledger: %v", err)
	}
	if err := json.Unmarshal(body, &ledger); err != nil {
		t.Fatalf("decode Weaver coverage ledger: %v", err)
	}
	if ledger.Version != 1 {
		t.Fatalf("coverage ledger version = %d, want 1", ledger.Version)
	}

	// The posting gate runs on its own, outside the release flows, and owns
	// what it exercises.
	owners := map[string]struct{}{"existing-download-pipeline": {}, "posting": {}}
	for _, spec := range weaverReleaseFlowSpecs {
		owners[spec.Name] = struct{}{}
	}
	validOracles := map[string]struct{}{
		"browser":           {},
		"api-metrics":       {},
		"existing-pipeline": {},
		"unit-only":         {},
	}
	seen := make(map[string]string)
	for section, entries := range map[string][]coverageEntry{
		"route":    ledger.Routes,
		"mutation": ledger.Mutations,
		"behavior": ledger.Behaviors,
	} {
		if len(entries) == 0 {
			t.Fatalf("coverage ledger has no %s entries", section)
		}
		for _, entry := range entries {
			key := entry.Name
			if section == "route" {
				key = entry.Path
			}
			if key == "" {
				t.Fatalf("coverage ledger %s entry has no key: %#v", section, entry)
			}
			qualified := section + ":" + key
			if previous, duplicate := seen[qualified]; duplicate {
				t.Fatalf("duplicate coverage ledger entry %s (previous owner %s)", qualified, previous)
			}
			seen[qualified] = entry.Owner
			if _, ok := owners[entry.Owner]; !ok {
				t.Fatalf("coverage ledger %s owner %q is neither a registered Weaver flow nor an existing pipeline owner", qualified, entry.Owner)
			}
			if _, ok := validOracles[entry.Oracle]; !ok {
				t.Fatalf("coverage ledger %s has invalid oracle %q", qualified, entry.Oracle)
			}
			if entry.Oracle == "unit-only" && strings.TrimSpace(entry.Rationale) == "" {
				t.Fatalf("coverage ledger %s is unit-only without a rationale", qualified)
			}
		}
	}
}

func TestWeaverComposeAllowsPrivateRSSByDefault(t *testing.T) {
	body, err := os.ReadFile(filepath.Join(weaverE2ETestRoot(t), "docker-compose.yml"))
	if err != nil {
		t.Fatalf("read docker compose file: %v", err)
	}
	const mapping = `WEAVER_RSS_ALLOW_PRIVATE_NETWORK: "${WEAVER_RSS_ALLOW_PRIVATE_NETWORK:-true}"`
	if !strings.Contains(string(body), mapping) {
		t.Fatalf("Weaver Compose RSS private-network mapping is missing default %q", mapping)
	}
}

// Torrents are available unless WEAVER_TORRENTS turns them off; the torrent
// lanes run on this Compose service, so it keeps them available unless
// E2E_WEAVER_TORRENTS says otherwise.
func TestWeaverComposeMakesTorrentsAvailable(t *testing.T) {
	body, err := os.ReadFile(filepath.Join(weaverE2ETestRoot(t), "docker-compose.yml"))
	if err != nil {
		t.Fatalf("read docker compose file: %v", err)
	}
	const mapping = `WEAVER_TORRENTS: "${E2E_WEAVER_TORRENTS:-1}"`
	if !strings.Contains(string(body), mapping) {
		t.Fatalf("Weaver Compose torrent opt-in is missing %q", mapping)
	}
}

func TestWeaverComposeDeclaresIsolatedBrowserTrust(t *testing.T) {
	body, err := os.ReadFile(filepath.Join(weaverE2ETestRoot(t), "docker-compose.yml"))
	if err != nil {
		t.Fatalf("read docker compose file: %v", err)
	}
	for _, mapping := range []string{
		`WEAVER_HTTP_BIND_ADDRESS: "0.0.0.0"`,
		`WEAVER_TRUSTED_CIDRS: "0.0.0.0/0,::/0"`,
	} {
		if !strings.Contains(string(body), mapping) {
			t.Fatalf("Weaver Compose isolated browser-trust mapping is missing %q", mapping)
		}
	}
}

func TestWeaverPlaywrightComposeServiceIsSelfContained(t *testing.T) {
	body, err := os.ReadFile(filepath.Join(weaverE2ETestRoot(t), "docker-compose.yml"))
	if err != nil {
		t.Fatalf("read docker compose file: %v", err)
	}
	var serviceLines []string
	inService := false
	for _, line := range strings.Split(string(body), "\n") {
		if line == "  weaver-playwright:" {
			inService = true
			serviceLines = append(serviceLines, line)
			continue
		}
		if inService && strings.HasPrefix(line, "  ") && len(line) > 2 && line[2] != ' ' {
			break
		}
		if inService {
			serviceLines = append(serviceLines, line)
		}
	}
	if len(serviceLines) == 0 {
		t.Fatal("weaver-playwright service is missing")
	}
	service := strings.Join(serviceLines, "\n")
	if !strings.Contains(service, "context: ./playwright-weaver") {
		t.Fatalf("weaver-playwright does not use its Weaver-owned build context:\n%s", service)
	}
	if !strings.Contains(service, "weaver-e2e-playwright:local") {
		t.Fatalf("weaver-playwright does not default to its Weaver-owned image tag:\n%s", service)
	}
	// Every path this service names is resolved against the harness directory.
	// None of them may climb above it, or a run stops being reproducible from a
	// clean checkout of this repository alone.
	if strings.Contains(service, "../") {
		t.Fatalf("weaver-playwright service reaches outside the harness directory:\n%s", service)
	}
}

func assertUniqueReleaseValue(t *testing.T, seen map[string]struct{}, value, label string) {
	t.Helper()
	if value == "" {
		t.Fatalf("%s is empty", label)
	}
	if _, duplicate := seen[value]; duplicate {
		t.Fatalf("%s %q is shared by multiple Weaver release phases", label, value)
	}
	seen[value] = struct{}{}
}

func weaverE2ETestRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve Weaver release test source path")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

func TestCanonicalContainerImageIDAcceptsBothEngineForms(t *testing.T) {
	const digest = "f4c407913e8dbce5f84672923e05df6d8ab6e5871bc9397bfda852ab4906059a"
	for _, raw := range []string{"sha256:" + digest, digest} {
		got, ok := canonicalContainerImageID(raw)
		if !ok || got != "sha256:"+digest {
			t.Fatalf("canonicalContainerImageID(%q) = %q, %v; want sha256:%s", raw, got, ok, digest)
		}
	}
	for _, raw := range []string{"", "sha256:", "sha256:" + digest[:12], digest[:12], "sha512:" + digest, "sha256:" + strings.ToUpper(digest)} {
		if got, ok := canonicalContainerImageID(raw); ok {
			t.Fatalf("canonicalContainerImageID(%q) = %q, want rejection", raw, got)
		}
	}
}

func TestWeaverReleasePlaywrightBudgetLeavesTheWindupBeforeTheKill(t *testing.T) {
	now := time.Date(2026, 9, 29, 17, 21, 2, 0, time.UTC)
	deadline := now.Add(5 * time.Minute)
	env := map[string]string{weaverReleaseFlowDeadlineEnv: deadline.Format(time.RFC3339Nano)}
	budget, ok, err := weaverReleasePlaywrightBudget(now, func(key string) string { return env[key] })
	if err != nil || !ok {
		t.Fatalf("budget: ok=%v err=%v", ok, err)
	}
	if want := 5*time.Minute - weaverReleaseFlowWindup; budget != want {
		t.Fatalf("budget = %s, want %s", budget, want)
	}

	if _, ok, err := weaverReleasePlaywrightBudget(now, func(string) string { return "" }); ok || err != nil {
		t.Fatalf("no deadline: ok=%v err=%v", ok, err)
	}
	if _, _, err := weaverReleasePlaywrightBudget(now, func(string) string { return "soon" }); err == nil {
		t.Fatal("an unparseable deadline must be an error")
	}
}

func TestWaitForReleaseHostPortsWaitsOutThePreviousStack(t *testing.T) {
	env := map[string]string{
		"E2E_NNTP_PORT":     "55830",
		"E2E_NNTP_TLS_PORT": "55831",
		"E2E_NNTP2_PORT":    "55832",
		"E2E_WEAVER_PORT":   "55836",
		"E2E_NZBGET_PORT":   "55838",
	}
	// The previous stack's forwarder still holds nntp2's port for two probes.
	stillHeld := 2
	var probed []int
	held := func(port int) error {
		probed = append(probed, port)
		if port == 55832 && stillHeld > 0 {
			stillHeld--
			return syscall.EADDRINUSE
		}
		return nil
	}
	polls := 0
	waitForReleaseHostPorts([]string{"nntp", "nntp2", "weaver"}, func(key string) string { return env[key] }, held, func() { polls++ })

	if want := []int{55830, 55831, 55832, 55832, 55832, 55836}; !slices.Equal(probed, want) {
		t.Fatalf("probed %v, want %v", probed, want)
	}
	if polls != 2 {
		t.Fatalf("polled %d times, want 2", polls)
	}
}

func TestProbeHostPortHeldSeesAListener(t *testing.T) {
	listener, err := net.Listen("tcp4", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := probeHostPortHeld(port); err == nil {
		t.Fatal("a listened port must read as held")
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	if err := probeHostPortHeld(port); err != nil {
		t.Fatalf("a released port must read as free: %v", err)
	}
}

func TestWeaverBrowserCrashIgnoresATestTimeout(t *testing.T) {
	closed := "Error: apiRequestContext.post: Target page, context or browser has been closed"
	for _, tc := range []struct {
		output string
		crash  bool
	}{
		{closed, true},
		{"Test timeout of 300000ms exceeded.\n" + closed, false},
		{"Test timeout of 300000ms exceeded.\nbrowserType.launch: Browser closed unexpectedly", true},
		{"Error: expect(received).toBe(expected)", false},
	} {
		want := playwrightTestFailed
		if tc.crash {
			want = playwrightBrowserCrashed
		}
		if got := playwrightFailureOf(errors.New(tc.output)); got != want {
			t.Errorf("playwrightFailureOf(%q) = %v, want %v", tc.output, got, want)
		}
	}
}

func TestPortCollisionRetryRemovesOnlyTheStartedServices(t *testing.T) {
	t.Setenv("E2E_PROJECT", "weaver-release-flow-a")
	rm := []string{"compose", "-p", "weaver-release-flow-a", "rm", "--force", "--stop"}
	for _, tc := range []struct {
		name     string
		services []string
		want     [][]string
	}{
		{
			name:     "a dependent goes before its namespace owner",
			services: []string{"weaver", "capture"},
			want:     [][]string{append(slices.Clone(rm), "capture"), append(slices.Clone(rm), "weaver")},
		},
		{
			name:     "no dependents gives one rm",
			services: []string{"weaver", "nntp", "nntp2"},
			want:     [][]string{append(slices.Clone(rm), "weaver", "nntp", "nntp2")},
		},
		{
			name:     "a dependent whose owner is not listed goes in the normal pass",
			services: []string{"capture", "nntp"},
			want:     [][]string{append(slices.Clone(rm), "capture", "nntp")},
		},
		{
			name:     "every listed dependent goes first",
			services: []string{"nntp", "weaver", "nyuu", "capture"},
			want: [][]string{
				append(slices.Clone(rm), "nyuu", "capture"),
				append(slices.Clone(rm), "nntp", "weaver"),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := dockerComposeRetryCleanupArgs(tc.services...)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("retry cleanup args = %q, want %q", got, tc.want)
			}
		})
	}
}

// The namespace table must name every `network_mode: "service:X"` in the
// Compose files, and nothing else.
func TestComposeNetworkNamespaceParentsMatchTheComposeFiles(t *testing.T) {
	// Tests run in the package directory, two levels below e2e.
	files, err := filepath.Glob(filepath.Join("..", "..", "docker-compose*.yml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no Compose files in the e2e directory")
	}
	found := map[string]string{}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		inServices, service := false, ""
		for _, line := range strings.Split(string(data), "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			if !strings.HasPrefix(line, " ") {
				inServices, service = trimmed == "services:", ""
				continue
			}
			if !inServices {
				continue
			}
			if strings.HasPrefix(line, "  ") && !strings.HasPrefix(line, "   ") && strings.HasSuffix(trimmed, ":") {
				service = strings.TrimSuffix(trimmed, ":")
				continue
			}
			value, ok := strings.CutPrefix(trimmed, "network_mode:")
			if !ok {
				continue
			}
			parent, ok := strings.CutPrefix(strings.Trim(strings.TrimSpace(value), `"'`), "service:")
			if !ok {
				continue
			}
			if service == "" {
				t.Fatalf("%s: network_mode %q outside a service", file, trimmed)
			}
			if previous, seen := found[service]; seen && previous != parent {
				t.Fatalf("service %s joins both %s and %s", service, previous, parent)
			}
			found[service] = parent
		}
	}
	if !reflect.DeepEqual(found, composeNetworkNamespaceParents) {
		t.Fatalf("Compose files join namespaces %v, table says %v", found, composeNetworkNamespaceParents)
	}
}
