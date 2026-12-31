// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/composeutil"
	"github.com/scryer-media/weaver/e2e/internal/containerengine"
	"github.com/scryer-media/weaver/e2e/internal/trackerrig"
)

type weaverReleaseFlowKind string

const (
	weaverReleaseFlowBrowser  weaverReleaseFlowKind = "browser"
	weaverReleaseFlowBehavior weaverReleaseFlowKind = "behavior"
	weaverReleaseFlowCommand  weaverReleaseFlowKind = "command"
)

type weaverReleaseFlowSpec struct {
	Name             string
	Kind             weaverReleaseFlowKind
	PlaywrightScript string
	Services         []string
	Datastores       []weaverDatastore
	SeedFixtures     []string
	Artifacts        []string
	Timeout          time.Duration
	Env              map[string]string
	// SpecFiles names the Playwright spec files the script runs when it is
	// not the single <PlaywrightScript>.spec.ts.
	SpecFiles []string
	// ComposeFiles are static Compose files, relative to the e2e directory,
	// layered between docker-compose.yml and the generated override.
	ComposeFiles []string
	// NetworkLayout selects the generated network override.
	NetworkLayout weaverReleaseNetworkLayout
	// DropNetRaw starts Weaver without CAP_NET_RAW.
	DropNetRaw bool
	// ServedHosts are public HTTPS names the proxy fixture answers for and
	// serves itself, under a certificate from a CA made for the run that
	// Weaver is told to trust, so the flow never reaches the real service.
	ServedHosts []string
	// Stages run the Playwright script once per stage, restarting Weaver
	// between stages.
	Stages []string
	// StageScripts runs a different npm script in the named stage instead of
	// PlaywrightScript, for stages that only need a subset of the specs.
	StageScripts map[string]string
	// ExtendedOnly keeps a flow out of "all" and "datastore-matrix"; it runs
	// only when named.
	ExtendedOnly bool
	// ClockWhileStopped stops Weaver between stages instead of restarting it,
	// and puts the instant a stage left in the clock's while-stopped file on
	// the e2e clock before Weaver starts again.
	ClockWhileStopped bool
	// NoCorpus marks a flow that reads no file of the fixture corpus: it
	// seeds nothing and makes its own payloads.
	NoCorpus bool
}

// releaseFlowsNeedCorpus reports whether any of the flows reads the fixture
// corpus. A run of flows that read none does not check or build it.
func releaseFlowsNeedCorpus(specs []weaverReleaseFlowSpec) bool {
	return slices.ContainsFunc(specs, func(spec weaverReleaseFlowSpec) bool { return !spec.NoCorpus })
}

var weaverReleaseFlowSpecs = []weaverReleaseFlowSpec{
	// The flow queue is drained in table order, so the slowest flows lead: the
	// advanced networking partitions each bring up their own proxy and tunnel
	// stacks and run longest, and starting them first keeps the tail of a run
	// short instead of leaving one of them running alone at the end.
	// Each partition's npm script selects its tests; the minutes are what one
	// takes on a loaded host.
	advancedNetworkingPartition("pool-reselection", []string{"network-pools.spec.ts"}, false, 25*time.Minute),                   // P02, ~7-11 min
	advancedNetworkingPartition("routes", []string{"network-ladders.spec.ts"}, false, 25*time.Minute),                           // F01-F08, ~6-8 min
	advancedNetworkingPartition("egress-link", []string{"network-egress.spec.ts"}, false, 20*time.Minute),                       // E07, ~7-8 min
	advancedNetworkingPartition("pools", []string{"network-pools.spec.ts"}, false, 25*time.Minute),                              // P01, P03, P05, P06, ~5-9 min
	advancedNetworkingPartition("legs", []string{"network-legs.spec.ts"}, false, 20*time.Minute),                                // ~5-7 min
	advancedNetworkingPartition("sessions", []string{"network-sessions.spec.ts", "network-rss.spec.ts"}, false, 15*time.Minute), // ~5-6 min
	advancedNetworkingPartition("egress", []string{"network-egress.spec.ts", "network-reload.spec.ts"}, true, 20*time.Minute),   // all but E07, ~4-6 min
	advancedNetworkingPartition("routes-hops", []string{"network-ladders.spec.ts"}, false, 15*time.Minute),                      // F09-F17, ~3-4 min
	advancedNetworkingPartition("pool-members", []string{"network-pools.spec.ts"}, false, 15*time.Minute),                       // P08-P14, ~3-5 min
	advancedNetworkingPartition("dns", []string{"network-dns.spec.ts"}, false, 15*time.Minute),                                  // D01-D13
	advancedNetworkingNoNetRawReleaseFlow(),
	advancedNetworkingExtendedReleaseFlow(),
	browserReleaseFlow("ui-settings-crud", 6*time.Minute),
	browserReleaseFlow("ui-security", 6*time.Minute),
	ingressReleaseFlow(),
	// Covers the execution matrix (failure, continue-after-failure, timeout,
	// artifact-condition skip) on top of the settings/profile surface, so it
	// needs more room than the single-behaviour browser flows.
	browserReleaseFlow("ui-post-processing", 14*time.Minute),
	browserReleaseFlow("ui-runtime-observability", 5*time.Minute),
	behaviorReleaseFlow("rate-limits", 7*time.Minute),
	behaviorReleaseFlow("bandwidth-and-server-quotas", 8*time.Minute),
	behaviorReleaseFlow("provider-connection-cap", 8*time.Minute),
	proxyRoutingReleaseFlow(),
	torrentsReleaseFlow(),
	uiTorrentsReleaseFlow(),
	// Each stage brings a private tracker up fresh, and the seeding goals
	// wait out real announce intervals.
	trackerReleaseFlow("tracker-unit3d", "private-tracker-unit3d", false, 150*time.Minute),
	trackerReleaseFlow("tracker-ocelot", "private-tracker-ocelot", true, 180*time.Minute),
	swarmPublicReleaseFlow(),
	swarmI2PReleaseFlow(),
	webTorrentReleaseFlow(),
	torrentUploadReleaseFlow(),
	encryptionKeyReleaseFlow(),
	behaviorReleaseFlow("duplicate-and-queue-policy", 7*time.Minute),
	behaviorReleaseFlow("queue-state-and-control", 14*time.Minute),
	{
		Name:             "ui-backup-restore-sqlite-to-sqlite",
		Kind:             weaverReleaseFlowBrowser,
		PlaywrightScript: "ui-backup-restore",
		Services:         []string{"nntp", "nntp2", "weaver"},
		Datastores:       []weaverDatastore{weaverDatastoreSQLite},
		Artifacts:        defaultWeaverReleaseArtifacts(),
		Timeout:          10 * time.Minute,
		Env: map[string]string{
			"E2E_WEAVER_BACKUP_SOURCE_DATASTORE": "sqlite",
			"E2E_WEAVER_BACKUP_TARGET_DATASTORE": "sqlite",
		},
	},
	{
		Name:             "ui-backup-restore-sqlite-to-postgres",
		Kind:             weaverReleaseFlowBrowser,
		PlaywrightScript: "ui-backup-restore",
		Services:         []string{"nntp", "nntp2", "weaver"},
		Datastores:       []weaverDatastore{weaverDatastorePostgres},
		Artifacts:        defaultWeaverReleaseArtifacts(),
		Timeout:          10 * time.Minute,
		Env: map[string]string{
			"E2E_WEAVER_BACKUP_SOURCE_DATASTORE": "sqlite",
			"E2E_WEAVER_BACKUP_TARGET_DATASTORE": "postgres",
		},
	},
	{
		Name:             "ui-backup-restore-postgres-to-sqlite",
		Kind:             weaverReleaseFlowBrowser,
		PlaywrightScript: "ui-backup-restore",
		Services:         []string{"nntp", "nntp2", "weaver"},
		Datastores:       []weaverDatastore{weaverDatastoreSQLite},
		Artifacts:        defaultWeaverReleaseArtifacts(),
		Timeout:          10 * time.Minute,
		Env: map[string]string{
			"E2E_WEAVER_BACKUP_SOURCE_DATASTORE": "postgres",
			"E2E_WEAVER_BACKUP_TARGET_DATASTORE": "sqlite",
		},
	},
	{
		Name:             "ui-backup-restore-postgres-to-postgres",
		Kind:             weaverReleaseFlowBrowser,
		PlaywrightScript: "ui-backup-restore",
		Services:         []string{"nntp", "nntp2", "weaver"},
		Datastores:       []weaverDatastore{weaverDatastorePostgres},
		Artifacts:        defaultWeaverReleaseArtifacts(),
		Timeout:          10 * time.Minute,
		Env: map[string]string{
			"E2E_WEAVER_BACKUP_SOURCE_DATASTORE": "postgres",
			"E2E_WEAVER_BACKUP_TARGET_DATASTORE": "postgres",
		},
	},
	{
		Name:       "adaptive-dispatch",
		Kind:       weaverReleaseFlowCommand,
		Services:   []string{"nntp2", "toxiproxy", "local-weaver"},
		Datastores: []weaverDatastore{weaverDatastoreSQLite},
		Artifacts:  []string{"flow.log", "status.json", "fake-nntp-counters.json"},
		Timeout:    12 * time.Minute,
	},
	speedTestReleaseFlow(),
	eventScriptsReleaseFlow(),
	postProcessingScriptsReleaseFlow(),
	schedulingReleaseFlow(),
	schedulingDSTReleaseFlow(),
	schedulingTracksReleaseFlow(),
}

func browserReleaseFlow(name string, timeout time.Duration) weaverReleaseFlowSpec {
	return weaverReleaseFlowSpec{
		Name:             name,
		Kind:             weaverReleaseFlowBrowser,
		PlaywrightScript: name,
		Services:         []string{"nntp", "nntp2", "weaver"},
		Datastores:       releaseDatastoreMatrix(),
		Artifacts:        defaultWeaverReleaseArtifacts(),
		Timeout:          timeout,
	}
}

func behaviorReleaseFlow(name string, timeout time.Duration) weaverReleaseFlowSpec {
	spec := browserReleaseFlow(name, timeout)
	spec.Kind = weaverReleaseFlowBehavior
	return spec
}

func ingressReleaseFlow() weaverReleaseFlowSpec {
	spec := browserReleaseFlow("ui-ingress-automation", 10*time.Minute)
	spec.Services = append(spec.Services, "rss-fixture")
	return spec
}

func encryptionKeyReleaseFlow() weaverReleaseFlowSpec {
	spec := behaviorReleaseFlow("encryption-key-lifecycle", 8*time.Minute)
	spec.Env = map[string]string{"E2E_WEAVER_ENCRYPTION_KEY": ""}
	spec.Artifacts = append(
		spec.Artifacts,
		"encryption-key-evidence.json",
		"encryption-key-fault-missing.log",
		"encryption-key-fault-corrupt.log",
		"encryption-key-fault-unreadable.log",
	)
	return spec
}

func defaultWeaverReleaseArtifacts() []string {
	return []string{
		"status.json",
		"flow.log",
		"docker-compose.log",
		"weaver-metrics.prom",
		"fake-nntp-counters.json",
		"html-report",
		"trace.zip",
		"screenshots",
	}
}

func releaseDatastoreMatrix() []weaverDatastore {
	return []weaverDatastore{weaverDatastoreSQLite, weaverDatastorePostgres}
}

func weaverReleaseFlowSpecFor(name string) (weaverReleaseFlowSpec, bool) {
	name = strings.ToLower(strings.TrimSpace(name))
	for _, spec := range weaverReleaseFlowSpecs {
		if spec.Name == name {
			return cloneWeaverReleaseFlowSpec(spec), true
		}
	}
	return weaverReleaseFlowSpec{}, false
}

func cloneWeaverReleaseFlowSpec(spec weaverReleaseFlowSpec) weaverReleaseFlowSpec {
	spec.Services = append([]string(nil), spec.Services...)
	spec.Datastores = append([]weaverDatastore(nil), spec.Datastores...)
	spec.SeedFixtures = append([]string(nil), spec.SeedFixtures...)
	spec.Artifacts = append([]string(nil), spec.Artifacts...)
	spec.SpecFiles = append([]string(nil), spec.SpecFiles...)
	spec.ComposeFiles = append([]string(nil), spec.ComposeFiles...)
	spec.Stages = append([]string(nil), spec.Stages...)
	if spec.StageScripts != nil {
		scripts := make(map[string]string, len(spec.StageScripts))
		for stage, script := range spec.StageScripts {
			scripts[stage] = script
		}
		spec.StageScripts = scripts
	}
	if spec.Env != nil {
		env := make(map[string]string, len(spec.Env))
		for key, value := range spec.Env {
			env[key] = value
		}
		spec.Env = env
	}
	return spec
}

type weaverReleasePhase struct {
	Flow             string   `json:"flow"`
	Kind             string   `json:"kind"`
	Datastore        string   `json:"datastore"`
	Project          string   `json:"project"`
	RootDir          string   `json:"root_dir"`
	RunDir           string   `json:"run_dir"`
	FixturesDir      string   `json:"fixtures_dir"`
	ArtifactsDir     string   `json:"artifacts_dir"`
	RuntimePortsFile string   `json:"runtime_ports_file"`
	NetworkSubnet    string   `json:"network_subnet"`
	EgressSubnets    []string `json:"egress_subnets,omitempty"`
	ComposeOverride  string   `json:"compose_override"`
	LogPath          string   `json:"log_path"`
	StatusPath       string   `json:"status_path"`
	TimeoutSeconds   int64    `json:"timeout_seconds"`
	Spec             weaverReleaseFlowSpec
	RuntimePorts     runtimePortState
}

type weaverReleasePhaseStatus struct {
	Flow         string                     `json:"flow"`
	Datastore    string                     `json:"datastore"`
	Project      string                     `json:"project"`
	Status       string                     `json:"status"`
	QueuedAt     time.Time                  `json:"queued_at"`
	QueueWaitMS  int64                      `json:"queue_wait_ms"`
	StartedAt    time.Time                  `json:"started_at"`
	FinishedAt   time.Time                  `json:"finished_at,omitempty"`
	DurationMS   int64                      `json:"duration_ms,omitempty"`
	PlaywrightMS int64                      `json:"playwright_ms,omitempty"`
	LifecycleMS  int64                      `json:"lifecycle_ms,omitempty"`
	Stages       []weaverReleaseStageTiming `json:"stages,omitempty"`
	Error        string                     `json:"error,omitempty"`
}

type weaverReleasePhaseConfiguration struct {
	Flow         string            `json:"flow"`
	Kind         string            `json:"kind"`
	Datastore    string            `json:"datastore"`
	Project      string            `json:"project"`
	Services     []string          `json:"services"`
	SeedFixtures []string          `json:"seed_fixtures"`
	Environment  map[string]string `json:"environment"`
}

type weaverReleaseManifest struct {
	Version    int                   `json:"version"`
	Mode       string                `json:"mode"`
	OwnerPID   int                   `json:"owner_pid"`
	StartedAt  time.Time             `json:"started_at"`
	FinishedAt time.Time             `json:"finished_at,omitempty"`
	Status     string                `json:"status"`
	RunDir     string                `json:"run_dir"`
	Phases     []*weaverReleasePhase `json:"phases"`
}

type weaverReleaseTimingBaselines struct {
	Version         int     `json:"version"`
	ThresholdMinute float64 `json:"threshold_minutes"`
	PassDurationsMS []int64 `json:"pass_durations_ms"`
}

type weaverReleasePhaseResult struct {
	Phase    *weaverReleasePhase
	Duration time.Duration
	Err      error
	Timing   weaverReleaseFlowTiming
}

const (
	defaultWeaverReleaseGateJobs = 8
	maxWeaverReleaseGateJobs     = 16
)

func cmdWeaverReleaseGate(args []string) {
	mode := "all"
	if len(args) > 0 && strings.TrimSpace(args[0]) != "" {
		mode = strings.ToLower(strings.TrimSpace(args[0]))
	}
	if err := runWeaverReleaseGate(context.Background(), mode); err != nil {
		log.Fatal(err)
	}
}

func runWeaverReleaseGate(parent context.Context, mode string) error {
	specs, err := resolveWeaverReleaseGateSpecs(mode)
	if err != nil {
		return err
	}
	if releaseFlowsNeedCorpus(specs) {
		emitProgressEvent(progressEvent{Kind: "phase_note", Detail: "checking corpus"})
		ensureFixtureProfiles("release-gate")
	}
	runDir, err := newWeaverReleaseGateRunDir()
	if err != nil {
		return err
	}
	recordFullRunLockTempRoot(runDir)
	phases, err := newWeaverReleasePhases(runDir, specs)
	if err != nil {
		return err
	}
	if err := assignWeaverReleaseNetworkSubnets(parent, phases); err != nil {
		return err
	}
	manifest := &weaverReleaseManifest{
		Version:   1,
		Mode:      mode,
		OwnerPID:  os.Getpid(),
		StartedAt: time.Now().UTC(),
		Status:    "running",
		RunDir:    runDir,
		Phases:    phases,
	}
	manifestPath := filepath.Join(runDir, "release-gate.json")
	if err := writeWeaverReleaseJSON(manifestPath, manifest); err != nil {
		return err
	}
	if err := writeWeaverReleaseLatestPointer(runDir); err != nil {
		return err
	}
	emitProgressEvent(progressEvent{Kind: "phase_note", Detail: "checking images"})
	if err := ensureLocalWeaverNNTPImage(); err != nil {
		manifest.FinishedAt = time.Now().UTC()
		manifest.Status = "failed"
		_ = writeWeaverReleaseJSON(manifestPath, manifest)
		return fmt.Errorf("prepare NNTP fixture image before release fanout: %w", err)
	}
	if err := runWeaverPlaywrightAudit(); err != nil {
		manifest.FinishedAt = time.Now().UTC()
		manifest.Status = "failed"
		_ = writeWeaverReleaseJSON(manifestPath, manifest)
		return fmt.Errorf("validate Weaver Playwright project before release fanout: %w", err)
	}
	if slices.ContainsFunc(specs, func(spec weaverReleaseFlowSpec) bool {
		return spec.Kind != weaverReleaseFlowCommand || slices.Contains(spec.Services, "weaver")
	}) {
		if err := ensureLocalWeaverImage(); err != nil {
			manifest.FinishedAt = time.Now().UTC()
			manifest.Status = "failed"
			_ = writeWeaverReleaseJSON(manifestPath, manifest)
			return fmt.Errorf("prepare Weaver image before release fanout: %w", err)
		}
		if err := ensureLocalWeaverPlaywrightImage(); err != nil {
			manifest.FinishedAt = time.Now().UTC()
			manifest.Status = "failed"
			_ = writeWeaverReleaseJSON(manifestPath, manifest)
			return fmt.Errorf("prepare Weaver Playwright image before release fanout: %w", err)
		}
		if err := ensureAdvancedNetworkingImages(specs); err != nil {
			manifest.FinishedAt = time.Now().UTC()
			manifest.Status = "failed"
			_ = writeWeaverReleaseJSON(manifestPath, manifest)
			return fmt.Errorf("prepare networking fixture images before release fanout: %w", err)
		}
		if slices.ContainsFunc(specs, func(spec weaverReleaseFlowSpec) bool { return isTorrentFlow(spec.Name) || isSwarmFlow(spec.Name) }) {
			if err := ensureTorrentPeerImage(); err != nil {
				manifest.FinishedAt = time.Now().UTC()
				manifest.Status = "failed"
				_ = writeWeaverReleaseJSON(manifestPath, manifest)
				return fmt.Errorf("prepare torrent peer image before release fanout: %w", err)
			}
		}
	}

	ctx, stop := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()

	durationsPath := weaverReleaseGateDurationsPath()
	durations := readWeaverReleaseGateDurations(durationsPath)
	pools := weaverReleaseGatePools(phases, durations)
	jobs := weaverReleasePoolWorkers(pools)
	known := 0
	for _, phase := range phases {
		if _, ok := durations[weaverReleaseFlowKey(phase)]; ok {
			known++
		}
	}
	poolsNote := weaverReleasePoolsNote(pools, known)
	log.Printf("release gate pools: %s", poolsNote)
	emitProgressEvent(progressEvent{Kind: "phase_note", Detail: poolsNote})
	fanoutStarted := time.Now()
	results := runWeaverReleasePhases(ctx, pools)
	fanoutWall := time.Since(fanoutStarted)
	if err := recordWeaverReleaseGateDurations(durationsPath, durations, results); err != nil {
		log.Printf("warning: record release flow durations: %v", err)
	}
	manifest.FinishedAt = time.Now().UTC()
	manifest.Status = "passed"
	var failures []error
	for _, result := range results {
		if result.Err != nil {
			manifest.Status = "failed"
			failures = append(failures, fmt.Errorf("%s/%s: %w", result.Phase.Flow, result.Phase.Datastore, result.Err))
		}
	}
	if ctx.Err() != nil {
		manifest.Status = "canceled"
		failures = append(failures, ctx.Err())
	}
	if manifest.Status == "passed" && (mode == "all" || mode == "datastore-matrix") {
		duration := manifest.FinishedAt.Sub(manifest.StartedAt)
		if err := recordWeaverReleaseTimingBaseline(duration); err != nil {
			manifest.Status = "failed"
			failures = append(failures, err)
		}
	}
	if err := writeWeaverReleaseJSON(manifestPath, manifest); err != nil {
		failures = append(failures, err)
	}
	printWeaverReleaseSummary(results, runDir, jobs, fanoutWall)
	fmt.Printf("Pools: %s\n", poolsNote)
	return errors.Join(failures...)
}

func recordWeaverReleaseTimingBaseline(duration time.Duration) error {
	threshold := 45 * time.Minute
	if value := strings.TrimSpace(os.Getenv("E2E_WEAVER_RELEASE_GATE_MAX_MINUTES")); value != "" {
		minutes, err := strconv.ParseFloat(value, 64)
		if err != nil || minutes <= 0 {
			return fmt.Errorf("invalid E2E_WEAVER_RELEASE_GATE_MAX_MINUTES=%q", value)
		}
		threshold = time.Duration(minutes * float64(time.Minute))
	}
	path := filepath.Join(weaverReleaseGateRoot(), "timing-baselines.json")
	baselines := weaverReleaseTimingBaselines{
		Version:         1,
		ThresholdMinute: threshold.Minutes(),
	}
	if body, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(body, &baselines); err != nil {
			return fmt.Errorf("decode Weaver release timing baselines: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	enforce := len(baselines.PassDurationsMS) >= 3
	baselines.Version = 1
	baselines.ThresholdMinute = threshold.Minutes()
	baselines.PassDurationsMS = append(baselines.PassDurationsMS, duration.Milliseconds())
	if len(baselines.PassDurationsMS) > 10 {
		baselines.PassDurationsMS = baselines.PassDurationsMS[len(baselines.PassDurationsMS)-10:]
	}
	if err := writeWeaverReleaseJSON(path, baselines); err != nil {
		return err
	}
	if enforce && duration > threshold {
		return fmt.Errorf(
			"Weaver product release gate took %s, exceeding the enforced %s threshold after three stable baselines",
			duration.Round(time.Second),
			threshold,
		)
	}
	return nil
}

func assignWeaverReleaseNetworkSubnets(
	ctx context.Context,
	phases []*weaverReleasePhase,
) error {
	used, err := composeutil.ListNetworkSubnets(ctx, e2eDir())
	if err != nil {
		return fmt.Errorf("inspect Docker networks for Weaver release gate: %w", err)
	}
	// Weaver refuses to fetch an NZB URL from a private address, so a phase
	// whose fixture serves NZB URLs gets a subnet from the benchmarking range
	// (198.18.0.0/15), which is neither private nor publicly routed.
	count, fetchableCount := 0, 0
	for _, phase := range phases {
		if phase.Spec.NetworkLayout.servesNzbUrls() {
			fetchableCount++
			continue
		}
		count += 1 + phase.Spec.NetworkLayout.egressNetworks()
	}
	fetchable, err := composeutil.SelectNonOverlappingSubnets(
		fetchableCount,
		weaverReleaseFetchableNetworkCandidates(phases),
		used,
	)
	if err != nil {
		return err
	}
	subnets, err := composeutil.SelectNonOverlappingSubnets(
		count,
		weaverReleaseNetworkCandidates(phases),
		append(append([]string(nil), used...), fetchable...),
	)
	if err != nil {
		return err
	}
	next, nextFetchable := 0, 0
	for _, phase := range phases {
		if phase.Spec.NetworkLayout.servesNzbUrls() {
			phase.NetworkSubnet = fetchable[nextFetchable]
			nextFetchable++
		} else {
			phase.NetworkSubnet = subnets[next]
			next++
		}
		extra := phase.Spec.NetworkLayout.egressNetworks()
		phase.EgressSubnets = append([]string(nil), subnets[next:next+extra]...)
		next += extra
		phase.ComposeOverride = filepath.Join(phase.RootDir, "network.compose.override.yml")
		if err := composeutil.WriteNetworkOverride(phase.ComposeOverride, phase.NetworkSubnet); err != nil {
			return err
		}
		if phase.Spec.NetworkLayout != weaverNetworkLayoutDefault {
			if err := writeAdvancedNetworkOverride(phase); err != nil {
				return err
			}
			continue
		}
		if phase.Flow == "proxy-routing" {
			if err := writeProxyRoutingNetwork(phase); err != nil {
				return err
			}
		}
		if isTorrentFlow(phase.Flow) {
			if err := writeTorrentLaneNetwork(phase); err != nil {
				return err
			}
		}
		if usesTrackerRig(phase.Flow) {
			if err := writeTrackerFlowOverride(phase); err != nil {
				return err
			}
		}
		if phase.Flow == webTorrentFlow {
			if err := prepareWebTorrentFlow(phase); err != nil {
				return err
			}
		}
		if isSwarmFlow(phase.Flow) {
			if err := swarmFlowImagesHeld(phase.Flow); err != nil {
				return err
			}
			if err := writeSwarmFlowOverride(phase); err != nil {
				return err
			}
		}
	}
	return nil
}

// weaverReleaseFetchableNetworkCandidates are /24s in 198.18.0.0/15, the
// range reserved for network benchmarking. Weaver's URL fetch policy blocks
// private, loopback and link-local destinations, not this range, so a fixture
// on it can serve NZB URLs the way a public site would.
func weaverReleaseFetchableNetworkCandidates(phases []*weaverReleasePhase) []string {
	hasher := fnv.New32a()
	for _, phase := range phases {
		_, _ = hasher.Write([]byte(phase.Project))
	}
	start := int(hasher.Sum32() % 512)
	candidates := make([]string, 0, 512)
	for offset := range 512 {
		index := (start + offset) % 512
		candidates = append(candidates, fmt.Sprintf("198.%d.%d.0/24", 18+index/256, index%256))
	}
	return candidates
}

// weaverReleaseNetworkOctetsEnv names the second octets of 10.x.y.0/24 a
// release gate takes its subnets from, comma separated: a full run gives
// each release gate phase its own, since each picks its subnets before it
// makes them.
const weaverReleaseNetworkOctetsEnv = "E2E_WEAVER_RELEASE_NETWORK_OCTETS"

func weaverReleaseNetworkOctets() []int {
	var octets []int
	for _, field := range strings.Split(os.Getenv(weaverReleaseNetworkOctetsEnv), ",") {
		if octet, err := strconv.Atoi(strings.TrimSpace(field)); err == nil && octet >= 0 && octet <= 255 {
			octets = append(octets, octet)
		}
	}
	if len(octets) == 0 {
		return []int{250, 249, 248, 247}
	}
	return octets
}

func weaverReleaseNetworkCandidates(phases []*weaverReleasePhase) []string {
	hasher := fnv.New32a()
	for _, phase := range phases {
		_, _ = hasher.Write([]byte(phase.Project))
	}
	start := int(hasher.Sum32() % 256)
	secondOctets := weaverReleaseNetworkOctets()
	candidates := make([]string, 0, len(secondOctets)*256)
	for _, second := range secondOctets {
		for offset := range 256 {
			third := (start + offset) % 256
			candidates = append(candidates, fmt.Sprintf("10.%d.%d.0/24", second, third))
		}
	}
	return candidates
}

// weaverReleaseDefaultSpecs is the default set, extended flows left out,
// without the flows in skip.
func weaverReleaseDefaultSpecs(skip []string) []weaverReleaseFlowSpec {
	out := make([]weaverReleaseFlowSpec, 0, len(weaverReleaseFlowSpecs))
	for _, spec := range weaverReleaseFlowSpecs {
		if spec.ExtendedOnly || slices.Contains(skip, spec.Name) {
			continue
		}
		out = append(out, cloneWeaverReleaseFlowSpec(spec))
	}
	return out
}

func resolveWeaverReleaseGateSpecs(mode string) ([]weaverReleaseFlowSpec, error) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	switch mode {
	case "advanced-networking":
		var out []weaverReleaseFlowSpec
		for _, name := range advancedNetworkingPartitionNames {
			spec, ok := weaverReleaseFlowSpecFor("advanced-networking-" + name)
			if !ok {
				return nil, fmt.Errorf("missing advanced networking partition %q", name)
			}
			out = append(out, spec)
		}
		return out, nil
	case "", "all", "datastore-matrix":
		return weaverReleaseDefaultSpecs(nil), nil
	}
	// all-except=a,b: the default set without the flows named.
	if names, ok := strings.CutPrefix(mode, "all-except="); ok {
		skip := strings.Split(names, ",")
		for _, name := range skip {
			if _, ok := weaverReleaseFlowSpecFor(name); !ok {
				return nil, fmt.Errorf("unknown Weaver release-gate flow %q", name)
			}
		}
		return weaverReleaseDefaultSpecs(skip), nil
	}
	spec, ok := weaverReleaseFlowSpecFor(mode)
	if !ok {
		return nil, fmt.Errorf("unknown Weaver release-gate flow %q", mode)
	}
	return []weaverReleaseFlowSpec{spec}, nil
}

func newWeaverReleasePhases(runDir string, specs []weaverReleaseFlowSpec) ([]*weaverReleasePhase, error) {
	var phases []*weaverReleasePhase
	for _, spec := range specs {
		for _, datastore := range spec.Datastores {
			slug := sanitizeProjectName(spec.Name + "-" + string(datastore))
			rootDir := filepath.Join(runDir, slug)
			phase := &weaverReleasePhase{
				Flow:             spec.Name,
				Kind:             string(spec.Kind),
				Datastore:        string(datastore),
				Project:          sanitizeProjectName(fmt.Sprintf("weaver-e2e-%d-%s", time.Now().UnixNano(), slug)),
				RootDir:          rootDir,
				RunDir:           filepath.Join(rootDir, "run"),
				FixturesDir:      filepath.Join(rootDir, "fixtures"),
				ArtifactsDir:     filepath.Join(rootDir, "artifacts"),
				RuntimePortsFile: filepath.Join(rootDir, "runtime-ports.json"),
				LogPath:          filepath.Join(rootDir, "flow.log"),
				StatusPath:       filepath.Join(rootDir, "status.json"),
				TimeoutSeconds:   int64(spec.Timeout / time.Second),
				Spec:             cloneWeaverReleaseFlowSpec(spec),
			}
			usesPostgres := datastore == weaverDatastorePostgres ||
				spec.Env["E2E_WEAVER_BACKUP_SOURCE_DATASTORE"] == string(weaverDatastorePostgres)
			if usesPostgres && !slices.Contains(phase.Spec.Services, "weaver-postgres") {
				phase.Spec.Services = append(phase.Spec.Services, "weaver-postgres")
			}
			for _, dir := range []string{phase.RunDir, phase.FixturesDir, phase.ArtifactsDir} {
				if err := os.MkdirAll(dir, 0o755); err != nil {
					return nil, fmt.Errorf("create release-gate directory %s: %w", dir, err)
				}
			}
			phases = append(phases, phase)
		}
	}
	states, err := allocateRuntimePortStates(len(phases))
	if err != nil {
		return nil, err
	}
	for index, phase := range phases {
		phase.RuntimePorts = states[index]
		if err := saveRuntimePortState(phase.RuntimePortsFile, states[index]); err != nil {
			return nil, err
		}
	}
	return phases, nil
}

func weaverReleaseGateJobs(flowCount int) int {
	requested := defaultWeaverReleaseGateJobs
	if value := strings.TrimSpace(os.Getenv("E2E_WEAVER_RELEASE_GATE_JOBS")); value != "" {
		if parsed, err := strconv.Atoi(value); err == nil {
			requested = parsed
		}
	}
	if requested < 1 {
		requested = 1
	}
	if requested > maxWeaverReleaseGateJobs {
		requested = maxWeaverReleaseGateJobs
	}
	if requested > flowCount {
		requested = flowCount
	}
	return requested
}

func runWeaverReleasePhases(ctx context.Context, pools []weaverReleasePool) []weaverReleasePhaseResult {
	var phases []*weaverReleasePhase
	for _, pool := range pools {
		phases = append(phases, pool.Phases...)
	}
	results := make(chan weaverReleasePhaseResult, len(phases))
	// Announce the flow set up front so the parent dashboard can draw one bar
	// per flow before any of them start, instead of discovering them as they
	// finish.
	emitProgressEvent(progressEvent{Kind: "phase_total", Total: len(phases), Detail: "release flows"})
	for _, phase := range phases {
		emitProgressEvent(progressEvent{
			Kind:   "flow_pending",
			Name:   weaverReleaseFlowKey(phase),
			Detail: "queued",
		})
	}
	// Every flow joins the queue now; the time until a worker takes it is
	// its queue wait.
	queuedAt := time.Now()
	var completed, running atomic.Int64
	noteQueue := func() {
		done := int(completed.Load())
		active := int(running.Load())
		emitProgressEvent(progressEvent{
			Kind:   "phase_note",
			Detail: weaverReleaseQueueNote(len(phases)-done-active, active, done),
		})
	}
	var workers sync.WaitGroup
	for _, pool := range pools {
		queue := make(chan *weaverReleasePhase)
		go func() {
			defer close(queue)
			for _, phase := range pool.Phases {
				select {
				case queue <- phase:
				case <-ctx.Done():
					return
				}
			}
		}()
		for range max(pool.Jobs, 1) {
			workers.Add(1)
			go func() {
				defer workers.Done()
				for phase := range queue {
					key := weaverReleaseFlowKey(phase)
					running.Add(1)
					emitProgressEvent(progressEvent{Kind: "flow_start", Name: key})
					noteQueue()
					result := runWeaverReleasePhase(ctx, phase, queuedAt)
					status := "pass"
					if result.Err != nil {
						status = "fail"
					}
					running.Add(-1)
					emitProgressEvent(progressEvent{
						Kind:   "flow_done",
						Status: status,
						Name:   key,
						Detail: fmt.Sprintf("%s (queued %s)",
							result.Duration.Round(time.Second), result.Timing.QueueWait.Round(time.Second)),
					})
					emitProgressEvent(progressEvent{
						Kind:    "phase_progress",
						Current: int(completed.Add(1)),
						Total:   len(phases),
						Detail:  key,
					})
					noteQueue()
					results <- result
				}
			}()
		}
	}
	workers.Wait()
	close(results)
	out := make([]weaverReleasePhaseResult, 0, len(phases))
	for result := range results {
		out = append(out, result)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Phase.Flow == out[j].Phase.Flow {
			return out[i].Phase.Datastore < out[j].Phase.Datastore
		}
		return out[i].Phase.Flow < out[j].Phase.Flow
	})
	return out
}

// weaverReleaseFlowKey names a flow/datastore pair for the progress stream and
// the dashboard bar it drives. It matches the release summary's column order so
// a bar and its summary line are recognisably the same run.
func weaverReleaseFlowKey(phase *weaverReleasePhase) string {
	datastore := strings.TrimSpace(string(phase.Datastore))
	if datastore == "" {
		return phase.Flow
	}
	return phase.Flow + "/" + datastore
}

func runWeaverReleasePhase(parent context.Context, phase *weaverReleasePhase, queuedAt time.Time) weaverReleasePhaseResult {
	started := time.Now()
	queueWait := started.Sub(queuedAt)
	status := weaverReleasePhaseStatus{
		Flow:        phase.Flow,
		Datastore:   phase.Datastore,
		Project:     phase.Project,
		Status:      "running",
		QueuedAt:    queuedAt.UTC(),
		QueueWaitMS: queueWait.Milliseconds(),
		StartedAt:   started.UTC(),
	}
	_ = writeWeaverReleaseJSON(phase.StatusPath, status)
	_ = writeWeaverReleaseJSON(filepath.Join(phase.ArtifactsDir, "status.json"), status)
	_ = writeWeaverReleaseJSON(
		filepath.Join(phase.ArtifactsDir, "configuration.json"),
		weaverReleasePhaseConfiguration{
			Flow:         phase.Flow,
			Kind:         phase.Kind,
			Datastore:    phase.Datastore,
			Project:      phase.Project,
			Services:     append([]string(nil), phase.Spec.Services...),
			SeedFixtures: append([]string(nil), phase.Spec.SeedFixtures...),
			Environment:  redactWeaverReleaseEnv(phase.env()),
		},
	)

	timeout := phase.Spec.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	exe, err := os.Executable()
	if err == nil {
		logFile, createErr := os.Create(phase.LogPath)
		if createErr != nil {
			err = createErr
		} else {
			cmd := exec.CommandContext(ctx, exe, "release-flow", phase.Flow, phase.Datastore)
			cmd.Dir = e2eDir()
			env := phase.env()
			if deadline, ok := ctx.Deadline(); ok {
				env[weaverReleaseFlowDeadlineEnv] = deadline.UTC().Format(time.RFC3339Nano)
			}
			cmd.Env = mergeChildEnv(os.Environ(), env)
			passFullRunLock(cmd)
			cmd.Stdout = io.MultiWriter(logFile, os.Stdout)
			cmd.Stderr = io.MultiWriter(logFile, os.Stderr)
			_, _ = fmt.Fprintf(logFile, "flow queued at %s, started at %s after %s in the queue\n",
				queuedAt.UTC().Format(time.RFC3339), started.UTC().Format(time.RFC3339), queueWait.Round(time.Second))
			err = runWeaverReleaseCommand(cmd)
			_ = logFile.Close()
		}
	}
	flowEnded := time.Now()
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		err = fmt.Errorf("flow exceeded %s", timeout)
	}
	if exe != "" {
		finalizeStarted := time.Now()
		finalizeCtx, finalizeCancel := context.WithTimeout(context.Background(), time.Minute)
		finalizeCmd := exec.CommandContext(finalizeCtx, exe, "release-finalize")
		finalizeCmd.Dir = e2eDir()
		finalizeCmd.Env = mergeChildEnv(os.Environ(), phase.env())
		passFullRunLock(finalizeCmd)
		finalizeCmd.Stdout = os.Stdout
		finalizeCmd.Stderr = os.Stderr
		finalizeErr := runWeaverReleaseCommand(finalizeCmd)
		finalizeCancel()
		if errors.Is(finalizeCtx.Err(), context.DeadlineExceeded) {
			finalizeErr = fmt.Errorf("release-flow finalizer exceeded one minute")
		}
		recordWeaverReleaseStage(phase.ArtifactsDir, weaverReleaseStageTiming{
			Stage:      "finalize",
			Kind:       weaverReleaseStageLifecycle,
			StartedAt:  finalizeStarted.UTC(),
			DurationMS: time.Since(finalizeStarted).Milliseconds(),
			Error:      errorText(finalizeErr),
		}, phase.LogPath)
		err = errors.Join(err, finalizeErr)
	}
	duration := time.Since(started)
	stages, stagesErr := readWeaverReleaseStageTimings(phase.ArtifactsDir)
	if stagesErr != nil {
		log.Printf("warning: read stage timings for %s: %v", weaverReleaseFlowKey(phase), stagesErr)
	}
	stages = closeWeaverReleaseStages(stages, flowEnded, err)
	playwright, lifecycle := splitWeaverReleaseFlowTime(duration, stages)
	status.FinishedAt = time.Now().UTC()
	status.DurationMS = duration.Milliseconds()
	status.PlaywrightMS = playwright.Milliseconds()
	status.LifecycleMS = lifecycle.Milliseconds()
	status.Stages = stages
	status.Status = "passed"
	if err != nil {
		status.Status = "failed"
		status.Error = err.Error()
	}
	_ = writeWeaverReleaseJSON(phase.StatusPath, status)
	_ = writeWeaverReleaseJSON(filepath.Join(phase.ArtifactsDir, "status.json"), status)
	_ = writeWeaverReleaseArtifactIndex(phase)
	return weaverReleasePhaseResult{
		Phase:    phase,
		Duration: duration,
		Err:      err,
		Timing: weaverReleaseFlowTiming{
			Key:          weaverReleaseFlowKey(phase),
			QueueWait:    queueWait,
			Duration:     duration,
			Playwright:   playwright,
			Lifecycle:    lifecycle,
			StageDetails: stages,
		},
	}
}

func redactWeaverReleaseEnv(env map[string]string) map[string]string {
	redacted := make(map[string]string, len(env))
	for key, value := range env {
		upper := strings.ToUpper(key)
		if strings.Contains(upper, "PASSWORD") ||
			strings.Contains(upper, "SECRET") ||
			strings.Contains(upper, "TOKEN") ||
			strings.Contains(upper, "API_KEY") ||
			strings.Contains(upper, "DATABASE_URL") ||
			strings.Contains(upper, "ENCRYPTION_KEY") {
			redacted[key] = "[REDACTED]"
			continue
		}
		redacted[key] = value
	}
	return redacted
}

func writeWeaverReleaseArtifactIndex(phase *weaverReleasePhase) error {
	entries := []string{"flow.log", "status.json"}
	err := filepath.WalkDir(phase.ArtifactsDir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || path == filepath.Join(phase.ArtifactsDir, "artifact-index.json") {
			return nil
		}
		relative, err := filepath.Rel(phase.RootDir, path)
		if err != nil {
			return err
		}
		entries = append(entries, filepath.ToSlash(relative))
		return nil
	})
	if err != nil {
		return err
	}
	sort.Strings(entries)
	return writeWeaverReleaseJSON(filepath.Join(phase.ArtifactsDir, "artifact-index.json"), map[string]any{
		"version": 1,
		"flow":    phase.Flow,
		"files":   entries,
	})
}

func (phase *weaverReleasePhase) env() map[string]string {
	env := map[string]string{
		"E2E_DIR":                                   e2eDir(),
		"E2E_PROJECT":                               phase.Project,
		"E2E_RUN_DIR":                               phase.RunDir,
		"FIXTURES_DIR":                              phase.FixturesDir,
		"E2E_RUNTIME_PORTS_FILE":                    phase.RuntimePortsFile,
		"E2E_WEAVER_DATASTORE":                      phase.Datastore,
		"E2E_WEAVER_PLAYWRIGHT_ARTIFACTS_DIR":       phase.ArtifactsDir,
		"E2E_WEAVER_PLAYWRIGHT_BASE_URL":            "http://weaver:9090",
		"E2E_WEAVER_POSTGRES_DB":                    "weaver",
		"E2E_WEAVER_POSTGRES_USER":                  "weaver",
		"E2E_WEAVER_POSTGRES_PASSWORD":              "weaver-pass",
		"E2E_WEAVER_DATABASE_URL":                   "",
		"E2E_WEAVER_MODE":                           "1",
		"E2E_WEAVER_CLOCK_FILE":                     "/e2e-clock/now",
		weaverE2EClockInitialEnv:                    weaverE2EClockStart,
		"E2E_WEAVER_NETWORK_TIME_SCALE":             "1",
		"E2E_WEAVER_BACKUP_SOURCE_DATASTORE":        phase.Spec.Env["E2E_WEAVER_BACKUP_SOURCE_DATASTORE"],
		"E2E_WEAVER_BACKUP_TARGET_DATASTORE":        phase.Spec.Env["E2E_WEAVER_BACKUP_TARGET_DATASTORE"],
		"E2E_WEAVER_RELEASE_FLOW":                   phase.Flow,
		"E2E_WEAVER_RELEASE_FLOW_DATASTORE":         phase.Datastore,
		"E2E_WEAVER_RELEASE_FLOW_ARTIFACTS_DIR":     phase.ArtifactsDir,
		"E2E_WEAVER_RELEASE_FLOW_RUNTIME_PORT_FILE": phase.RuntimePortsFile,
	}
	if phase.ComposeOverride != "" {
		files := []string{filepath.Join(e2eDir(), "docker-compose.yml")}
		for _, file := range phase.Spec.ComposeFiles {
			files = append(files, filepath.Join(e2eDir(), file))
		}
		env["COMPOSE_FILE"] = composeutil.ComposeFileValue(append(files, phase.ComposeOverride)...)
		// The WebTorrent override also names its bridge and Weaver's
		// bootstrap hosts, which a move would rewrite away.
		if phase.Spec.NetworkLayout == weaverNetworkLayoutDefault && phase.Flow != "proxy-routing" && phase.Flow != webTorrentFlow {
			// The override is the subnet alone, so stack-up may move it.
			env[stackNetworkOverrideEnv] = phase.ComposeOverride
		}
	}
	if len(phase.Spec.ComposeFiles) > 0 {
		env["E2E_RUST_TOOLCHAIN"] = weaverPinnedRustToolchain(weaverRepoPath())
	}
	if usesTrackerRig(phase.Flow) {
		// The rig's compose file requires its run directory for every
		// command; each rig stage sets its own below this one.
		env["PTR_RUN_DIR"] = filepath.Join(phase.RunDir, "ptr")
	}
	if isSwarmFlow(phase.Flow) {
		// The swarm's compose file requires its run directory for every
		// command.
		env[swarmRunDirEnv] = swarmFlowRunDir(phase.RunDir)
	}
	if phase.Datastore == string(weaverDatastorePostgres) {
		env["E2E_WEAVER_DATABASE_URL"] = "postgres://weaver:weaver-pass@weaver-postgres:5432/weaver?sslmode=require"
	}
	for key, value := range phase.Spec.Env {
		env[key] = value
	}
	for key, value := range runtimePortEnvValues(phase.RuntimePorts) {
		env[key] = value
	}
	return env
}

func cmdWeaverReleaseFlow(args []string) {
	if len(args) != 2 {
		log.Fatalf("usage: %s release-flow <flow> <sqlite|postgres>", cliProgramName)
	}
	spec, ok := weaverReleaseFlowSpecFor(args[0])
	if !ok {
		log.Fatalf("unknown Weaver release flow %q", args[0])
	}
	datastore, err := parseWeaverDatastore(args[1])
	if err != nil {
		log.Fatal(err)
	}
	if err := ensureLocalWeaverNNTPImage(); err != nil {
		log.Fatalf("prepare NNTP fixture image: %v", err)
	}
	if err := runWeaverReleaseFlow(context.Background(), spec, datastore); err != nil {
		log.Fatal(err)
	}
}

const weaverReleaseDiagnosticsMarker = "diagnostics-capture.json"

// weaverReleaseFinalizeEvidenceBudget is the part of the finalizer's minute
// that evidence capture may use before the project is removed regardless.
const weaverReleaseFinalizeEvidenceBudget = 30 * time.Second

func cmdWeaverReleaseFinalize(args []string) {
	if len(args) != 0 {
		log.Fatalf("usage: %s release-finalize", cliProgramName)
	}
	if artifactsDir := strings.TrimSpace(os.Getenv("E2E_WEAVER_PLAYWRIGHT_ARTIFACTS_DIR")); artifactsDir != "" {
		artifactsDir = absolutePath(artifactsDir)
		if _, err := os.Stat(filepath.Join(artifactsDir, weaverReleaseDiagnosticsMarker)); err != nil {
			// The parent kills the finalizer at one minute. Evidence from a
			// stack whose ports do not answer can take longer than that
			// (each NNTP counter read retries), so it gets part of the
			// minute and the project's removal keeps the rest.
			captured := make(chan error, 1)
			go func() { captured <- captureWeaverReleaseDiagnostics(artifactsDir) }()
			select {
			case err := <-captured:
				if err != nil {
					log.Printf("warning: capture parent release-flow evidence: %v", err)
				}
			case <-time.After(weaverReleaseFinalizeEvidenceBudget):
				log.Printf("warning: parent release-flow evidence still incomplete after %s; removing the project", weaverReleaseFinalizeEvidenceBudget)
			}
		}
	}
	killWeaver()
	if !envBool("E2E_KEEP_STACKS", false) {
		if err := cleanupExactWeaverReleaseProject(); err != nil {
			log.Fatalf("finalize exact Weaver release-flow project: %v", err)
		}
	}
}

func cleanupExactWeaverReleaseProject() error {
	project := strings.TrimSpace(os.Getenv("E2E_PROJECT"))
	if project == "" {
		return errors.New("E2E_PROJECT is required for exact Weaver release cleanup")
	}

	// A tracker rig sidecar shares a service's namespace; compose does not
	// know it, so it goes first or that service cannot be removed.
	sidecarErr := removeTrackerRigSidecars(project)
	firstDownErr := dockerComposeDown()
	containerErr := removeExactWeaverReleaseProjectContainers(project)
	finalDownErr := dockerComposeDown()
	if sidecarErr != nil || containerErr != nil || finalDownErr != nil {
		return errors.Join(sidecarErr, firstDownErr, containerErr, finalDownErr)
	}
	if firstDownErr != nil {
		log.Printf("initial exact project teardown needed a one-off-container cleanup retry: %v", firstDownErr)
	}
	return nil
}

// removeTrackerRigSidecars removes the containers a tracker rig started
// outside compose for project. A killed flow leaves them; nothing else
// removes them.
func removeTrackerRigSidecars(project string) error {
	listCmd := containerengine.Command(append([]string{"ps", "-aq"}, trackerrig.SidecarFilters(project)...)...)
	listCmd.Dir = e2eDir()
	output, err := listCmd.Output()
	if err != nil {
		return fmt.Errorf("list tracker rig sidecars for %s: %w", project, err)
	}
	ids := strings.Fields(string(output))
	if len(ids) == 0 {
		return nil
	}
	removeCmd := containerengine.Command(append([]string{"rm", "-f", "-v"}, ids...)...)
	removeCmd.Dir = e2eDir()
	if output, err := removeCmd.CombinedOutput(); err != nil {
		return fmt.Errorf("remove tracker rig sidecars for %s: %w\n%s", project, err, strings.TrimSpace(string(output)))
	}
	return nil
}

func removeExactWeaverReleaseProjectContainers(project string) error {
	listArgs := []string{
		"ps",
		"-aq",
		"--filter",
		"label=com.docker.compose.project=" + project,
	}
	listCmd := containerengine.Command(listArgs...)
	listCmd.Dir = e2eDir()
	output, err := listCmd.Output()
	if err != nil {
		return fmt.Errorf("list exact project containers for %s: %w", project, err)
	}
	containerIDs := strings.Fields(string(output))
	if len(containerIDs) == 0 {
		return nil
	}

	// The engine refuses to remove a container while another still joins
	// its network namespace, so those that join one go in a pass first.
	inspectCmd := containerengine.Command(append([]string{
		"inspect", "--format", `{{.Id}} {{index .Config.Labels "com.docker.compose.service"}}`,
	}, containerIDs...)...)
	inspectCmd.Dir = e2eDir()
	inspected, err := inspectCmd.Output()
	if err != nil {
		return fmt.Errorf("inspect exact project containers for %s: %w", project, err)
	}
	for _, pass := range exactProjectRemovalPasses(string(inspected)) {
		removeCmd := containerengine.Command(append([]string{"rm", "-f"}, pass...)...)
		removeCmd.Dir = e2eDir()
		if output, err := removeCmd.CombinedOutput(); err != nil {
			return fmt.Errorf(
				"remove exact project containers for %s: %w\n%s",
				project,
				err,
				strings.TrimSpace(string(output)),
			)
		}
	}
	return nil
}

// exactProjectRemovalPasses reads `<id> <compose service>` lines and returns
// the container ids in removal passes: those whose service joins the
// namespace of another service present, then the rest. A pass with nothing
// in it is left out.
func exactProjectRemovalPasses(inspected string) [][]string {
	var ids, services []string
	for _, line := range strings.Split(inspected, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		service := ""
		if len(fields) > 1 {
			service = fields[1]
		}
		ids = append(ids, fields[0])
		services = append(services, service)
	}
	var dependents, rest []string
	for i, id := range ids {
		if parent, ok := composeNetworkNamespaceParents[services[i]]; ok && slices.Contains(services, parent) {
			dependents = append(dependents, id)
		} else {
			rest = append(rest, id)
		}
	}
	var passes [][]string
	for _, pass := range [][]string{dependents, rest} {
		if len(pass) > 0 {
			passes = append(passes, pass)
		}
	}
	return passes
}

func runWeaverReleaseFlow(ctx context.Context, spec weaverReleaseFlowSpec, datastore weaverDatastore) (err error) {
	switch spec.Kind {
	case weaverReleaseFlowCommand:
		switch spec.Name {
		case "adaptive-dispatch":
			cmdAdaptiveDispatchTest()
			return nil
		case "torrents", "tracker-unit3d", "tracker-ocelot", swarmFlowName, swarmI2PFlowName, webTorrentFlow, torrentUploadFlow:
			return runWeaverBrowserReleaseFlow(ctx, spec, datastore)
		default:
			return fmt.Errorf("release flow %s has no command runner", spec.Name)
		}
	case weaverReleaseFlowBrowser, weaverReleaseFlowBehavior:
		return runWeaverBrowserReleaseFlow(ctx, spec, datastore)
	default:
		return fmt.Errorf("release flow %s has unsupported kind %q", spec.Name, spec.Kind)
	}
}

func runWeaverBrowserReleaseFlow(ctx context.Context, spec weaverReleaseFlowSpec, datastore weaverDatastore) (err error) {
	artifactsDir := absolutePath(os.Getenv("E2E_WEAVER_PLAYWRIGHT_ARTIFACTS_DIR"))
	if err := os.MkdirAll(artifactsDir, 0o755); err != nil {
		return err
	}
	defer func() {
		if evidenceErr := captureWeaverReleaseDiagnosticsWithMarker(artifactsDir); evidenceErr != nil {
			err = errors.Join(err, fmt.Errorf("capture release evidence: %w", evidenceErr))
		}
		if !envBool("E2E_KEEP_STACKS", false) {
			teardown := dockerComposeDown
			if isSwarmFlow(spec.Name) {
				teardown = func() error { return swarmFlowTeardown(spec.Services) }
			}
			if downErr := timeWeaverReleaseStage("teardown", weaverReleaseStageLifecycle, teardown); downErr != nil {
				err = errors.Join(err, downErr)
			}
		}
	}()
	if downErr := timeWeaverReleaseStage("reset", weaverReleaseStageLifecycle, resetWeaverReleaseProject); downErr != nil {
		log.Printf("warning: reset Weaver release flow stack: %v", downErr)
	}
	if strings.HasPrefix(spec.Name, "ui-backup-restore-") {
		if err := ensureLocalWeaverPlaywrightImage(); err != nil {
			return err
		}
		return runWeaverBackupRestoreReleaseFlow(ctx, spec)
	}
	if spec.Name == "encryption-key-lifecycle" {
		if err := ensureLocalWeaverPlaywrightImage(); err != nil {
			return err
		}
		return runWeaverEncryptionKeyLifecycleReleaseFlow(ctx, spec, datastore, artifactsDir)
	}
	if spec.Name == "ui-runtime-observability" {
		if err := ensureLocalWeaverPlaywrightImage(); err != nil {
			return err
		}
		return runWeaverRuntimeObservabilityReleaseFlow(ctx, spec, datastore)
	}
	if spec.Name == "provider-connection-cap" {
		if err := ensureLocalWeaverPlaywrightImage(); err != nil {
			return err
		}
		return runWeaverProviderConnectionCapReleaseFlow(ctx, spec, datastore)
	}
	if spec.Name == "torrents" {
		return runWeaverTorrentsReleaseFlow(ctx, spec, datastore, artifactsDir)
	}
	if spec.Name == "ui-torrents" {
		return runWeaverUITorrentsReleaseFlow(ctx, spec, datastore, artifactsDir)
	}
	if spec.Name == torrentUploadFlow {
		return runWeaverUploadReleaseFlow(ctx, spec, datastore, artifactsDir)
	}
	if isTrackerFlow(spec.Name) {
		return runWeaverTrackerReleaseFlow(ctx, spec, datastore, artifactsDir)
	}
	if spec.Name == webTorrentFlow {
		return runWebTorrentFlow(ctx, spec, datastore, artifactsDir)
	}
	if isSwarmFlow(spec.Name) {
		return runWeaverSwarmReleaseFlow(ctx, spec, datastore, artifactsDir)
	}
	if spec.Name == "rate-limits" {
		if err := ensureLocalWeaverPlaywrightImage(); err != nil {
			return err
		}
		return runWeaverRateLimitsReleaseFlow(ctx, spec, datastore)
	}
	if spec.Name == "bandwidth-and-server-quotas" {
		if err := ensureLocalWeaverPlaywrightImage(); err != nil {
			return err
		}
		return runWeaverBandwidthAndServerQuotasReleaseFlow(ctx, spec, datastore)
	}
	// The archives go to this phase's fixtures directory, the one its
	// Playwright container mounts.
	if spec.Name == nzbArchiveFlow {
		if err := timeWeaverReleaseStage("nzb-archives", weaverReleaseStageLifecycle, func() error {
			return buildNzbArchiveFixtures(ctx)
		}); err != nil {
			return fmt.Errorf("build NZB archive fixtures: %w", err)
		}
	}
	if len(spec.SeedFixtures) > 0 {
		if err := timeWeaverReleaseStage("seed", weaverReleaseStageLifecycle, func() error {
			if err := ensureSeedingInfrastructureErr(); err != nil {
				return err
			}
			for _, slug := range spec.SeedFixtures {
				if err := seedFixture(filepath.Join(testdataDir(), slug)); err != nil {
					return fmt.Errorf("seed probe fixture %s: %w", slug, err)
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if len(spec.Stages) > 0 {
		if err := ensureLocalWeaverPlaywrightImage(); err != nil {
			return err
		}
		return runWeaverStagedReleaseFlow(ctx, spec, datastore)
	}
	if spec.Name == "ui-settings-crud" || spec.Name == "ui-security" {
		if err := ensureLocalWeaverPlaywrightImage(); err != nil {
			return err
		}
		return runWeaverUIPersistenceReleaseFlow(ctx, spec, datastore)
	}
	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return err
	}
	if err := ensureLocalWeaverPlaywrightImage(); err != nil {
		return err
	}
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", spec.PlaywrightScript)
	return runWeaverReleasePlaywright(ctx, spec.PlaywrightScript)
}

func runWeaverUIPersistenceReleaseFlow(
	ctx context.Context,
	spec weaverReleaseFlowSpec,
	datastore weaverDatastore,
) error {
	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return fmt.Errorf("start %s stack: %w", spec.Name, err)
	}
	setEnv("E2E_WEAVER_UI_STAGE", "initial")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "initial")
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("%s initial stage: %w", spec.Name, err)
	}
	if err := captureWeaverReleaseStageDiagnostics("initial"); err != nil {
		return fmt.Errorf("capture %s initial evidence: %w", spec.Name, err)
	}
	if err := dockerComposeRestart("weaver"); err != nil {
		return fmt.Errorf("restart Weaver for %s persistence: %w", spec.Name, err)
	}
	if err := waitForDockerServiceReady("weaver", 90*time.Second); err != nil {
		return err
	}
	if err := waitForWeaverHTTP(defaultWeaverURL(), 90*time.Second); err != nil {
		return err
	}
	setEnv("E2E_WEAVER_UI_STAGE", "after-restart")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "after-restart")
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("%s restart-persistence stage: %w", spec.Name, err)
	}
	return nil
}

func runWeaverRateLimitsReleaseFlow(
	ctx context.Context,
	spec weaverReleaseFlowSpec,
	datastore weaverDatastore,
) error {
	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return fmt.Errorf("start rate-limits stack: %w", err)
	}
	setEnv("E2E_WEAVER_RATE_LIMIT_STAGE", "initial")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "initial")
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("rate-limits initial stage: %w", err)
	}
	if err := captureWeaverReleaseStageDiagnostics("initial"); err != nil {
		return fmt.Errorf("capture rate-limits initial evidence: %w", err)
	}
	if err := dockerComposeRestart("weaver"); err != nil {
		return fmt.Errorf("restart Weaver for rate-limit persistence: %w", err)
	}
	if err := waitForDockerServiceReady("weaver", 90*time.Second); err != nil {
		return err
	}
	if err := waitForWeaverHTTP(defaultWeaverURL(), 90*time.Second); err != nil {
		return err
	}
	setEnv("E2E_WEAVER_RATE_LIMIT_STAGE", "restart-verify")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "restart-verify")
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("rate-limits restart-persistence stage: %w", err)
	}
	return nil
}

func runWeaverBandwidthAndServerQuotasReleaseFlow(
	ctx context.Context,
	spec weaverReleaseFlowSpec,
	datastore weaverDatastore,
) error {
	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return fmt.Errorf("start bandwidth-and-server-quotas stack: %w", err)
	}
	setEnv("E2E_WEAVER_QUOTA_STAGE", "initial")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "initial")
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("bandwidth-and-server-quotas initial stage: %w", err)
	}
	if err := captureWeaverReleaseStageDiagnostics("initial"); err != nil {
		return fmt.Errorf("capture bandwidth-and-server-quotas initial evidence: %w", err)
	}
	if err := dockerComposeRestart("weaver"); err != nil {
		return fmt.Errorf("restart Weaver for bandwidth/quota persistence: %w", err)
	}
	if err := waitForDockerServiceReady("weaver", 90*time.Second); err != nil {
		return err
	}
	if err := waitForWeaverHTTP(defaultWeaverURL(), 90*time.Second); err != nil {
		return err
	}
	setEnv("E2E_WEAVER_QUOTA_STAGE", "restart-verify")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "restart-verify")
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("bandwidth-and-server-quotas restart-persistence stage: %w", err)
	}
	return nil
}

func runWeaverProviderConnectionCapReleaseFlow(
	ctx context.Context,
	spec weaverReleaseFlowSpec,
	datastore weaverDatastore,
) error {
	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return fmt.Errorf("start provider-cap stack: %w", err)
	}
	for _, phase := range []struct {
		stage   string
		restart bool
	}{
		{stage: "initial"},
		{stage: "restart-verify", restart: true},
		{stage: "recover"},
	} {
		if phase.restart {
			if err := dockerComposeRestart("weaver"); err != nil {
				return fmt.Errorf("restart Weaver before provider-cap relearning: %w", err)
			}
			if err := waitForDockerServiceReady("weaver", 90*time.Second); err != nil {
				return err
			}
		}
		setEnv("E2E_WEAVER_PROVIDER_CAP_STAGE", phase.stage)
		setEnv("E2E_WEAVER_ARTIFACT_STAGE", phase.stage)
		if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
			return fmt.Errorf("provider-cap stage %s: %w", phase.stage, err)
		}
		if err := captureWeaverReleaseStageDiagnostics(phase.stage); err != nil {
			return fmt.Errorf("capture provider-cap stage %s evidence: %w", phase.stage, err)
		}
	}
	return nil
}

func runWeaverRuntimeObservabilityReleaseFlow(
	ctx context.Context,
	spec weaverReleaseFlowSpec,
	datastore weaverDatastore,
) error {
	setEnv("E2E_WEAVER_BASE_URL", "/")
	setEnv("E2E_WEAVER_PLAYWRIGHT_BASE_URL", "http://weaver:9090/")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "root-path")
	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return fmt.Errorf("start root-path runtime stack: %w", err)
	}
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("verify root-path runtime behavior: %w", err)
	}
	if err := captureWeaverReleaseStageDiagnostics("root-path"); err != nil {
		return fmt.Errorf("capture root-path runtime evidence: %w", err)
	}

	setEnv("E2E_WEAVER_BASE_URL", "/weaver")
	setEnv("E2E_WEAVER_PLAYWRIGHT_BASE_URL", "http://weaver:9090/weaver/")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "base-path")
	if err := forceRecreateWeaverReleaseService(ctx); err != nil {
		return fmt.Errorf("recreate Weaver with non-root base path: %w", err)
	}
	if err := waitForDockerServiceReady("weaver", 90*time.Second); err != nil {
		return err
	}
	if err := waitForWeaverHTTP(strings.TrimRight(defaultWeaverURL(), "/")+"/weaver/", 90*time.Second); err != nil {
		return err
	}
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("verify non-root runtime behavior: %w", err)
	}
	return nil
}

func startWeaverReleaseStack(spec weaverReleaseFlowSpec, datastore weaverDatastore) (err error) {
	setEnv(weaverDatastoreEnv, string(datastore))
	if weaverReleaseStackSetsItsOwnClock(weaverReleaseStacksStarted.Add(1)) {
		log.Printf("the Weaver service writes the e2e clock (%s) as it starts", weaverE2EClockStart)
	} else if envBool("E2E_WEAVER_MODE", false) {
		if err := timeWeaverReleaseStage("clock", weaverReleaseStageLifecycle, initializeWeaverE2EClock); err != nil {
			return err
		}
	}
	defer endWeaverReleaseStage("stack-up", weaverReleaseStageLifecycle, time.Now(), &err)
	if datastore == weaverDatastorePostgres {
		setEnv("E2E_WEAVER_DATABASE_URL", weaverComposePostgresURL())
		waitForReleaseHostPorts([]string{"weaver-postgres"}, os.Getenv, probeHostPortHeld, releaseHostPortPoll)
		if err := dockerComposeUp("weaver-postgres"); err != nil {
			return err
		}
		if err := waitForDockerServiceReady("weaver-postgres", 90*time.Second); err != nil {
			return err
		}
	} else {
		setEnv("E2E_WEAVER_DATABASE_URL", "")
	}
	waitForReleaseHostPorts(releaseServicesNotRunning(spec.Services), os.Getenv, probeHostPortHeld, releaseHostPortPoll)
	if err := dockerComposeUp(spec.Services...); err != nil {
		return err
	}
	if slices.Contains(spec.Services, "rss-fixture") {
		if err := waitForDockerServiceReady("rss-fixture", 30*time.Second); err != nil {
			return err
		}
	}
	if err := waitForDockerServiceReady("weaver", 90*time.Second); err != nil {
		return err
	}
	// An error, not an exit: the flow's deferred evidence capture and
	// teardown must still run.
	return waitForWeaverHTTP(defaultWeaverURL(), 90*time.Second)
}

// releaseServiceHostPorts names the variables that publish each service's
// host ports in docker-compose.yml.
var releaseServiceHostPorts = map[string][]string{
	"nntp":            {"E2E_NNTP_PORT", "E2E_NNTP_TLS_PORT"},
	"nntp2":           {"E2E_NNTP2_PORT"},
	"toxiproxy":       {"E2E_TOXIPROXY_API_PORT", "E2E_TOXIPROXY_NNTP1_PORT", "E2E_TOXIPROXY_NNTP2_PORT"},
	"weaver":          {"E2E_WEAVER_PORT"},
	"nzbget":          {"E2E_NZBGET_PORT"},
	"sabnzbd":         {"E2E_SABNZBD_PORT"},
	"weaver-postgres": {"E2E_WEAVER_POSTGRES_PORT"},
}

// waitForReleaseHostPorts waits until every host port the services publish
// can be bound. A flow that brings its stack down and up again reuses its
// ports, and `compose down` can return before the engine's port forwarder
// lets go of them (Podman's gvproxy does), which fails the next `up` with
// "address already in use". The gate's flow deadline bounds the wait.
func waitForReleaseHostPorts(
	services []string,
	getenv func(string) string,
	held func(port int) error,
	poll func(),
) {
	for _, service := range services {
		for _, variable := range releaseServiceHostPorts[service] {
			port, err := strconv.Atoi(strings.TrimSpace(getenv(variable)))
			if err != nil || port <= 0 {
				continue
			}
			for waited := false; ; waited = true {
				err := held(port)
				if err == nil {
					break
				}
				if !waited {
					log.Printf("waiting for host port %d (%s) to be released by the previous stack: %v", port, service, err)
				}
				poll()
			}
		}
	}
}

// releaseServicesNotRunning drops the services this project already runs,
// such as the NNTP server a fixture seed brought up: their ports are held by
// this stack, not a previous one, and `up` leaves them as they are.
func releaseServicesNotRunning(services []string) []string {
	var pending []string
	for _, service := range services {
		status, err := dockerServiceReadyStatus(service)
		if err == nil && (status == "healthy" || status == "running") {
			continue
		}
		pending = append(pending, service)
	}
	return pending
}

// probeHostPortHeld returns why the port cannot be bound, or nil when it can.
// It binds the IPv4 wildcard, which a forwarder listening on the port through
// either stack refuses.
func probeHostPortHeld(port int) error {
	listener, err := net.Listen("tcp4", fmt.Sprintf("0.0.0.0:%d", port))
	if err != nil {
		return err
	}
	return listener.Close()
}

func releaseHostPortPoll() { time.Sleep(250 * time.Millisecond) }

// weaverE2EClockStart is the instant every release flow's e2e clock starts at.
const weaverE2EClockStart = "2032-06-01T00:00:00Z"

// weaverE2EClockInitialEnv asks the Weaver service to write the e2e clock
// itself, as it starts, when the clock file is absent. The flow's first stack
// starts on a fresh clock volume, so the service writing it saves a container
// start per flow.
const weaverE2EClockInitialEnv = "E2E_WEAVER_CLOCK_INITIAL"

// weaverReleaseStacksStarted counts the stacks this flow has brought up.
var weaverReleaseStacksStarted atomic.Int64

// weaverReleaseStackSetsItsOwnClock reports whether the stack about to start
// leaves the e2e clock to the Weaver service. Only the flow's first stack
// does: a later one may start on a clock volume an earlier stack kept (a
// down that retains volumes), which the service would leave where it was,
// so it is reset to the start explicitly as before.
func weaverReleaseStackSetsItsOwnClock(stack int64) bool {
	return stack == 1 && envBool("E2E_WEAVER_MODE", false) &&
		strings.TrimSpace(os.Getenv(weaverE2EClockInitialEnv)) != ""
}

// resetWeaverReleaseProject takes down whatever an earlier attempt left in
// this flow's project. A flow's project is new to the run, so there is
// almost never anything; a ps and a volume list answer that without a full
// down. A volume left without its containers still holds an old clock, so
// it counts as something to reset.
func resetWeaverReleaseProject() error {
	if err := removeTrackerRigSidecars(composeProject()); err != nil {
		return err
	}
	ps := containerengine.Command(dockerComposeArgs("ps", "-a", "-q")...)
	ps.Dir = e2eDir()
	containers, psErr := ps.Output()
	volumes, volumeErr := containerengine.Command(
		"volume", "ls", "-q", "--filter", "label=com.docker.compose.project="+composeProject(),
	).Output()
	if psErr == nil && volumeErr == nil && !weaverReleaseProjectHolds(string(containers), string(volumes)) {
		log.Printf("project %s holds no containers or volumes; nothing to reset", composeProject())
		return nil
	}
	return dockerComposeDown()
}

// weaverReleaseProjectHolds reports whether a project's container and volume
// listings name anything.
func weaverReleaseProjectHolds(containers, volumes string) bool {
	return strings.TrimSpace(containers) != "" || strings.TrimSpace(volumes) != ""
}

func initializeWeaverE2EClock() error {
	args := dockerComposeArgs(
		"run",
		"--rm",
		"--no-deps",
		"--entrypoint",
		"/bin/sh",
		"weaver",
		"-c",
		"umask 077; printf '%s\\n' '"+weaverE2EClockStart+"' > /e2e-clock/now; chown \"${PUID:-1000}:${PGID:-1000}\" /e2e-clock/now",
	)
	cmd := containerengine.Command(args...)
	cmd.Dir = e2eDir()
	cmd.Env = os.Environ()
	return runExternalCommand(cmd, "initialize Weaver e2e clock")
}

func runWeaverBackupRestoreReleaseFlow(ctx context.Context, spec weaverReleaseFlowSpec) error {
	source, err := parseWeaverDatastore(spec.Env["E2E_WEAVER_BACKUP_SOURCE_DATASTORE"])
	if err != nil {
		return err
	}
	target, err := parseWeaverDatastore(spec.Env["E2E_WEAVER_BACKUP_TARGET_DATASTORE"])
	if err != nil {
		return err
	}

	if err := startWeaverReleaseStack(spec, source); err != nil {
		return fmt.Errorf("start backup source (%s): %w", source, err)
	}
	setEnv("E2E_WEAVER_BACKUP_STAGE", "source-export")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "source-export")
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("export backup from %s: %w", source, err)
	}
	if err := captureWeaverReleaseStageDiagnostics("source-export"); err != nil {
		return fmt.Errorf("capture backup source evidence: %w", err)
	}
	if err := dockerComposeDown(); err != nil {
		return fmt.Errorf("tear down backup source %s: %w", source, err)
	}

	if err := startWeaverReleaseStack(spec, target); err != nil {
		return fmt.Errorf("start non-pristine backup target (%s): %w", target, err)
	}
	setEnv("E2E_WEAVER_BACKUP_STAGE", "target-blocked")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "target-blocked")
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("verify restore block on non-pristine %s target: %w", target, err)
	}
	if err := captureWeaverReleaseStageDiagnostics("target-blocked"); err != nil {
		return fmt.Errorf("capture blocked backup target evidence: %w", err)
	}
	if err := dockerComposeDown(); err != nil {
		return fmt.Errorf("tear down non-pristine backup target %s: %w", target, err)
	}

	if err := startWeaverReleaseStack(spec, target); err != nil {
		return fmt.Errorf("start clean backup target (%s): %w", target, err)
	}
	setEnv("E2E_WEAVER_BACKUP_STAGE", "target-restore")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "target-restore")
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("restore backup into %s: %w", target, err)
	}
	if err := captureWeaverReleaseStageDiagnostics("target-restore"); err != nil {
		return fmt.Errorf("capture staged restore evidence: %w", err)
	}
	if err := dockerComposeRestart("weaver"); err != nil {
		return fmt.Errorf("restart restored Weaver target: %w", err)
	}
	if err := waitForDockerServiceReady("weaver", 90*time.Second); err != nil {
		return err
	}
	setEnv("E2E_WEAVER_BACKUP_STAGE", "target-verify")
	setEnv("E2E_WEAVER_ARTIFACT_STAGE", "target-verify")
	if err := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); err != nil {
		return fmt.Errorf("verify restored %s target: %w", target, err)
	}
	return nil
}

type weaverEncryptionKeyLifecyclePhase struct {
	Stage            string `json:"stage"`
	ContainerID      string `json:"container_id"`
	Fingerprint      string `json:"fingerprint"`
	Mode             string `json:"mode"`
	KeySource        string `json:"key_source"`
	BehaviorVerified bool   `json:"behavior_verified"`
}

type weaverEncryptionKeyLifecycleFault struct {
	Stage                    string   `json:"stage"`
	FailedContainerID        string   `json:"failed_container_id"`
	ContainerStatus          string   `json:"container_status"`
	HealthStatus             string   `json:"health_status,omitempty"`
	ExpectedLogMarkers       []string `json:"expected_log_markers"`
	LogArtifact              string   `json:"log_artifact"`
	FaultKeyExists           bool     `json:"fault_key_exists"`
	FaultKeyFingerprint      string   `json:"fault_key_fingerprint,omitempty"`
	FaultKeyMode             string   `json:"fault_key_mode,omitempty"`
	SilentReplacementBlocked bool     `json:"silent_replacement_blocked"`
	OriginalRestored         bool     `json:"original_restored"`
	RecoveryContainerID      string   `json:"recovery_container_id,omitempty"`
	RecoveryFingerprint      string   `json:"recovery_fingerprint,omitempty"`
	RecoveryMode             string   `json:"recovery_mode,omitempty"`
}

type weaverEncryptionKeyLifecycleEvidence struct {
	Flow       string                              `json:"flow"`
	Datastore  string                              `json:"datastore"`
	Project    string                              `json:"project"`
	DataVolume string                              `json:"data_volume"`
	BackupPath string                              `json:"backup_path"`
	Phases     []weaverEncryptionKeyLifecyclePhase `json:"phases"`
	Faults     []weaverEncryptionKeyLifecycleFault `json:"faults"`
}

const weaverE2EEncryptionKeyBackupPath = "/data/.weaver-e2e-encryption-key.original"

type weaverEncryptionKeyFaultSpec struct {
	Stage              string
	MutationScript     string
	ExpectedLogMarkers []string
}

type weaverEncryptionKeyVolumeState struct {
	Exists      bool
	Fingerprint string
	Mode        string
}

type weaverContainerRuntimeState struct {
	Status string
	Health string
}

type weaverEncryptionKeyStartupFailure struct {
	ContainerID string
	Runtime     weaverContainerRuntimeState
	Logs        string
}

func weaverEncryptionKeyFaultSpecs() []weaverEncryptionKeyFaultSpec {
	return []weaverEncryptionKeyFaultSpec{
		{
			Stage:          "missing",
			MutationScript: "test -f /data/encryption.key; rm /data/encryption.key",
			ExpectedLogMarkers: []string{
				"encrypted credentials exist but no encryption key is available",
				"refusing to generate a replacement key",
			},
		},
		{
			Stage: "corrupt",
			MutationScript: "test -f /data/encryption.key; " +
				"printf 'not-a-valid-weaver-encryption-key\\n' > /data/encryption.key; " +
				"chmod 600 /data/encryption.key",
			ExpectedLogMarkers: []string{"invalid key in key file"},
		},
		{
			Stage:              "unreadable",
			MutationScript:     "test -f /data/encryption.key; chmod 000 /data/encryption.key",
			ExpectedLogMarkers: []string{"failed to read encryption key from key file", "permission denied"},
		},
	}
}

func runWeaverEncryptionKeyLifecycleReleaseFlow(
	ctx context.Context,
	spec weaverReleaseFlowSpec,
	datastore weaverDatastore,
	artifactsDir string,
) (err error) {
	stateSecretBytes := make([]byte, 32)
	if _, err := rand.Read(stateSecretBytes); err != nil {
		return fmt.Errorf("generate encryption lifecycle state secret: %w", err)
	}
	stateSecret := base64.RawURLEncoding.EncodeToString(stateSecretBytes)
	stateFilename := ".encryption-key-lifecycle-state.enc"
	statePath := filepath.Join(artifactsDir, stateFilename)
	defer os.Remove(statePath)

	temporaryEnv := map[string]string{
		"E2E_WEAVER_ENCRYPTION_LIFECYCLE_STAGE":        "initial",
		"E2E_WEAVER_ENCRYPTION_LIFECYCLE_STATE_FILE":   filepath.Join("/artifacts", stateFilename),
		"E2E_WEAVER_ENCRYPTION_LIFECYCLE_STATE_SECRET": stateSecret,
	}
	type previousEnvValue struct {
		value string
		set   bool
	}
	previousEnv := make(map[string]previousEnvValue, len(temporaryEnv))
	for key, value := range temporaryEnv {
		previous, set := os.LookupEnv(key)
		previousEnv[key] = previousEnvValue{value: previous, set: set}
		setEnv(key, value)
	}
	defer func() {
		for key, previous := range previousEnv {
			if previous.set {
				setEnv(key, previous.value)
			} else {
				_ = os.Unsetenv(key)
			}
		}
	}()

	evidence := weaverEncryptionKeyLifecycleEvidence{
		Flow:       spec.Name,
		Datastore:  string(datastore),
		Project:    composeProject(),
		DataVolume: composeProject() + "_weaver-data",
		BackupPath: weaverE2EEncryptionKeyBackupPath,
	}
	evidencePath := filepath.Join(artifactsDir, "encryption-key-evidence.json")
	writeEvidence := func() error {
		body, marshalErr := json.MarshalIndent(evidence, "", "  ")
		if marshalErr != nil {
			return marshalErr
		}
		body = append(body, '\n')
		return os.WriteFile(evidencePath, body, 0o600)
	}
	defer func() {
		if writeErr := writeEvidence(); writeErr != nil {
			err = errors.Join(err, fmt.Errorf("write encryption lifecycle evidence: %w", writeErr))
		}
	}()

	recordPhase := func(stage, expectedFingerprint, expectedKeySource string) (int, error) {
		containerID, inspectErr := dockerComposeServiceContainerID("weaver")
		if inspectErr != nil {
			return -1, inspectErr
		}
		keyState, inspectErr := inspectContainerEncryptionKeyState(containerID)
		if inspectErr != nil {
			return -1, inspectErr
		}
		if keyState.Mode != "600" {
			return -1, fmt.Errorf("%s encryption key mode = %s, want 600", stage, keyState.Mode)
		}
		if expectedFingerprint != "" && keyState.Fingerprint != expectedFingerprint {
			return -1, fmt.Errorf(
				"%s changed encryption key fingerprint: got %s, want %s",
				stage,
				keyState.Fingerprint,
				expectedFingerprint,
			)
		}
		logs, inspectErr := dockerContainerLogs(containerID)
		if inspectErr != nil {
			return -1, inspectErr
		}
		if !strings.Contains(logs, expectedKeySource) {
			return -1, fmt.Errorf("%s logs do not contain %q", stage, expectedKeySource)
		}
		evidence.Phases = append(evidence.Phases, weaverEncryptionKeyLifecyclePhase{
			Stage:       stage,
			ContainerID: containerID,
			Fingerprint: keyState.Fingerprint,
			Mode:        keyState.Mode,
			KeySource:   expectedKeySource,
		})
		if writeErr := writeEvidence(); writeErr != nil {
			return -1, writeErr
		}
		return len(evidence.Phases) - 1, nil
	}
	verifyPhase := func(stage string, phaseIndex int) error {
		setEnv("E2E_WEAVER_ENCRYPTION_LIFECYCLE_STAGE", stage)
		setEnv("E2E_WEAVER_ARTIFACT_STAGE", stage)
		if playErr := runWeaverReleasePlaywright(ctx, spec.PlaywrightScript); playErr != nil {
			return playErr
		}
		if evidenceErr := captureWeaverReleaseStageDiagnostics(stage); evidenceErr != nil {
			return evidenceErr
		}
		evidence.Phases[phaseIndex].BehaviorVerified = true
		return writeEvidence()
	}

	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return fmt.Errorf("start encryption lifecycle stack: %w", err)
	}
	initialIndex, err := recordPhase("initial", "", "persisted encryption master key in key file")
	if err != nil {
		return fmt.Errorf("capture initial encryption key: %w", err)
	}
	if err := verifyPhase("initial", initialIndex); err != nil {
		return fmt.Errorf("verify initial encrypted state: %w", err)
	}
	initial := evidence.Phases[initialIndex]

	if err := dockerComposeRestart("weaver"); err != nil {
		return fmt.Errorf("restart Weaver: %w", err)
	}
	if err := waitForDockerServiceReady("weaver", 90*time.Second); err != nil {
		return err
	}
	restartIndex, err := recordPhase(
		"restart",
		initial.Fingerprint,
		"using encryption master key from key file",
	)
	if err != nil {
		return fmt.Errorf("capture restarted encryption key: %w", err)
	}
	if evidence.Phases[restartIndex].ContainerID != initial.ContainerID {
		return fmt.Errorf("docker restart replaced Weaver container: before=%s after=%s", initial.ContainerID, evidence.Phases[restartIndex].ContainerID)
	}
	if err := verifyPhase("restart", restartIndex); err != nil {
		return fmt.Errorf("verify encrypted state after restart: %w", err)
	}

	if err := forceRecreateWeaverReleaseService(ctx); err != nil {
		return err
	}
	if err := waitForDockerServiceReady("weaver", 90*time.Second); err != nil {
		return err
	}
	recreateIndex, err := recordPhase(
		"recreate",
		initial.Fingerprint,
		"using encryption master key from key file",
	)
	if err != nil {
		return fmt.Errorf("capture recreated-container encryption key: %w", err)
	}
	if evidence.Phases[recreateIndex].ContainerID == initial.ContainerID {
		return fmt.Errorf("forced recreation retained Weaver container %s", initial.ContainerID)
	}
	if err := verifyPhase("recreate", recreateIndex); err != nil {
		return fmt.Errorf("verify encrypted state after forced recreation: %w", err)
	}

	if err := inspectDockerVolume(evidence.DataVolume); err != nil {
		return fmt.Errorf("inspect encryption lifecycle data volume before down: %w", err)
	}
	if err := dockerComposeDownRetainingVolumes(); err != nil {
		return fmt.Errorf("stop encryption lifecycle stack retaining volumes: %w", err)
	}
	if err := inspectDockerVolume(evidence.DataVolume); err != nil {
		return fmt.Errorf("data volume was not retained across compose down: %w", err)
	}
	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return fmt.Errorf("start encryption lifecycle stack with retained volumes: %w", err)
	}
	downUpIndex, err := recordPhase(
		"down-up",
		initial.Fingerprint,
		"using encryption master key from key file",
	)
	if err != nil {
		return fmt.Errorf("capture retained-volume encryption key: %w", err)
	}
	if evidence.Phases[downUpIndex].ContainerID == evidence.Phases[recreateIndex].ContainerID {
		return fmt.Errorf("compose down/up retained Weaver container %s", evidence.Phases[recreateIndex].ContainerID)
	}
	if err := verifyPhase("down-up", downUpIndex); err != nil {
		return fmt.Errorf("verify encrypted state after retained-volume down/up: %w", err)
	}

	imageID, err := inspectDockerContainerImageID(evidence.Phases[downUpIndex].ContainerID)
	if err != nil {
		return fmt.Errorf("resolve exact Weaver image for key fault injection: %w", err)
	}
	if err := prepareWeaverEncryptionKeyBackup(
		ctx,
		evidence.DataVolume,
		imageID,
		initial.Fingerprint,
	); err != nil {
		return fmt.Errorf("capture original Weaver encryption key: %w", err)
	}
	keyBackupPrepared := true
	defer func() {
		if !keyBackupPrepared {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if restoreErr := restoreWeaverEncryptionKey(
			cleanupCtx,
			evidence.DataVolume,
			imageID,
			initial.Fingerprint,
		); restoreErr != nil {
			err = errors.Join(err, fmt.Errorf("restore original encryption key during fault cleanup: %w", restoreErr))
		} else {
			if cleanupErr := removeWeaverEncryptionKeyBackup(
				cleanupCtx,
				evidence.DataVolume,
				imageID,
			); cleanupErr != nil {
				err = errors.Join(err, fmt.Errorf("remove encryption key backup during fault cleanup: %w", cleanupErr))
			}
		}
	}()

	for _, faultSpec := range weaverEncryptionKeyFaultSpecs() {
		faultEvidence, faultErr := exerciseWeaverEncryptionKeyFault(
			ctx,
			evidence.DataVolume,
			imageID,
			initial.Fingerprint,
			faultSpec,
			artifactsDir,
		)
		evidence.Faults = append(evidence.Faults, faultEvidence)
		if writeErr := writeEvidence(); writeErr != nil {
			return writeErr
		}
		if faultErr != nil {
			return fmt.Errorf("exercise %s encryption key fault: %w", faultSpec.Stage, faultErr)
		}
	}

	finalRecoveryIndex, err := recordPhase(
		"final-recovery",
		initial.Fingerprint,
		"using encryption master key from key file",
	)
	if err != nil {
		return fmt.Errorf("capture final encryption key recovery: %w", err)
	}
	if err := verifyPhase("final-recovery", finalRecoveryIndex); err != nil {
		return fmt.Errorf("verify persisted secrets after final key recovery: %w", err)
	}
	if err := removeWeaverEncryptionKeyBackup(ctx, evidence.DataVolume, imageID); err != nil {
		return fmt.Errorf("remove encryption key lifecycle backup: %w", err)
	}
	keyBackupPrepared = false
	return nil
}

func exerciseWeaverEncryptionKeyFault(
	ctx context.Context,
	dataVolume string,
	imageID string,
	originalFingerprint string,
	spec weaverEncryptionKeyFaultSpec,
	artifactsDir string,
) (faultEvidence weaverEncryptionKeyLifecycleFault, err error) {
	faultEvidence = weaverEncryptionKeyLifecycleFault{
		Stage:              spec.Stage,
		ExpectedLogMarkers: append([]string(nil), spec.ExpectedLogMarkers...),
		LogArtifact:        "encryption-key-fault-" + spec.Stage + ".log",
	}
	if err := stopWeaverReleaseService(ctx); err != nil {
		return faultEvidence, err
	}
	if _, err := runWeaverDataVolumeShell(ctx, dataVolume, imageID, spec.MutationScript); err != nil {
		return faultEvidence, fmt.Errorf("apply key fault: %w", err)
	}

	needsRestore := true
	defer func() {
		if !needsRestore {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if stopErr := stopWeaverReleaseService(cleanupCtx); stopErr != nil {
			err = errors.Join(err, fmt.Errorf("stop Weaver before emergency key restore: %w", stopErr))
		}
		if restoreErr := restoreWeaverEncryptionKey(
			cleanupCtx,
			dataVolume,
			imageID,
			originalFingerprint,
		); restoreErr != nil {
			err = errors.Join(err, fmt.Errorf("emergency key restore: %w", restoreErr))
		} else {
			faultEvidence.OriginalRestored = true
		}
	}()

	faultStateBefore, err := inspectWeaverDataVolumeEncryptionKey(ctx, dataVolume, imageID)
	if err != nil {
		return faultEvidence, err
	}
	if err := validateWeaverEncryptionKeyFaultState(spec.Stage, originalFingerprint, faultStateBefore); err != nil {
		return faultEvidence, err
	}
	faultEvidence.FaultKeyExists = faultStateBefore.Exists
	faultEvidence.FaultKeyFingerprint = faultStateBefore.Fingerprint
	faultEvidence.FaultKeyMode = faultStateBefore.Mode

	if err := forceRecreateWeaverReleaseService(ctx); err != nil {
		return faultEvidence, err
	}
	failure, failureErr := waitForWeaverEncryptionKeyStartupFailure(
		ctx,
		spec.ExpectedLogMarkers,
		30*time.Second,
	)
	faultEvidence.FailedContainerID = failure.ContainerID
	faultEvidence.ContainerStatus = failure.Runtime.Status
	faultEvidence.HealthStatus = failure.Runtime.Health
	if failure.Logs != "" {
		logPath := filepath.Join(artifactsDir, faultEvidence.LogArtifact)
		if writeErr := os.WriteFile(logPath, []byte(failure.Logs), 0o600); writeErr != nil {
			failureErr = errors.Join(failureErr, fmt.Errorf("write failed-start logs: %w", writeErr))
		}
	}
	if failureErr != nil {
		return faultEvidence, failureErr
	}

	faultStateAfter, err := inspectWeaverDataVolumeEncryptionKey(ctx, dataVolume, imageID)
	if err != nil {
		return faultEvidence, err
	}
	if faultStateAfter != faultStateBefore {
		return faultEvidence, fmt.Errorf(
			"failed startup changed the %s key state: before=%+v after=%+v",
			spec.Stage,
			faultStateBefore,
			faultStateAfter,
		)
	}
	faultEvidence.SilentReplacementBlocked = true

	if err := stopWeaverReleaseService(ctx); err != nil {
		return faultEvidence, fmt.Errorf("stop failed Weaver before key restore: %w", err)
	}
	if err := restoreWeaverEncryptionKey(
		ctx,
		dataVolume,
		imageID,
		originalFingerprint,
	); err != nil {
		return faultEvidence, err
	}
	needsRestore = false
	faultEvidence.OriginalRestored = true

	if err := forceRecreateWeaverReleaseService(ctx); err != nil {
		return faultEvidence, fmt.Errorf("restart Weaver after key restore: %w", err)
	}
	if err := waitForDockerServiceReady("weaver", 90*time.Second); err != nil {
		return faultEvidence, err
	}
	recoveryContainerID, err := dockerComposeServiceContainerID("weaver")
	if err != nil {
		return faultEvidence, err
	}
	recoveryState, err := inspectContainerEncryptionKeyState(recoveryContainerID)
	if err != nil {
		return faultEvidence, err
	}
	if recoveryState.Fingerprint != originalFingerprint || recoveryState.Mode != "600" {
		return faultEvidence, fmt.Errorf(
			"%s recovery key state = %+v, want fingerprint %s and mode 600",
			spec.Stage,
			recoveryState,
			originalFingerprint,
		)
	}
	recoveryLogs, err := dockerContainerLogs(recoveryContainerID)
	if err != nil {
		return faultEvidence, err
	}
	if !strings.Contains(recoveryLogs, "using encryption master key from key file") {
		return faultEvidence, fmt.Errorf("%s recovery did not load the restored key file", spec.Stage)
	}
	faultEvidence.RecoveryContainerID = recoveryContainerID
	faultEvidence.RecoveryFingerprint = recoveryState.Fingerprint
	faultEvidence.RecoveryMode = recoveryState.Mode
	return faultEvidence, nil
}

func validateWeaverEncryptionKeyFaultState(
	stage string,
	originalFingerprint string,
	state weaverEncryptionKeyVolumeState,
) error {
	switch stage {
	case "missing":
		if state.Exists {
			return fmt.Errorf("missing-key fault left an encryption key present")
		}
	case "corrupt":
		if !state.Exists || state.Fingerprint == originalFingerprint || state.Mode != "600" {
			return fmt.Errorf("corrupt-key fault state = %+v, want changed content with mode 600", state)
		}
	case "unreadable":
		if !state.Exists || state.Fingerprint != originalFingerprint || state.Mode != "0" {
			return fmt.Errorf("unreadable-key fault state = %+v, want original content with mode 0", state)
		}
	default:
		return fmt.Errorf("unsupported encryption key fault stage %q", stage)
	}
	return nil
}

func inspectDockerContainerImageID(containerID string) (string, error) {
	cmd := containerengine.Command("inspect", "-f", "{{.Image}}", containerID)
	cmd.Dir = e2eDir()
	output, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("inspect image for container %s: %w: %s", containerID, err, strings.TrimSpace(string(output)))
	}
	raw := strings.TrimSpace(string(output))
	imageID, ok := canonicalContainerImageID(raw)
	if !ok {
		return "", fmt.Errorf("container %s has invalid image ID %q", containerID, raw)
	}
	return imageID, nil
}

// canonicalContainerImageID returns an image ID as `sha256:<64 hex>`. One
// engine reports a container's image with the digest algorithm and the other
// as the bare hex; both engines accept the prefixed form wherever an image
// reference goes.
func canonicalContainerImageID(raw string) (string, bool) {
	digest := strings.TrimPrefix(raw, "sha256:")
	if !encryptionKeyFingerprintPattern.MatchString(digest) {
		return "", false
	}
	return "sha256:" + digest, true
}

func prepareWeaverEncryptionKeyBackup(
	ctx context.Context,
	dataVolume string,
	imageID string,
	expectedFingerprint string,
) error {
	output, err := runWeaverDataVolumeShell(
		ctx,
		dataVolume,
		imageID,
		"test -f /data/encryption.key; "+
			"test ! -e "+weaverE2EEncryptionKeyBackupPath+"; "+
			"cp -p /data/encryption.key /data/.weaver-e2e-encryption-key.staged; "+
			"chmod 600 /data/.weaver-e2e-encryption-key.staged; "+
			"mv /data/.weaver-e2e-encryption-key.staged "+weaverE2EEncryptionKeyBackupPath+"; "+
			"sha256sum "+weaverE2EEncryptionKeyBackupPath+"; "+
			"stat -c %a "+weaverE2EEncryptionKeyBackupPath,
	)
	if err != nil {
		return err
	}
	state, err := parseContainerEncryptionKeyState(outputLine(output, 0), outputLine(output, 1))
	if err != nil {
		return fmt.Errorf("inspect captured encryption key backup: %w", err)
	}
	if state.Fingerprint != expectedFingerprint || state.Mode != "600" {
		return fmt.Errorf("captured encryption key backup = %+v, want fingerprint %s and mode 600", state, expectedFingerprint)
	}
	return nil
}

func restoreWeaverEncryptionKey(
	ctx context.Context,
	dataVolume string,
	imageID string,
	expectedFingerprint string,
) error {
	output, err := runWeaverDataVolumeShell(
		ctx,
		dataVolume,
		imageID,
		"test -f "+weaverE2EEncryptionKeyBackupPath+"; "+
			"cp -p "+weaverE2EEncryptionKeyBackupPath+" /data/.weaver-e2e-encryption-key.restore; "+
			"chmod 600 /data/.weaver-e2e-encryption-key.restore; "+
			"mv -f /data/.weaver-e2e-encryption-key.restore /data/encryption.key; "+
			"sha256sum /data/encryption.key; "+
			"stat -c %a /data/encryption.key",
	)
	if err != nil {
		return err
	}
	state, err := parseContainerEncryptionKeyState(outputLine(output, 0), outputLine(output, 1))
	if err != nil {
		return fmt.Errorf("inspect restored encryption key: %w", err)
	}
	if state.Fingerprint != expectedFingerprint || state.Mode != "600" {
		return fmt.Errorf("restored encryption key = %+v, want fingerprint %s and mode 600", state, expectedFingerprint)
	}
	return nil
}

func removeWeaverEncryptionKeyBackup(ctx context.Context, dataVolume, imageID string) error {
	_, err := runWeaverDataVolumeShell(
		ctx,
		dataVolume,
		imageID,
		"rm -f "+weaverE2EEncryptionKeyBackupPath+" "+
			"/data/.weaver-e2e-encryption-key.staged "+
			"/data/.weaver-e2e-encryption-key.restore",
	)
	return err
}

func inspectWeaverDataVolumeEncryptionKey(
	ctx context.Context,
	dataVolume string,
	imageID string,
) (weaverEncryptionKeyVolumeState, error) {
	output, err := runWeaverDataVolumeShell(
		ctx,
		dataVolume,
		imageID,
		"if [ ! -e /data/encryption.key ]; then printf 'missing\\n'; exit 0; fi; "+
			"printf 'present\\n'; "+
			"sha256sum /data/encryption.key; "+
			"stat -c %a /data/encryption.key",
	)
	if err != nil {
		return weaverEncryptionKeyVolumeState{}, err
	}
	return parseWeaverEncryptionKeyVolumeState(output)
}

func parseWeaverEncryptionKeyVolumeState(output string) (weaverEncryptionKeyVolumeState, error) {
	lines := nonemptyLines(output)
	if len(lines) == 1 && lines[0] == "missing" {
		return weaverEncryptionKeyVolumeState{}, nil
	}
	if len(lines) != 3 || lines[0] != "present" {
		return weaverEncryptionKeyVolumeState{}, fmt.Errorf("invalid encryption key volume state %q", output)
	}
	state, err := parseContainerEncryptionKeyState(lines[1], lines[2])
	if err != nil {
		return weaverEncryptionKeyVolumeState{}, err
	}
	return weaverEncryptionKeyVolumeState{
		Exists:      true,
		Fingerprint: state.Fingerprint,
		Mode:        state.Mode,
	}, nil
}

func runWeaverDataVolumeShell(
	ctx context.Context,
	dataVolume string,
	imageID string,
	script string,
) (string, error) {
	expectedVolume := composeProject() + "_weaver-data"
	if dataVolume != expectedVolume {
		return "", fmt.Errorf("refusing data-volume command for %q; exact flow volume is %q", dataVolume, expectedVolume)
	}
	if err := inspectDockerVolume(dataVolume); err != nil {
		return "", err
	}
	args := []string{
		"run",
		"--rm",
		"--network",
		"none",
		"--mount",
		"type=volume,source=" + dataVolume + ",target=/data",
		"--entrypoint",
		"/bin/sh",
		imageID,
		"-eu",
		"-c",
		script,
	}
	cmd := containerengine.CommandContext(ctx, args...)
	cmd.Dir = e2eDir()
	output, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("run exact Weaver data-volume helper: %w: %s", err, strings.TrimSpace(string(output)))
	}
	return string(output), nil
}

func stopWeaverReleaseService(ctx context.Context) error {
	args := dockerComposeArgs("stop", "--timeout", "10", "weaver")
	cmd := containerengine.CommandContext(ctx, args...)
	cmd.Dir = e2eDir()
	return runExternalCommand(cmd, "stop exact Weaver release service")
}

func waitForWeaverEncryptionKeyStartupFailure(
	ctx context.Context,
	expectedLogMarkers []string,
	timeout time.Duration,
) (weaverEncryptionKeyStartupFailure, error) {
	deadline := time.Now().Add(timeout)
	var last weaverEncryptionKeyStartupFailure
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return last, err
		}
		containerID, err := dockerComposeServiceContainerIDIncludingStopped("weaver")
		if err == nil {
			runtimeState, stateErr := inspectDockerContainerRuntimeState(containerID)
			logs, logsErr := dockerContainerLogs(containerID)
			if stateErr == nil && logsErr == nil {
				last = weaverEncryptionKeyStartupFailure{
					ContainerID: containerID,
					Runtime:     runtimeState,
					Logs:        logs,
				}
				if runtimeState.Status == "running" && runtimeState.Health == "healthy" {
					return last, fmt.Errorf("Weaver became healthy with a faulted encryption key")
				}
				if runtimeState.Status == "exited" ||
					runtimeState.Status == "dead" ||
					runtimeState.Health == "unhealthy" {
					lowerLogs := strings.ToLower(logs)
					for _, marker := range expectedLogMarkers {
						if !strings.Contains(lowerLogs, strings.ToLower(marker)) {
							return last, fmt.Errorf(
								"failed Weaver startup logs do not contain %q",
								marker,
							)
						}
					}
					return last, nil
				}
			}
		}
		if err := sleepWithSuspendDetection(time.Second, "waiting for fail-closed Weaver startup"); err != nil {
			return last, err
		}
	}
	return last, fmt.Errorf(
		"timeout waiting for Weaver to fail closed; last runtime state=%+v",
		last.Runtime,
	)
}

func dockerComposeServiceContainerIDIncludingStopped(service string) (string, error) {
	cmd := composeServiceContainersCommand(context.Background(), composeProject(), service, true, dockerComposeArgs("ps", "-a", "-q", service))
	cmd.Dir = e2eDir()
	output, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("resolve stopped container for service %s: %w: %s", service, err, strings.TrimSpace(string(output)))
	}
	ids := strings.Fields(string(output))
	if len(ids) != 1 {
		return "", fmt.Errorf("service %s resolved %d containers, want exactly one", service, len(ids))
	}
	return ids[0], nil
}

func inspectDockerContainerRuntimeState(containerID string) (weaverContainerRuntimeState, error) {
	cmd := containerengine.Command(
		"inspect",
		"-f",
		"{{.State.Status}}\t{{if .State.Health}}{{.State.Health.Status}}{{end}}",
		containerID,
	)
	cmd.Dir = e2eDir()
	output, err := cmd.CombinedOutput()
	if err != nil {
		return weaverContainerRuntimeState{}, fmt.Errorf("inspect container runtime state %s: %w: %s", containerID, err, strings.TrimSpace(string(output)))
	}
	return parseWeaverContainerRuntimeState(string(output))
}

func parseWeaverContainerRuntimeState(output string) (weaverContainerRuntimeState, error) {
	parts := strings.SplitN(strings.TrimSpace(output), "\t", 2)
	if len(parts) == 0 || strings.TrimSpace(parts[0]) == "" {
		return weaverContainerRuntimeState{}, fmt.Errorf("empty container runtime state")
	}
	state := weaverContainerRuntimeState{Status: strings.TrimSpace(parts[0])}
	if len(parts) == 2 {
		state.Health = strings.TrimSpace(parts[1])
	}
	return state, nil
}

func nonemptyLines(output string) []string {
	var lines []string
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			lines = append(lines, trimmed)
		}
	}
	return lines
}

func outputLine(output string, index int) string {
	lines := nonemptyLines(output)
	if index < 0 || index >= len(lines) {
		return ""
	}
	return lines[index]
}

func forceRecreateWeaverReleaseService(ctx context.Context) error {
	args := dockerComposeArgs("up", "-d", "--quiet-pull", "--force-recreate", "--no-deps", "weaver")
	cmd := containerengine.CommandContext(ctx, args...)
	cmd.Dir = e2eDir()
	return runExternalCommand(cmd, "force-recreate Weaver release service")
}

func dockerComposeDownRetainingVolumes() error {
	cmd := containerengine.Command(dockerComposeArgs("down", "--remove-orphans")...)
	cmd.Dir = e2eDir()
	return runExternalCommand(cmd, "docker compose down retaining volumes")
}

func inspectDockerVolume(name string) error {
	cmd := containerengine.Command("volume", "inspect", "--format", "{{.Name}}", name)
	cmd.Dir = e2eDir()
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("inspect Docker volume %s: %w: %s", name, err, strings.TrimSpace(string(output)))
	}
	if actual := strings.TrimSpace(string(output)); actual != name {
		return fmt.Errorf("inspected Docker volume = %q, want %q", actual, name)
	}
	return nil
}

const (
	weaverReleasePlaywrightRepository      = "weaver-e2e-playwright"
	weaverPlaywrightImageFingerprintLabel  = "org.weaver-e2e.playwright-source-fingerprint"
	weaverPlaywrightImageFingerprintSchema = "weaver-e2e-playwright-image-v1"
)

var weaverPlaywrightImageMu sync.Mutex

func runWeaverPlaywrightAudit() error {
	return runWeaverPlaywrightAuditWith(runExternalCommand)
}

func runWeaverPlaywrightAuditWith(run func(*exec.Cmd, string) error) error {
	cmd := exec.Command("npm", "run", "audit")
	cmd.Dir = filepath.Join(e2eDir(), "playwright-weaver")
	return run(cmd, "npm run audit (Weaver Playwright)")
}

func ensureLocalWeaverPlaywrightImage() (err error) {
	defer endWeaverReleaseStage("image-check", weaverReleaseStageLifecycle, time.Now(), &err)
	weaverPlaywrightImageMu.Lock()
	defer weaverPlaywrightImageMu.Unlock()
	return resolveWeaverPlaywrightImage(weaverPlaywrightImageOps{
		fingerprint: func() (string, error) {
			return weaverPlaywrightImageFingerprint(filepath.Join(e2eDir(), "playwright-weaver"))
		},
		label: func(image string) string {
			return dockerImageLabel(image, weaverPlaywrightImageFingerprintLabel)
		},
		build: func() error {
			cmd := containerengine.Command(dockerComposeArgs("build", "weaver-playwright")...)
			cmd.Dir = e2eDir()
			return runExternalCommand(cmd, "docker compose build weaver-playwright")
		},
	})
}

const (
	weaverPlaywrightImageEnv        = "E2E_WEAVER_PLAYWRIGHT_IMAGE"
	weaverPlaywrightFingerprintEnv  = "E2E_WEAVER_PLAYWRIGHT_SOURCE_FINGERPRINT"
	weaverPlaywrightForceRebuildEnv = "E2E_FORCE_REBUILD_WEAVER_PLAYWRIGHT_IMAGE"
)

type weaverPlaywrightImageOps struct {
	fingerprint func() (string, error)
	label       func(image string) string
	build       func() error
}

// weaverPlaywrightImageReady is the tag this process has already resolved,
// under weaverPlaywrightImageMu. Every flow after the first pays nothing.
var weaverPlaywrightImageReady string

// resolveWeaverPlaywrightImage settles which Playwright image the flows run.
// The source fingerprint hashes the whole build context, so it is taken once
// per process; a flow process whose parent already resolved the image
// inherits the tag and fingerprint through the environment and only checks
// that the image still carries that fingerprint. A forced rebuild is spent
// by the process that does it, so its flows do not rebuild again.
func resolveWeaverPlaywrightImage(ops weaverPlaywrightImageOps) error {
	image := strings.TrimSpace(os.Getenv(weaverPlaywrightImageEnv))
	if weaverPlaywrightImageReady != "" && image == weaverPlaywrightImageReady {
		return nil
	}
	force := envBool(weaverPlaywrightForceRebuildEnv, false)
	if inherited := strings.TrimSpace(os.Getenv(weaverPlaywrightFingerprintEnv)); !force && image != "" &&
		inherited != "" && ops.label(image) == inherited {
		weaverPlaywrightImageReady = image
		return nil
	}

	fingerprint, err := ops.fingerprint()
	if err != nil {
		return err
	}
	if image == "" {
		// The tag carries the fingerprint so checkouts with different specs
		// never move each other's tag mid-run.
		image = weaverReleasePlaywrightRepository + ":" + shortFingerprint(fingerprint)
		setEnv(weaverPlaywrightImageEnv, image)
	}
	setEnv(weaverPlaywrightFingerprintEnv, fingerprint)
	if !force && ops.label(image) == fingerprint {
		log.Printf("reusing current Weaver Playwright image: %s (source fingerprint %s)", image, shortFingerprint(fingerprint))
		weaverPlaywrightImageReady = image
		return nil
	}
	if err := ops.build(); err != nil {
		return err
	}
	if force {
		setEnv(weaverPlaywrightForceRebuildEnv, "0")
	}
	weaverPlaywrightImageReady = image
	return nil
}

func weaverPlaywrightImageFingerprint(root string) (string, error) {
	digest := sha256.New()
	writeFingerprintField(digest, weaverPlaywrightImageFingerprintSchema)
	matcher, err := dockerIgnoreMatcher(root)
	if err != nil {
		return "", err
	}
	if err := hashBuildContext(digest, "playwright-weaver", root, matcher, nil); err != nil {
		return "", fmt.Errorf("fingerprint Weaver Playwright build context %s: %w", root, err)
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func runWeaverReleasePlaywright(ctx context.Context, script string) (err error) {
	stage := strings.TrimSpace(os.Getenv("E2E_WEAVER_ARTIFACT_STAGE"))
	if stage == "" {
		stage = script
	}
	defer endWeaverReleaseStage("playwright "+stage, weaverReleaseStagePlaywright,
		beginWeaverReleaseStage("playwright "+stage, weaverReleaseStagePlaywright), &err)
	err = runWeaverReleasePlaywrightOnce(ctx, script)
	if err == nil {
		return nil
	}
	switch playwrightFailureOf(err) {
	case playwrightBrowserCrashed:
		log.Printf("browser infrastructure failed for %s; retrying once: %v", script, err)
		return runWeaverReleasePlaywrightOnce(ctx, script)
	case playwrightTestFailed:
		return err
	}
	return err
}

// weaverReleaseFlowDeadlineEnv carries the instant the gate kills a flow's
// process group, so the flow can stop Playwright before that.
const weaverReleaseFlowDeadlineEnv = "E2E_WEAVER_RELEASE_FLOW_DEADLINE"

// weaverReleaseFlowWindup is what a flow needs after Playwright stops:
// Playwright writing traces and its report, the container exiting,
// and the flow capturing diagnostics and tearing its stack down.
const weaverReleaseFlowWindup = 90 * time.Second

// weaverPlaywrightBudgetEnv tells Playwright how long it may run; the
// Playwright config caps each test's timeout and the run's global timeout
// by it.
const weaverPlaywrightBudgetEnv = "E2E_WEAVER_PLAYWRIGHT_BUDGET_MS"

// weaverReleasePlaywrightBudget is how long Playwright may run so that the
// flow still winds up before the gate's kill. A killed Playwright leaves no
// trace or report, so a stuck test must end through Playwright's own
// timeouts instead. ok is false when no deadline was passed down.
func weaverReleasePlaywrightBudget(now time.Time, getenv func(string) string) (budget time.Duration, ok bool, err error) {
	value := strings.TrimSpace(getenv(weaverReleaseFlowDeadlineEnv))
	if value == "" {
		return 0, false, nil
	}
	deadline, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return 0, false, fmt.Errorf("%s=%q: %w", weaverReleaseFlowDeadlineEnv, value, err)
	}
	return deadline.Sub(now) - weaverReleaseFlowWindup, true, nil
}

func runWeaverReleasePlaywrightOnce(ctx context.Context, script string) error {
	run := []string{"run", "--rm", "--no-deps"}
	budget, bounded, err := weaverReleasePlaywrightBudget(time.Now(), os.Getenv)
	if err != nil {
		return err
	}
	if bounded {
		if budget < time.Second {
			return fmt.Errorf("the flow deadline leaves no time to run Playwright %s and keep its evidence", script)
		}
		run = append(run, "-e", fmt.Sprintf("%s=%d", weaverPlaywrightBudgetEnv, budget.Milliseconds()))
	}
	args := append(
		dockerComposeArgs(append(run, "weaver-playwright")...),
		"npm", "run", "test:"+script,
	)
	cmd := containerengine.CommandContext(ctx, args...)
	cmd.Dir = e2eDir()
	return runExternalCommand(cmd, "docker compose run weaver-playwright "+script)
}

// playwrightFailure is why a Playwright run failed.
type playwrightFailure int

const (
	// A test failed: the run's own result.
	playwrightTestFailed playwrightFailure = iota
	// The browser itself went down: the run is tried once more.
	playwrightBrowserCrashed
)

// playwrightFailureOf reads the cause of a failed run from Playwright's
// output, which says it in words alone. It is the one place those words are
// read.
func playwrightFailureOf(err error) playwrightFailure {
	message := strings.ToLower(err.Error())
	for _, marker := range []string{
		"browser closed unexpectedly",
		"browser process exited",
		"failed to launch browser",
		"browser crashed",
	} {
		if strings.Contains(message, marker) {
			return playwrightBrowserCrashed
		}
	}
	// Playwright closes a timed-out test's context, so a call still in flight
	// reports the browser as closed. That is the test failing, not the browser.
	if strings.Contains(message, "test timeout of") {
		return playwrightTestFailed
	}
	if strings.Contains(message, "browser has been closed") {
		return playwrightBrowserCrashed
	}
	return playwrightTestFailed
}

type weaverReleaseNntpConnections struct {
	Attempted       int64 `json:"attempted"`
	Accepted        int64 `json:"accepted"`
	Rejected        int64 `json:"rejected"`
	Active          int64 `json:"active"`
	PeakActive      int64 `json:"peak_active"`
	ConfiguredLimit int   `json:"configured_limit"`
}

func captureWeaverReleaseStageDiagnostics(stage string) (err error) {
	defer endWeaverReleaseStage("evidence "+stage, weaverReleaseStageLifecycle, time.Now(), &err)
	artifactsDir := strings.TrimSpace(os.Getenv("E2E_WEAVER_PLAYWRIGHT_ARTIFACTS_DIR"))
	if artifactsDir == "" {
		return errors.New("E2E_WEAVER_PLAYWRIGHT_ARTIFACTS_DIR is required")
	}
	stage = strings.Trim(strings.TrimSpace(stage), "/")
	if stage == "" || stage == "." || strings.Contains(stage, "..") {
		return fmt.Errorf("invalid Weaver release artifact stage %q", stage)
	}
	dir := filepath.Join(absolutePath(artifactsDir), stage)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return captureWeaverReleaseDiagnostics(dir)
}

// The four pulls of a stage's evidence share nothing, so they run side by
// side: a stage waits for the slowest instead of the sum. Their errors are
// joined in the order the pulls are listed, whatever order they finish in.
func captureWeaverReleaseDiagnostics(dir string) error {
	pulls := []func() error{
		func() error {
			return captureDockerComposeOutput(filepath.Join(dir, "docker-compose.log"), "logs", "--no-color", "--timestamps")
		},
		func() error {
			return captureDockerComposeOutput(filepath.Join(dir, "docker-compose.ps.txt"), "ps", "-a")
		},
		func() error { return captureWeaverReleaseMetrics(dir) },
		func() error { return captureWeaverReleaseNntpCounters(dir) },
	}
	return runWeaverReleasePulls(pulls)
}

func runWeaverReleasePulls(pulls []func() error) error {
	errs := make([]error, len(pulls))
	var wg sync.WaitGroup
	for index, pull := range pulls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[index] = pull()
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// Weaver's Prometheus page, when it answers. A Weaver that does not answer
// fails no stage, since some stages leave it down: what was read, how the
// read failed and how long it took go to weaver-metrics.error.txt.
func captureWeaverReleaseMetrics(dir string) error {
	basePath := strings.Trim(strings.TrimSpace(os.Getenv("E2E_WEAVER_BASE_URL")), "/")
	metricsURL := strings.TrimRight(defaultWeaverURL(), "/")
	if basePath != "" {
		metricsURL += "/" + basePath
	}
	metricsURL += "/metrics"
	asked := time.Now()
	body, err := readWeaverReleaseMetrics(metricsURL)
	if err != nil {
		text := fmt.Sprintf("GET %s at %s failed after %s: %v\n",
			metricsURL, asked.Format(time.RFC3339), time.Since(asked).Round(time.Millisecond), err)
		return os.WriteFile(filepath.Join(dir, "weaver-metrics.error.txt"), []byte(text), 0o644)
	}
	return os.WriteFile(filepath.Join(dir, "weaver-metrics.prom"), body, 0o644)
}

func readWeaverReleaseMetrics(url string) ([]byte, error) {
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Get(url)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("answered %s", response.Status)
	}
	return body, nil
}

// The fake NNTP server's counters, asked one after another on its own
// connections.
func captureWeaverReleaseNntpCounters(dir string) error {
	var errs []error
	evidence := struct {
		Body        restartNntpMetrics           `json:"body"`
		Stat        restartNntpMetrics           `json:"stat"`
		Connections weaverReleaseNntpConnections `json:"connections"`
	}{}
	if body, err := fetchNntpBodyMetricsFrom(nntpHost(), nntpPort(), ""); err != nil {
		errs = append(errs, err)
	} else {
		evidence.Body = body
	}
	if stat, err := fetchNntpStatMetricsFrom(nntpHost(), nntpPort(), ""); err != nil {
		errs = append(errs, err)
	} else {
		evidence.Stat = stat
	}
	if response, err := sendNntpCommandToWithRetry(nntpHost(), nntpPort(), "METRICS CONNECTIONS", 3); err != nil {
		errs = append(errs, err)
	} else if !strings.HasPrefix(response, "290 ") {
		errs = append(errs, fmt.Errorf("unexpected NNTP connection metrics response: %s", response))
	} else if err := json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(response, "290 "))), &evidence.Connections); err != nil {
		errs = append(errs, err)
	}
	if err := writeWeaverReleaseJSON(filepath.Join(dir, "fake-nntp-counters.json"), evidence); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func captureWeaverReleaseDiagnosticsWithMarker(dir string) (err error) {
	defer endWeaverReleaseStage("evidence final", weaverReleaseStageLifecycle, time.Now(), &err)
	evidenceErr := captureWeaverReleaseDiagnostics(dir)
	marker := map[string]any{
		"captured_at": time.Now().UTC(),
		"status":      "passed",
	}
	if evidenceErr != nil {
		marker["status"] = "failed"
		marker["error"] = evidenceErr.Error()
	}
	markerErr := writeWeaverReleaseJSON(filepath.Join(dir, weaverReleaseDiagnosticsMarker), marker)
	return errors.Join(evidenceErr, markerErr)
}

func newWeaverReleaseGateRunDir() (string, error) {
	root := weaverReleaseGateRoot()
	if err := os.MkdirAll(root, 0o755); err != nil {
		return "", err
	}
	runDir := filepath.Join(root, time.Now().UTC().Format("20060102-150405.000000000"))
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return "", err
	}
	return runDir, nil
}

func weaverReleaseGateRoot() string {
	if value := strings.TrimSpace(os.Getenv("E2E_WEAVER_RELEASE_GATE_ROOT")); value != "" {
		return resolveSymlinkedRoot(absolutePath(value))
	}
	return filepath.Join(resolveSymlinkedRoot("/tmp"), "weaver-e2e-release-gate")
}

// Flows bind-mount files out of the run directory, so the path must be the
// one the container engine sees. A Podman machine shares /private but not
// /tmp, and macOS makes /tmp a symlink into /private, so resolve the root's
// symlinks when it exists; a root yet to be created is returned as given.
func resolveSymlinkedRoot(root string) string {
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		return root
	}
	return resolved
}

func writeWeaverReleaseLatestPointer(runDir string) error {
	return writeWeaverReleaseJSON(filepath.Join(weaverReleaseGateRoot(), "latest.json"), map[string]string{
		"run_dir": runDir,
	})
}

func writeWeaverReleaseJSON(path string, value any) error {
	body, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, body, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func printWeaverReleaseSummary(results []weaverReleasePhaseResult, runDir string, workers int, wall time.Duration) {
	fmt.Println("\nWEAVER RELEASE GATE")
	flows := make([]weaverReleaseFlowTiming, 0, len(results))
	for _, result := range results {
		status := "PASS"
		if result.Err != nil {
			status = "FAIL"
		}
		fmt.Printf("  %-4s %-42s %-8s %8s  queued %8s  playwright %8s  lifecycle %8s\n",
			status, result.Phase.Flow, result.Phase.Datastore,
			result.Duration.Round(time.Second), result.Timing.QueueWait.Round(time.Second),
			result.Timing.Playwright.Round(time.Second), result.Timing.Lifecycle.Round(time.Second))
		flows = append(flows, result.Timing)
	}
	fmt.Println("\nWALL CLOCK")
	for _, line := range summarizeWeaverReleaseGateTiming(flows, workers, wall).lines() {
		fmt.Printf("  %s\n", line)
	}
	if totals := weaverReleaseStageTotals(flows); len(totals) > 0 {
		fmt.Println("  Σ by stage:")
		for _, total := range totals {
			fmt.Printf("    %-14s %-10s %s\n", total.Stage, total.Kind,
				(time.Duration(total.DurationMS) * time.Millisecond).Round(time.Second))
		}
	}
	fmt.Printf("  artifacts: %s\n", runDir)
}

func cmdWeaverReleaseConsole(args []string) {
	target := "latest"
	if len(args) > 0 && strings.TrimSpace(args[0]) != "" {
		target = args[0]
	}
	runDir, err := resolveWeaverReleaseConsoleRunDir(target)
	if err != nil {
		log.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	url := "http://" + listener.Addr().String() + "/"
	log.Printf("Weaver release console: %s", url)
	server := &http.Server{Handler: weaverReleaseConsoleHandler(runDir)}
	go func() {
		_ = server.Serve(listener)
	}()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdownCtx)
}

func resolveWeaverReleaseConsoleRunDir(target string) (string, error) {
	if target != "latest" {
		path := absolutePath(target)
		if _, err := os.Stat(filepath.Join(path, "release-gate.json")); err != nil {
			return "", fmt.Errorf("open Weaver release run %s: %w", path, err)
		}
		return path, nil
	}
	body, err := os.ReadFile(filepath.Join(weaverReleaseGateRoot(), "latest.json"))
	if err != nil {
		return "", err
	}
	var pointer struct {
		RunDir string `json:"run_dir"`
	}
	if err := json.Unmarshal(body, &pointer); err != nil {
		return "", err
	}
	if pointer.RunDir == "" {
		return "", errors.New("latest Weaver release run pointer is empty")
	}
	return pointer.RunDir, nil
}

func weaverReleaseConsoleHandler(runDir string) http.Handler {
	files := http.FileServer(http.Dir(runDir))
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/" {
			files.ServeHTTP(w, request)
			return
		}
		manifestPath := filepath.Join(runDir, "release-gate.json")
		body, err := os.ReadFile(manifestPath)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var manifest weaverReleaseManifest
		if err := json.Unmarshal(body, &manifest); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		writer := bufio.NewWriter(w)
		_, _ = fmt.Fprintf(writer, "<!doctype html><meta charset=utf-8><title>Weaver release gate</title><h1>Weaver release gate: %s</h1><p>%s</p><ul>", manifest.Status, manifest.Mode)
		for _, phase := range manifest.Phases {
			relative, _ := filepath.Rel(runDir, phase.RootDir)
			_, _ = fmt.Fprintf(writer, `<li><a href="/%s/">%s / %s</a></li>`, filepath.ToSlash(relative), phase.Flow, phase.Datastore)
		}
		_, _ = io.WriteString(writer, "</ul>")
		_ = writer.Flush()
	})
}
