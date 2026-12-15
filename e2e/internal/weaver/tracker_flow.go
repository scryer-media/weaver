// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
	"github.com/scryer-media/weaver/e2e/internal/trackerrig"
)

// The private-tracker flows hold the flow's Weaver container to a real
// private tracker (docker-compose.private-tracker.yml, run by
// internal/trackerrig) in the flow's own compose project: a qBittorrent-only
// smoke of the rig, then the Weaver leg, then the seeding goals. Each stage
// brings the rig up fresh and removes it when it ends; Weaver stays up.

// trackerSeedGoalScenarios are the seeding-goal scenarios a tracker flow
// runs, each for Weaver and for qBittorrent. The freeze cases are left to
// the rig by hand: each holds a client frozen for minutes of wall clock.
var trackerSeedGoalScenarios = []string{"ratio", "seedtime"}

// trackerSeedGoalClients are the clients under test in each scenario.
var trackerSeedGoalClients = []string{"weaver", "qbittorrent"}

// trackerSeedMinutes is the seedtime scenario's goal.
const trackerSeedMinutes = 6

// trackerReleaseFlow is the flow for one rig profile. extended keeps it out
// of the default set.
func trackerReleaseFlow(name, profile string, extended bool, timeout time.Duration) weaverReleaseFlowSpec {
	return weaverReleaseFlowSpec{
		Name:         name,
		Kind:         weaverReleaseFlowCommand,
		Services:     []string{"nntp", "nntp2", "weaver"},
		Datastores:   []weaverDatastore{weaverDatastoreSQLite},
		Artifacts:    []string{"status.json", "flow.log", "docker-compose.log", "tracker"},
		Timeout:      timeout,
		ComposeFiles: []string{"docker-compose.private-tracker.yml"},
		ExtendedOnly: extended,
		Env:          map[string]string{trackerProfileEnv: profile},
	}
}

// trackerProfileEnv carries a tracker flow's rig profile to the flow.
const trackerProfileEnv = "E2E_TRACKER_PROFILE"

func isTrackerFlow(name string) bool { return name == "tracker-unit3d" || name == "tracker-ocelot" }

// writeTrackerFlowOverride adds the Weaver service's settings for a tracker
// flow to the phase's generated override: WEAVER_E2E_LOCAL_TRACKERS lets it
// announce to the rig's tracker on the compose network (it is read only at
// start, from the environment), and the DHT bootstrap names point at its own
// loopback, as in the torrent lane, so the DHT never leaves the network.
func writeTrackerFlowOverride(phase *weaverReleasePhase) error {
	var hosts strings.Builder
	for _, name := range torrentDHTBootstrapNames {
		fmt.Fprintf(&hosts, "      - \"%s:127.0.0.1\"\n", name)
	}
	return appendComposeOverride(phase.ComposeOverride, fmt.Sprintf(`
services:
  weaver:
    environment:
      WEAVER_E2E_LOCAL_TRACKERS: "1"
    extra_hosts:
%s`, hosts.String()))
}

func runWeaverTrackerReleaseFlow(ctx context.Context, spec weaverReleaseFlowSpec, datastore weaverDatastore, artifactsDir string) error {
	profile := spec.Env[trackerProfileEnv]
	if profile == "private-tracker-ocelot" {
		if err := requireAMD64Engine(ctx); err != nil {
			return err
		}
	}
	runDir := strings.TrimSpace(os.Getenv("E2E_RUN_DIR"))
	if runDir == "" {
		return errors.New("E2E_RUN_DIR is required for a tracker flow")
	}
	rigConfig := trackerrig.Config{
		Profile: profile,
		Dir:     e2eDir(),
		Project: composeProject(),
		// COMPOSE_FILE from the phase names the flow's files, the rig's
		// among them.
		OwnsProject: false,
		RunDir:      filepath.Join(absolutePath(runDir), "ptr"),
		// Teardown removes a service that shares another's network
		// namespace before that service.
		NamespaceParents: composeNetworkNamespaceParents,
	}
	rig, err := trackerrig.New(ctx, rigConfig)
	if err != nil {
		return err
	}
	// Every image the stages' services name must be in the engine before
	// the first stage, except those this run builds (PTR_REBUILD): nothing
	// pulls.
	missing, err := rig.MissingImages()
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		return fmt.Errorf("the %s flow needs images the engine does not hold: %s; a built one comes from PTR_REBUILD=1 (the vendored clones in PTR_VENDOR_DIR), a pulled one must be pulled first",
			spec.Name, strings.Join(missing, ", "))
	}
	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return err
	}
	container, err := dockerComposeServiceContainerID("weaver")
	if err != nil {
		return fmt.Errorf("find the Weaver container: %w", err)
	}
	base := defaultWeaverURL()
	if err := timeWeaverReleaseStage("torrent-settings", weaverReleaseStageLifecycle, func() error {
		return enableTrackerFlowTorrents(base)
	}); err != nil {
		return err
	}
	// The rig calls Weaver with its own client, so it gets an API key:
	// settings, tracker rules and the tracker-file operations are ADMIN.
	key, err := mintTrackerRigKey(base)
	if err != nil {
		return err
	}
	rigConfig.Weaver = trackerrig.WeaverTarget{Base: base, APIKey: key, Container: container}
	if rig, err = trackerrig.New(ctx, rigConfig); err != nil {
		return err
	}

	out := filepath.Join(artifactsDir, "tracker")
	stages := []trackerStage{
		{"tracker-smoke", func() error { return rig.Smoke(filepath.Join(out, "smoke")) }},
		{"tracker-weaver", func() error { return rig.Weaver(filepath.Join(out, "weaver")) }},
	}
	for _, scenario := range trackerSeedGoalScenarios {
		stages = append(stages, trackerStage{"tracker-seedgoals-" + scenario, func() error {
			return rig.SeedGoals(filepath.Join(out, "seedgoals-"+scenario), scenario, trackerSeedGoalClients, trackerSeedMinutes)
		}})
	}
	results, err := runTrackerStages(ctx, spec.Name, stages, func(name string, run func() error) error {
		return timeWeaverReleaseStage(name, weaverReleaseStageLifecycle, run)
	})
	if wErr := os.MkdirAll(out, 0o755); wErr != nil {
		err = errors.Join(err, wErr)
	} else if wErr := writeWeaverReleaseJSON(filepath.Join(out, "stages.json"), results); wErr != nil {
		err = errors.Join(err, fmt.Errorf("write stages.json: %w", wErr))
	}
	return err
}

// trackerStage is one rig stage of a tracker flow.
type trackerStage struct {
	name string
	run  func() error
}

// trackerStageResult is how one stage ended: passed, failed or skipped.
type trackerStageResult struct {
	Stage  string `json:"stage"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// runTrackerStages runs the stages in order through run. Each stage needs
// the stack the one before it took down: once a stage fails (its stack did
// not come up, a check failed, or its teardown failed) or the flow's context
// ends, the remaining stages are skipped and reported as skipped.
func runTrackerStages(ctx context.Context, flow string, stages []trackerStage, run func(string, func() error) error) ([]trackerStageResult, error) {
	results := make([]trackerStageResult, 0, len(stages))
	var failed []error
	stopped := ""
	for _, stage := range stages {
		if stopped == "" && ctx.Err() != nil {
			stopped = "the flow's context ended"
		}
		if stopped != "" {
			log.Printf("tracker flow %s: stage %s skipped: %s", flow, stage.name, stopped)
			results = append(results, trackerStageResult{Stage: stage.name, Status: "skipped", Error: stopped})
			continue
		}
		log.Printf("tracker flow %s: stage %s", flow, stage.name)
		if err := run(stage.name, stage.run); err != nil {
			log.Printf("tracker flow %s: stage %s failed: %v", flow, stage.name, err)
			failed = append(failed, fmt.Errorf("%s: %w", stage.name, err))
			results = append(results, trackerStageResult{Stage: stage.name, Status: "failed", Error: err.Error()})
			stopped = stage.name + " failed"
			continue
		}
		results = append(results, trackerStageResult{Stage: stage.name, Status: "passed"})
	}
	var skipped []string
	for _, r := range results {
		if r.Status == "skipped" {
			skipped = append(skipped, r.Stage)
		}
	}
	if len(skipped) > 0 {
		failed = append(failed, fmt.Errorf("skipped after %s: %s", stopped, strings.Join(skipped, ", ")))
	}
	return results, errors.Join(failed...)
}

const trackerRigKeyMutation = `mutation { createApiKey(name: "tracker-rig", scope: ADMIN) { rawKey } }`

// mintTrackerRigKey creates the ADMIN API key the rig's stages call Weaver
// with, through the harness's signed-in client. The key is returned only:
// it is never logged or written to evidence.
func mintTrackerRigKey(base string) (string, error) {
	payload, err := json.Marshal(map[string]any{"query": trackerRigKeyMutation})
	if err != nil {
		return "", err
	}
	resp, err := postGraphQL(base, payload)
	if err != nil {
		return "", fmt.Errorf("tracker rig API key: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("tracker rig API key: %w", err)
	}
	return parseTrackerRigKey(resp.StatusCode, raw)
}

// parseTrackerRigKey reads the key from a createApiKey answer. An error
// names the status and Weaver's messages, never the body, which would hold
// the key.
func parseTrackerRigKey(status int, raw []byte) (string, error) {
	var answer struct {
		Data struct {
			CreateApiKey struct {
				RawKey string `json:"rawKey"`
			} `json:"createApiKey"`
		} `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
		Code string `json:"code"`
	}
	if err := json.Unmarshal(raw, &answer); err != nil {
		return "", fmt.Errorf("tracker rig API key: HTTP %d, undecodable answer", status)
	}
	if len(answer.Errors) > 0 {
		var msgs []string
		for _, e := range answer.Errors {
			msgs = append(msgs, e.Message)
		}
		return "", fmt.Errorf("tracker rig API key: HTTP %d: %s", status, strings.Join(msgs, "; "))
	}
	key := strings.TrimSpace(answer.Data.CreateApiKey.RawKey)
	if status/100 != 2 || key == "" {
		return "", fmt.Errorf("tracker rig API key: HTTP %d %s, no key in the answer", status, answer.Code)
	}
	return key, nil
}

const trackerFlowTorrentSettings = `mutation($input: GeneralSettingsInput!) { updateSettings(input: $input) { torrent { enabled dht lsd pex upnp } } }`

func trackerFlowTorrentSettingsInput() map[string]any {
	return map[string]any{"torrent": map[string]any{
		"enabled": true, "upnp": false, "dht": true, "lsd": true, "pex": true,
	}}
}

// enableTrackerFlowTorrents turns torrents on with discovery on, so the
// private flag, not a setting, is what keeps a private torrent off DHT, LSD
// and peer exchange. UPnP stays off: it would reach out of the network.
func enableTrackerFlowTorrents(base string) error {
	payload, err := json.Marshal(map[string]any{
		"query":     trackerFlowTorrentSettings,
		"variables": map[string]any{"input": trackerFlowTorrentSettingsInput()},
	})
	if err != nil {
		return err
	}
	resp, err := postGraphQL(base, payload)
	if err != nil {
		return fmt.Errorf("torrent settings: %w", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var answer struct {
		Data struct {
			UpdateSettings struct {
				Torrent struct {
					Enabled bool `json:"enabled"`
					DHT     bool `json:"dht"`
					LSD     bool `json:"lsd"`
					PEX     bool `json:"pex"`
					UPnP    bool `json:"upnp"`
				} `json:"torrent"`
			} `json:"updateSettings"`
		} `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("torrent settings: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if err := json.Unmarshal(raw, &answer); err != nil {
		return fmt.Errorf("torrent settings answer: %w", err)
	}
	if len(answer.Errors) > 0 {
		return fmt.Errorf("torrent settings: %s", answer.Errors[0].Message)
	}
	got := answer.Data.UpdateSettings.Torrent
	if !got.Enabled || !got.DHT || !got.LSD || !got.PEX || got.UPnP {
		return fmt.Errorf("torrent settings came back %+v", got)
	}
	return nil
}

// requireAMD64Engine refuses an engine whose containers do not run amd64:
// Ocelot does not build for arm64, and under emulation it does not run.
func requireAMD64Engine(ctx context.Context) error {
	format := "{{.Architecture}}"
	if containerengine.Current().Kind == containerengine.Podman {
		format = "{{.Host.Arch}}"
	}
	out, err := containerengine.CommandContext(ctx, "info", "--format", format).Output()
	if err != nil {
		return fmt.Errorf("read the container engine's architecture: %w", err)
	}
	arch := strings.TrimSpace(string(out))
	if !engineArchIsAMD64(arch) {
		return fmt.Errorf("the tracker-ocelot flow needs an amd64 container engine, and this one runs %s: Ocelot does not build for arm64, and under emulation it does not run", arch)
	}
	return nil
}

func engineArchIsAMD64(arch string) bool {
	switch strings.ToLower(strings.TrimSpace(arch)) {
	case "amd64", "x86_64":
		return true
	}
	return false
}
