// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/composeutil"
	"github.com/scryer-media/weaver/e2e/internal/containerengine"
	"github.com/scryer-media/weaver/e2e/internal/swarmrig"
)

// The swarm-public flow holds the flow's Weaver container to a public swarm
// of other clients (docker-compose.swarm.yml, run by internal/swarmrig) on a
// network with no route out: three qBittorrents, rqbit, Transmission, eight
// DHT-only Transmission nodes, the fixture tracker and a web seed. Each check reads its verdict from the other
// clients, the tracker's event log or the packet capture.

const swarmFlowName = "swarm-public"

// swarmTransmissionImage is docker-compose.swarm.yml's Transmission image,
// which the flow does not pull.
const swarmTransmissionImage = "lscr.io/linuxserver/transmission:4.1.4-r0-ls373@sha256:54d90761b75cac1c2af6901ce6edaac037cbd77ce8624236321e33154602f76a"

// swarmNginxImage is docker-compose.swarm.yml's web seed and API stub
// image, pinned the same way.
const swarmNginxImage = "docker.io/library/nginx:1.31-alpine@sha256:a3554c0d0b48177b1413c26e01f695334428020d9df01243fbae3e11cfd17417"

// swarmRunDirEnv names the run directory the compose file mounts.
const swarmRunDirEnv = "SWARM_RUN_DIR"

// swarmOnlyEnv, when set, runs the named checks alone (comma-separated).
const swarmOnlyEnv = "E2E_SWARM_ONLY"

// swarmFlowServices are the services the flow starts: Weaver and its NNTP
// fixtures, as every flow, and the swarm.
var swarmFlowServices = []string{
	"nntp", "nntp2", "weaver",
	"swarm-capture",
	"swarm-qbt-a", "swarm-qbt-b", "swarm-qbt-c", "swarm-qbt-b-capture",
	"swarm-rqbit", "swarm-transmission", "swarm-transmission-capture",
	"swarm-dht-1", "swarm-dht-2", "swarm-dht-3", "swarm-dht-4",
	"swarm-dht-5", "swarm-dht-6", "swarm-dht-7", "swarm-dht-8",
	"swarm-tracker", "swarm-webseed", "swarm-api",
}

// swarmFlowLocalImages are the images the flow runs that the release gate
// does not build on its own: the private-tracker flows' qBittorrent and
// capture images, and the pinned Transmission and nginx images.
var swarmFlowLocalImages = []struct{ env, fallback, how string }{
	{"PTR_QBITTORRENT_IMAGE", "ptr-qbittorrent:local", "the ptr task targets or PTR_REBUILD=1 in a tracker flow"},
	{"", "ptr-tools:local", "the ptr task targets or PTR_REBUILD=1 in a tracker flow"},
	{"", swarmTransmissionImage, "pulled by its digest"},
	{"", swarmNginxImage, "pulled by its digest"},
}

func swarmPublicReleaseFlow() weaverReleaseFlowSpec {
	return weaverReleaseFlowSpec{
		Name:         swarmFlowName,
		Kind:         weaverReleaseFlowCommand,
		Services:     swarmFlowServices,
		Datastores:   []weaverDatastore{weaverDatastoreSQLite},
		Artifacts:    []string{"status.json", "flow.log", "docker-compose.log", "swarm"},
		Timeout:      120 * time.Minute,
		ComposeFiles: []string{"docker-compose.swarm.yml"},
	}
}

func isSwarmFlow(name string) bool { return name == swarmFlowName || name == swarmI2PFlowName }

// swarmFlowRunDir is the phase's swarm directory.
func swarmFlowRunDir(phaseRunDir string) string { return filepath.Join(phaseRunDir, "swarm") }

// writeSwarmFlowOverride points Weaver's built-in DHT bootstrap names at its
// own loopback, as the torrent lane does, so nothing it resolves before the
// flow's settings name the in-swarm nodes leaves the host. The engine names
// the swarm networks' bridges, as every network's
// (containerengine.BridgeName).
func writeSwarmFlowOverride(phase *weaverReleasePhase) error {
	if err := composeutil.WriteNetworkOverride(phase.ComposeOverride, phase.NetworkSubnet); err != nil {
		return err
	}
	var hosts strings.Builder
	for _, name := range torrentDHTBootstrapNames {
		fmt.Fprintf(&hosts, "      - \"%s:127.0.0.1\"\n", name)
	}
	return appendComposeOverride(phase.ComposeOverride, fmt.Sprintf(`
services:
  weaver:
    extra_hosts:
%s`, hosts.String()))
}

// swarmFlowTeardown removes the services that join another's network
// namespace before compose down removes the rest: the engine refuses to
// remove a namespace owner while one still joins it.
func swarmFlowTeardown(services []string) error {
	dependents, _ := splitNamespaceDependents(services)
	var rmErr error
	if len(dependents) > 0 {
		cmd := containerengine.Command(dockerComposeArgs(append([]string{"rm", "--force", "--stop"}, dependents...)...)...)
		cmd.Dir = e2eDir()
		rmErr = runExternalCommand(cmd, "docker compose rm namespace dependents")
	}
	return errors.Join(rmErr, dockerComposeDown())
}

// swarmHost is the flow's compose project as the rig sees it.
type swarmHost struct{}

func (swarmHost) ContainerID(service string) (string, error) {
	return dockerComposeServiceContainerID(service)
}

func (swarmHost) HostPort(service, containerPort string) (int, error) {
	return inspectDockerHostPort(service, containerPort)
}

// swarmFlowImagesHeld pulls each digest-pinned image the flow runs that the
// engine lacks, and fails, naming them, when an image is still missing. The
// gate asks before it starts the flow's stack, so a missing image is named,
// not met as a compose error.
func swarmFlowImagesHeld(flow string) error {
	images := swarmFlowLocalImages
	if flow == swarmI2PFlowName {
		images = swarmI2PFlowLocalImages
	}
	var missing []string
	for _, image := range images {
		name := image.fallback
		if image.env != "" {
			if value := strings.TrimSpace(os.Getenv(image.env)); value != "" {
				name = value
			}
		}
		if containerengine.Pinned(name) {
			if err := containerengine.PullPinned(context.Background(), name); err != nil {
				missing = append(missing, fmt.Sprintf("%s (pull failed: %v)", name, err))
			}
			continue
		}
		if !dockerImageExists(name) {
			missing = append(missing, fmt.Sprintf("%s (%s)", name, image.how))
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("the %s flow needs local images the engine does not hold: %s", flow, strings.Join(missing, ", "))
	}
	return nil
}

func runWeaverSwarmReleaseFlow(ctx context.Context, spec weaverReleaseFlowSpec, datastore weaverDatastore, artifactsDir string) error {
	runDir := strings.TrimSpace(os.Getenv("E2E_RUN_DIR"))
	if runDir == "" {
		return errors.New("E2E_RUN_DIR is required for the swarm flow")
	}
	if err := swarmFlowImagesHeld(spec.Name); err != nil {
		return err
	}
	if err := ensureLocalWeaverPlaywrightImage(); err != nil {
		return err
	}
	if err := ensureTorrentPeerImage(); err != nil {
		return err
	}
	swarmDir := swarmFlowRunDir(absolutePath(runDir))
	prepare, run := swarmrig.Prepare, swarmrig.Run
	if spec.Name == swarmI2PFlowName {
		prepare, run = swarmrig.PrepareI2P, swarmrig.RunI2P
	}
	if err := prepare(swarmDir); err != nil {
		return fmt.Errorf("prepare the swarm directory: %w", err)
	}
	// The stack-up's readiness wait is the host's check that Weaver's
	// published port answers; it runs before the first check.
	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return err
	}
	cfg, err := swarmRunConfig(swarmDir, artifactsDir)
	if err != nil {
		return err
	}
	if only := strings.TrimSpace(os.Getenv(swarmOnlyEnv)); only != "" {
		for _, name := range strings.Split(only, ",") {
			if name = strings.TrimSpace(name); name != "" {
				cfg.Only = append(cfg.Only, name)
			}
		}
	}
	log.Printf("swarm flow: checks under %s", filepath.Join(artifactsDir, "swarm"))
	return timeWeaverReleaseStage("swarm-checks", weaverReleaseStageLifecycle, func() error {
		return run(ctx, cfg)
	})
}

func swarmRunConfig(swarmDir, artifactsDir string) (swarmrig.Config, error) {
	base := defaultWeaverURL()
	client := weaverHTTPClient(base, 60*time.Second)
	if err := refreshWeaverBrowserSession(client, base); err != nil {
		return swarmrig.Config{}, fmt.Errorf("open a Weaver session: %w", err)
	}
	return swarmrig.Config{
		Host: swarmHost{},
		Weaver: swarmrig.WeaverAPI{
			Base: base,
			PostGraphQL: func(payload []byte) (*http.Response, error) {
				return postGraphQLWithClient(client, base, payload)
			},
			Get: func(path string) (*http.Response, error) {
				return client.Get(weaverBaseURL(base) + path)
			},
		},
		RunDir: swarmDir,
		Out:    artifactsDir,
	}, nil
}
