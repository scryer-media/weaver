// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
	"github.com/scryer-media/weaver/e2e/internal/swarmrig"
)

const webTorrentFlow = "webtorrent"

func webTorrentReleaseFlow() weaverReleaseFlowSpec {
	return weaverReleaseFlowSpec{
		Name: webTorrentFlow,
		Kind: weaverReleaseFlowCommand,
		Services: []string{"nntp", "nntp2", "weaver", "wt-tracker", "wt-js-seed", "wt-qbt-seed", "wt-js-fetch", "wt-qbt-fetch",
			"wt-js-late-seed", "wt-qbt-early-fetch", "wt-qbt-late-seed", "wt-js-early-fetch"},
		Datastores:   []weaverDatastore{weaverDatastoreSQLite},
		Artifacts:    []string{"status.json", "flow.log", "docker-compose.log", "webtorrent"},
		Timeout:      15 * time.Minute,
		ComposeFiles: []string{"docker-compose.webtorrent.yml"},
		NoCorpus:     true,
	}
}

// The lane's two images are built here, from base images pulled by digest
// and sources cloned at a pinned commit. No published image holds either: the
// Node one is a project with the rig's packages installed, and the published
// qBittorrent links a libtorrent without WebTorrent. Each pin lives here or
// in services/webtorrent-node/package-lock.json, and an image's tag names
// what it was built from, so changing a pin builds a new image.
const (
	webTorrentNodeBase       = "node:24-bookworm-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202"
	webTorrentNodeImage      = "weaver-e2e-webtorrent-node:3.0.21-node24"
	webTorrentQbtBase        = "debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979"
	webTorrentQbtImage       = "weaver-e2e-webtorrent-qbt:5.3.1-lt2.1.3"
	webTorrentLibtorrentGit  = "https://github.com/arvidn/libtorrent.git"
	webTorrentLibtorrentTag  = "v2.1.3"
	webTorrentLibtorrentRev  = "87b77c039e98200e0e7625ddc5bdc55b44c7f2c1"
	webTorrentQbittorrentGit = "https://github.com/qbittorrent/qBittorrent.git"
	webTorrentQbittorrentTag = "release-5.3.1"
	webTorrentQbittorrentRev = "f3cfbccd42dc07e7aa174b525f6d6dfd2d0595a0"
)

// webTorrentImage is one image the lane runs: the variable its compose file
// reads, the tag it is built under, its build folder under services, and the
// arguments its Dockerfile takes.
type webTorrentImage struct {
	env, image, folder string
	args               []string
}

func webTorrentImages() []webTorrentImage {
	return []webTorrentImage{
		{"E2E_WEBTORRENT_IMAGE", webTorrentNodeImage, "webtorrent-node", []string{
			"NODE_IMAGE=" + webTorrentNodeBase,
		}},
		{"E2E_WEBTORRENT_QBT_IMAGE", webTorrentQbtImage, "webtorrent-qbt", []string{
			"DEBIAN_IMAGE=" + webTorrentQbtBase,
			"LIBTORRENT_GIT=" + webTorrentLibtorrentGit,
			"LIBTORRENT_TAG=" + webTorrentLibtorrentTag,
			"LIBTORRENT_REV=" + webTorrentLibtorrentRev,
			"QBITTORRENT_GIT=" + webTorrentQbittorrentGit,
			"QBITTORRENT_TAG=" + webTorrentQbittorrentTag,
			"QBITTORRENT_REV=" + webTorrentQbittorrentRev,
		}},
	}
}

// ensureWebTorrentImage makes sure the engine holds the image, building it
// when it does not. An image the operator names in the variable is used when
// the engine holds it.
func ensureWebTorrentImage(item webTorrentImage) error {
	if named := strings.TrimSpace(os.Getenv(item.env)); named != "" && dockerImageExists(named) {
		return nil
	}
	setEnv(item.env, item.image)
	if dockerImageExists(item.image) {
		log.Printf("reusing webtorrent image %s", item.image)
		return nil
	}
	args := []string{"buildx", "build", "--load", "--provenance=false"}
	for _, arg := range item.args {
		args = append(args, "--build-arg", arg)
	}
	args = append(args, "-t", item.image, filepath.Join(e2eDir(), "services", item.folder))
	cmd := containerengine.Command(args...)
	cmd.Dir = e2eDir()
	if err := runExternalCommand(cmd, "build webtorrent image "+item.image); err != nil {
		return err
	}
	log.Printf("built webtorrent image %s", item.image)
	return nil
}

func prepareWebTorrentFlow(phase *weaverReleasePhase) error {
	for _, item := range webTorrentImages() {
		if err := ensureWebTorrentImage(item); err != nil {
			return err
		}
	}
	return writeWebTorrentFlowOverride(phase)
}

// writeWebTorrentFlowOverride adds to the phase's network override, as
// swarm-public does: Weaver's built-in DHT bootstrap names on its own
// loopback, so nothing it resolves before the flow's settings apply leaves
// the host. The engine names the wt network's bridge, as every network's
// (containerengine.BridgeName).
func writeWebTorrentFlowOverride(phase *weaverReleasePhase) error {
	var hosts strings.Builder
	for _, name := range torrentDHTBootstrapNames {
		fmt.Fprintf(&hosts, "      - %q\n", name+":127.0.0.1")
	}
	return appendComposeOverride(phase.ComposeOverride, fmt.Sprintf(`
services:
  weaver:
    extra_hosts:
%s`, hosts.String()))
}

func runWebTorrentFlow(ctx context.Context, spec weaverReleaseFlowSpec, datastore weaverDatastore, out string) error {
	runDir := strings.TrimSpace(os.Getenv("E2E_RUN_DIR"))
	if runDir == "" {
		return fmt.Errorf("E2E_RUN_DIR is required for the WebTorrent flow")
	}
	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return err
	}
	cfg, err := swarmRunConfig(filepath.Join(absolutePath(runDir), webTorrentFlow), out)
	if err != nil {
		return err
	}
	return timeWeaverReleaseStage("webtorrent-swarms", weaverReleaseStageLifecycle, func() error {
		return swarmrig.RunWebTorrent(ctx, cfg, func() (int64, int64, error) {
			resp, err := cfg.Weaver.Get("/metrics")
			if err != nil {
				return 0, 0, err
			}
			defer resp.Body.Close()
			if resp.StatusCode != 200 {
				return 0, 0, fmt.Errorf("read WebRTC counters: HTTP %d", resp.StatusCode)
			}
			raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
			if err != nil {
				return 0, 0, err
			}
			bytes := prometheusSamplesByLabel(raw, "weaver_torrent_webrtc_stream_bytes_total", "direction")
			return int64(bytes["received"]), int64(bytes["sent"]), nil
		})
	})
}
