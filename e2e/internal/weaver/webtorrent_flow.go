// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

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

func prepareWebTorrentFlow(phase *weaverReleasePhase) error {
	for _, item := range []struct{ key, image, needs string }{
		{"E2E_WEBTORRENT_IMAGE", "localhost/wt191-webtorrent:3.0.21", "Node with WebTorrent, WebRTC support and bittorrent-tracker under /test/node_modules"},
		{"E2E_WEBTORRENT_QBT_IMAGE", "localhost/plan191-qbt:5.3.1-lt213", "qbittorrent-nox linked to WebRTC-enabled libtorrent 2.1"},
	} {
		image := strings.TrimSpace(os.Getenv(item.key))
		if image == "" {
			image = item.image
		}
		if !dockerImageExists(image) {
			return fmt.Errorf("webtorrent needs local image %s (%s, set %s)", image, item.needs, item.key)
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
