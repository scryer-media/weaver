// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import "time"

// The swarm-i2p flow holds the flow's Weaver container to a qBittorrent over
// a closed I2P network of i2pd routers (docker-compose.swarm-i2p.yml, run by
// internal/swarmrig RunI2P). It shares the swarm-public flow's runner.

const swarmI2PFlowName = "swarm-i2p"

// i2pdImageEnv names the i2pd image the flow runs.
const i2pdImageEnv = "E2E_I2PD_IMAGE"

// i2pQbittorrentImageEnv names its qBittorrent, which must be built with
// libtorrent 2: the private-tracker rig's is on 1.2, which has no I2P.
const i2pQbittorrentImageEnv = "E2E_I2P_QBITTORRENT_IMAGE"

var swarmI2PFlowServices = []string{
	"nntp", "nntp2", "weaver",
	"swarm-capture",
	"swarm-i2pd-weaver", "swarm-i2pd-qbt", "swarm-i2pd-tracker", "swarm-i2pd-4", "swarm-i2pd-5",
	"swarm-qbt", "swarm-i2p-tracker", "swarm-clear", "swarm-api",
}

// swarmI2PFlowLocalImages are the images the flow runs that the release gate
// does not build on its own.
var swarmI2PFlowLocalImages = []struct{ env, fallback, how string }{
	{i2pdImageEnv, "an i2pd image", "named in " + i2pdImageEnv},
	{i2pQbittorrentImageEnv, "a qBittorrent image on libtorrent 2", "named in " + i2pQbittorrentImageEnv},
	{"", "ptr-tools:local", "the ptr task targets or PTR_REBUILD=1 in a tracker flow"},
	{"", swarmNginxImage, "pulled by its digest"},
}

func swarmI2PReleaseFlow() weaverReleaseFlowSpec {
	return weaverReleaseFlowSpec{
		Name:         swarmI2PFlowName,
		Kind:         weaverReleaseFlowCommand,
		Services:     swarmI2PFlowServices,
		Datastores:   []weaverDatastore{weaverDatastoreSQLite},
		Artifacts:    []string{"status.json", "flow.log", "docker-compose.log", "swarm"},
		Timeout:      60 * time.Minute,
		ComposeFiles: []string{"docker-compose.swarm-i2p.yml"},
	}
}
