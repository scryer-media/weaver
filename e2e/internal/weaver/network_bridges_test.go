// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/composeutil"
	"github.com/scryer-media/weaver/e2e/internal/containerengine"
)

// Every network of every stack the harness runs gets a bridge named from its
// project and key: the layouts the gates and suites run, each with the
// networks it creates.
func TestEveryHarnessStackNamesEveryNetworksBridge(t *testing.T) {
	dir := e2eDir()
	file := func(name string) string { return filepath.Join(dir, name) }
	root := t.TempDir()

	plainOverride := filepath.Join(root, "plain.yml")
	if err := composeutil.WriteNetworkOverride(plainOverride, "10.250.9.0/24"); err != nil {
		t.Fatal(err)
	}
	postingOverride := filepath.Join(root, "posting.yml")
	if err := composeutil.WriteNetworkOverride(postingOverride, "10.246.9.0/24"); err != nil {
		t.Fatal(err)
	}
	if err := writePostingFixedAddresses(&postingGroupPhase{Group: "route", Subnet: "10.246.9.0/24", Override: postingOverride}); err != nil {
		t.Fatal(err)
	}
	swarm := &weaverReleasePhase{Project: "p", NetworkSubnet: "10.250.205.0/24", ComposeOverride: filepath.Join(root, "swarm.yml")}
	if err := writeSwarmFlowOverride(swarm); err != nil {
		t.Fatal(err)
	}
	egress := advancedTestPhase(t, advancedNetworkingReleaseFlow(), "10.249.1.0/24", "10.249.2.0/24")
	if err := writeAdvancedNetworkOverride(egress); err != nil {
		t.Fatal(err)
	}

	stacks := []struct {
		name     string
		files    []string
		networks []string
	}{
		{"suites (functional, restart, chaos, container restart)", []string{file("docker-compose.yml")}, []string{"default"}},
		{"pre-seeded suites", []string{file("docker-compose.yml"), file("docker-compose.preseeded-nntp.yml")}, []string{"default"}},
		{"release-gate flow", []string{file("docker-compose.yml"), plainOverride}, []string{"default"}},
		{"posting group", []string{file("docker-compose.yml"), file("docker-compose.posting.yml"), postingOverride}, []string{"default"}},
		{"swarm flow", []string{file("docker-compose.yml"), file("docker-compose.swarm.yml"), swarm.ComposeOverride}, []string{"default", "swarm", "swarm-web"}},
		{"WebTorrent flow", []string{file("docker-compose.yml"), file("docker-compose.webtorrent.yml"), swarm.ComposeOverride}, []string{"default", "wt"}},
		{"I2P swarm flow", []string{file("docker-compose.yml"), file("docker-compose.swarm-i2p.yml"), swarm.ComposeOverride}, []string{"default", "swarm"}},
		{"tracker flow", []string{file("docker-compose.yml"), file("docker-compose.private-tracker.yml"), plainOverride}, []string{"default"}},
		{"tracker rig by hand", []string{file("docker-compose.private-tracker.yml")}, []string{"default"}},
		{"advanced networking flow", []string{file("docker-compose.yml"), file(advancedNetworkingComposeFile), egress.ComposeOverride}, []string{"default", "egress-a", "egress-b"}},
		{"two-NIC stack", []string{file("docker-compose.yml"), file(advancedNetworkingComposeFile), file("docker-compose.two-nic.yml")}, []string{"default"}},
		{"filesystem gate", []string{file("docker-compose.yml"), file("docker-compose.filesystem.yml")}, []string{"default"}},
	}

	covered := map[string]bool{}
	for _, stack := range stacks {
		for _, f := range stack.files {
			covered[filepath.Base(f)] = true
		}
		const project = "weaver-e2e-1796870043022425000-stack"
		bridges := containerengine.ComposeNetworkBridges(project, stack.files)
		if got := slices.Sorted(maps.Keys(bridges)); !slices.Equal(got, stack.networks) {
			t.Fatalf("%s: bridges for %v, want %v", stack.name, got, stack.networks)
		}
		seen := map[string]string{}
		for network, bridge := range bridges {
			if bridge != containerengine.BridgeName(project, network) || len(bridge) > 15 || !strings.HasPrefix(bridge, containerengine.BridgePrefix) {
				t.Fatalf("%s: network %s has bridge %q", stack.name, network, bridge)
			}
			if other, ok := seen[bridge]; ok {
				t.Fatalf("%s: networks %s and %s share bridge %s", stack.name, other, network, bridge)
			}
			seen[bridge] = network
		}
	}

	// A new compose file joins a stack above, so its networks are checked.
	composeFiles, err := filepath.Glob(filepath.Join(dir, "docker-compose*.yml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range composeFiles {
		if !covered[filepath.Base(f)] {
			t.Errorf("%s is in no stack this test checks", filepath.Base(f))
		}
	}
}
