// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/composeutil"
)

// The override names the internal bridge inside the networks map, points
// Weaver's built-in bootstrap names at its loopback, and is never moved to
// another subnet at stack-up, which would rewrite both away.
func TestWebTorrentOverrideKeepsItsBridgeAndLocalNames(t *testing.T) {
	spec, ok := weaverReleaseFlowSpecFor(webTorrentFlow)
	if !ok {
		t.Fatal("no webtorrent flow")
	}
	root := t.TempDir()
	phase := &weaverReleasePhase{
		Flow:            spec.Name,
		Datastore:       "sqlite",
		Project:         "weaver-e2e-test-webtorrent",
		RootDir:         root,
		RunDir:          filepath.Join(root, "run"),
		ComposeOverride: filepath.Join(root, "network.compose.override.yml"),
		Spec:            spec,
	}
	if err := composeutil.WriteNetworkOverride(phase.ComposeOverride, "10.240.1.0/24"); err != nil {
		t.Fatal(err)
	}
	if err := writeWebTorrentFlowOverride(phase); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(phase.ComposeOverride)
	if err != nil {
		t.Fatal(err)
	}
	override := string(raw)
	networks, services, ok := strings.Cut(override, "\nservices:\n")
	if !ok {
		t.Fatalf("override has no services map:\n%s", override)
	}
	if !strings.HasPrefix(networks, "networks:\n") {
		t.Fatalf("override has no networks map:\n%s", override)
	}
	for _, name := range torrentDHTBootstrapNames {
		if !strings.Contains(services, "  weaver:\n    extra_hosts:\n") || !strings.Contains(services, `"`+name+`:127.0.0.1"`) {
			t.Fatalf("%s does not resolve to Weaver's loopback:\n%s", name, override)
		}
	}
	env := phase.env()
	if got, ok := env[stackNetworkOverrideEnv]; ok {
		t.Fatalf("%s = %q: a subnet move would drop the wt bridge name and the local names", stackNetworkOverrideEnv, got)
	}
	files := strings.Split(env["COMPOSE_FILE"], string(os.PathListSeparator))
	if len(files) != 3 || filepath.Base(files[1]) != "docker-compose.webtorrent.yml" || files[2] != phase.ComposeOverride {
		t.Fatalf("COMPOSE_FILE = %v", files)
	}
}

func TestWebTorrentAloneDoesNotCheckTheCorpus(t *testing.T) {
	alone, err := resolveWeaverReleaseGateSpecs(webTorrentFlow)
	if err != nil {
		t.Fatal(err)
	}
	if len(alone) != 1 || releaseFlowsNeedCorpus(alone) {
		t.Fatalf("a run of the WebTorrent flow alone checks the corpus: %d flow(s)", len(alone))
	}
	all, err := resolveWeaverReleaseGateSpecs("all")
	if err != nil {
		t.Fatal(err)
	}
	if !releaseFlowsNeedCorpus(all) {
		t.Fatal("a run of every flow does not check the corpus")
	}
	other, ok := weaverReleaseFlowSpecFor("torrents")
	if !ok || !releaseFlowsNeedCorpus(append(alone, other)) {
		t.Fatal("a run with a flow that seeds does not check the corpus")
	}
}
