// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

// The capture sidecar shares the leecher's network namespace, so teardown
// removes it in a pass before the leecher's.
func TestRemovalPassesRemoveNamespaceSharersFirst(t *testing.T) {
	parents := map[string]string{"ptr-capture": "qbittorrent-leecher", "capture": "weaver"}
	services := []string{"unit3d-db", "qbittorrent-seeder", "qbittorrent-leecher", "ptr-capture"}
	got := removalPasses(services, parents)
	want := [][]string{{"ptr-capture"}, {"unit3d-db", "qbittorrent-seeder", "qbittorrent-leecher"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("passes %v, want %v", got, want)
	}
}

// A sharer whose parent is not among the services, or no table at all,
// needs no separate pass.
func TestRemovalPassesOnePassWithoutAListedParent(t *testing.T) {
	services := []string{"unit3d-db", "ptr-capture"}
	for _, parents := range []map[string]string{nil, {"ptr-capture": "qbittorrent-leecher"}} {
		if got := removalPasses(services, parents); !reflect.DeepEqual(got, [][]string{services}) {
			t.Fatalf("parents %v: passes %v", parents, got)
		}
	}
}

// Every stage's service set, seed goals included, removes ptr-capture
// before qbittorrent-leecher.
func TestEveryStageTearsTheCaptureDownFirst(t *testing.T) {
	parents := map[string]string{"ptr-capture": "qbittorrent-leecher"}
	for _, name := range Profiles() {
		for _, seedGoals := range []bool{false, true} {
			r := &rig{spec: profiles[name], namespaceParents: parents}
			if seedGoals {
				r.useSeedGoalServices()
			}
			passes := removalPasses(r.services(), parents)
			if len(passes) != 2 || !slices.Equal(passes[0], []string{"ptr-capture"}) || slices.Contains(passes[1], "ptr-capture") {
				t.Fatalf("%s (seed goals %v): passes %v", name, seedGoals, passes)
			}
		}
	}
}

const composeConfigFixture = `{
  "name": "p",
  "services": {
    "unit3d-db": {"image": "docker.io/library/mysql:8.4@sha256:76f0", "pull_policy": "never"},
    "unit3d-web": {"image": "ptr-unit3d-web:local", "pull_policy": "never"},
    "qbittorrent-leecher": {"image": "ptr-qbittorrent:local", "build": {"context": "/e2e/services/ptr-qbittorrent"}},
    "qbittorrent-seeder": {"image": "ptr-qbittorrent:local", "build": {"context": "/e2e/services/ptr-qbittorrent"}},
    "ptr-capture": {"image": "ptr-tools:local", "build": {"context": "/e2e/services/ptr-tools"}},
    "weaver": {"image": "weaver-e2e-weaver:abc"}
  }
}`

// The images come from the compose config, for the stage's services only,
// in their order.
func TestComposeImagesReadsTheStagesServices(t *testing.T) {
	got, err := composeImages([]byte(composeConfigFixture), []string{"unit3d-db", "unit3d-web", "qbittorrent-leecher", "ptr-capture"})
	if err != nil {
		t.Fatal(err)
	}
	want := []stageImage{
		{"unit3d-db", "docker.io/library/mysql:8.4@sha256:76f0", false},
		{"unit3d-web", "ptr-unit3d-web:local", false},
		{"qbittorrent-leecher", "ptr-qbittorrent:local", true},
		{"ptr-capture", "ptr-tools:local", true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("images %+v, want %+v", got, want)
	}
}

func TestComposeImagesRefusesAnUnknownOrImagelessService(t *testing.T) {
	if _, err := composeImages([]byte(composeConfigFixture), []string{"nope"}); err == nil || !strings.Contains(err.Error(), "no service nope") {
		t.Fatalf("err = %v", err)
	}
	if _, err := composeImages([]byte(`{"services":{"x":{"build":{"context":"."}}}}`), []string{"x"}); err == nil {
		t.Fatal("an imageless service passed")
	}
}

// Without PTR_REBUILD every image must be present, pulled and built alike;
// with it, only what the run will not build.
func TestImagesToHoldLeavesOutOnlyWhatTheRunBuilds(t *testing.T) {
	images, err := composeImages([]byte(composeConfigFixture), []string{"unit3d-db", "unit3d-web", "qbittorrent-seeder", "qbittorrent-leecher", "ptr-capture"})
	if err != nil {
		t.Fatal(err)
	}
	vendored := []string{"ptr-unit3d-web:local"}
	buildServices := []string{"qbittorrent-seeder", "qbittorrent-leecher", "ptr-capture"}
	names := func(rebuild string) []string {
		var out []string
		for _, img := range imagesToHold(images, rebuild, vendored, buildServices) {
			out = append(out, img.Image)
		}
		return out
	}
	for rebuild, want := range map[string][]string{
		"":         {"docker.io/library/mysql:8.4@sha256:76f0", "ptr-unit3d-web:local", "ptr-qbittorrent:local", "ptr-tools:local"},
		"vendored": {"docker.io/library/mysql:8.4@sha256:76f0", "ptr-qbittorrent:local", "ptr-tools:local"},
		"1":        {"docker.io/library/mysql:8.4@sha256:76f0"},
	} {
		if got := names(rebuild); !slices.Equal(got, want) {
			t.Fatalf("PTR_REBUILD=%q: %v, want %v", rebuild, got, want)
		}
	}
}
