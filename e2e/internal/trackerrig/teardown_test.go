// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

// A sidecar started with the rig's labels is what the sidecar filters list,
// for its own project only.
func TestSidecarLabelsMatchTheSidecarFilters(t *testing.T) {
	r := &rig{project: "weaver-e2e-1-tracker-unit3d-sqlite"}
	labels := map[string]string{}
	args := r.sidecarLabels()
	for i := 0; i+1 < len(args); i += 2 {
		if args[i] != "--label" {
			t.Fatalf("sidecar labels %v: want --label pairs", args)
		}
		k, v, _ := strings.Cut(args[i+1], "=")
		labels[k] = v
	}
	matches := func(project string) bool {
		filters := SidecarFilters(project)
		for i := 0; i+1 < len(filters); i += 2 {
			k, v, hasValue := strings.Cut(strings.TrimPrefix(filters[i+1], "label="), "=")
			got, ok := labels[k]
			if !ok || (hasValue && got != v) {
				return false
			}
		}
		return true
	}
	if !matches(r.project) {
		t.Fatalf("labels %v are not listed by the filters for %s", labels, r.project)
	}
	if matches("weaver-e2e-2-other") {
		t.Fatalf("labels %v are listed by another project's filters", labels)
	}
	if labels["com.docker.compose.project"] != r.project || labels[SidecarLabel] == "" {
		t.Fatalf("labels = %v", labels)
	}
}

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
