// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// fakeLocalImageEngine records what a plan builds.
type fakeLocalImageEngine struct {
	held     map[string]bool
	clones   map[string]error
	built    []string
	buildErr error
}

func (f *fakeLocalImageEngine) ops() localImageOps {
	return localImageOps{
		held:          func(image string) (bool, error) { return f.held[image], nil },
		checkVendored: func(b imageBuild) error { return f.clones[b.vendor] },
		buildVendored: func(b imageBuild) error {
			f.built = append(f.built, b.tag)
			f.held[b.tag] = true
			return f.buildErr
		},
		buildService: func(service string) error {
			f.built = append(f.built, "service "+service)
			return f.buildErr
		},
		vendorDir: "/vendor",
	}
}

func unit3dStageImages() []stageImage {
	return []stageImage{
		{Service: "unit3d-db", Image: "mysql@sha256:1"},
		{Service: "unit3d-web", Image: "ptr-unit3d-web:local"},
		{Service: "unit3d-announce", Image: "ptr-unit3d-announce:local"},
		{Service: "qbittorrent-seeder", Image: "ptr-qbittorrent:local", Build: true},
		{Service: "qbittorrent-leecher", Image: "ptr-qbittorrent:local", Build: true},
		{Service: captureService, Image: "ptr-tools:local", Build: true},
	}
}

func TestLocalImagesAllHeldBuildsNothing(t *testing.T) {
	spec := profiles["private-tracker-unit3d"]
	engine := &fakeLocalImageEngine{held: map[string]bool{
		"ptr-unit3d-web:local": true, "ptr-unit3d-announce:local": true, "ptr-qbittorrent:local": true, "ptr-tools:local": true,
	}, clones: map[string]error{"UNIT3D": errors.New("no clone"), "UNIT3D-Announce": errors.New("no clone")}}
	plan, err := planLocalImages(unit3dStageImages(), spec.imageBuilds, spec.buildServices, true, engine.ops())
	if err != nil {
		t.Fatalf("every image held, yet: %v", err)
	}
	if len(plan.Missing) != 0 {
		t.Fatalf("missing %v", plan.Missing)
	}
	if err := plan.Build(); err != nil || len(engine.built) != 0 {
		t.Fatalf("built %v, %v", engine.built, err)
	}
}

func TestLocalImagesBuildsOnlyTheMissingOnes(t *testing.T) {
	spec := profiles["private-tracker-unit3d"]
	engine := &fakeLocalImageEngine{held: map[string]bool{"ptr-unit3d-web:local": true, "ptr-tools:local": true}, clones: map[string]error{}}
	plan, err := planLocalImages(unit3dStageImages(), spec.imageBuilds, spec.buildServices, true, engine.ops())
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"ptr-unit3d-announce:local", "ptr-qbittorrent:local"}; !reflect.DeepEqual(plan.Missing, want) {
		t.Fatalf("missing %v, want %v", plan.Missing, want)
	}
	if len(engine.built) != 0 {
		t.Fatalf("the plan built %v before Build", engine.built)
	}
	if err := plan.Build(); err != nil {
		t.Fatal(err)
	}
	// One compose build per image: the two clients share theirs.
	if want := []string{"ptr-unit3d-announce:local", "service qbittorrent-seeder"}; !reflect.DeepEqual(engine.built, want) {
		t.Fatalf("built %v, want %v", engine.built, want)
	}
}

func TestLocalImagesWithoutVendoredLeavesTheTrackerImages(t *testing.T) {
	spec := profiles["private-tracker-unit3d"]
	engine := &fakeLocalImageEngine{held: map[string]bool{}, clones: map[string]error{"UNIT3D": errors.New("no clone"), "UNIT3D-Announce": errors.New("no clone")}}
	plan, err := planLocalImages(unit3dStageImages(), spec.imageBuilds, spec.buildServices, false, engine.ops())
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"ptr-qbittorrent:local", "ptr-tools:local"}; !reflect.DeepEqual(plan.Missing, want) {
		t.Fatalf("missing %v, want %v", plan.Missing, want)
	}
}

func TestLocalImagesNamesWhatAnUnbuildableImageNeeds(t *testing.T) {
	spec := profiles["private-tracker-unit3d"]
	engine := &fakeLocalImageEngine{held: map[string]bool{"ptr-unit3d-announce:local": true}, clones: map[string]error{"UNIT3D": errors.New("not a clone at a tag")}}
	images := unit3dStageImages()
	images[5].Build = false
	_, err := planLocalImages(images, spec.imageBuilds, spec.buildServices, true, engine.ops())
	if err == nil {
		t.Fatal("an unbuildable image passed")
	}
	for _, part := range []string{
		"ptr-unit3d-web:local (needs a clean clone of UNIT3D at v9.2.0 in /vendor, set by PTR_VENDOR_DIR: not a clone at a tag)",
		"ptr-tools:local (service ptr-capture has no build section)",
	} {
		if !strings.Contains(err.Error(), part) {
			t.Fatalf("error %q lacks %q", err, part)
		}
	}
	if len(engine.built) != 0 {
		t.Fatalf("built %v although the run cannot have every image", engine.built)
	}
}

func TestLocalImagesBuildFailureNamesTheImage(t *testing.T) {
	spec := profiles["private-tracker-unit3d"]
	engine := &fakeLocalImageEngine{held: map[string]bool{"ptr-unit3d-web:local": true, "ptr-unit3d-announce:local": true, "ptr-tools:local": true}, buildErr: errors.New("exit status 1")}
	plan, err := planLocalImages(unit3dStageImages(), spec.imageBuilds, spec.buildServices, true, engine.ops())
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.Build(); err == nil || !strings.Contains(err.Error(), "ptr-qbittorrent:local") {
		t.Fatalf("build error %v", err)
	}
}
