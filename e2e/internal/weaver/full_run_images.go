// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/scryer-media/weaver/e2e/internal/trackerrig"
)

// fullRunRigProfile is the rig profile whose images a full run prepares. The
// Ocelot profile runs only on amd64 engines and only in extended runs; its
// flow keeps its own check.
const fullRunRigProfile = "private-tracker-unit3d"

// fullPhaseRigImages reports whether a phase's flows run the tracker rig's
// own images: the qBittorrent clients and capture tools (the swarm and
// UNIT3D flows), and with vendored also the UNIT3D images built from
// vendored clones (the UNIT3D flows).
func fullPhaseRigImages(phase *fullPhaseContext) (needed, vendored bool) {
	if phase == nil || phase.Command != "release-gate" {
		return false, false
	}
	mode := "all"
	if len(phase.Args) > 0 && strings.TrimSpace(phase.Args[0]) != "" {
		mode = phase.Args[0]
	}
	specs, err := resolveWeaverReleaseGateSpecs(mode)
	if err != nil {
		// The phase reports its own mode error.
		return false, false
	}
	for _, spec := range specs {
		if isSwarmFlow(spec.Name) {
			needed = true
		}
		if usesTrackerRig(spec.Name) && spec.Env[trackerProfileEnv] == fullRunRigProfile {
			needed, vendored = true, true
		}
	}
	return needed, vendored
}

// fullRunRigComposeFiles are the files the image check reads, in the order
// a tracker flow names them: the base file first, because the engine overlay
// names every service of the base file and compose refuses a service that
// has no image.
func fullRunRigComposeFiles(dir string) []string {
	return []string{
		filepath.Join(dir, "docker-compose.yml"),
		filepath.Join(dir, "docker-compose.private-tracker.yml"),
	}
}

// fullRunRigImages checks, before any phase starts, the tracker rig images
// the selected phases' flows run. It returns nil when no phase runs them,
// the images to build otherwise, and an error naming each missing image
// that cannot be built and what it needs.
func fullRunRigImages(ctx context.Context, tempRoot string, phases []*fullPhaseContext) (*trackerrig.LocalImages, error) {
	needed, vendored := false, false
	for _, phase := range phases {
		phaseNeeds, phaseVendored := fullPhaseRigImages(phase)
		needed = needed || phaseNeeds
		vendored = vendored || phaseVendored
	}
	if !needed {
		return nil, nil
	}
	dir := e2eDir()
	rig, err := trackerrig.New(ctx, trackerrig.Config{
		Profile: fullRunRigProfile,
		Dir:     dir,
		// The project only names compose's config and build commands;
		// nothing starts in it.
		Project:      "weaver-e2e-rig-images",
		ComposeFiles: fullRunRigComposeFiles(dir),
		RunDir:       filepath.Join(tempRoot, "rig-images"),
	})
	if err != nil {
		return nil, err
	}
	images, err := rig.LocalImages(vendored)
	if err != nil {
		return nil, fmt.Errorf("tracker rig images: %w", err)
	}
	return images, nil
}

// fullRunImages is the run's shared image preparation: the local Weaver
// image, and with it the Playwright and torrent peer images and the tracker
// rig's images where the run needs them. It runs once, in the parent
// process, while phases seed and the native binary builds.
type fullRunImages struct {
	ready chan struct{}
	// weaverErr is the Weaver, Playwright or peer image failure.
	weaverErr error
	// rigErr is the tracker rig image failure.
	rigErr error
}

// startFullRunImages starts the preparation: prepareWeaver when a phase
// needs the local Weaver image, then buildRig when it is set. It returns
// nil when there is nothing to prepare.
func startFullRunImages(phases []*fullPhaseContext, prepareWeaver func() error, buildRig func() error) *fullRunImages {
	weaverNeeded := false
	for _, phase := range phases {
		if fullPhaseNeedsLocalWeaverImage(phase) {
			weaverNeeded = true
			break
		}
	}
	if !weaverNeeded && buildRig == nil {
		return nil
	}
	images := &fullRunImages{ready: make(chan struct{})}
	go func() {
		defer close(images.ready)
		if weaverNeeded {
			images.weaverErr = prepareWeaver()
		}
		if buildRig != nil {
			images.rigErr = buildRig()
		}
	}()
	return images
}

// await waits until the preparation has ended, whichever images the phase
// uses: no phase starts its stack while images are still being built. The
// error is the one that concerns the phase; a phase that uses none of the
// images runs even when their preparation failed.
func (images *fullRunImages) await(phase *fullPhaseContext) error {
	if images == nil {
		return nil
	}
	<-images.ready
	if fullPhaseNeedsLocalWeaverImage(phase) && images.weaverErr != nil {
		return fmt.Errorf("prepare local Weaver image: %w", images.weaverErr)
	}
	if needed, _ := fullPhaseRigImages(phase); needed && images.rigErr != nil {
		return fmt.Errorf("prepare tracker rig images: %w", images.rigErr)
	}
	return nil
}
