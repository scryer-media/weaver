// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"fmt"
	"slices"
	"strings"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
)

// LocalImages is what a run must do so the rig's own images are in the
// engine before a flow starts: build each one the engine does not hold.
type LocalImages struct {
	// Missing are the rig's own images the engine does not hold, in build
	// order.
	Missing []string
	build   func() error
}

// Build builds the missing images, one at a time; it does nothing when
// none is missing.
func (l *LocalImages) Build() error {
	if l == nil || l.build == nil {
		return nil
	}
	return l.build()
}

// LocalImages finds the images the rig makes itself that the engine does
// not hold: its build services' images (the qBittorrent clients and the
// capture tools) and, with vendored, the profile's images built from
// vendored clones. A held image is not rebuilt. It returns an error naming
// each missing image that cannot be built, and what it needs, before
// anything is built.
func (g *Rig) LocalImages(vendored bool) (*LocalImages, error) {
	r, err := g.stage("local-images")
	if err != nil {
		return nil, err
	}
	images, err := r.stageImages(g.ctx)
	if err != nil {
		return nil, err
	}
	ctx := g.ctx
	return planLocalImages(images, r.spec.imageBuilds, r.spec.buildServices, vendored, localImageOps{
		held: func(image string) (bool, error) { return containerengine.Held(ctx, image) },
		checkVendored: func(b imageBuild) error {
			if r.fetchesClone(b) {
				// The build fetches it.
				return nil
			}
			return r.checkClone(ctx, b)
		},
		buildVendored: func(b imageBuild) error { return r.buildImage(ctx, b) },
		buildService:  func(service string) error { return r.compose(ctx, "build", service) },
		vendorDir:     r.vendorDir(),
	})
}

// localImageOps are the engine and clone operations planLocalImages uses.
type localImageOps struct {
	held          func(image string) (bool, error)
	checkVendored func(b imageBuild) error
	buildVendored func(b imageBuild) error
	buildService  func(service string) error
	vendorDir     string
}

// planLocalImages decides which of the rig's own images a run builds:
// images are the stage's services' images from the compose config, builds
// the profile's vendored images, buildServices the services compose builds.
func planLocalImages(images []stageImage, builds []imageBuild, buildServices []string, vendored bool, ops localImageOps) (*LocalImages, error) {
	plan := &LocalImages{}
	var steps []func() error
	var unbuildable []string
	if vendored {
		for _, b := range builds {
			held, err := ops.held(b.tag)
			if err != nil {
				return nil, err
			}
			if held {
				continue
			}
			plan.Missing = append(plan.Missing, b.tag)
			if err := ops.checkVendored(b); err != nil {
				unbuildable = append(unbuildable, fmt.Sprintf("%s (needs a clean clone of %s at %s in %s, set by PTR_VENDOR_DIR: %v)", b.tag, b.vendor, b.rev, ops.vendorDir, err))
				continue
			}
			steps = append(steps, func() error {
				if err := ops.buildVendored(b); err != nil {
					return fmt.Errorf("build %s: %w", b.tag, err)
				}
				return nil
			})
		}
	}
	seen := map[string]bool{}
	for _, img := range images {
		if !slices.Contains(buildServices, img.Service) || seen[img.Image] {
			continue
		}
		seen[img.Image] = true
		held, err := ops.held(img.Image)
		if err != nil {
			return nil, err
		}
		if held {
			continue
		}
		plan.Missing = append(plan.Missing, img.Image)
		if !img.Build {
			unbuildable = append(unbuildable, fmt.Sprintf("%s (service %s has no build section)", img.Image, img.Service))
			continue
		}
		service := img.Service
		steps = append(steps, func() error {
			if err := ops.buildService(service); err != nil {
				return fmt.Errorf("compose build %s for %s: %w", service, img.Image, err)
			}
			return nil
		})
	}
	if len(unbuildable) > 0 {
		return nil, fmt.Errorf("the tracker rig cannot build: %s", strings.Join(unbuildable, "; "))
	}
	if len(steps) > 0 {
		plan.build = func() error {
			for _, step := range steps {
				if err := step(); err != nil {
					return err
				}
			}
			return nil
		}
	}
	return plan, nil
}
