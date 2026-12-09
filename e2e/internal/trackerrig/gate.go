// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
)

// Rig runs the rig's stages for a caller that owns the compose project, such
// as a release-gate flow. Each stage brings the rig up fresh in its own
// subdirectory of Config.RunDir, writes its evidence under the directory it
// is given, and removes the rig's services when it ends; the caller's other
// services (the Weaver under test among them) stay.
type Rig struct {
	ctx context.Context
	cfg Config
}

// New checks cfg and returns a Rig whose stages run under ctx.
func New(ctx context.Context, cfg Config) (*Rig, error) {
	if _, err := newRig(ctx, cfg); err != nil {
		return nil, err
	}
	return &Rig{ctx: ctx, cfg: cfg}, nil
}

// Profiles are the rig's profiles.
func Profiles() []string {
	return []string{"private-tracker-unit3d", "private-tracker-ocelot"}
}

// stage is the rig for one stage, in its own run directory.
func (g *Rig) stage(name string) (*rig, error) {
	cfg := g.cfg
	cfg.RunDir = filepath.Join(g.cfg.RunDir, name)
	return newRig(g.ctx, cfg)
}

// MissingImages lists the local images the profile needs that the engine
// does not hold. The rig pulls nothing.
func (g *Rig) MissingImages() ([]string, error) {
	r, err := g.stage("images")
	if err != nil {
		return nil, err
	}
	return r.missingImages(g.ctx)
}

// Smoke runs the qBittorrent-only lifecycle stage.
func (g *Rig) Smoke(out string) error {
	r, err := g.stage("smoke")
	if err != nil {
		return err
	}
	return r.smoke(out, "natural", false)
}

// Weaver holds the Weaver under test to a tracker file for the profile's
// tracker.
func (g *Rig) Weaver(out string) error {
	r, err := g.stage("weaver")
	if err != nil {
		return err
	}
	if err := g.needWeaver(); err != nil {
		return err
	}
	return r.weaverLeg(out, r.weaverConfig(), false)
}

// SeedGoals holds each client of clients (weaver, qbittorrent) to the
// scenario's seeding goal against the tracker's credit.
func (g *Rig) SeedGoals(out, scenario string, clients []string, seedMinutes int) error {
	r, err := g.stage("seedgoals-" + scenario)
	if err != nil {
		return err
	}
	for _, c := range clients {
		if strings.TrimSpace(c) == "weaver" {
			if err := g.needWeaver(); err != nil {
				return err
			}
		}
	}
	return r.seedGoals(out, scenario, clients, seedMinutes, r.weaverConfig())
}

// SSL runs the SSL-torrent stage. Neither profile's tracker keeps
// info.ssl-cert, so it refuses before bringing anything up.
func (g *Rig) SSL(out string) error {
	r, err := g.stage("ssl")
	if err != nil {
		return err
	}
	return r.sslLeg(out, false)
}

func (g *Rig) needWeaver() error {
	if g.cfg.Weaver.Base == "" || g.cfg.Weaver.Container == "" {
		return fmt.Errorf("the stage needs the Weaver under test's address and container")
	}
	return nil
}

// weaverConfig is the Weaver leg's view of the rig's Weaver target.
func (r *rig) weaverConfig() weaverConfig {
	return weaverConfig{base: r.weaver.Base, key: r.weaver.APIKey, container: r.weaver.Container}
}
