// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Package trackerrig drives the private-tracker rig
// (docker-compose.private-tracker.yml). The release gate runs its stages
// through Rig inside a flow's compose project; cmd/ptr-rig runs Main by hand
// in a project of its own:
//
//	ptr-rig up       -profile P   start (PTR_REBUILD=1 rebuilds, =vendored only vendored images), set up the swarm, print addresses
//	ptr-rig info     -profile P   print addresses and keys of a running rig
//	ptr-rig evidence -profile P -out DIR   collect logs, snapshots, manifest.json
//	ptr-rig smoke    -profile P -out DIR   up, prove the private-tracker lifecycle, evidence, down
//	ptr-rig ssl      -profile P -out DIR   up, prove an SSL torrent over real TLS, evidence, down (needs a tracker that keeps info.ssl-cert; neither profile does)
//	ptr-rig weaver   -profile P -out DIR -weaver URL -weaver-container NAME [-weaver-key FILE]
//	                 up, hold a Weaver container to a tracker file for the profile's tracker, evidence, down
//	ptr-rig seedgoals -profile P -out DIR -scenario ratio|seedtime|seedtime-sleep|continuous-sleep|continuous-short [-seed-minutes N] [-clients weaver,qbittorrent] -weaver URL -weaver-container NAME [-weaver-key FILE]
//	                 per client under test: up, hold it to a seeding goal (ratio 2.0, or N minutes) against the tracker's credit, evidence, down
//	ptr-rig down     -profile P   remove the rig's compose project
//
// Profiles: private-tracker-unit3d, private-tracker-ocelot
// (an amd64 engine only: Ocelot does not build for arm64).
// By hand the rig is compose project -project (default ptr) and its state
// lives in PTR_RUN_DIR (default tmp/ptr/<profile> under the e2e directory).
// The Weaver under test is a container the rig connects to its network for
// the run; it must run with WEAVER_E2E_LOCAL_TRACKERS=1 to announce to the
// rig's tracker. Every wait is on a condition (an API state or a log line),
// polled; -wait bounds each one by hand, and the flow's timeout bounds a gate
// run.
package trackerrig

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func usage() {
	fmt.Fprintln(os.Stderr, "usage: ptr-rig up|info|evidence|smoke|ssl|weaver|seedgoals|down -profile <private-tracker-unit3d|private-tracker-ocelot> [-out DIR]")
	fmt.Fprintln(os.Stderr, "  -wait bounds each awaited condition (default 10m)")
	os.Exit(2)
}

// Main runs one ptr-rig command; args are the command line without the
// program name.
func Main(args []string) {
	if len(args) < 1 {
		usage()
	}
	cmd := args[0]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	profile := fs.String("profile", "", "rig profile")
	project := fs.String("project", "ptr", "compose project of the rig")
	out := fs.String("out", "", "evidence directory (evidence, smoke)")
	keep := fs.Bool("keep", false, "smoke, ssl, weaver: leave the rig running afterwards")
	plain := fs.String("plain", "natural", "smoke: how the plain announce is obtained where the profile needs one (ocelot): natural (wait for the client's own re-announce) or reannounce (torrents/reannounce)")
	weaverBase := fs.String("weaver", "", "weaver, seedgoals: the Weaver under test's HTTP origin, e.g. http://127.0.0.1:9090")
	weaverKey := fs.String("weaver-key", "", "weaver, seedgoals: file holding an admin API key of that Weaver (none where it trusts this host)")
	weaverContainer := fs.String("weaver-container", "", "weaver, seedgoals: that Weaver's container, connected to the rig network for the run")
	scenario := fs.String("scenario", scenarioRatio, "seedgoals: ratio (stop at ratio 2.0), seedtime (stop after -seed-minutes), or a freeze case: seedtime-sleep, continuous-sleep, continuous-short")
	seedMinutes := fs.Int("seed-minutes", 6, "seedgoals: the seed-time goal in minutes")
	clients := fs.String("clients", "weaver,qbittorrent", "seedgoals: the clients under test, in order")
	waitFor := fs.Duration("wait", 10*time.Minute, "upper bound for each awaited condition")
	_ = fs.Parse(args[1:])

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	target := WeaverTarget{Base: *weaverBase, Container: *weaverContainer, Attach: true}
	if *weaverKey != "" {
		key, err := os.ReadFile(*weaverKey)
		if err != nil {
			fail(fmt.Errorf("weaver API key: %w", err))
		}
		target.APIKey = strings.TrimSpace(string(key))
	}
	repo, err := repoRoot()
	if err != nil {
		fail(err)
	}
	rig, err := newRig(ctx, Config{
		Profile:      *profile,
		Dir:          repo,
		Project:      *project,
		ComposeFiles: []string{filepath.Join(repo, composeFile)},
		OwnsProject:  true,
		RunDir:       envOr("PTR_RUN_DIR", filepath.Join(repo, "tmp", "ptr", *profile)),
		WaitBound:    *waitFor,
		Weaver:       target,
	})
	if err != nil {
		fail(err)
	}
	switch cmd {
	case "up":
		err = rig.up()
		if err == nil {
			err = rig.printInfo(os.Stdout)
		}
	case "info":
		err = rig.loadState()
		if err == nil {
			err = rig.printInfo(os.Stdout)
		}
	case "evidence":
		err = rig.loadState()
		if err == nil {
			err = rig.collectEvidence(evidenceDir(*out, rig), nil)
		}
	case "smoke":
		err = rig.smoke(evidenceDir(*out, rig), *plain, *keep)
	case "ssl":
		err = rig.sslLeg(evidenceDir(*out, rig), *keep)
	case "weaver":
		if *weaverBase == "" || *weaverContainer == "" {
			usage()
		}
		err = rig.weaverLeg(evidenceDir(*out, rig), rig.weaverConfig(), *keep)
	case "seedgoals":
		err = rig.seedGoals(evidenceDir(*out, rig), *scenario, strings.Split(*clients, ","), *seedMinutes, rig.weaverConfig())
	case "down":
		err = rig.down()
	default:
		usage()
	}
	if err != nil {
		fail(err)
	}
}

func evidenceDir(out string, rig *rig) string {
	if out != "" {
		abs, err := filepath.Abs(out)
		if err == nil {
			return abs
		}
		return out
	}
	return filepath.Join(rig.runDir, "evidence")
}

func fail(err error) {
	fmt.Fprintf(os.Stderr, "ptr-rig: %s\n", redactText(err.Error()))
	os.Exit(1)
}
