// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"
)

const composeFile = "docker-compose.private-tracker.yml"

// Mac-facing addresses. Container listen ports equal the published ports.
const (
	seederWebUI   = "http://127.0.0.1:19781"
	leecherWebUI  = "http://127.0.0.1:19782"
	seederBTPort  = 19681
	leecherBTPort = 19682
	// The seed-goal stage's qBittorrent under test and its second leecher
	// (compose profile seedgoals).
	clientWebUI    = "http://127.0.0.1:19785"
	leecher2WebUI  = "http://127.0.0.1:19786"
	clientBTPort   = 19685
	leecher2BTPort = 19686
)

type profileSpec struct {
	name       string
	containers []string
	// buildServices are the services whose images come from this repo; up
	// builds them only with PTR_REBUILD=1, one at a time. Every image must
	// otherwise already exist: up never builds or pulls one.
	buildServices []string
	// trackerLogContainers are the containers whose stdout is "the tracker log".
	trackerLogContainers []string
	// torrentSource is the info.source the site stamps on upload (Gazelle's
	// SOURCE_FLAG); set so the upload leaves the infohash unchanged.
	torrentSource string
	// plainAnnounce: the smoke waits for (or forces) a plain re-announce
	// between completed and stopped. Off where the tracker's interval is far
	// longer than a smoke and an early announce is itself a violation.
	plainAnnounce bool
	// imageBuilds are images ptr-rig builds itself from a vendored clone
	// (PTR_REBUILD=1), one at a time.
	imageBuilds []imageBuild
	newTracker  func(r *rig) tracker
}

var profiles = map[string]profileSpec{
	"private-tracker-unit3d": {
		name:                 "private-tracker-unit3d",
		containers:           []string{"ptr-unit3d-db", "ptr-unit3d-web", "ptr-unit3d-announce", "ptr-unit3d-proxy", "ptr-seeder", "ptr-leecher", "ptr-capture"},
		buildServices:        []string{"qbittorrent-seeder", "qbittorrent-leecher", "capture"},
		trackerLogContainers: []string{"ptr-unit3d-proxy", "ptr-unit3d-announce", "ptr-unit3d-web", "ptr-unit3d-db"},
		imageBuilds: []imageBuild{
			{tag: "ptr-unit3d-announce:local", dockerfile: "services/ptr-unit3d/Dockerfile.announce", vendor: "UNIT3D-Announce", rev: "v0.3.1"},
			{tag: "ptr-unit3d-web:local", dockerfile: "services/ptr-unit3d/Dockerfile.web", vendor: "UNIT3D", rev: "v9.2.0"},
		},
		newTracker: func(r *rig) tracker {
			return &unit3dTracker{rig: r, api: "http://127.0.0.1:19071", proxy: "http://127.0.0.1:19069"}
		},
	},
	"private-tracker-ocelot": {
		name:                 "private-tracker-ocelot",
		containers:           []string{"ptr-gazelle-web", "ptr-gazelle-mysql", "ptr-gazelle-pg", "ptr-gazelle-memcached", "ptr-ocelot", "ptr-ocelot-proxy", "ptr-seeder", "ptr-leecher", "ptr-capture"},
		buildServices:        []string{"qbittorrent-seeder", "qbittorrent-leecher", "capture"},
		trackerLogContainers: []string{"ptr-ocelot", "ptr-ocelot-proxy", "ptr-gazelle-web"},
		torrentSource:        "OPS",
		plainAnnounce:        true,
		// Gazelle and Ocelot carry no tag at the pinned commits.
		imageBuilds: []imageBuild{
			{tag: "ptr-ocelot:local", dockerfile: "services/ptr-ocelot/Dockerfile", vendor: "ocelot", rev: "d254fcad6e11a0d7cb60c781403ab8b0daa3526d"},
			{tag: "ptr-gazelle-pg:local", dockerfile: "services/ptr-gazelle/Dockerfile.pg", vendor: "Gazelle", rev: "58e3b9e73031ff1082f3909123f52f57263970cc"},
			{tag: "ptr-gazelle-web:local", dockerfile: "services/ptr-gazelle/Dockerfile.web", vendor: "Gazelle", rev: "58e3b9e73031ff1082f3909123f52f57263970cc"},
		},
		newTracker: func(r *rig) tracker { return newOcelotTracker(r, "http://127.0.0.1:19701") },
	},
}

// tracker is what the swarm setup and the smoke need from each profile.
type tracker interface {
	waitReady(ctx context.Context) error
	// mintKey registers one client and returns its passkey.
	mintKey(ctx context.Context, role string) (string, error)
	// register makes the torrent announceable (whitelist / upload).
	register(ctx context.Context, manifest *torrentManifest) error
	// announceURL is the URL a client container announces to; macAnnounceURL
	// the one a client on the Mac uses.
	announceURL(key string) string
	macAnnounceURL(key string) string
	// announces returns every announce the tracker logged, oldest first.
	announces(ctx context.Context) ([]announceLine, error)
	// seederAccepted reports, from the tracker's own record (never from the
	// client), whether the tracker has accepted the started announce under
	// key for infoHash; detail says which record shows it. Empty detail and
	// a nil error mean "not yet".
	seederAccepted(ctx context.Context, key, infoHash string) (string, error)
	describe() []string
}

// announceLine is one request line from the tracker's own log (the UNIT3D
// and Ocelot proxies' access logs). Every request
// is kept, not only announces, so a request with a mangled path or a foreign
// key is visible to the checks.
type announceLine struct {
	Time time.Time `json:"time"`
	// Action is announce, scrape, unrouted, health, site (the tracker's own
	// site channel) or other.
	Action string `json:"action"`
	Key    string `json:"key"`
	// Role is set only in written evidence, where Key is redacted.
	Role       string `json:"role,omitempty"`
	InfoHash   string `json:"info_hash,omitempty"`
	Event      string `json:"event"`
	PeerID     string `json:"peer_id"`
	Uploaded   string `json:"uploaded,omitempty"`
	Downloaded string `json:"downloaded,omitempty"`
	Left       string `json:"left"`
	Port       string `json:"port"`
	Numwant    string `json:"numwant,omitempty"`
	// Answered is true when the log itself carries the answer; then Status
	// and Failure describe it.
	Answered bool   `json:"answered,omitempty"`
	Status   int    `json:"status,omitempty"`
	Failure  string `json:"failure,omitempty"`
	Raw      string `json:"raw"`
}

// rigState is what `up` learned, so info/evidence/smoke can reuse it.
type rigState struct {
	Profile  string            `json:"profile"`
	Keys     map[string]string `json:"keys"`
	InfoHash string            `json:"info_hash"`
	Payload  string            `json:"payload_name"`
	Size     int64             `json:"size"`
	SHA1     string            `json:"payload_sha1"`
	Torrents map[string]string `json:"torrents"`
	Announce map[string]string `json:"announce"`
	// ControlTorrent is the public, trackerless LSD control torrent the
	// leecher also runs (ControlInfoHash): its BT-SEARCH proves the capture
	// sees LSD at all.
	ControlTorrent  string `json:"control_torrent"`
	ControlInfoHash string `json:"control_info_hash"`
	// SeederAccepted is the tracker's own record of accepting the seeder's
	// started announce, which up waits for before anything else joins.
	SeederAccepted string `json:"seeder_accepted"`
	UpAt           string `json:"up_at"`
}

type rig struct {
	spec      profileSpec
	repo      string
	runDir    string
	docker    string
	waitBound time.Duration
	tracker   tracker
	state     rigState
	// A stage that needs more than the swarm's two clients sets these
	// before up: extraProfiles are compose profiles started beside the
	// tracker's, extraRoles tracker accounts minted (one .torrent each) after
	// seeder, leecher and client, extraEnv compose variables, and
	// extraClients the qBittorrent containers evidence also collects.
	extraProfiles []string
	extraRoles    []string
	extraEnv      []string
	extraClients  []rigClient
}

// rigClient is one qBittorrent container of the rig: its role (the run-dir
// subdirectory and the container ptr-<role>) and its WebUI from the host.
type rigClient struct {
	role string
	base string
}

func newRig(profile string) (*rig, error) {
	spec, ok := profiles[profile]
	if !ok {
		return nil, fmt.Errorf("unknown -profile %q", profile)
	}
	repo, err := repoRoot()
	if err != nil {
		return nil, err
	}
	runDir := os.Getenv("PTR_RUN_DIR")
	if runDir == "" {
		runDir = filepath.Join(repo, "tmp", "ptr", profile)
	}
	runDir, _ = filepath.Abs(runDir)
	r := &rig{spec: spec, repo: repo, runDir: runDir, docker: envOr("PTR_DOCKER", "docker"), waitBound: 10 * time.Minute}
	r.tracker = spec.newTracker(r)
	return r, nil
}

func repoRoot() (string, error) {
	if root := os.Getenv("PTR_REPO"); root != "" {
		return filepath.Abs(root)
	}
	_, file, _, ok := runtime.Caller(0)
	if ok {
		candidate := filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
		if _, err := os.Stat(filepath.Join(candidate, composeFile)); err == nil {
			return candidate, nil
		}
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for dir := wd; ; dir = filepath.Dir(dir) {
		if _, err := os.Stat(filepath.Join(dir, composeFile)); err == nil {
			return dir, nil
		}
		if filepath.Dir(dir) == dir {
			return "", fmt.Errorf("%s not found above %s", composeFile, wd)
		}
	}
}

func envOr(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func (r *rig) composeEnv() []string {
	env := os.Environ()
	env = append(env, "PTR_RUN_DIR="+r.runDir)
	if os.Getenv("PTR_VENDOR_DIR") == "" {
		env = append(env, "PTR_VENDOR_DIR="+r.vendorDir())
	}
	return append(env, r.extraEnv...)
}

// vendorDir holds the vendored clones (PTR_VENDOR_DIR, default tmp/ptr-vendor).
func (r *rig) vendorDir() string {
	if dir := os.Getenv("PTR_VENDOR_DIR"); dir != "" {
		abs, err := filepath.Abs(dir)
		if err == nil {
			return abs
		}
		return dir
	}
	return filepath.Join(r.repo, "tmp", "ptr-vendor")
}

// imageBuild is one image ptr-rig builds from a vendored clone with a
// Dockerfile from this repo.
type imageBuild struct {
	tag        string
	dockerfile string
	// vendor is the clone's directory under vendorDir(); it is the build
	// context, and its HEAD must be exactly rev.
	vendor string
	// rev is the pin: a tag, or a full commit hash for a project whose
	// pinned commit carries no tag.
	rev string
}

// commitPin matches an imageBuild rev that is a full commit hash.
var commitPin = regexp.MustCompile(`^[0-9a-f]{40}$`)

// buildImage builds one vendored image from a clean source set: the clone
// must be exactly at its pinned rev with no modified, untracked or ignored
// files, and the build context is `git archive` of that rev (no .git, nothing
// the rev does not hold). Its bound covers a cold release build of the Rust
// service.
func (r *rig) buildImage(ctx context.Context, b imageBuild) error {
	dir := filepath.Join(r.vendorDir(), b.vendor)
	git := func(args ...string) ([]byte, error) {
		tctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		return exec.CommandContext(tctx, "git", append([]string{"-C", dir}, args...)...).Output()
	}
	if commitPin.MatchString(b.rev) {
		out, err := git("rev-parse", "HEAD")
		if err != nil {
			return fmt.Errorf("%s: not a clone (want commit %s): %w", dir, b.rev, err)
		}
		if got := strings.TrimSpace(string(out)); got != b.rev {
			return fmt.Errorf("%s is at %s, want %s", dir, got, b.rev)
		}
	} else {
		out, err := git("describe", "--tags", "--exact-match", "HEAD")
		if err != nil {
			return fmt.Errorf("%s: not a clone at a tag (want %s): %w", dir, b.rev, err)
		}
		if got := strings.TrimSpace(string(out)); got != b.rev {
			return fmt.Errorf("%s is at %s, want %s", dir, got, b.rev)
		}
	}
	status, err := git("status", "--porcelain", "--ignored", "--untracked-files=all")
	if err != nil {
		return fmt.Errorf("%s: git status: %w", dir, err)
	}
	if dirty := strings.TrimSpace(string(status)); dirty != "" {
		lines := strings.Split(dirty, "\n")
		return fmt.Errorf("%s is not clean at %s (%d modified, untracked or ignored paths, first %q)", dir, b.rev, len(lines), lines[0])
	}
	contextDir := filepath.Join(r.vendorDir(), ".ptr-build", b.vendor)
	if err := os.RemoveAll(contextDir); err != nil {
		return err
	}
	if err := os.MkdirAll(contextDir, 0o755); err != nil {
		return err
	}
	defer os.RemoveAll(contextDir)
	if err := extractRev(ctx, dir, b.rev, contextDir); err != nil {
		return fmt.Errorf("git archive %s of %s: %w", b.rev, dir, err)
	}
	bctx, cancel := context.WithTimeout(ctx, 90*time.Minute)
	defer cancel()
	// --load: a docker-container buildx builder otherwise leaves the result
	// only in its build cache, and compose (pull_policy never) finds no image.
	args := []string{"build", "--load", "-f", filepath.Join(r.repo, b.dockerfile), "-t", b.tag, contextDir}
	cmd := exec.CommandContext(bctx, r.docker, args...)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	logf("%s %s (git archive %s of %s)", r.docker, strings.Join(args, " "), b.rev, dir)
	return cmd.Run()
}

// extractRev writes `git archive` of rev in repo into dst.
func extractRev(ctx context.Context, repo, rev, dst string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	archive := exec.CommandContext(ctx, "git", "-C", repo, "archive", "--format=tar", rev)
	extract := exec.CommandContext(ctx, "tar", "-x", "-f", "-", "-C", dst)
	pipe, err := archive.StdoutPipe()
	if err != nil {
		return err
	}
	extract.Stdin = pipe
	archive.Stderr, extract.Stderr = os.Stderr, os.Stderr
	if err := extract.Start(); err != nil {
		return err
	}
	if err := archive.Run(); err != nil {
		_ = extract.Wait()
		return err
	}
	return extract.Wait()
}

func (r *rig) compose(ctx context.Context, args ...string) error {
	full := []string{"compose", "-f", filepath.Join(r.repo, composeFile), "-p", "ptr", "--profile", r.spec.name}
	for _, p := range r.extraProfiles {
		full = append(full, "--profile", p)
	}
	full = append(full, args...)
	// Bound every engine call: a hung podman must fail the run, not stall it.
	bound := 3 * time.Minute
	if len(args) > 0 && (args[0] == "up" || args[0] == "build") {
		bound = 20 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	cmd := exec.CommandContext(ctx, r.docker, full...)
	cmd.Dir = r.repo
	cmd.Env = r.composeEnv()
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	logf("%s %s", r.docker, strings.Join(full, " "))
	return cmd.Run()
}

func (r *rig) dockerOutput(ctx context.Context, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, r.docker, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return out, fmt.Errorf("%s %s: %w: %s", r.docker, strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

// containerLogs returns stdout+stderr of a container, interleaved by the engine.
func (r *rig) containerLogs(ctx context.Context, name string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, r.docker, "logs", "--timestamps", name)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.Bytes(), err
}

func (r *rig) statePath() string { return filepath.Join(r.runDir, "state.json") }

func (r *rig) loadState() error {
	raw, err := os.ReadFile(r.statePath())
	if err != nil {
		return fmt.Errorf("no rig state at %s (run `ptr-rig up` first): %w", r.statePath(), err)
	}
	if err := json.Unmarshal(raw, &r.state); err != nil {
		return err
	}
	registerSecrets(r.state.Keys)
	return nil
}

func (r *rig) saveState() error {
	raw, _ := json.MarshalIndent(r.state, "", "  ")
	return os.WriteFile(r.statePath(), append(raw, '\n'), 0o644)
}

// prepareRunDir empties a previous run of this profile. It only ever removes
// a directory it created itself (marked with .ptr-run).
func (r *rig) prepareRunDir() error {
	if _, err := os.Stat(r.runDir); err == nil {
		if _, err := os.Stat(filepath.Join(r.runDir, ".ptr-run")); err != nil {
			return fmt.Errorf("%s exists and is not a ptr-rig run dir; refusing to reuse it", r.runDir)
		}
		if err := os.RemoveAll(r.runDir); err != nil {
			return err
		}
	}
	subs := []string{"tracker", "seeder/config", "seeder/downloads", "leecher/config", "leecher/downloads", "capture", "torrent"}
	// The qBittorrent image runs as a non-root user; let it write the binds.
	writable := []string{"tracker", "seeder", "seeder/config", "seeder/downloads", "leecher", "leecher/config", "leecher/downloads", "capture"}
	for _, c := range r.extraClients {
		subs = append(subs, c.role+"/config", c.role+"/downloads")
		writable = append(writable, c.role, c.role+"/config", c.role+"/downloads")
	}
	for _, sub := range subs {
		if err := os.MkdirAll(filepath.Join(r.runDir, sub), 0o777); err != nil {
			return err
		}
	}
	for _, sub := range writable {
		_ = os.Chmod(filepath.Join(r.runDir, sub), 0o777)
	}
	return os.WriteFile(filepath.Join(r.runDir, ".ptr-run"), []byte(r.spec.name+"\n"), 0o644)
}

func (r *rig) up() error {
	ctx := context.Background()
	if err := r.prepareRunDir(); err != nil {
		return err
	}
	// The rig's own images (ptr-tracker, ptr-qbittorrent, ptr-tools, and the
	// profile's vendored images such as ptr-unit3d-*) are built only on
	// request: PTR_REBUILD=1 rebuilds them one at a time, PTR_REBUILD=vendored
	// only the profile's vendored images; otherwise up uses the tagged images
	// as they are.
	rebuild := os.Getenv("PTR_REBUILD")
	if rebuild == "1" || rebuild == "vendored" {
		for _, b := range r.spec.imageBuilds {
			if err := r.buildImage(ctx, b); err != nil {
				return fmt.Errorf("build %s: %w", b.tag, err)
			}
		}
	}
	if rebuild == "1" {
		for _, svc := range r.spec.buildServices {
			if err := r.compose(ctx, "build", svc); err != nil {
				return fmt.Errorf("compose build %s: %w", svc, err)
			}
		}
	}
	// No --wait: a one-shot service (ptr-unit3d-web) exits by design, and
	// compose itself holds each service until its depends_on condition holds.
	// Readiness is the tracker's own probe below.
	if err := r.compose(ctx, "up", "-d", "--no-build"); err != nil {
		return fmt.Errorf("compose up: %w", err)
	}
	if err := r.within(func(wctx context.Context) error { return r.waitCaptureStart(wctx) }); err != nil {
		return fmt.Errorf("capture not started: %w", err)
	}
	if err := r.within(r.tracker.waitReady); err != nil {
		return fmt.Errorf("tracker not ready: %w", err)
	}
	keys := map[string]string{}
	for _, role := range append([]string{"seeder", "leecher", "client"}, r.extraRoles...) {
		err := r.within(func(wctx context.Context) error {
			key, err := r.tracker.mintKey(wctx, role)
			keys[role] = key
			registerSecret(role, key)
			return err
		})
		if err != nil {
			return fmt.Errorf("mint %s key: %w", role, err)
		}
	}
	manifest, err := r.generateTorrent(ctx, keys)
	if err != nil {
		return err
	}
	if err := r.within(func(wctx context.Context) error { return r.tracker.register(wctx, manifest) }); err != nil {
		return fmt.Errorf("register torrent: %w", err)
	}
	control, err := r.generateControlTorrent(ctx)
	if err != nil {
		return err
	}
	// Pre-place the payload in the seeder's download dir.
	dst := filepath.Join(r.runDir, "seeder", "downloads", manifest.Name)
	if err := os.Rename(manifest.PayloadPath, dst); err != nil {
		return err
	}
	r.state = rigState{
		Profile:  r.spec.name,
		Keys:     keys,
		InfoHash: manifest.InfoHash,
		Payload:  manifest.Name,
		Size:     manifest.Size,
		SHA1:     manifest.PayloadSHA1,
		Torrents: manifest.Torrents,
		Announce: manifest.Announce,
		UpAt:     mdt(time.Now()),

		ControlTorrent:  control.Torrents["control"],
		ControlInfoHash: control.InfoHash,
	}
	if err := r.saveState(); err != nil {
		return err
	}
	seeder := newQbit(seederWebUI)
	if err := r.within(seeder.login); err != nil {
		return fmt.Errorf("seeder login: %w", err)
	}
	if err := r.within(func(wctx context.Context) error {
		return seeder.addTorrent(wctx, manifest.Torrents["seeder"], true)
	}); err != nil {
		return fmt.Errorf("seeder add: %w", err)
	}
	if err := r.within(func(wctx context.Context) error {
		_, err := seeder.waitTorrent(wctx, manifest.InfoHash, "seeding", func(t qbitTorrent) bool {
			return t.Progress >= 1 && (t.State == "uploading" || t.State == "stalledUP" || t.State == "forcedUP" || t.State == "queuedUP")
		})
		return err
	}); err != nil {
		return fmt.Errorf("seeder never seeded: %w", err)
	}
	logf("seeder is seeding %s; waiting for the tracker to accept its started announce", manifest.InfoHash)
	// Nothing else joins the swarm until the tracker itself has accepted the
	// seeder's started announce: a leecher announcing first would get no
	// seeder and wait out a whole tracker interval.
	if err := r.within(func(wctx context.Context) error {
		return pollEvery(wctx, "tracker accepts the seeder's started announce", time.Second, func() (bool, error) {
			detail, err := r.tracker.seederAccepted(wctx, keys["seeder"], manifest.InfoHash)
			if err != nil || detail == "" {
				return false, err
			}
			r.state.SeederAccepted = detail
			return true, nil
		})
	}); err != nil {
		return err
	}
	logf("tracker accepted the seeder: %s", r.state.SeederAccepted)
	return r.saveState()
}

type torrentManifest struct {
	InfoHash    string            `json:"info_hash"`
	Name        string            `json:"name"`
	Size        int64             `json:"size"`
	PayloadPath string            `json:"payload_path"`
	PayloadSHA1 string            `json:"payload_sha1"`
	Torrents    map[string]string `json:"torrents"`
	Announce    map[string]string `json:"announce"`
}

// generateTorrent builds the synthetic 64 MiB / 256 KiB private torrent, one
// .torrent per client key (the passkey is in the announce URL).
func (r *rig) generateTorrent(ctx context.Context, keys map[string]string) (*torrentManifest, error) {
	out := filepath.Join(r.runDir, "torrent")
	args := []string{"-C", filepath.Join(r.repo, "services", "ptr-tools"), "run", ".", "torrentgen", "-out", out}
	args = append(args,
		"-announce", "seeder="+r.tracker.announceURL(keys["seeder"]),
		"-announce", "leecher="+r.tracker.announceURL(keys["leecher"]),
		"-announce", "client="+r.tracker.macAnnounceURL(keys["client"]),
		"-announce", "client-container="+r.tracker.announceURL(keys["client"]),
	)
	for _, role := range r.extraRoles {
		args = append(args, "-announce", role+"="+r.tracker.announceURL(keys[role]))
	}
	if r.spec.torrentSource != "" {
		args = append(args, "-source", r.spec.torrentSource)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Stderr = os.Stderr
	raw, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("torrentgen: %w", err)
	}
	var manifest torrentManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, fmt.Errorf("torrentgen output: %w", err)
	}
	return &manifest, nil
}

// generateControlTorrent builds a small public (not private), trackerless
// torrent. The leecher runs it beside the private torrent: libtorrent sends
// LSD BT-SEARCH for it and must send none for the private one.
func (r *rig) generateControlTorrent(ctx context.Context) (*torrentManifest, error) {
	out := filepath.Join(r.runDir, "torrent", "control")
	args := []string{"-C", filepath.Join(r.repo, "services", "ptr-tools"), "run", ".", "torrentgen", "-out", out,
		"-public", "-name", "ptr-lsd-control.bin", "-size", "1048576", "-seed", "ptr-lsd-control"}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Stderr = os.Stderr
	raw, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("torrentgen (control): %w", err)
	}
	var manifest torrentManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, fmt.Errorf("torrentgen (control) output: %w", err)
	}
	if manifest.Torrents["control"] == "" || len(manifest.InfoHash) != 40 {
		return nil, fmt.Errorf("torrentgen (control) wrote %+v", manifest)
	}
	return &manifest, nil
}

func (r *rig) down() error {
	err := r.compose(context.Background(), "down", "--volumes", "--remove-orphans")
	if err != nil {
		return fmt.Errorf("compose down: %w", err)
	}
	return nil
}

func (r *rig) printInfo(w io.Writer) error {
	s := r.state
	fmt.Fprintf(w, "profile        %s (up %s)\n", r.spec.name, s.UpAt)
	fmt.Fprintf(w, "run dir        %s\n", r.runDir)
	for _, line := range r.tracker.describe() {
		fmt.Fprintf(w, "%s\n", redactText(line))
	}
	fmt.Fprintf(w, "seeder         WebUI %s  BT 127.0.0.1:%d (container ptr-seeder, encryption %s)\n", seederWebUI, seederBTPort, r.clientEncryption("seeder"))
	fmt.Fprintf(w, "leecher        WebUI %s  BT 127.0.0.1:%d (container ptr-leecher, encryption %s)\n", leecherWebUI, leecherBTPort, r.clientEncryption("leecher"))
	fmt.Fprintf(w, "webui login    scryer / scryer-pass\n")
	fmt.Fprintf(w, "torrent        %s  %s  %d bytes  sha1 %s\n", s.InfoHash, s.Payload, s.Size, s.SHA1)
	for _, role := range []string{"seeder", "leecher", "client"} {
		fmt.Fprintf(w, "key %-10s %s (%d chars, in %s)\n", role, redactedMarker, len(s.Keys[role]), r.statePath())
	}
	fmt.Fprintf(w, "client announce (Mac)        %s\n", redactURL(s.Announce["client"]))
	fmt.Fprintf(w, "client announce (container)  %s\n", redactURL(s.Announce["client-container"]))
	fmt.Fprintf(w, "client .torrent              %s\n", s.Torrents["client"])
	fmt.Fprintf(w, "client .torrent (container)  %s\n", s.Torrents["client-container"])
	fmt.Fprintf(w, "peers from the Mac           127.0.0.1:%d (seeder), 127.0.0.1:%d (leecher)\n", seederBTPort, leecherBTPort)
	fmt.Fprintf(w, "Mac from containers          host.containers.internal = %s\n", envOr("PTR_HOST_ADDR", "192.168.127.254"))
	return nil
}

// clientEncryption reads the encryption mode the running client was given
// from its own qBittorrent.conf, not from this shell's environment.
func (r *rig) clientEncryption(role string) string {
	raw, err := os.ReadFile(filepath.Join(r.runDir, role, "config", "qBittorrent", "config", "qBittorrent.conf"))
	if err != nil {
		return "unknown (" + err.Error() + ")"
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), `Session\Encryption=`); ok {
			switch value {
			case "0":
				return "allow"
			case "1":
				return "require"
			case "2":
				return "disable"
			}
			return "Session\\Encryption=" + value
		}
	}
	return "unknown (no Session\\Encryption line)"
}

// within runs one awaited step under its own -wait bound.
func (r *rig) within(step func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), r.waitBound)
	defer cancel()
	return step(ctx)
}

// waitCaptureStart waits for the sniffer's "start" line, which it writes only
// once its AF_PACKET socket is open, so no swarm traffic precedes the capture.
func (r *rig) waitCaptureStart(ctx context.Context) error {
	path := filepath.Join(r.runDir, "capture", "sniff.jsonl")
	return poll(ctx, "capture start line", func() (bool, error) {
		raw, err := os.ReadFile(path)
		if err != nil {
			return false, err
		}
		for _, line := range strings.Split(string(raw), "\n") {
			var ev struct {
				Kind string `json:"kind"`
				Note string `json:"note"`
			}
			if json.Unmarshal([]byte(line), &ev) == nil && ev.Kind == "start" {
				logf("capture: %s", ev.Note)
				return true, nil
			}
		}
		return false, nil
	})
}

var denver = func() *time.Location {
	loc, err := time.LoadLocation("America/Denver")
	if err != nil {
		return time.Local
	}
	return loc
}()

// mdtStamp shows an RFC 3339 stamp from a log in MDT; anything else as is.
func mdtStamp(raw string) string {
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return mdt(t)
	}
	return raw
}

func mdt(t time.Time) string { return t.In(denver).Format("2006-01-02 3:04:05.000 PM MST") }

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().In(denver).Format("3:04:05 PM MST"), redactText(fmt.Sprintf(format, args...)))
}

// poll checks cond every 500 ms until it reports done or the context ends.
func poll(ctx context.Context, what string, cond func() (bool, error)) error {
	return pollEvery(ctx, what, 500*time.Millisecond, cond)
}

// pollEvery checks cond at the given period until it reports done or the
// context ends.
func pollEvery(ctx context.Context, what string, every time.Duration, cond func() (bool, error)) error {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	var last error
	for {
		done, err := cond()
		if done {
			return nil
		}
		if err != nil {
			last = err
		}
		select {
		case <-ctx.Done():
			if last != nil {
				return fmt.Errorf("%s: %w (last error: %v)", what, ctx.Err(), last)
			}
			return fmt.Errorf("%s: %w", what, ctx.Err())
		case <-ticker.C:
		}
	}
}

var errNotImplemented = errors.New("not implemented")
