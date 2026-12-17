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
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
)

const composeFile = "docker-compose.private-tracker.yml"

// The swarm's BitTorrent listen ports inside each client container. Nothing
// is published on the engine host but the WebUIs and the trackers' HTTP
// ports, each on an engine-assigned 127.0.0.1 port read back after up.
const (
	seederBTPort  = 19681
	leecherBTPort = 19682
	// The seed-goal stage's qBittorrent under test and its second leecher
	// (compose profile seedgoals).
	clientBTPort   = 19685
	leecher2BTPort = 19686
	// qbitWebUIPort is every qBittorrent's WebUI port in its container.
	qbitWebUIPort = 8080
)

type profileSpec struct {
	name string
	// services are the compose services the profile starts.
	services []string
	// buildServices are the services whose images come from this repo; up
	// builds them only with PTR_REBUILD=1, one at a time. Every image must
	// otherwise already exist: up never builds or pulls one.
	buildServices []string
	// trackerLogServices are the services whose stdout is "the tracker log".
	trackerLogServices []string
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

var swarmServices = []string{"qbittorrent-seeder", "qbittorrent-leecher", captureService}

// captureService is the sniffer in the leecher's network namespace. Its name
// differs from the networking flows' capture service, which joins Weaver's.
const captureService = "ptr-capture"

var profiles = map[string]profileSpec{
	"private-tracker-unit3d": {
		name:               "private-tracker-unit3d",
		services:           append([]string{"unit3d-db", "unit3d-web", "unit3d-announce", "unit3d-proxy"}, swarmServices...),
		buildServices:      swarmServices,
		trackerLogServices: []string{"unit3d-proxy", "unit3d-announce", "unit3d-web", "unit3d-db"},
		imageBuilds: []imageBuild{
			{tag: "ptr-unit3d-announce:local", dockerfile: "services/ptr-unit3d/Dockerfile.announce", vendor: "UNIT3D-Announce", rev: "v0.3.1",
				source: "https://github.com/HDInnovations/UNIT3D-Announce.git", commit: "fcd189e9aebf07a12a1f8cc39500819c3870925b"},
			{tag: "ptr-unit3d-web:local", dockerfile: "services/ptr-unit3d/Dockerfile.web", vendor: "UNIT3D", rev: "v9.2.0",
				source: "https://github.com/HDInnovations/UNIT3D.git", commit: "8b88f4c8182eb3d3912ffef425c3224dcfd596f4"},
		},
		newTracker: func(r *rig) tracker { return &unit3dTracker{rig: r} },
	},
	"private-tracker-ocelot": {
		name:               "private-tracker-ocelot",
		services:           append([]string{"gazelle-web", "gazelle-mysql", "gazelle-pg", "gazelle-memcached", "ocelot", "ocelot-proxy"}, swarmServices...),
		buildServices:      swarmServices,
		trackerLogServices: []string{"ocelot", "ocelot-proxy", "gazelle-web"},
		torrentSource:      "OPS",
		plainAnnounce:      true,
		// Gazelle and Ocelot carry no tag at the pinned commits.
		imageBuilds: []imageBuild{
			{tag: "ptr-ocelot:local", dockerfile: "services/ptr-ocelot/Dockerfile", vendor: "ocelot", rev: "d254fcad6e11a0d7cb60c781403ab8b0daa3526d"},
			{tag: "ptr-gazelle-pg:local", dockerfile: "services/ptr-gazelle/Dockerfile.pg", vendor: "Gazelle", rev: "58e3b9e73031ff1082f3909123f52f57263970cc"},
			{tag: "ptr-gazelle-web:local", dockerfile: "services/ptr-gazelle/Dockerfile.web", vendor: "Gazelle", rev: "58e3b9e73031ff1082f3909123f52f57263970cc"},
		},
		newTracker: func(r *rig) tracker { return &ocelotTracker{rig: r} },
	},
}

// tracker is what the swarm setup and the smoke need from each profile.
type tracker interface {
	// bind reads the engine-host addresses the profile's services were
	// published on, once they run.
	bind(ctx context.Context) error
	waitReady(ctx context.Context) error
	// mintKey registers one client and returns its passkey.
	mintKey(ctx context.Context, role string) (string, error)
	// register makes the torrent announceable (whitelist / upload).
	register(ctx context.Context, manifest *torrentManifest) error
	// announceURL is the URL a client container announces to; macAnnounceURL
	// the one a client on the engine host uses (the published proxy port).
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
	spec profileSpec
	// ctx bounds every engine call and wait of the run: the gate's flow
	// context, or the hand command's.
	ctx context.Context
	// repo is the e2e directory, which holds the compose files.
	repo   string
	runDir string
	// project is the compose project; composeFiles the files its commands
	// name (none: COMPOSE_FILE from the environment).
	project      string
	composeFiles []string
	// ownsProject: down removes the whole project. Otherwise down removes
	// only the rig's own services and sidecars and leaves the rest.
	ownsProject bool
	// namespaceParents: see Config.NamespaceParents.
	namespaceParents map[string]string
	// waitBound bounds each awaited step when set (the hand command's
	// -wait); zero leaves the run's context the only bound.
	waitBound time.Duration
	tracker   tracker
	state     rigState
	weaver    WeaverTarget
	// A stage that needs more than the swarm's two clients sets these
	// before up: extraProfiles are compose profiles started beside the
	// tracker's, extraServices their services, extraRoles tracker accounts
	// minted (one .torrent each) after seeder, leecher and client, extraEnv
	// compose variables, and extraClients the qBittorrent containers
	// evidence also collects.
	extraProfiles []string
	extraServices []string
	extraRoles    []string
	extraEnv      []string
	extraClients  []rigClient

	mu         sync.Mutex
	containers map[string]string
	network    string
}

// rigClient is one qBittorrent container of the rig: its role (the run-dir
// subdirectory and the service qbittorrent-<role>).
type rigClient struct {
	role string
}

func (c rigClient) service() string { return "qbittorrent-" + c.role }

// WeaverTarget is the Weaver under test.
type WeaverTarget struct {
	// Base is its HTTP origin from the process running the rig; APIKey an
	// admin API key, empty where the Weaver trusts the caller's network.
	Base   string
	APIKey string
	// Container is its container (id or name) on the engine the rig runs
	// on. The rig reaches its peer port, captures in its network namespace
	// and pauses it from there.
	Container string
	// Attach: the rig connects Container to the rig network after up and
	// disconnects it before down. Leave it off when Container is already a
	// service of the rig's compose project.
	Attach bool
}

// Config places one rig.
type Config struct {
	// Profile is private-tracker-unit3d or private-tracker-ocelot.
	Profile string
	// Dir is the e2e directory (empty: found from this source file or the
	// working directory).
	Dir string
	// Project is the compose project the rig's services join.
	Project string
	// ComposeFiles are the files compose commands name, in order; empty
	// uses COMPOSE_FILE from the environment.
	ComposeFiles []string
	// OwnsProject: down removes the whole project.
	OwnsProject bool
	// RunDir holds each stage's run directory (state, torrents, captures,
	// client profiles). Stages run in their own subdirectory of it.
	RunDir string
	// WaitBound bounds each awaited step when set; zero leaves ctx the only
	// bound.
	WaitBound time.Duration
	Weaver    WeaverTarget
	// NamespaceParents maps each compose service that runs in another
	// service's network namespace to that service. Teardown removes such a
	// service before its parent, which the engine requires.
	NamespaceParents map[string]string
}

func newRig(ctx context.Context, cfg Config) (*rig, error) {
	spec, ok := profiles[cfg.Profile]
	if !ok {
		return nil, fmt.Errorf("unknown profile %q", cfg.Profile)
	}
	repo := cfg.Dir
	if repo == "" {
		var err error
		if repo, err = repoRoot(); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(cfg.Project) == "" {
		return nil, fmt.Errorf("the rig needs a compose project")
	}
	if strings.TrimSpace(cfg.RunDir) == "" {
		return nil, fmt.Errorf("the rig needs a run directory")
	}
	runDir, err := filepath.Abs(cfg.RunDir)
	if err != nil {
		return nil, err
	}
	r := &rig{spec: spec, ctx: ctx, repo: repo, runDir: runDir, project: cfg.Project, composeFiles: cfg.ComposeFiles,
		ownsProject: cfg.OwnsProject, waitBound: cfg.WaitBound, weaver: cfg.Weaver, namespaceParents: cfg.NamespaceParents,
		containers: map[string]string{}}
	r.tracker = spec.newTracker(r)
	return r, nil
}

func repoRoot() (string, error) {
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

// vendorDir holds the vendored clones (PTR_VENDOR_DIR, default
// tmp/ptr-vendor, which fetchClone fills).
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
	// source is the repository fetchClone clones rev from when the default
	// vendorDir() holds no clone ("": the clone must be put there by hand).
	source string
	// commit is the commit rev names at source; a fetched clone at any
	// other commit is refused.
	commit string
}

// commitPin matches an imageBuild rev that is a full commit hash.
var commitPin = regexp.MustCompile(`^[0-9a-f]{40}$`)

// buildImage builds one vendored image from a clean source set: the clone
// must be exactly at its pinned rev with no modified, untracked or ignored
// files, and the build context is `git archive` of that rev (no .git, nothing
// the rev does not hold).
func (r *rig) buildImage(ctx context.Context, b imageBuild) error {
	if r.fetchesClone(b) {
		if err := r.fetchClone(ctx, b); err != nil {
			return err
		}
	}
	if err := r.checkClone(ctx, b); err != nil {
		return err
	}
	dir := filepath.Join(r.vendorDir(), b.vendor)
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
	// --load: a docker-container buildx builder otherwise leaves the result
	// only in its build cache, and compose (pull_policy never) finds no image.
	args := []string{"buildx", "build", "--load", "-f", filepath.Join(r.repo, b.dockerfile), "-t", b.tag, contextDir}
	cmd := containerengine.CommandContext(ctx, args...)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	logf("%s (git archive %s of %s)", containerengine.Current().CommandLine(args...), b.rev, dir)
	return cmd.Run()
}

// fetchesClone reports whether buildImage fetches b's clone itself: the rig
// knows its source, the vendored clones are in their default directory, and
// there is none yet. A directory named by PTR_VENDOR_DIR is never written to.
func (r *rig) fetchesClone(b imageBuild) bool {
	if b.source == "" || os.Getenv("PTR_VENDOR_DIR") != "" {
		return false
	}
	_, err := os.Stat(filepath.Join(r.vendorDir(), b.vendor))
	return errors.Is(err, os.ErrNotExist)
}

// fetchClone clones b's pinned rev from its source into vendorDir(). The
// clone takes its place only once it is complete and at the pinned commit,
// so an interrupted or wrong fetch leaves nothing a later run would use.
func (r *rig) fetchClone(ctx context.Context, b imageBuild) error {
	if err := os.MkdirAll(r.vendorDir(), 0o755); err != nil {
		return err
	}
	partial, err := os.MkdirTemp(r.vendorDir(), ".fetch-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(partial)
	clone := filepath.Join(partial, b.vendor)
	logf("fetch %s %s from %s", b.vendor, b.rev, b.source)
	cmd := exec.CommandContext(ctx, "git", "-c", "advice.detachedHead=false", "clone", "--quiet", "--depth", "1", "--branch", b.rev, b.source, clone)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("clone %s at %s: %w", b.source, b.rev, err)
	}
	head, err := exec.CommandContext(ctx, "git", "-C", clone, "rev-parse", "HEAD").Output()
	if err != nil {
		return fmt.Errorf("read the commit of %s: %w", b.source, err)
	}
	if got := strings.TrimSpace(string(head)); got != b.commit {
		return fmt.Errorf("%s %s is commit %s, want %s", b.source, b.rev, got, b.commit)
	}
	return os.Rename(clone, filepath.Join(r.vendorDir(), b.vendor))
}

// checkClone checks that a vendored image's clone can be built: it is
// exactly at its pinned rev with no modified, untracked or ignored files.
func (r *rig) checkClone(ctx context.Context, b imageBuild) error {
	dir := filepath.Join(r.vendorDir(), b.vendor)
	git := func(args ...string) ([]byte, error) {
		return exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...).Output()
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
	return nil
}

// extractRev writes `git archive` of rev in repo into dst.
func extractRev(ctx context.Context, repo, rev, dst string) error {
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

// composeArgs is a compose command line in the rig's project, with its
// files and profiles.
func (r *rig) composeArgs(args ...string) []string {
	full := []string{"compose", "-p", r.project}
	for _, file := range r.composeFiles {
		full = append(full, "-f", file)
	}
	full = append(full, "--profile", r.spec.name)
	for _, p := range r.extraProfiles {
		full = append(full, "--profile", p)
	}
	return append(full, args...)
}

func (r *rig) compose(ctx context.Context, args ...string) error {
	full := r.composeArgs(args...)
	cmd := containerengine.CommandContext(ctx, full...)
	cmd.Dir = r.repo
	cmd.Env = r.composeEnv()
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	logf("%s", containerengine.Current().CommandLine(full...))
	return cmd.Run()
}

func (r *rig) dockerOutput(ctx context.Context, args ...string) ([]byte, error) {
	cmd := containerengine.CommandContext(ctx, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return out, fmt.Errorf("%s: %w: %s", containerengine.Current().CommandLine(args...), err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

// containerLogs returns stdout+stderr of a container, interleaved by the engine.
func (r *rig) containerLogs(ctx context.Context, name string) ([]byte, error) {
	cmd := containerengine.CommandContext(ctx, "logs", "--timestamps", name)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.Bytes(), err
}

// serviceLogs is containerLogs of a compose service's container.
func (r *rig) serviceLogs(ctx context.Context, service string) ([]byte, error) {
	id, err := r.container(ctx, service)
	if err != nil {
		return nil, err
	}
	return r.containerLogs(ctx, id)
}

// container resolves a service of the rig's project to its container id,
// stopped containers included. Compose labels every container it creates
// with its project and service on both engines.
func (r *rig) container(ctx context.Context, service string) (string, error) {
	r.mu.Lock()
	id := r.containers[service]
	r.mu.Unlock()
	if id != "" {
		return id, nil
	}
	out, err := r.dockerOutput(ctx, "ps", "-a", "-q",
		"--filter", "label=com.docker.compose.project="+r.project,
		"--filter", "label=com.docker.compose.service="+service)
	if err != nil {
		return "", err
	}
	ids := strings.Fields(string(out))
	if len(ids) != 1 {
		return "", fmt.Errorf("service %s of project %s has %d containers, want one", service, r.project, len(ids))
	}
	r.mu.Lock()
	r.containers[service] = ids[0]
	r.mu.Unlock()
	return ids[0], nil
}

// hostURL is the http:// origin on the engine host that a service's
// container port is published on (an engine-assigned 127.0.0.1 port).
func (r *rig) hostURL(ctx context.Context, service string, port int) (string, error) {
	id, err := r.container(ctx, service)
	if err != nil {
		return "", err
	}
	out, err := r.dockerOutput(ctx, "port", id, fmt.Sprintf("%d/tcp", port))
	if err != nil {
		return "", err
	}
	addr, err := publishedAddr(string(out))
	if err != nil {
		return "", fmt.Errorf("%s port %d: %w", service, port, err)
	}
	return "http://" + addr, nil
}

// publishedAddr picks the IPv4 loopback binding from `port` output.
func publishedAddr(out string) (string, error) {
	for _, line := range strings.Fields(out) {
		host, port, err := net.SplitHostPort(strings.TrimSpace(line))
		if err == nil && host == "127.0.0.1" && port != "" && port != "0" {
			return line, nil
		}
	}
	return "", fmt.Errorf("no 127.0.0.1 binding in %q", strings.TrimSpace(out))
}

// webUI is a qBittorrent client of the rig by role, at its published WebUI.
func (r *rig) webUI(ctx context.Context, role string) (*qbit, error) {
	base, err := r.hostURL(ctx, rigClient{role: role}.service(), qbitWebUIPort)
	if err != nil {
		return nil, err
	}
	return newQbit(base), nil
}

// rigNetwork is the network the rig's services share: the one the tracker
// proxy's container is on.
func (r *rig) rigNetwork(ctx context.Context) (string, error) {
	r.mu.Lock()
	network := r.network
	r.mu.Unlock()
	if network != "" {
		return network, nil
	}
	id, err := r.container(ctx, r.proxyService())
	if err != nil {
		return "", err
	}
	out, err := r.dockerOutput(ctx, "inspect", "--format", "{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}\n{{end}}", id)
	if err != nil {
		return "", err
	}
	names := strings.Fields(string(out))
	if len(names) != 1 {
		return "", fmt.Errorf("%s is on networks %v, want one", r.proxyService(), names)
	}
	r.mu.Lock()
	r.network = names[0]
	r.mu.Unlock()
	return names[0], nil
}

// containerIP is a container's address on the rig network.
func (r *rig) containerIP(ctx context.Context, container string) (string, error) {
	network, err := r.rigNetwork(ctx)
	if err != nil {
		return "", err
	}
	out, err := r.dockerOutput(ctx, "inspect", "--format", "{{with index .NetworkSettings.Networks \""+network+"\"}}{{.IPAddress}}{{end}}", container)
	if err != nil {
		return "", err
	}
	ip := strings.TrimSpace(string(out))
	if net.ParseIP(ip) == nil {
		return "", fmt.Errorf("%s has no address on %s (%q)", container, network, ip)
	}
	return ip, nil
}

// proxyService is the tracker proxy every announce goes through; proxyPort
// its port on the rig network.
func (r *rig) proxyService() string {
	if r.spec.name == "private-tracker-ocelot" {
		return "ocelot-proxy"
	}
	return "unit3d-proxy"
}

func (r *rig) proxyPort() int {
	if r.spec.name == "private-tracker-ocelot" {
		return 34000
	}
	return 6969
}

// sidecar names a container the rig starts itself, inside its project's
// name so parallel rigs never meet.
func (r *rig) sidecar(name string) string { return r.project + "-ptr-" + name }

// SidecarLabel marks a container the rig started outside compose. Such a
// container also carries its compose project's label, so every cleanup that
// finds a project's containers by that label finds it too, and it removes
// these first: a sidecar may share another container's network namespace,
// and the engine refuses to remove that container while it does.
const SidecarLabel = "media.scryer.weaver.e2e.rig-sidecar"

const composeProjectLabel = "com.docker.compose.project"

// sidecarLabels are the run flags that tie a sidecar to the project.
func (r *rig) sidecarLabels() []string {
	return []string{"--label", composeProjectLabel + "=" + r.project, "--label", SidecarLabel + "=true"}
}

// SidecarFilters are the ps filters that list a project's sidecars.
func SidecarFilters(project string) []string {
	return []string{"--filter", "label=" + composeProjectLabel + "=" + project, "--filter", "label=" + SidecarLabel}
}

// removeSidecars removes every sidecar of the project, whichever run or
// stage started it. It runs on a context that the run's end does not
// cancel, so a cancelled stage still cleans up.
func (r *rig) removeSidecars() error {
	ctx := context.WithoutCancel(r.ctx)
	out, err := r.dockerOutput(ctx, append([]string{"ps", "-aq"}, SidecarFilters(r.project)...)...)
	if err != nil {
		return fmt.Errorf("list sidecars: %w", err)
	}
	ids := strings.Fields(string(out))
	if len(ids) == 0 {
		return nil
	}
	if _, err := r.dockerOutput(ctx, append([]string{"rm", "-f", "-v"}, ids...)...); err != nil {
		return fmt.Errorf("remove sidecars: %w", err)
	}
	return nil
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
	return r.within(r.tracker.bind)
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
	subs := []string{"seeder/config", "seeder/downloads", "leecher/config", "leecher/downloads", "capture", "torrent"}
	// The qBittorrent image runs as a non-root user; let it write the binds.
	writable := []string{"seeder", "seeder/config", "seeder/downloads", "leecher", "leecher/config", "leecher/downloads", "capture"}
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

// services are the compose services this run starts.
func (r *rig) services() []string {
	return append(append([]string{}, r.spec.services...), r.extraServices...)
}

// Build rebuilds the rig's images (PTR_REBUILD=1 every image the rig builds,
// PTR_REBUILD=vendored only the profile's vendored ones). Without
// PTR_REBUILD it builds nothing.
func (r *rig) build(ctx context.Context) error {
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
	return nil
}

// stageImage is one image a stage's services run, as the compose config
// names it.
type stageImage struct {
	Service string
	Image   string
	// Build: the service has a build section, so compose build can make it.
	Build bool
}

// composeImages reads the image of each of services from the compose
// config JSON (`compose config --format json`), in services' order.
func composeImages(config []byte, services []string) ([]stageImage, error) {
	var model struct {
		Services map[string]struct {
			Image string          `json:"image"`
			Build json.RawMessage `json:"build"`
		} `json:"services"`
	}
	if err := json.Unmarshal(config, &model); err != nil {
		return nil, fmt.Errorf("compose config: %w", err)
	}
	out := make([]stageImage, 0, len(services))
	for _, name := range services {
		svc, ok := model.Services[name]
		if !ok {
			return nil, fmt.Errorf("compose config has no service %s", name)
		}
		if strings.TrimSpace(svc.Image) == "" {
			return nil, fmt.Errorf("compose service %s names no image", name)
		}
		built := len(svc.Build) > 0 && string(svc.Build) != "null"
		out = append(out, stageImage{Service: name, Image: svc.Image, Build: built})
	}
	return out, nil
}

// imagesToHold are the images of images that must already exist before a
// stage starts. With PTR_REBUILD=1 or vendored the rig builds the
// profile's vendored images, and with PTR_REBUILD=1 also its build
// services, so those are left out; every other image is pulled by no one
// and must be present. Each image appears once.
func imagesToHold(images []stageImage, rebuild string, vendored, buildServices []string) []stageImage {
	var out []stageImage
	seen := map[string]bool{}
	for _, img := range images {
		if (rebuild == "1" || rebuild == "vendored") && slices.Contains(vendored, img.Image) {
			continue
		}
		if rebuild == "1" && img.Build && slices.Contains(buildServices, img.Service) {
			continue
		}
		if seen[img.Image] {
			continue
		}
		seen[img.Image] = true
		out = append(out, img)
	}
	return out
}

// stageImages reads the images the run's services name from the compose
// config of the run's files and profiles.
func (r *rig) stageImages(ctx context.Context) ([]stageImage, error) {
	full := r.composeArgs("config", "--format", "json")
	cmd := containerengine.CommandContext(ctx, full...)
	cmd.Dir = r.repo
	cmd.Env = r.composeEnv()
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	config, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%s: %w: %s", containerengine.Current().CommandLine(full...), err, strings.TrimSpace(stderr.String()))
	}
	return composeImages(config, r.services())
}

// missingImages lists, as "image (service; how it is made)", the images the
// run's services need now that the engine does not hold. A digest-pinned
// image the rig does not build is pulled first, and listed only when the
// pull fails.
func (r *rig) missingImages(ctx context.Context) ([]string, error) {
	images, err := r.stageImages(ctx)
	if err != nil {
		return nil, err
	}
	var vendored []string
	for _, b := range r.spec.imageBuilds {
		vendored = append(vendored, b.tag)
	}
	var missing []string
	for _, img := range imagesToHold(images, os.Getenv("PTR_REBUILD"), vendored, r.spec.buildServices) {
		built := slices.Contains(vendored, img.Image) || img.Build
		if !built && containerengine.Pinned(img.Image) {
			if err := containerengine.PullPinned(ctx, img.Image); err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				missing = append(missing, fmt.Sprintf("%s (%s; pull failed: %v)", img.Image, img.Service, err))
			}
			continue
		}
		held, err := containerengine.Held(ctx, img.Image)
		if err != nil {
			return nil, err
		}
		if held {
			continue
		}
		how := "pulled by digest; names none"
		if built {
			how = "built with PTR_REBUILD=1"
		}
		missing = append(missing, fmt.Sprintf("%s (%s; %s)", img.Image, img.Service, how))
	}
	return missing, nil
}

func (r *rig) up() error {
	ctx := r.ctx
	if err := r.prepareRunDir(); err != nil {
		return err
	}
	// A sidecar an earlier stage or run of this project left behind would
	// hold a namespace the stack is about to need.
	if err := r.removeSidecars(); err != nil {
		return err
	}
	// The rig's own images (ptr-qbittorrent, ptr-tools, and the profile's
	// vendored images such as ptr-unit3d-*) are built only on request;
	// otherwise up uses the tagged images as they are.
	if err := r.build(ctx); err != nil {
		return err
	}
	r.mu.Lock()
	r.containers = map[string]string{}
	r.network = ""
	r.mu.Unlock()
	// No --wait: a one-shot service (unit3d-web) exits by design, and
	// compose itself holds each service until its depends_on condition holds.
	// Readiness is the tracker's own probe below.
	if err := r.compose(ctx, append([]string{"up", "-d", "--no-build"}, r.services()...)...); err != nil {
		return fmt.Errorf("compose up: %w", err)
	}
	if err := r.attachWeaver(ctx); err != nil {
		return err
	}
	if err := r.within(r.tracker.bind); err != nil {
		return fmt.Errorf("tracker addresses: %w", err)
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
	seeder, err := r.webUI(ctx, "seeder")
	if err != nil {
		return err
	}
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

// attachWeaver connects the Weaver under test to the rig network when it is
// not a service of the rig's project.
func (r *rig) attachWeaver(ctx context.Context) error {
	if !r.weaver.Attach || r.weaver.Container == "" {
		return nil
	}
	network, err := r.rigNetwork(ctx)
	if err != nil {
		return err
	}
	if _, err := r.containerIP(ctx, r.weaver.Container); err == nil {
		return nil
	}
	if _, err := r.dockerOutput(ctx, "network", "connect", network, r.weaver.Container); err != nil {
		return fmt.Errorf("connect the Weaver under test to %s: %w", network, err)
	}
	return nil
}

func (r *rig) detachWeaver(ctx context.Context) {
	if !r.weaver.Attach || r.weaver.Container == "" {
		return
	}
	network, err := r.rigNetwork(ctx)
	if err != nil {
		return
	}
	if _, err := r.dockerOutput(ctx, "network", "disconnect", network, r.weaver.Container); err != nil {
		logf("disconnect the Weaver under test from %s: %v", network, err)
	}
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

// down removes the rig: first the sidecars it started outside compose,
// then the whole project when the rig owns it, otherwise only its own
// services. It runs on a context the run's end does not cancel, so an
// interrupted stage still takes its stack down.
func (r *rig) down() error {
	ctx := context.WithoutCancel(r.ctx)
	r.detachWeaver(ctx)
	sidecarErr := r.removeSidecars()
	var err error
	if r.ownsProject {
		err = r.compose(ctx, "down", "--volumes", "--remove-orphans")
	} else {
		for _, pass := range removalPasses(r.services(), r.namespaceParents) {
			if err = r.compose(ctx, append([]string{"rm", "--stop", "--force", "-v"}, pass...)...); err != nil {
				break
			}
		}
	}
	r.mu.Lock()
	r.containers = map[string]string{}
	r.network = ""
	r.mu.Unlock()
	if err != nil {
		err = fmt.Errorf("compose down: %w", err)
	}
	return errors.Join(sidecarErr, err)
}

// removalPasses splits services into the compose rm passes teardown runs, in
// order: first every service that joins another listed service's network
// namespace, then the rest. The engine refuses to remove a container while
// another still shares its namespace, and one rm removes its services in
// parallel. A pass with no services is left out.
func removalPasses(services []string, parents map[string]string) [][]string {
	var dependents, rest []string
	for _, service := range services {
		if parent, ok := parents[service]; ok && slices.Contains(services, parent) {
			dependents = append(dependents, service)
		} else {
			rest = append(rest, service)
		}
	}
	var passes [][]string
	for _, pass := range [][]string{dependents, rest} {
		if len(pass) > 0 {
			passes = append(passes, pass)
		}
	}
	return passes
}

// teardown takes the stage's stack down and joins a failure to the stage's
// error, so a stack left behind fails the stage instead of only being
// logged.
func (r *rig) teardown(err error) error {
	downErr := r.down()
	if downErr == nil {
		return err
	}
	logf("down: %v", downErr)
	return errors.Join(err, fmt.Errorf("teardown: %w", downErr))
}

func (r *rig) printInfo(w io.Writer) error {
	s := r.state
	ctx := r.ctx
	fmt.Fprintf(w, "profile        %s (up %s)\n", r.spec.name, s.UpAt)
	fmt.Fprintf(w, "project        %s\n", r.project)
	fmt.Fprintf(w, "run dir        %s\n", r.runDir)
	for _, line := range r.tracker.describe() {
		fmt.Fprintf(w, "%s\n", redactText(line))
	}
	for _, c := range []struct {
		role string
		port int
	}{{"seeder", seederBTPort}, {"leecher", leecherBTPort}} {
		web, err := r.hostURL(ctx, rigClient{role: c.role}.service(), qbitWebUIPort)
		if err != nil {
			web = "unknown (" + err.Error() + ")"
		}
		fmt.Fprintf(w, "%-14s WebUI %s  BT %d on the rig network (service %s, encryption %s)\n", c.role, web, c.port, rigClient{role: c.role}.service(), r.clientEncryption(c.role))
	}
	fmt.Fprintf(w, "webui login    scryer / scryer-pass\n")
	fmt.Fprintf(w, "torrent        %s  %s  %d bytes  sha1 %s\n", s.InfoHash, s.Payload, s.Size, s.SHA1)
	for _, role := range []string{"seeder", "leecher", "client"} {
		fmt.Fprintf(w, "key %-10s %s (%d chars, in %s)\n", role, redactedMarker, len(s.Keys[role]), r.statePath())
	}
	fmt.Fprintf(w, "client announce (host)       %s\n", redactURL(s.Announce["client"]))
	fmt.Fprintf(w, "client announce (container)  %s\n", redactURL(s.Announce["client-container"]))
	fmt.Fprintf(w, "client .torrent              %s\n", s.Torrents["client"])
	fmt.Fprintf(w, "client .torrent (container)  %s\n", s.Torrents["client-container"])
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

// within runs one awaited step under the run's context, and under the
// -wait bound where the hand command set one.
func (r *rig) within(step func(ctx context.Context) error) error {
	if r.waitBound <= 0 {
		return step(r.ctx)
	}
	ctx, cancel := context.WithTimeout(r.ctx, r.waitBound)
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
