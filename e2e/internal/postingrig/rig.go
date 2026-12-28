// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Package postingrig is the posting gate: it posts small jobs through
// Weaver to posting-capable e2e-nntp servers, arms the servers' faults
// between cases, and judges each case from what the servers stored and
// logged, the NZB Weaver wrote, and what downloaders rebuild from it.
package postingrig

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
)

// ErrNoPostingServer is returned when the stack's NNTP server does not
// answer the posting controls.
var ErrNoPostingServer = errors.New("the e2e-nntp image does not answer the posting controls (METRICS POSTING): build a posting-capable e2e-nntp and point E2E_NNTP_SOURCE_DIR at its checkout")

// Hooks are what the harness gives the rig to reach the group's stack. An
// engine command's error carries its containerengine.FailureCause.
type Hooks struct {
	// Compose runs `compose <args>` against the group's project.
	Compose func(ctx context.Context, args ...string) (string, error)
	// Exec runs argv in a service's container, stdin piped when given.
	Exec func(ctx context.Context, service string, stdin []byte, argv ...string) (string, error)
	// HostAddr is the host address a service's container port is published
	// on, read afresh: a recreated container may get a new one.
	HostAddr func(ctx context.Context, service string, port int) (string, error)
	// ServiceIP is a service's address on the group's network.
	ServiceIP func(ctx context.Context, service string) (string, error)
	// BootstrapKey makes an ADMIN API key through the browser session.
	BootstrapKey func(ctx context.Context) (string, error)
	// WeaverLogs is Weaver's log since a time.
	WeaverLogs func(ctx context.Context, since time.Time) (string, error)
	// Playwright runs the browser spec's tests whose title matches grep,
	// with env added to the browser container's environment.
	Playwright func(ctx context.Context, env map[string]string, grep string) (string, error)
}

// Config is one group's run.
type Config struct {
	Group  string
	Only   []string
	RunDir string
	Seed   string

	WeaverURL  string
	SABnzbdURL string
	NZBGetURL  string

	NNTPUser string
	NNTPPass string

	// PlaywrightDir is the host folder the browser container's /artifacts
	// is, where a browser stage leaves the job it made.
	PlaywrightDir string

	CaseTimeout time.Duration
	Hooks       Hooks
}

// AssertResult is one evaluated assertion.
type AssertResult struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
}

// CaseResult is one case's verdict.
type CaseResult struct {
	ID       string         `json:"id"`
	Group    string         `json:"group"`
	Claim    string         `json:"claim"`
	Status   string         `json:"status"`
	Failed   string         `json:"failedAssertion,omitempty"`
	Error    string         `json:"error,omitempty"`
	Blocked  string         `json:"blocked,omitempty"`
	Asserts  []AssertResult `json:"assertions"`
	Evidence []string       `json:"evidence"`
	Started  time.Time      `json:"started"`
	Ended    time.Time      `json:"ended"`
}

// GroupResult is one group's verdicts.
type GroupResult struct {
	Group string       `json:"group"`
	Error string       `json:"error,omitempty"`
	Cases []CaseResult `json:"cases"`
}

// Failed reports whether any case did not pass.
func (g GroupResult) Failed() bool {
	if g.Error != "" {
		return true
	}
	for _, c := range g.Cases {
		if c.Status != "pass" {
			return true
		}
	}
	return false
}

// group is the stack one group runs on, set up once.
type group struct {
	cfg     Config
	weaver  *weaverClient
	version string
	a, b    nntpServer
	proxyID int
	proxyIP string
}

// RunGroup runs the group's cases, in table order, on the stack the harness
// started. A failing case never stops the others.
func RunGroup(ctx context.Context, cfg Config) GroupResult {
	result := GroupResult{Group: cfg.Group}
	cases, err := Select(cfg.Group, cfg.Only)
	if err != nil {
		result.Error = err.Error()
		return result
	}
	g := &group{cfg: cfg}
	setupErr := g.setup(ctx)
	if errors.Is(setupErr, ErrNoPostingServer) {
		result.Error = setupErr.Error()
		return result
	}
	for _, c := range cases {
		cr := CaseResult{ID: c.ID, Group: c.Group, Claim: c.Claim, Started: time.Now()}
		switch {
		case c.Blocked != "":
			cr.Status, cr.Blocked = "blocked", c.Blocked
		case setupErr != nil:
			cr.Status, cr.Error = "fail", "group setup: "+setupErr.Error()
		default:
			g.runCase(ctx, c, &cr)
		}
		cr.Ended = time.Now()
		result.Cases = append(result.Cases, cr)
		_ = writeJSON(filepath.Join(cfg.RunDir, "posting-group.json"), result)
	}
	return result
}

func (g *group) setup(ctx context.Context) error {
	if err := g.resolveServers(ctx); err != nil {
		return err
	}
	if err := g.a.probe(ctx); err != nil {
		return fmt.Errorf("%w (%v)", ErrNoPostingServer, err)
	}
	key, err := g.cfg.Hooks.BootstrapKey(ctx)
	if err != nil {
		return fmt.Errorf("API key: %w", err)
	}
	g.weaver = newWeaverClient(g.cfg.WeaverURL, key)
	if g.version, err = g.weaver.version(ctx); err != nil {
		return err
	}
	if g.cfg.Group == "route" {
		if g.proxyIP, err = g.cfg.Hooks.ServiceIP(ctx, "proxy-fixture"); err != nil {
			return err
		}
		g.proxyID, err = g.weaver.saveProxy(ctx, nil, routeProxyInput(g.proxyIP))
		if err != nil {
			return err
		}
	}
	return nil
}

func (g *group) resolveServers(ctx context.Context) error {
	addrA, err := g.cfg.Hooks.HostAddr(ctx, "nntp", 119)
	if err != nil {
		return err
	}
	addrB, err := g.cfg.Hooks.HostAddr(ctx, "nntp", 1190)
	if err != nil {
		return err
	}
	g.a = nntpServer{Name: "a", Addr: addrA, User: g.cfg.NNTPUser, Pass: g.cfg.NNTPPass}
	g.b = nntpServer{Name: "b", Addr: addrB, User: g.cfg.NNTPUser, Pass: g.cfg.NNTPPass}
	return nil
}

// caseRun is one case in flight.
type caseRun struct {
	cfg      Config
	g        *group
	c        Case
	weaver   *weaverClient
	a, b     nntpServer
	dir      string
	started  time.Time
	asserts  []AssertResult
	evidence []string
	holds    map[string]bool
	faults   map[string]int
	jobID    int
	job      uploadJob
	plan     postingPlan
	inputs   inputSet
	base     string
}

func (r *caseRun) server(name string) nntpServer {
	if name == "b" {
		return r.b
	}
	return r.a
}

// check records one assertion.
func (r *caseRun) check(name string, err error) {
	res := AssertResult{Name: name, OK: err == nil}
	if err != nil {
		res.Detail = err.Error()
	}
	r.asserts = append(r.asserts, res)
}

func (r *caseRun) checkf(name string, ok bool, format string, args ...any) {
	if ok {
		r.check(name, nil)
		return
	}
	r.check(name, fmt.Errorf(format, args...))
}

// evidenceFile writes one evidence file and lists it.
func (r *caseRun) evidenceFile(name string, data []byte) {
	path := filepath.Join(r.dir, name)
	if err := os.WriteFile(path, data, 0o644); err == nil {
		r.evidence = append(r.evidence, path)
	}
}

func (r *caseRun) evidenceJSON(name string, v any) {
	data, err := json.MarshalIndent(v, "", "  ")
	if err == nil {
		r.evidenceFile(name, data)
	}
}

// waitFor polls cond until it holds. Each poll records the job's hold code
// when the case has a job, so a case can assert the holds it passed through.
// It ends only when cond holds or the case's bound ends.
func (r *caseRun) waitFor(ctx context.Context, what string, cond func() (bool, string, error)) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	last := ""
	for {
		ok, status, err := cond()
		if err != nil {
			return fmt.Errorf("waiting for %s: %w", what, err)
		}
		if ok {
			return nil
		}
		last = status
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for %s: case bound reached, last %q", what, last)
		case <-ticker.C:
		}
	}
}

// pollJob reads the case's job once and records its hold.
func (r *caseRun) pollJob(ctx context.Context) (uploadJob, error) {
	job, _, err := r.weaver.uploadJob(ctx, r.jobID)
	if err != nil {
		return job, err
	}
	r.job = job
	if code := job.holdCode(); code != "" {
		r.holds[code] = true
	}
	if code := deref(job.ErrorCode); job.Status == "HELD" && code != "" {
		r.holds[code] = true
	}
	return job, nil
}

// waitJob waits until the job's status is one of want.
func (r *caseRun) waitJob(ctx context.Context, want ...string) error {
	return r.waitFor(ctx, fmt.Sprintf("upload %d to reach %v", r.jobID, want), func() (bool, string, error) {
		job, err := r.pollJob(ctx)
		if err != nil {
			return false, "", err
		}
		for _, w := range want {
			if job.Status == w {
				return true, job.Status, nil
			}
		}
		if isSettled(job.Status) {
			return false, "", fmt.Errorf("settled %s (%s %s), want %v", job.Status, deref(job.ErrorCode), deref(job.ErrorText), want)
		}
		return false, job.Status + " " + job.holdCode(), nil
	})
}

// sawHold reports whether the job has shown `code`, or one of its
// alternatives when it is written "A|B".
func (r *caseRun) sawHold(code string) bool {
	for _, alt := range strings.Split(code, "|") {
		if r.holds[alt] {
			return true
		}
	}
	return false
}

// waitHold waits until the job shows the hold code, or one of its
// alternatives when it is written "A|B".
func (r *caseRun) waitHold(ctx context.Context, code string) error {
	return r.waitFor(ctx, fmt.Sprintf("upload %d to show %s", r.jobID, code), func() (bool, string, error) {
		job, err := r.pollJob(ctx)
		if err != nil {
			return false, "", err
		}
		if r.sawHold(code) {
			return true, "", nil
		}
		if isSettled(job.Status) {
			return false, "", fmt.Errorf("settled %s before showing %s", job.Status, code)
		}
		return false, job.Status + " " + job.holdCode(), nil
	})
}

// waitProgress waits until the job has posted at least n articles.
func (r *caseRun) waitProgress(ctx context.Context, n int64) error {
	return r.waitFor(ctx, fmt.Sprintf("upload %d to post %d articles", r.jobID, n), func() (bool, string, error) {
		job, err := r.pollJob(ctx)
		if err != nil {
			return false, "", err
		}
		if job.PostedArticles >= n || (job.Progress != nil && job.Progress.PostedArticles >= n) {
			return true, "", nil
		}
		if isSettled(job.Status) {
			return false, "", fmt.Errorf("settled %s before posting %d", job.Status, n)
		}
		return false, fmt.Sprintf("%s %d posted", job.Status, job.PostedArticles), nil
	})
}

func isSettled(status string) bool {
	return status == "POSTED" || status == "FAILED" || status == "CANCELLED"
}

// runCase runs one case: clean state, inputs, the case's drive, then the
// judges, and records the verdict and evidence.
func (g *group) runCase(parent context.Context, c Case, cr *CaseResult) {
	timeout := g.cfg.CaseTimeout
	if timeout <= 0 {
		timeout = 15 * time.Minute
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	r := &caseRun{
		cfg: g.cfg, g: g, c: c, weaver: g.weaver, started: time.Now(),
		dir: filepath.Join(g.cfg.RunDir, "cases", c.ID), holds: map[string]bool{}, faults: map[string]int{},
	}
	_ = os.MkdirAll(r.dir, 0o755)
	err := r.cleanState(ctx)
	if err == nil {
		r.a, r.b = g.a, g.b
		err = runSpec(ctx, r, c.Spec)
	}
	if logs, lerr := g.cfg.Hooks.WeaverLogs(context.Background(), r.started); lerr == nil {
		r.evidenceFile("weaver.log", []byte(logs))
	}
	cr.Asserts, cr.Evidence = r.asserts, r.evidence
	cr.Status = "pass"
	if err != nil {
		cr.Status, cr.Error = "fail", err.Error()
	}
	evaluated := map[string]bool{}
	for _, a := range r.asserts {
		evaluated[a.Name] = true
		if !a.OK && cr.Failed == "" {
			cr.Status, cr.Failed = "fail", a.Name
		}
	}
	for _, name := range c.Asserts {
		if !evaluated[name] {
			cr.Asserts = append(cr.Asserts, AssertResult{Name: name, Detail: "declared, not evaluated"})
			if cr.Failed == "" {
				cr.Status, cr.Failed = "fail", name
			}
		}
	}
	declared := map[string]bool{}
	for _, name := range c.Asserts {
		declared[name] = true
	}
	for _, a := range r.asserts {
		if !declared[a.Name] {
			cr.Status = "fail"
			if cr.Failed == "" {
				cr.Failed = a.Name + " (not declared in the case table)"
			}
		}
	}
	_ = writeJSON(filepath.Join(r.dir, "result.json"), cr)
}

// runSpec runs one case; a panic in the case's code fails that case, with
// its stack, and the group goes on to the next case.
func runSpec(ctx context.Context, r *caseRun, s spec) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("case panicked: %v\n%s", p, debug.Stack())
		}
	}()
	return s.run(ctx, r)
}

// cleanState gives the case an empty article store and start settings on
// both servers: they are recreated on their tmpfs, then RESET. In the
// groups where a server's set-aside state must not carry over, Weaver is
// restarted too; its data folder is kept. Weaver's servers and the posting
// switch are saved again either way.
func (r *caseRun) cleanState(ctx context.Context) error {
	g := r.g
	if err := g.recreateServers(ctx); err != nil {
		return err
	}
	if groupRestartsWeaver[g.cfg.Group] {
		if _, err := g.cfg.Hooks.Compose(ctx, "restart", "weaver"); err != nil {
			return fmt.Errorf("restart Weaver: %w", err)
		}
	}
	if err := g.resolveServers(ctx); err != nil {
		return err
	}
	for _, s := range []nntpServer{g.a, g.b} {
		if err := waitControl(ctx, s); err != nil {
			return err
		}
		if err := s.reset(ctx); err != nil {
			return err
		}
	}
	if err := r.waitWeaver(ctx); err != nil {
		return err
	}
	if err := g.weaver.setPosting(ctx, true); err != nil {
		return fmt.Errorf("posting switch: %w", err)
	}
	for _, s := range r.c.Spec.serverSetups(g) {
		if err := g.weaver.updateServer(ctx, s, g.cfg.NNTPUser, g.cfg.NNTPPass); err != nil {
			return fmt.Errorf("server %d: %w", s.ID, err)
		}
	}
	// Saving a server tests it on a connection of its own. Once those
	// have closed, the servers' event logs start over, so a case reads
	// only what its job did.
	for _, s := range []nntpServer{g.a, g.b} {
		if err := r.waitIdle(ctx, s); err != nil {
			return err
		}
		if _, err := s.mustControl(ctx, "METRICS RESET"); err != nil {
			return err
		}
	}
	return nil
}

// waitIdle waits until no client connection is open on the server.
func (r *caseRun) waitIdle(ctx context.Context, s nntpServer) error {
	return r.waitFor(ctx, "nntp-"+s.Name+" to have no connection open", func() (bool, string, error) {
		m, err := s.connectionMetrics(ctx)
		if err != nil {
			return false, "", err
		}
		return m.Active == 0, fmt.Sprintf("%d open", m.Active), nil
	})
}

// recreateServers recreates server A and the services in its network
// namespace. Those are removed first and started after A: an engine will
// not replace a container whose namespace another container still joins.
func (g *group) recreateServers(ctx context.Context) error {
	sharers := append([]string{"nntp-b"}, groupNamespaceServices[g.cfg.Group]...)
	for _, step := range recreateSteps(sharers) {
		// Idempotent: a repeated removal finds nothing left to remove, and
		// a repeated forced recreate ends in the same fresh containers. The
		// case has used neither server yet.
		err := containerengine.RetryIdempotent("compose "+step[0]+" of the servers", func() error {
			_, err := g.cfg.Hooks.Compose(ctx, step...)
			return err
		})
		if err != nil {
			return fmt.Errorf("recreate servers: %w", err)
		}
	}
	return nil
}

// recreateSteps are the compose calls that recreate server A and the
// services sharing its network namespace.
func recreateSteps(sharers []string) [][]string {
	return [][]string{
		append([]string{"rm", "--stop", "--force"}, sharers...),
		{"up", "-d", "--force-recreate", "--no-deps", "--wait", "nntp"},
		append([]string{"up", "-d", "--force-recreate", "--no-deps", "--wait"}, sharers...),
	}
}

// waitControl waits until a recreated server answers its control channel.
func waitControl(ctx context.Context, s nntpServer) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, err := s.mustControl(ctx, "POSTING")
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("nntp-%s control: %w", s.Name, err)
		case <-ticker.C:
		}
	}
}

func (r *caseRun) waitWeaver(ctx context.Context) error {
	return r.waitFor(ctx, "Weaver to answer", func() (bool, string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.cfg.WeaverURL+"/", nil)
		if err != nil {
			return false, "", err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false, err.Error(), nil
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return false, resp.Status, nil
		}
		_, verr := r.g.weaver.version(ctx)
		return verr == nil, fmt.Sprint(verr), nil
	})
}

// groupNamespaceServices are the services that share server A's network
// namespace in a group, recreated with it.
var groupNamespaceServices = map[string][]string{
	"oracle": {"nyuu"},
	"route":  {"posting-capture"},
}

// groupRestartsWeaver are the groups whose cases leave a server set aside
// or backing off in Weaver's memory.
var groupRestartsWeaver = map[string]bool{
	"refusals": true, "faults": true, "checks": true, "two-servers": true,
	"lifecycle": true, "route": true,
}

// ---- inputs ----

// placeInputs writes the case's inputs into Weaver's download folder (and
// into the Nyuu container for the oracle group) and returns the job input.
func (r *caseRun) placeInputs(ctx context.Context, set inputSet) (map[string]any, error) {
	r.inputs = set
	sum := sha256.Sum256([]byte(r.cfg.Seed + "/" + r.c.ID))
	base := "pgbase-" + hex.EncodeToString(sum[:])[:12]
	r.base = "/data/complete/pgate-in/" + base
	tarball, err := set.tarball(base, r.cfg.Seed+"/"+r.c.ID)
	if err != nil {
		return nil, err
	}
	// Idempotent: the folder is made only when absent, and unpacking the same
	// tarball again writes the same files under the same names. No job reads
	// them until this returns.
	place := func(service, dir string) error {
		return containerengine.RetryIdempotent("placing inputs in "+service, func() error {
			_, err := r.cfg.Hooks.Exec(ctx, service, tarball, "sh", "-c", "mkdir -p "+dir+" && tar -x -f - -C "+dir)
			return err
		})
	}
	if err := place("weaver", "/data/complete/pgate-in"); err != nil {
		return nil, fmt.Errorf("place inputs in Weaver: %w", err)
	}
	if r.cfg.Group == "oracle" {
		if err := place("nyuu", "/tmp/pgate-in"); err != nil {
			return nil, fmt.Errorf("place inputs for Nyuu: %w", err)
		}
	}
	return map[string]any{
		"name":    "pgjob-" + r.c.ID,
		"baseDir": r.base,
		"inputs":  []string{set.Picked},
	}, nil
}

// needles is what no posted byte may carry for this case.
func (r *caseRun) needles(ctx context.Context) []needle {
	out := []needle{{Label: "Weaver version", Value: r.g.version}}
	if host, err := r.cfg.Hooks.Exec(ctx, "weaver", nil, "cat", "/etc/hostname"); err == nil {
		out = append(out, needle{Label: "container hostname", Value: strings.TrimSpace(host)})
	}
	if user, err := r.cfg.Hooks.Exec(ctx, "weaver", nil, "sh", "-c", "id -un 1000 2>/dev/null || id -un"); err == nil {
		if u := strings.TrimSpace(user); len(u) >= 4 {
			out = append(out, needle{Label: "user name", Value: u})
		}
	}
	return append(out, pathNeedles(r.base)...)
}

// ---- results ----

func writeJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

// GateResult is posting-gate.json.
type GateResult struct {
	Started time.Time      `json:"started"`
	Ended   time.Time      `json:"ended"`
	Passed  bool           `json:"passed"`
	Counts  map[string]int `json:"counts"`
	Groups  []GroupResult  `json:"groups"`
}

// WriteGate merges the group results into posting-gate.json.
func WriteGate(path string, started time.Time, groups []GroupResult) (GateResult, error) {
	sort.Slice(groups, func(i, j int) bool { return groupOrder(groups[i].Group) < groupOrder(groups[j].Group) })
	gate := GateResult{Started: started, Ended: time.Now(), Passed: true, Counts: map[string]int{}, Groups: groups}
	for _, g := range groups {
		if g.Failed() {
			gate.Passed = false
		}
		if g.Error != "" {
			gate.Counts["group-error"]++
		}
		for _, c := range g.Cases {
			gate.Counts[c.Status]++
		}
	}
	return gate, writeJSON(path, gate)
}

func groupOrder(name string) int {
	for i, g := range Groups {
		if g == name {
			return i
		}
	}
	return len(Groups)
}

// routeProxyInput is the route group's proxy: the fixture's HTTP CONNECT
// listener on its primary route.
func routeProxyInput(ip string) map[string]any {
	return map[string]any{
		"name": "pgate-route", "kind": "HTTP_CONNECT", "enabled": true,
		"host": ip, "port": 8081, "username": "fixture", "password": "fixture",
		"timeoutSeconds": 10,
	}
}
