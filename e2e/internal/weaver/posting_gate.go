// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/composeutil"
	"github.com/scryer-media/weaver/e2e/internal/containerengine"
	"github.com/scryer-media/weaver/e2e/internal/postingrig"
)

const (
	postingGateJobsEnv        = "E2E_WEAVER_POSTING_GATE_JOBS"
	postingGateRootEnv        = "E2E_WEAVER_POSTING_GATE_ROOT"
	postingGateSeedEnv        = "E2E_WEAVER_POSTING_SEED"
	postingGateCaseTimeoutEnv = "E2E_WEAVER_POSTING_CASE_TIMEOUT"
	postingGateGroupEnv       = "E2E_WEAVER_POSTING_GROUP"
	postingGateOnlyEnv        = "E2E_WEAVER_POSTING_ONLY"
	postingPlaywrightDirEnv   = "E2E_WEAVER_PLAYWRIGHT_ARTIFACTS_DIR"
	postingGateDefaultJobs    = 4
	postingGateMaxJobs        = 8
	postingGateComposeFile    = "docker-compose.posting.yml"
	// postingGroupExitNoServer is a group's exit code when the stack's NNTP
	// server does not answer the posting controls.
	postingGroupExitNoServer = 3
	postingGroupExitFailed   = 1
)

// postingGroupPhase is one group's isolated stack.
type postingGroupPhase struct {
	Group        string
	Only         []string
	Project      string
	RootDir      string
	RunDir       string
	LogPath      string
	PortsFile    string
	Override     string
	Subnet       string
	RuntimePorts runtimePortState
}

func (p *postingGroupPhase) resultPath() string {
	return filepath.Join(p.RunDir, "posting-group.json")
}

// playwrightDir is the web group's browser artifacts folder.
func (p *postingGroupPhase) playwrightDir() string {
	return filepath.Join(p.RootDir, "playwright")
}

// env is the child's environment: its own project, ports, run dir and
// compose files.
func (p *postingGroupPhase) env(seed string) map[string]string {
	files := []string{
		filepath.Join(e2eDir(), "docker-compose.yml"),
		filepath.Join(e2eDir(), postingGateComposeFile),
		p.Override,
	}
	env := map[string]string{
		"E2E_DIR":                 e2eDir(),
		"E2E_PROJECT":             p.Project,
		"E2E_RUN_DIR":             p.RunDir,
		"E2E_RUNTIME_PORTS_FILE":  p.PortsFile,
		"E2E_WEAVER_DATASTORE":    string(weaverDatastoreSQLite),
		"E2E_WEAVER_DATABASE_URL": "",
		"E2E_WEAVER_MODE":         "1",
		"COMPOSE_FILE":            composeutil.ComposeFileValue(files...),
		"COMPOSE_PROFILES":        "cli,posting-route",
		postingGateGroupEnv:       p.Group,
		postingGateOnlyEnv:        strings.Join(p.Only, ","),
		postingGateSeedEnv:        seed,
	}
	maps.Copy(env, postingrig.LimitsEnv())
	if p.Group == "web" {
		// The browser container's /artifacts, where a stage leaves its job.
		env[postingPlaywrightDirEnv] = p.playwrightDir()
	}
	for key, value := range runtimePortEnvValues(p.RuntimePorts) {
		env[key] = value
	}
	return env
}

func envOr(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

// postingGateJobs is how many groups run at once.
func postingGateJobs(getenv func(string) string) (int, error) {
	raw := strings.TrimSpace(getenv(postingGateJobsEnv))
	if raw == "" {
		return postingGateDefaultJobs, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s=%q is not a positive whole number", postingGateJobsEnv, raw)
	}
	return min(n, postingGateMaxJobs), nil
}

func cmdPostingGate(args []string) {
	arg := "all"
	if len(args) > 0 && strings.TrimSpace(args[0]) != "" {
		arg = strings.TrimSpace(args[0])
	}
	if len(args) > 1 {
		log.Fatalf("usage: %s posting [all|<group>|<case>]", cliProgramName)
	}
	code, err := runPostingGate(context.Background(), arg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}

func runPostingGate(parent context.Context, arg string) (int, error) {
	selected, err := postingrig.Resolve(arg)
	if err != nil {
		return 2, err
	}
	jobs, err := postingGateJobs(os.Getenv)
	if err != nil {
		return 2, err
	}
	seed := envOr(postingGateSeedEnv, "posting-gate")
	started := time.Now()
	root := filepath.Join(resolveSymlinkedRoot("/tmp"), "weaver-e2e-posting-gate")
	if value := strings.TrimSpace(os.Getenv(postingGateRootEnv)); value != "" {
		root = resolveSymlinkedRoot(absolutePath(value))
	}
	runDir := filepath.Join(root, started.UTC().Format("20060102-150405.000000000"))
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return 2, err
	}
	recordFullRunLockTempRoot(runDir)
	log.Printf("posting gate run directory: %s", runDir)

	var phases []*postingGroupPhase
	for _, group := range postingrig.Groups {
		only, ok := selected[group]
		if !ok {
			continue
		}
		rootDir := filepath.Join(runDir, group)
		phase := &postingGroupPhase{
			Group:     group,
			Only:      only,
			Project:   sanitizeProjectName(fmt.Sprintf("weaver-pgate-%d-%s", time.Now().UnixNano(), group)),
			RootDir:   rootDir,
			RunDir:    filepath.Join(rootDir, "run"),
			LogPath:   filepath.Join(rootDir, "group.log"),
			PortsFile: filepath.Join(rootDir, "runtime-ports.json"),
			Override:  filepath.Join(rootDir, "network.compose.override.yml"),
		}
		if err := os.MkdirAll(phase.RunDir, 0o755); err != nil {
			return 2, err
		}
		phases = append(phases, phase)
	}
	if err := preparePostingGateImages(selected); err != nil {
		return 2, err
	}
	if err := assignPostingGateNetworks(parent, phases); err != nil {
		return 2, err
	}
	states, err := allocateRuntimePortStates(len(phases))
	if err != nil {
		return 2, err
	}
	for i, phase := range phases {
		phase.RuntimePorts = states[i]
		if err := saveRuntimePortState(phase.PortsFile, states[i]); err != nil {
			return 2, err
		}
	}

	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	results := make([]postingrig.GroupResult, len(phases))
	var noServer sync.Once
	noServerSeen := false
	sem := make(chan struct{}, jobs)
	var wg sync.WaitGroup
	for i, phase := range phases {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				results[i] = postingrig.GroupResult{Group: phase.Group, Error: "not started: " + ctx.Err().Error()}
				return
			}
			defer func() { <-sem }()
			code, err := runPostingGroupChild(ctx, phase, seed)
			results[i] = readPostingGroupResult(phase, err)
			if code == postingGroupExitNoServer {
				noServer.Do(func() {
					noServerSeen = true
					// Every group needs the same server: stop the rest.
					cancel()
				})
			}
		}()
	}
	wg.Wait()

	gate, err := postingrig.WriteGate(filepath.Join(runDir, "posting-gate.json"), started, results)
	if err != nil {
		return 2, err
	}
	printPostingGateSummary(gate, runDir)
	if noServerSeen {
		return postingGroupExitNoServer, errors.New(postingrig.ErrNoPostingServer.Error())
	}
	for _, r := range results {
		if r.Failed() {
			return postingGroupExitFailed, fmt.Errorf("posting gate failed; see %s", filepath.Join(runDir, "posting-gate.json"))
		}
	}
	return 0, nil
}

// preparePostingGateImages builds the images once, before the groups start,
// so the children reuse them instead of racing to build them.
func preparePostingGateImages(selected map[string][]string) error {
	if err := ensureNNTPHealthBinary(); err != nil {
		return err
	}
	if err := ensureLocalWeaverNNTPImage(); err != nil {
		return fmt.Errorf("prepare NNTP fixture image: %w", err)
	}
	if err := ensureLocalWeaverImage(); err != nil {
		return err
	}
	if _, ok := selected["oracle"]; ok {
		if err := ensureNyuuImageBuilt(); err != nil {
			return err
		}
	}
	for group := range selected {
		if postingGroupUsesPlaywrightImage(group) {
			if err := ensureLocalWeaverPlaywrightImage(); err != nil {
				return fmt.Errorf("prepare the Playwright image: %w", err)
			}
			break
		}
	}
	return nil
}

// postingGroupUsesPlaywrightImage reports a group that runs the Playwright
// spec, or starts the proxy fixture, which runs from the same image.
func postingGroupUsesPlaywrightImage(group string) bool {
	return group == "web" || slices.Contains(postingrig.GroupServices(group), "proxy-fixture")
}

// assignPostingGateNetworks gives each group its own subnet and the fixed
// addresses its layout places in it.
func assignPostingGateNetworks(ctx context.Context, phases []*postingGroupPhase) error {
	if len(phases) == 0 {
		return nil
	}
	used, err := composeutil.ListNetworkSubnets(ctx, e2eDir())
	if err != nil {
		return fmt.Errorf("inspect networks for the posting gate: %w", err)
	}
	named := make([]*weaverReleasePhase, 0, len(phases))
	for _, p := range phases {
		named = append(named, &weaverReleasePhase{Project: p.Project})
	}
	subnets, err := composeutil.SelectNonOverlappingSubnets(len(phases), postingGateNetworkCandidates(named), used)
	if err != nil {
		return err
	}
	for i, p := range phases {
		p.Subnet = subnets[i]
		if err := composeutil.WriteNetworkOverride(p.Override, p.Subnet); err != nil {
			return err
		}
		if err := writePostingFixedAddresses(p); err != nil {
			return err
		}
	}
	return nil
}

// postingGateNetworkCandidates are the release gate's candidates moved to
// 10.246.0.0/16: a full run holds both gates at once, the release gate
// picks its subnets before it makes them, and a posting group's fixed
// addresses cannot move to another.
func postingGateNetworkCandidates(phases []*weaverReleasePhase) []string {
	release := weaverReleaseNetworkCandidates(phases)
	candidates := make([]string, 0, 256)
	for _, subnet := range release[:256] {
		_, rest, _ := strings.Cut(strings.TrimPrefix(subnet, "10."), ".")
		candidates = append(candidates, "10.246."+rest)
	}
	return candidates
}

// Host parts of the fixed addresses in a group's subnet. Server A is
// recreated before every case and must come back where Weaver last resolved
// it, under the same MAC address too: a new one would leave Weaver's
// container sending to the old one until its neighbour entry expires. The
// proxy fixture is the address the route group saves as Weaver's posting
// proxy.
const (
	postingServerHost = 240
	postingProxyHost  = 250
)

// writePostingFixedAddresses appends the group's fixed addresses to its
// network override.
func writePostingFixedAddresses(p *postingGroupPhase) error {
	server, err := postingSubnetAddress(p.Subnet, postingServerHost)
	if err != nil {
		return err
	}
	addition := fmt.Sprintf(`
services:
  nntp:
    networks:
      default:
        ipv4_address: %s
        mac_address: %s
`, server, postingFixedMAC(server))
	if p.Group == "route" {
		proxy, err := postingSubnetAddress(p.Subnet, postingProxyHost)
		if err != nil {
			return err
		}
		// Weaver may hand the proxy server A's name or the address it
		// resolved; either is passed through to A.
		addition += fmt.Sprintf(`  proxy-fixture:
    networks:
      default:
        ipv4_address: %s
    environment:
      PROXY_FIXTURE_IP: %s
      PROXY_FIXTURE_PASSTHROUGH: '[{"host":"nntp","port":119},{"host":"%s","port":119}]'
`, proxy, proxy, server)
	}
	f, err := os.OpenFile(p.Override, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, writeErr := f.WriteString(addition)
	return errors.Join(writeErr, f.Close())
}

// postingFixedMAC is the locally administered MAC address a fixed address
// keeps across recreations: 02:00 and the address's four octets.
func postingFixedMAC(ip net.IP) string {
	v4 := ip.To4()
	return fmt.Sprintf("02:00:%02x:%02x:%02x:%02x", v4[0], v4[1], v4[2], v4[3])
}

// postingSubnetAddress is the address with the given last octet in an IPv4
// subnet.
func postingSubnetAddress(cidr string, host byte) (net.IP, error) {
	ip, subnet, err := net.ParseCIDR(cidr)
	if err != nil || ip.To4() == nil {
		return nil, fmt.Errorf("invalid posting subnet %q", cidr)
	}
	ip = ip.To4()
	ip[3] = host
	if !subnet.Contains(ip) {
		return nil, fmt.Errorf("address .%d outside posting subnet %q", host, cidr)
	}
	return ip, nil
}

// runPostingGroupChild runs one group in a child process and answers its
// exit code.
func runPostingGroupChild(ctx context.Context, p *postingGroupPhase, seed string) (int, error) {
	exe, err := os.Executable()
	if err != nil {
		return 2, err
	}
	logFile, err := os.Create(p.LogPath)
	if err != nil {
		return 2, err
	}
	defer logFile.Close()
	cmd := exec.CommandContext(ctx, exe, "posting-group")
	cmd.Dir = e2eDir()
	cmd.Env = mergeChildEnv(os.Environ(), p.env(seed))
	passFullRunLock(cmd)
	prefix := &linePrefixWriter{prefix: "[" + p.Group + "] ", out: os.Stdout}
	cmd.Stdout = io.MultiWriter(logFile, prefix)
	cmd.Stderr = io.MultiWriter(logFile, prefix)
	log.Printf("posting group %s: project %s, log %s", p.Group, p.Project, p.LogPath)
	err = runWeaverReleaseCommand(cmd)
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), err
	}
	if err != nil {
		return 2, err
	}
	return 0, nil
}

// readPostingGroupResult reads the result a group wrote. A group that wrote
// none, or whose child failed while its result shows no failure (it ended
// before its last case), is reported failed with the child's error.
func readPostingGroupResult(p *postingGroupPhase, runErr error) postingrig.GroupResult {
	result := postingrig.GroupResult{Group: p.Group}
	data, err := os.ReadFile(p.resultPath())
	if err == nil {
		err = json.Unmarshal(data, &result)
	}
	switch {
	case err != nil:
		result.Error = fmt.Sprintf("group wrote no result (%v); child: %v; log %s", err, runErr, p.LogPath)
	case runErr != nil && !result.Failed():
		result.Error = fmt.Sprintf("group ended after %d cases: child: %v; log %s", len(result.Cases), runErr, p.LogPath)
	}
	return result
}

func printPostingGateSummary(gate postingrig.GateResult, runDir string) {
	data, _ := json.Marshal(gate)
	var view struct {
		Groups []postingrig.GroupResult `json:"groups"`
	}
	_ = json.Unmarshal(data, &view)
	for _, g := range view.Groups {
		counts := map[string]int{}
		for _, c := range g.Cases {
			counts[c.Status]++
		}
		line := fmt.Sprintf("posting %-15s pass %d  fail %d  blocked %d", g.Group, counts["pass"], counts["fail"], counts["blocked"])
		if g.Error != "" {
			line += "  error: " + g.Error
		}
		log.Print(line)
		for _, c := range g.Cases {
			if c.Status == "fail" {
				detail := c.Failed
				if c.Error != "" {
					detail = strings.TrimSpace(detail + " " + c.Error)
				}
				log.Printf("  FAIL %s: %s", c.ID, detail)
			}
		}
	}
	log.Printf("posting gate result: %s", filepath.Join(runDir, "posting-gate.json"))
}

// linePrefixWriter prefixes each line with the group's name.
type linePrefixWriter struct {
	mu     sync.Mutex
	prefix string
	out    io.Writer
	buf    []byte
}

func (w *linePrefixWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			break
		}
		if _, err := fmt.Fprintf(w.out, "%s%s", w.prefix, w.buf[:i+1]); err != nil {
			return len(p), err
		}
		w.buf = w.buf[i+1:]
	}
	return len(p), nil
}

// ---- the child: one group on its own stack ----

func cmdPostingGroup(args []string) {
	if len(args) != 0 {
		log.Fatalf("usage: %s posting-group (started by `%s posting`)", cliProgramName, cliProgramName)
	}
	group := strings.TrimSpace(os.Getenv(postingGateGroupEnv))
	if group == "" {
		log.Fatalf("%s is required", postingGateGroupEnv)
	}
	os.Exit(runPostingGroup(context.Background(), group))
}

// postingGroupStack is how a group brings its stack up and waits for it.
type postingGroupStack struct {
	up           func(services ...string) error
	serviceReady func(service string, timeout time.Duration) error
	weaverReady  func(url string, timeout time.Duration) error
	teardown     func() error
}

func runPostingGroup(ctx context.Context, group string) int {
	return runPostingGroupOn(ctx, group, postingGroupStack{
		up:           dockerComposeUp,
		serviceReady: waitForDockerServiceReady,
		weaverReady:  waitForWeaverHTTP,
		teardown:     cleanupExactWeaverReleaseProject,
	})
}

func runPostingGroupOn(ctx context.Context, group string, stack postingGroupStack) int {
	var only []string
	if raw := strings.TrimSpace(os.Getenv(postingGateOnlyEnv)); raw != "" {
		only = strings.Split(raw, ",")
	}
	runDir := localRunDir()
	caseTimeout := 15 * time.Minute
	if raw := strings.TrimSpace(os.Getenv(postingGateCaseTimeoutEnv)); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			log.Printf("%s=%q is not a duration", postingGateCaseTimeoutEnv, raw)
			return 2
		}
		caseTimeout = d
	}
	keep := envBool("E2E_KEEP_STACKS", false)
	defer func() {
		if keep {
			log.Printf("keeping stack %s (E2E_KEEP_STACKS)", composeProject())
			return
		}
		if err := stack.teardown(); err != nil {
			log.Printf("warning: tear down %s: %v", composeProject(), err)
		}
	}()

	writeFailure := func(err error) int {
		result := postingrig.GroupResult{Group: group, Error: err.Error()}
		_ = writeWeaverReleaseJSON(filepath.Join(runDir, "posting-group.json"), result)
		log.Printf("posting group %s: %v", group, err)
		return postingGroupExitFailed
	}
	services := postingrig.GroupServices(group)
	if err := stack.up(services...); err != nil {
		return writeFailure(fmt.Errorf("start the stack: %w", err))
	}
	for _, service := range services {
		if service == "nyuu" || service == "posting-capture" {
			continue
		}
		if err := stack.serviceReady(service, 2*time.Minute); err != nil {
			return writeFailure(err)
		}
	}
	weaverURL := defaultWeaverURL()
	if err := stack.weaverReady(weaverURL, 90*time.Second); err != nil {
		return writeFailure(err)
	}

	cfg := postingrig.Config{
		Group:         group,
		Only:          only,
		RunDir:        runDir,
		Seed:          envOr(postingGateSeedEnv, "posting-gate"),
		WeaverURL:     weaverURL,
		SABnzbdURL:    os.Getenv("SABNZBD_URL"),
		NZBGetURL:     os.Getenv("NZBGET_URL"),
		NNTPUser:      nntpUsername(),
		NNTPPass:      nntpPassword(),
		CaseTimeout:   caseTimeout,
		PlaywrightDir: strings.TrimSpace(os.Getenv(postingPlaywrightDirEnv)),
		Hooks:         postingHooks(weaverURL),
	}
	if cfg.PlaywrightDir != "" {
		if err := os.MkdirAll(cfg.PlaywrightDir, 0o755); err != nil {
			return writeFailure(err)
		}
	}
	result := postingrig.RunGroup(ctx, cfg)
	if err := writeWeaverReleaseJSON(filepath.Join(runDir, "posting-group.json"), result); err != nil {
		log.Printf("write group result: %v", err)
	}
	if result.Error != "" && strings.Contains(result.Error, postingrig.ErrNoPostingServer.Error()) {
		fmt.Fprintf(os.Stderr, "posting gate stopped: %s\n", postingrig.ErrNoPostingServer)
		return postingGroupExitNoServer
	}
	if result.Failed() {
		return postingGroupExitFailed
	}
	return 0
}

// postingHooks reach the group's stack through the container engine.
func postingHooks(weaverURL string) postingrig.Hooks {
	compose := func(ctx context.Context, stdin []byte, args ...string) (string, error) {
		cmd := containerengine.CommandContext(ctx, dockerComposeArgs(args...)...)
		cmd.Dir = e2eDir()
		if stdin != nil {
			cmd.Stdin = bytes.NewReader(stdin)
		}
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			err = fmt.Errorf("compose %s: %w: %s", strings.Join(firstArgs(args, 4), " "), err, strings.TrimSpace(clipText(stderr.String(), 400)))
			// The error text is clipped; the cause is read from all of it.
			return stdout.String(), containerengine.ClassifyFailure(ctx, err, stderr.String())
		}
		return stdout.String(), nil
	}
	return postingrig.Hooks{
		Compose: func(ctx context.Context, args ...string) (string, error) {
			return compose(ctx, nil, args...)
		},
		Exec: func(ctx context.Context, service string, stdin []byte, argv ...string) (string, error) {
			return compose(ctx, stdin, append([]string{"exec", "-T", service}, argv...)...)
		},
		HostAddr: func(ctx context.Context, service string, port int) (string, error) {
			out, err := compose(ctx, nil, "port", service, strconv.Itoa(port))
			if err != nil {
				return "", err
			}
			return hostAddrFromComposePort(out)
		},
		ServiceIP: func(ctx context.Context, service string) (string, error) {
			id, err := compose(ctx, nil, "ps", "-q", service)
			if err != nil {
				return "", err
			}
			id = strings.TrimSpace(id)
			if id == "" {
				return "", fmt.Errorf("service %s is not running", service)
			}
			cmd := containerengine.CommandContext(ctx, "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", id)
			out, err := cmd.Output()
			if err != nil {
				return "", fmt.Errorf("inspect %s: %w", service, err)
			}
			for _, ip := range strings.Fields(string(out)) {
				if parsed := net.ParseIP(ip); parsed != nil && parsed.To4() != nil {
					return ip, nil
				}
			}
			return "", fmt.Errorf("service %s has no IPv4 address: %q", service, strings.TrimSpace(string(out)))
		},
		BootstrapKey: func(ctx context.Context) (string, error) {
			return postingBootstrapKey(ctx, weaverURL)
		},
		WeaverLogs: func(ctx context.Context, since time.Time) (string, error) {
			return compose(ctx, nil, "logs", "--no-color", "--since", since.UTC().Format(time.RFC3339), "weaver")
		},
		Playwright: func(ctx context.Context, env map[string]string, grep string) (string, error) {
			return compose(ctx, nil, postingPlaywrightArgs(env, grep)...)
		},
	}
}

// postingPlaywrightArgs runs the posting browser spec's tests whose title
// matches grep in a one-off browser container, with env added.
func postingPlaywrightArgs(env map[string]string, grep string) []string {
	args := []string{"run", "--rm", "--no-deps"}
	for _, key := range slices.Sorted(maps.Keys(env)) {
		args = append(args, "-e", key+"="+env[key])
	}
	return append(args, "weaver-playwright", "npm", "run", "test:ui-posting", "--", "--grep", grep)
}

// postingBootstrapKey makes the group's ADMIN API key through the browser
// session the e2e image opens to the loopback client.
func postingBootstrapKey(ctx context.Context, weaverURL string) (string, error) {
	payload, err := json.Marshal(map[string]any{
		"query":     postingrig.Operations()["PgateKey"],
		"variables": map[string]any{"name": "posting-gate"},
	})
	if err != nil {
		return "", err
	}
	client := weaverHTTPClient(weaverURL, 30*time.Second)
	resp, err := postGraphQLWithClient(client, weaverURL, payload)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var out struct {
		Data struct {
			CreateAPIKey struct {
				RawKey string `json:"rawKey"`
			} `json:"createApiKey"`
		} `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return "", fmt.Errorf("createApiKey: HTTP %d: %w", resp.StatusCode, err)
	}
	if len(out.Errors) > 0 {
		return "", fmt.Errorf("createApiKey: %s", out.Errors[0].Message)
	}
	if out.Data.CreateAPIKey.RawKey == "" {
		return "", errors.New("createApiKey answered no key")
	}
	_ = ctx
	return out.Data.CreateAPIKey.RawKey, nil
}

// hostAddrFromComposePort reads `compose port` output ("0.0.0.0:41234" or
// "[::]:41234") as a loopback address the host can dial.
func hostAddrFromComposePort(out string) (string, error) {
	// An IPv4 binding first; an IPv6 wildcard only when there is none.
	for _, acceptV6Wildcard := range []bool{false, true} {
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			host, port, err := net.SplitHostPort(strings.TrimSpace(line))
			if err != nil {
				continue
			}
			if n, err := strconv.Atoi(port); err != nil || n <= 0 {
				continue
			}
			switch {
			case host == "" || host == "0.0.0.0":
				host = "127.0.0.1"
			case host == "::" && acceptV6Wildcard:
				host = "127.0.0.1"
			}
			if ip := net.ParseIP(host); ip == nil || ip.To4() == nil {
				continue
			}
			return net.JoinHostPort(host, port), nil
		}
	}
	return "", fmt.Errorf("no published IPv4 port in %q", strings.TrimSpace(out))
}

func firstArgs(args []string, n int) []string {
	if len(args) > n {
		return args[:n]
	}
	return args
}

func clipText(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
