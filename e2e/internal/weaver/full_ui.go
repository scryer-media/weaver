// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
	"github.com/scryer-media/weaver/e2e/internal/trackerrig"
)

type fullPhaseContext struct {
	Name        string
	Command     string
	SeedProfile string
	SkipSeed    bool
	Datastore   string
	Slug        string
	// Arguments after the command, for the phase's own run only.
	Args             []string
	ExtraEnv         map[string]string
	WeaverBin        string
	Project          string
	RootDir          string
	FixturesDir      string
	RunDir           string
	RuntimePortsFile string
	RuntimePorts     runtimePortState
	LogTail          *lineTail
	// SeedBootstrap marks the throwaway runtime that *creates* the pre-seeded
	// NNTP images. It runs against the base article store by definition —
	// seeding is what puts the corpus into an image — so it is the one context
	// that must never be pinned to one.
	SeedBootstrap bool
	Cleaned       bool
	cleanMu       sync.Mutex
}

type fullPhaseDefinition struct {
	name        string
	command     string
	slug        string
	seedProfile string
	skipSeed    bool
	datastore   weaverDatastore
	args        []string
	// Extra environment for this phase only. It reaches the Weaver process
	// because the phase subprocess launches it with its own environment, so a
	// WEAVER_* key set here is a product-level toggle for the whole phase.
	extraEnv map[string]string
}

type fullSuiteOptions struct {
	logLabel       string
	summaryLabel   string
	dashboardTitle string
	includePhase   func(fullPhaseDefinition) bool
}

// fullPhaseDefinitions is also the order a full run starts its phases in:
// the two functional phases first, then the rest. See runFullPipeline.
var fullPhaseDefinitions = []fullPhaseDefinition{
	// The functional corpus carries `direct-store-*` fixtures built to be read
	// in place, and `assertDirectStoreEngagement` asserts from the graph's lines
	// that those sets really were: stored output is byte-identical either way.
	{name: "Functional SQLite", command: "test-all", slug: "functional-sqlite", seedProfile: "functional", datastore: weaverDatastoreSQLite, extraEnv: map[string]string{"WEAVER_E2E_DELAY": "direct_store.post_repair_verify=20000"}},
	{name: "Functional Postgres", command: "test-all", slug: "functional-postgres", seedProfile: "functional", datastore: weaverDatastorePostgres, extraEnv: map[string]string{"WEAVER_E2E_DELAY": "direct_store.post_repair_verify=20000"}},
	// The rest start slowest first, by their usual wall time on a full run,
	// so the long suites are not left to run alone at the end. The Product
	// Behavior Gate has a slot of its own and starts at once wherever it sits.
	{name: "Restart Postgres", command: "restart-all", slug: "restart-postgres", seedProfile: "restart", datastore: weaverDatastorePostgres},
	{name: "Restart SQLite", command: "restart-all", slug: "restart-sqlite", seedProfile: "restart", datastore: weaverDatastoreSQLite},
	// The Usenet posting gate brings up a stack per group of its own; it
	// seeds nothing from the corpus.
	{name: "Posting Gate", command: "posting", slug: "posting", skipSeed: true, datastore: weaverDatastoreSQLite},
	{name: "Filesystem Gate", command: "filesystem", slug: "filesystem", skipSeed: true, datastore: weaverDatastoreSQLite},
	{name: "TCP Chaos", command: "tcp-chaos", slug: "tcp-chaos", seedProfile: "tcp-chaos", datastore: weaverDatastoreSQLite},
	{name: "NNTP Chaos", command: "chaos-test", slug: "nntp-chaos", seedProfile: "chaos", datastore: weaverDatastoreSQLite},
	{name: "Adversarial Archives", command: "adversarial", slug: "adversarial", seedProfile: "adversarial", datastore: weaverDatastoreSQLite},
	// Adaptive dispatch drives one large-segment fixture through injected
	// latency; the TCP chaos profile is the smallest corpus that carries it.
	{name: "Adaptive Dispatch", command: "adaptive-dispatch", slug: "adaptive-dispatch", seedProfile: "tcp-chaos", datastore: weaverDatastoreSQLite},
	// The TLS suite submits five canonical fixtures over the NNTP container's
	// TLS listener, so it seeds the functional corpus they come from.
	{name: "TLS NNTP", command: "tls-test", slug: "tls-nntp", seedProfile: "functional", datastore: weaverDatastoreSQLite},
	{name: "Container Restart", command: "container-restart", slug: "container-restart", skipSeed: true, datastore: weaverDatastoreSQLite},
	{name: "Product Behavior Gate", command: "release-gate", slug: "product-behavior", skipSeed: true, datastore: weaverDatastoreSQLite, args: []string{"all-except=" + strings.Join(fullOwnRowReleaseFlows, ",")}},
	// The torrent flows of the release gate, each a row of its own. Each
	// takes its subnets from a second octet no other phase uses, since each
	// release gate picks its subnets before it makes them.
	{name: "Torrents", command: "release-gate", slug: "torrents", skipSeed: true, datastore: weaverDatastoreSQLite, args: []string{"torrents"}, extraEnv: map[string]string{weaverReleaseNetworkOctetsEnv: "244"}},
	{name: "UNIT3D Tracker", command: "release-gate", slug: "tracker-unit3d", skipSeed: true, datastore: weaverDatastoreSQLite, args: []string{"tracker-unit3d"}, extraEnv: map[string]string{weaverReleaseNetworkOctetsEnv: "243"}},
	{name: "Public Swarm", command: "release-gate", slug: "swarm-public", skipSeed: true, datastore: weaverDatastoreSQLite, args: []string{swarmFlowName}, extraEnv: map[string]string{weaverReleaseNetworkOctetsEnv: "242"}},
	{name: "I2P Swarm", command: "release-gate", slug: "swarm-i2p", skipSeed: true, datastore: weaverDatastoreSQLite, args: []string{swarmI2PFlowName}, extraEnv: map[string]string{weaverReleaseNetworkOctetsEnv: "240"}},
	{name: "WebTorrent", command: "release-gate", slug: webTorrentFlow, skipSeed: true, datastore: weaverDatastoreSQLite, args: []string{webTorrentFlow}, extraEnv: map[string]string{weaverReleaseNetworkOctetsEnv: "245"}},
	{name: "Torrent Upload", command: "release-gate", slug: "torrent-upload", skipSeed: true, datastore: weaverDatastoreSQLite, args: []string{torrentUploadFlow}, extraEnv: map[string]string{weaverReleaseNetworkOctetsEnv: "241"}},
}

// fullOwnRowReleaseFlows are the release gate's flows a full run gives
// phases of their own, out of the Product Behavior Gate.
var fullOwnRowReleaseFlows = []string{"torrents", "tracker-unit3d", swarmFlowName, swarmI2PFlowName, webTorrentFlow, torrentUploadFlow}

// functionalFullPhase selects the fast iteration loop: the SQLite functional
// phase alone. Postgres is deliberately excluded — it runs the same corpus
// against the slower datastore, which the full gate still covers; this filter
// exists so `task functional` answers "did the product break" in one phase.
func functionalFullPhase(def fullPhaseDefinition) bool {
	return def.slug == "functional-sqlite"
}

// fullPhaseFixtureProfiles is what the selected phases will seed: each seeding
// phase's profile, plus the release gate's own corpus profile when that phase
// runs, since its flows seed probe fixtures of their own.
func fullPhaseFixtureProfiles(phases []*fullPhaseContext) []string {
	var profiles []string
	for _, phase := range phases {
		if phase == nil {
			continue
		}
		if !phase.SkipSeed && strings.TrimSpace(phase.SeedProfile) != "" {
			profiles = append(profiles, phase.SeedProfile)
		}
		if phase.Command == "release-gate" {
			profiles = append(profiles, "release-gate")
		}
	}
	return uniqueSorted(profiles)
}

func fullPhaseNeedsLocalWeaverImage(phase *fullPhaseContext) bool {
	return phase != nil && (phase.Command == "container-restart" || phase.Command == "release-gate" || phase.Command == "posting")
}

// fullPhasesShareFlowImages: more than one phase process runs flows that
// use the Playwright and torrent peer images, the posting gate and each
// release gate.
func fullPhasesShareFlowImages(phases []*fullPhaseContext) bool {
	count := 0
	for _, phase := range phases {
		if phase != nil && (phase.Command == "posting" || phase.Command == "release-gate") {
			count++
		}
	}
	return count > 1
}

// Start the one Linux image preparation in the parent process. Container
// phases are separate child processes and would otherwise race to rebuild the
// same fixed tag when a source fingerprint changes. Phases seed and wait on
// the native release build while Docker/BuildKit works, but no phase starts
// its own stack until the preparation has ended (fullRunImages.await).
//
// With more than one phase process running flows, the Playwright and
// torrent peer images are built here too: each of those processes would
// otherwise build them. The tracker rig's own images that the run's flows
// need and the engine does not hold are built here last (rig, from
// fullRunRigImages).
func prepareFullSuiteImages(phases []*fullPhaseContext, rig *trackerrig.LocalImages) *fullRunImages {
	shared := fullPhasesShareFlowImages(phases)
	var buildRig func() error
	if rig != nil && len(rig.Missing) > 0 {
		buildRig = rig.Build
	}
	return startFullRunImages(phases, func() error {
		if err := ensureLocalWeaverImage(); err != nil {
			return err
		}
		if !shared {
			return nil
		}
		if err := ensureLocalWeaverPlaywrightImage(); err != nil {
			return err
		}
		return ensureTorrentPeerImage()
	}, buildRig)
}

type lineTail struct {
	limit int
	mu    sync.Mutex
	lines []string
}

func (t *lineTail) Add(line string) {
	line = strings.TrimSpace(line)
	if line == "" || t.limit <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.lines) < t.limit {
		t.lines = append(t.lines, line)
		return
	}
	copy(t.lines, t.lines[1:])
	t.lines[len(t.lines)-1] = line
}

func (t *lineTail) Lines() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.lines...)
}

type childRunResult struct {
	Phase    string
	Command  string
	Duration time.Duration
	Err      error
}

type phaseRunStatus struct {
	Phase            string         `json:"phase"`
	Command          string         `json:"command"`
	Datastore        string         `json:"datastore"`
	Project          string         `json:"project"`
	RootDir          string         `json:"root_dir"`
	RunDir           string         `json:"run_dir"`
	RuntimePortsFile string         `json:"runtime_ports_file"`
	LogPath          string         `json:"log_path"`
	PID              int            `json:"pid"`
	StartedAt        time.Time      `json:"started_at"`
	FinishedAt       time.Time      `json:"finished_at,omitempty"`
	Duration         time.Duration  `json:"duration,omitempty"`
	Status           string         `json:"status"`
	LastEventAt      time.Time      `json:"last_event_at,omitempty"`
	LastEvent        *progressEvent `json:"last_event,omitempty"`
	LastLogLine      string         `json:"last_log_line,omitempty"`
	Error            string         `json:"error,omitempty"`
}

type phaseRunRecorder struct {
	path  string
	mu    sync.Mutex
	state phaseRunStatus
}

type fullRunManifest struct {
	OwnerPID  int                 `json:"owner_pid"`
	StartedAt time.Time           `json:"started_at"`
	TempRoot  string              `json:"temp_root"`
	Phases    []fullRunPhaseEntry `json:"phases"`
	// KeepStacks records E2E_KEEP_STACKS: the stacks were left up on purpose
	// and stay up while the bundle is retained.
	KeepStacks bool `json:"keep_stacks,omitempty"`
	// StacksReleased records that the owner tore every stack down cleanly.
	StacksReleased bool `json:"stacks_released,omitempty"`
}

type fullRunPhaseEntry struct {
	Name             string `json:"name"`
	Command          string `json:"command,omitempty"`
	Datastore        string `json:"datastore"`
	Project          string `json:"project"`
	RootDir          string `json:"root_dir"`
	RunDir           string `json:"run_dir"`
	RuntimePortsFile string `json:"runtime_ports_file"`
}

type dashboardBar struct {
	Label   string
	Current int
	Total   int
	Status  string
	Detail  string
}

type fullDashboard struct {
	interactive bool
	title       string
	start       time.Time
	seed        dashboardBar
	phases      map[string]*dashboardBar
	order       []string
	// Sub-bars for phases that fan out into named flows — the release gate runs
	// one flow per datastore — keyed by phase name, then flow key.
	flows       map[string]map[string]*dashboardBar
	flowOrder   map[string][]string
	seedByPhase map[string]int
	dirty       bool
	painter     framePainter
	stopCh      chan struct{}
	doneCh      chan struct{}
	mu          sync.Mutex
}

type dashboardLayout struct {
	labelWidth    int
	progressWidth int
}

const dashboardRenderInterval = 100 * time.Millisecond

const (
	dashboardMinLabelWidth = 11
	dashboardProgressWidth = 26
)

const (
	ansiReset     = "\x1b[0m"
	ansiBold      = "\x1b[1m"
	ansiDim       = "\x1b[2m"
	ansiCyan      = "\x1b[36m"
	ansiBlue      = "\x1b[34m"
	ansiGreen     = "\x1b[32m"
	ansiYellow    = "\x1b[33m"
	ansiRed       = "\x1b[31m"
	ansiMagenta   = "\x1b[35m"
	ansiBrightBlk = "\x1b[90m"
)

func newFullDashboard(title string, phaseNames []string, seedTotal int) *fullDashboard {
	d := &fullDashboard{
		interactive: isInteractiveTerminal(),
		painter:     framePainter{out: os.Stdout},
		title:       title,
		start:       time.Now(),
		seed: dashboardBar{
			Label:  "Seeding",
			Total:  seedTotal,
			Status: "running",
			Detail: "isolated stacks",
		},
		phases:      make(map[string]*dashboardBar, len(phaseNames)),
		order:       append([]string(nil), phaseNames...),
		flows:       make(map[string]map[string]*dashboardBar, len(phaseNames)),
		flowOrder:   make(map[string][]string, len(phaseNames)),
		seedByPhase: make(map[string]int, len(phaseNames)),
		dirty:       true,
	}
	for _, name := range phaseNames {
		d.phases[name] = &dashboardBar{Label: name, Status: "waiting", Detail: "queued"}
	}
	if d.interactive {
		d.stopCh = make(chan struct{})
		d.doneCh = make(chan struct{})
		fmt.Fprint(os.Stdout, "\x1b[?25l")
		d.renderLocked()
		go d.renderLoop()
	}
	return d
}

func (d *fullDashboard) Close() {
	if !d.interactive {
		return
	}
	close(d.stopCh)
	<-d.doneCh
	d.mu.Lock()
	defer d.mu.Unlock()
	fmt.Fprint(os.Stdout, "\x1b[?25h\n")
}

func (d *fullDashboard) renderLoop() {
	ticker := time.NewTicker(dashboardRenderInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			d.mu.Lock()
			d.renderFrameLocked()
			d.mu.Unlock()
		case <-d.stopCh:
			d.mu.Lock()
			d.renderFrameLocked()
			d.mu.Unlock()
			close(d.doneCh)
			return
		}
	}
}

func (d *fullDashboard) updateSeed(phase string, event progressEvent) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if event.Total > 0 && d.seed.Total == 0 {
		d.seed.Total = event.Total
	}
	switch event.Kind {
	case "seed_total":
		// The full suite precomputes the aggregate seed total across phases.
		// Keep that stable here instead of re-inflating it from per-phase totals.
	case "seed_progress":
		d.seedByPhase[phase] = event.Current
		total := 0
		for _, current := range d.seedByPhase {
			total += current
		}
		d.seed.Current = total
		d.seed.Status = "running"
		d.seed.Detail = fmt.Sprintf("%s: %s", phase, event.Detail)
		if phaseBar, ok := d.phases[phase]; ok && (phaseBar.Status == "waiting" || phaseBar.Status == "seeding") {
			phaseBar.Status = "seeding"
			phaseBar.Detail = event.Detail
		}
	case "seed_done":
		d.seedByPhase[phase] = event.Current
		total := 0
		for _, current := range d.seedByPhase {
			total += current
		}
		d.seed.Current = total
		if event.Status == "fail" {
			d.seed.Status = "fail"
		} else if total >= d.seed.Total {
			d.seed.Status = "pass"
		}
	}
	d.scheduleRenderLocked()
}

func (d *fullDashboard) setPhaseRunning(name string, detail string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if phase, ok := d.phases[name]; ok {
		phase.Status = "running"
		phase.Detail = detail
	}
	d.scheduleRenderLocked()
}

// setPhaseDetail says what a phase is waiting on before it runs, leaving
// its status as it is.
func (d *fullDashboard) setPhaseDetail(name string, detail string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if phase, ok := d.phases[name]; ok {
		phase.Detail = detail
	}
	d.scheduleRenderLocked()
}

func (d *fullDashboard) setSeedDetail(status, detail string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if strings.TrimSpace(status) != "" {
		d.seed.Status = status
	}
	if strings.TrimSpace(detail) != "" {
		d.seed.Detail = detail
	}
	d.scheduleRenderLocked()
}

func (d *fullDashboard) updatePhase(name string, event progressEvent) {
	d.mu.Lock()
	defer d.mu.Unlock()

	phase, ok := d.phases[name]
	if !ok {
		return
	}

	switch event.Kind {
	case "phase_total":
		if event.Total > 0 {
			phase.Total = event.Total
		}
		if event.Detail != "" {
			phase.Detail = event.Detail
		}
		phase.Status = "running"
	case "phase_note":
		if event.Detail != "" {
			phase.Detail = event.Detail
		}
	case "phase_progress":
		if event.Total > 0 {
			phase.Total = event.Total
		}
		if event.Current > phase.Current {
			phase.Current = event.Current
		}
		if event.Detail != "" {
			phase.Detail = event.Detail
		}
		phase.Status = "running"
	case "phase_done":
		if event.Total > 0 {
			phase.Total = event.Total
		}
		if event.Current > phase.Current {
			phase.Current = event.Current
		}
		if event.Status != "" {
			phase.Status = event.Status
		}
	case "flow_pending":
		if bar := d.flowBarLocked(name, event.Name); bar != nil && event.Detail != "" {
			bar.Detail = event.Detail
		}
	case "flow_start":
		if bar := d.flowBarLocked(name, event.Name); bar != nil {
			bar.Status = "running"
			bar.Current = 0
			// Clear "queued"; the status column already says RUNNING, and the
			// duration replaces this when the flow lands.
			bar.Detail = event.Detail
		}
	case "flow_done":
		if bar := d.flowBarLocked(name, event.Name); bar != nil {
			bar.Status = event.Status
			if bar.Status == "" {
				bar.Status = "pass"
			}
			bar.Current = bar.Total
			bar.Detail = event.Detail
		}
	}
	d.scheduleRenderLocked()
}

// flowBarLocked returns the sub-bar for a flow under `phase`, creating it on
// first sight so a phase that discovers its flows at runtime still lists them
// in arrival order.
func (d *fullDashboard) flowBarLocked(phase, flow string) *dashboardBar {
	flow = strings.TrimSpace(flow)
	if flow == "" {
		return nil
	}
	bars, ok := d.flows[phase]
	if !ok {
		bars = make(map[string]*dashboardBar)
		d.flows[phase] = bars
	}
	if bar, ok := bars[flow]; ok {
		return bar
	}
	// Each flow is a single unit of work: it is queued, then it runs, then it
	// lands. A one-step total gives an empty/full bar rather than a fake
	// mid-progress fill the child cannot actually report.
	bar := &dashboardBar{Label: "  " + flow, Total: 1, Status: "waiting", Detail: "queued"}
	bars[flow] = bar
	d.flowOrder[phase] = append(d.flowOrder[phase], flow)
	return bar
}

func (d *fullDashboard) markPhaseResult(name, status string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if phase, ok := d.phases[name]; ok {
		phase.Status = status
		if phase.Total > 0 && phase.Current < phase.Total {
			phase.Current = phase.Total
		}
	}
	d.scheduleRenderLocked()
}

func (d *fullDashboard) renderLocked() {
	if !d.interactive {
		return
	}

	d.dirty = true
	d.renderFrameLocked()
}

func (d *fullDashboard) renderFrameLocked() {
	d.painter.paint(d.buildFrameLocked())
	d.dirty = false
}

// framePainter puts dashboard frames on the terminal without flicker. The
// first frame clears the screen once; after that only the rows that changed
// are rewritten in place, each erased to its end so a shorter line leaves no
// tail, and rows a shorter frame no longer uses are blanked. Every paint is a
// single write, and an unchanged frame writes nothing. The cursor is parked on
// the row below the frame, where a trailing newline would have left it.
type framePainter struct {
	out     io.Writer
	last    []string
	painted bool
}

func (p *framePainter) paint(frame string) {
	lines := strings.Split(strings.TrimSuffix(frame, "\n"), "\n")
	var b strings.Builder
	if !p.painted {
		b.WriteString("\x1b[H\x1b[J")
	}
	for row, line := range lines {
		if p.painted && row < len(p.last) && p.last[row] == line {
			continue
		}
		fmt.Fprintf(&b, "\x1b[%d;1H%s\x1b[K", row+1, line)
	}
	for row := len(lines); row < len(p.last); row++ {
		fmt.Fprintf(&b, "\x1b[%d;1H\x1b[K", row+1)
	}
	p.painted = true
	p.last = lines
	if b.Len() == 0 {
		return
	}
	fmt.Fprintf(&b, "\x1b[%d;1H", len(lines)+1)
	_, _ = io.WriteString(p.out, b.String())
}

func (d *fullDashboard) scheduleRenderLocked() {
	if !d.interactive {
		return
	}
	d.dirty = true
}

func (d *fullDashboard) buildFrameLocked() string {
	var b strings.Builder
	layout := d.dashboardLayoutLocked()
	elapsed := time.Since(d.start).Truncate(time.Second)
	title := d.title
	if title == "" {
		title = "weaver e2e full"
	}
	if d.interactive {
		title = ansiWrap(title, ansiBold, ansiCyan)
	}
	elapsedText := fmt.Sprintf("elapsed %s", elapsed)
	if d.interactive {
		elapsedText = ansiWrap(elapsedText, ansiDim, ansiBrightBlk)
	}
	b.WriteString(fmt.Sprintf("%s   %s\n\n", title, elapsedText))
	b.WriteString(renderDashboardBar(d.seed, d.interactive, layout))
	b.WriteString("\n")
	for _, name := range d.order {
		b.WriteString(renderDashboardBar(*d.phases[name], d.interactive, layout))
		b.WriteString("\n")
		for _, flow := range d.flowOrder[name] {
			b.WriteString(renderDashboardBar(*d.flows[name][flow], d.interactive, layout))
			b.WriteString("\n")
		}
	}
	return b.String()
}

func (d *fullDashboard) dashboardLayoutLocked() dashboardLayout {
	labelWidth := dashboardMinLabelWidth
	if width := len(d.seed.Label); width > labelWidth {
		labelWidth = width
	}
	for _, name := range d.order {
		phase := d.phases[name]
		if phase == nil {
			continue
		}
		if width := len(phase.Label); width > labelWidth {
			labelWidth = width
		}
		// Flow sub-bars are indented, so their labels are the widest entries
		// once a fanned-out phase starts; without them every bar shifts right
		// the moment the first flow appears.
		for _, flow := range d.flowOrder[name] {
			if bar := d.flows[name][flow]; bar != nil {
				if width := len(bar.Label); width > labelWidth {
					labelWidth = width
				}
			}
		}
	}
	return dashboardLayout{
		labelWidth:    labelWidth,
		progressWidth: dashboardProgressWidth,
	}
}

func renderDashboardBar(bar dashboardBar, interactive bool, layout dashboardLayout) string {
	width := layout.progressWidth
	if width <= 0 {
		width = dashboardProgressWidth
	}
	labelWidth := layout.labelWidth
	if labelWidth < dashboardMinLabelWidth {
		labelWidth = dashboardMinLabelWidth
	}

	current := bar.Current
	total := bar.Total
	if total > 0 && current > total {
		current = total
	}

	status := bar.Status
	if status == "" {
		status = "waiting"
	}
	displayStatus := statusDisplay(status)

	var progress string
	switch {
	case total <= 0:
		progress = "[" + strings.Repeat(".", width) + "]"
	default:
		filled := width * current / total
		if filled < 0 {
			filled = 0
		}
		if filled > width {
			filled = width
		}
		switch {
		case filled <= 0:
			progress = "[" + strings.Repeat(".", width) + "]"
		case filled >= width:
			progress = "[" + strings.Repeat("=", width) + "]"
		default:
			progress = "[" + strings.Repeat("=", filled-1) + ">" + strings.Repeat(".", width-filled) + "]"
		}
	}

	countText := "--/--"
	if total > 0 {
		countText = fmt.Sprintf("%d/%d", current, total)
	}

	detail := strings.TrimSpace(bar.Detail)
	if detail == "" {
		detail = "-"
	}

	labelText := fmt.Sprintf("%-*s", labelWidth, bar.Label)
	countBlock := fmt.Sprintf("%-10s", countText)
	statusBlock := fmt.Sprintf("%-8s", displayStatus)

	if interactive {
		labelText = ansiWrap(labelText, ansiBold, labelColor(bar.Label))
		progress = ansiWrap(progress, progressColor(current, total, status))
		countBlock = ansiWrap(countBlock, ansiDim, ansiBrightBlk)
		statusBlock = ansiWrap(statusBlock, ansiBold, statusColor(status))
		detail = ansiWrap(detail, ansiDim)
	}

	return fmt.Sprintf("%s %s %s %s %s", labelText, progress, countBlock, statusBlock, detail)
}

func ansiWrap(text string, codes ...string) string {
	if text == "" || len(codes) == 0 {
		return text
	}
	var b strings.Builder
	for _, code := range codes {
		b.WriteString(code)
	}
	b.WriteString(text)
	b.WriteString(ansiReset)
	return b.String()
}

func statusColor(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "pass", "complete":
		return ansiGreen
	case "fail", "failed", "error", "timeout":
		return ansiRed
	case "warning":
		return ansiYellow
	case "running", "seeding":
		return ansiCyan
	case "waiting":
		return ansiBrightBlk
	default:
		return ansiMagenta
	}
}

func progressColor(current, total int, status string) string {
	if total > 0 && current >= total {
		return ansiGreen
	}
	if strings.EqualFold(strings.TrimSpace(status), "pass") || strings.EqualFold(strings.TrimSpace(status), "complete") {
		return ansiGreen
	}
	return ansiBrightBlk
}

func statusDisplay(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "pass", "complete":
		return "PASS"
	case "fail", "failed", "error", "timeout":
		return "FAIL"
	case "warning":
		return "WARN"
	case "running":
		return "RUNNING"
	case "seeding":
		return "SEEDING"
	case "waiting":
		return "WAIT"
	default:
		return strings.ToUpper(strings.TrimSpace(status))
	}
}

func labelColor(label string) string {
	switch strings.ToLower(strings.TrimSpace(label)) {
	case "seeding", "nntp cache":
		return ansiBlue
	case "functional", "functional sqlite", "functional postgres":
		return ansiCyan
	case "nntp chaos":
		return ansiYellow
	case "tcp chaos":
		return ansiMagenta
	case "container restart", "restart", "restart sqlite", "restart postgres":
		return ansiGreen
	default:
		return ansiBold
	}
}

func isInteractiveTerminal() bool {
	info, err := os.Stdout.Stat()
	if err != nil {
		return false
	}
	if info.Mode()&os.ModeCharDevice == 0 {
		return false
	}
	return strings.TrimSpace(strings.ToLower(os.Getenv("TERM"))) != "dumb"
}

func runParallelFullSuite() {
	runParallelFullSuiteWithOptions(fullSuiteOptions{
		logLabel:       "full e2e suite",
		summaryLabel:   "FULL SUITE",
		dashboardTitle: "weaver e2e full",
	})
}

func runFunctionalFullSuite() {
	runParallelFullSuiteWithOptions(fullSuiteOptions{
		logLabel:       "functional e2e suite",
		summaryLabel:   "FUNCTIONAL SUITE",
		dashboardTitle: "weaver e2e functional",
		includePhase:   functionalFullPhase,
	})
}

func runParallelFullSuiteWithOptions(options fullSuiteOptions) {
	if options.logLabel == "" {
		options.logLabel = "full e2e suite"
	}
	if options.summaryLabel == "" {
		options.summaryLabel = "FULL SUITE"
	}
	if options.dashboardTitle == "" {
		options.dashboardTitle = "weaver e2e full"
	}
	log.Printf("starting %s", options.logLabel)

	tempRoot, err := os.MkdirTemp("", "weaver-e2e-full-")
	if err != nil {
		log.Fatalf("create full-suite temp root: %v", err)
	}
	recordFullRunLockTempRoot(tempRoot)

	phases, err := newFullPhaseContextsFor(tempRoot, options.includePhase)
	if err != nil {
		log.Fatalf("prepare full-suite contexts: %v", err)
	}
	if len(phases) == 0 {
		log.Fatalf("prepare full-suite contexts: no phases selected")
	}

	manifestPath := filepath.Join(tempRoot, "full-run.json")
	if err := writeFullRunManifest(manifestPath, tempRoot, phases); err != nil {
		log.Fatalf("write full-run manifest: %v", err)
	}
	if err := cleanupAbandonedFullRuns(); err != nil {
		log.Printf("warning: cleanup abandoned full runs: %v", err)
	}

	// The tracker rig images the flows need are checked before anything
	// else: a missing one that cannot be built ends the run here, before
	// fixtures, seeding or any phase.
	rigImages, err := fullRunRigImages(context.Background(), tempRoot, phases)
	if err != nil {
		log.Fatalf("prepare full suite: %v", err)
	}

	// Fixtures first, before the dashboard takes the terminal: a fetch or a
	// generation is minutes to an hour of plain log lines, and every phase
	// below seeds from the tree it produces.
	ensureFixtureProfiles(fullPhaseFixtureProfiles(phases)...)

	seedableCount, err := countPreseedableFixtures(phases)
	if err != nil {
		log.Fatalf("count seedable fixtures: %v", err)
	}

	phaseNames := make([]string, 0, len(phases))
	for _, phase := range phases {
		phaseNames = append(phaseNames, phase.Name)
	}

	dashboard := newFullDashboard(options.dashboardTitle, phaseNames, seedableCount)
	defer dashboard.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()

	// Start both Weaver artifacts before touching NNTP. A corpus cache miss must
	// still rebuild the immutable images, but that work should overlap the
	// optimized native and container builds instead of preceding them.
	go func() {
		if _, err := ensureE2EWeaverBinary(); err != nil {
			log.Printf("warning: background weaver e2e build failed: %v", err)
		}
	}()
	images := prepareFullSuiteImages(phases, rigImages)
	dashboard.setSeedDetail("running", "checking NNTP cache while Weaver builds")

	if err := ensureLocalWeaverNNTPImage(); err != nil {
		log.Fatalf("prepare NNTP fixture image for full suite: %v", err)
	}
	if err := ensureNyuuImageBuilt(); err != nil {
		log.Fatalf("prepare nyuu image for full suite: %v", err)
	}

	if err := prepareFullPreseededRuntimes(ctx, tempRoot, phases, dashboard); err != nil {
		cleanupErrors := releaseFullRunStacks(manifestPath, phases, false)
		printFullSummary(options.summaryLabel, phases, nil, cleanupErrors, tempRoot, nil, true, true)
		log.Fatalf("prepare pre-seeded full-suite runtimes: %v", err)
	}
	if err := writeFullRunManifest(manifestPath, tempRoot, phases); err != nil {
		cleanupErrors := releaseFullRunStacks(manifestPath, phases, false)
		printFullSummary(options.summaryLabel, phases, nil, cleanupErrors, tempRoot, nil, true, true)
		log.Fatalf("update full-suite manifest after pre-seeding: %v", err)
	}

	keepStacks := envBool("E2E_KEEP_STACKS", false)
	var cleanupErrors []error

	seedResults, phaseResults := runFullPipeline(ctx, phases, dashboard, keepStacks, images)
	seedFailed := false
	for _, result := range seedResults {
		if result.Err != nil {
			seedFailed = true
		}
	}
	if ctx.Err() != nil {
		seedFailed = true
	}
	if seedFailed {
		dashboard.mu.Lock()
		dashboard.seed.Status = "fail"
		dashboard.renderLocked()
		dashboard.mu.Unlock()
		cleanupErrors = releaseFullRunStacks(manifestPath, phases, keepStacks)
		printFullSummary(options.summaryLabel, phases, nil, cleanupErrors, tempRoot, seedResults, true, true)
		os.Exit(1)
	}

	failed := false
	for _, result := range phaseResults {
		if result.Err != nil {
			failed = true
		}
	}
	if ctx.Err() != nil {
		failed = true
	}

	cleanupErrors = releaseFullRunStacks(manifestPath, phases, keepStacks)
	printFullSummary(options.summaryLabel, phases, phaseResults, cleanupErrors, tempRoot, seedResults, false, true)
	if failed {
		os.Exit(1)
	}
}

func newFullPhaseContexts(tempRoot string) ([]*fullPhaseContext, error) {
	return newFullPhaseContextsFor(tempRoot, nil)
}

// phaseSlugFilter narrows a run to named phase slugs, comma-separated, via
// E2E_FULL_PHASE_SLUGS. Iterating on one phase otherwise means running every
// phase of its profile in parallel and reading the one you care about out of
// the noise.
func phaseSlugFilter() map[string]bool {
	raw := strings.TrimSpace(os.Getenv("E2E_FULL_PHASE_SLUGS"))
	if raw == "" {
		return nil
	}
	wanted := map[string]bool{}
	for _, slug := range strings.Split(raw, ",") {
		if slug = strings.TrimSpace(slug); slug != "" {
			wanted[slug] = true
		}
	}
	if len(wanted) == 0 {
		return nil
	}
	return wanted
}

func newFullPhaseContextsFor(tempRoot string, includePhase func(fullPhaseDefinition) bool) ([]*fullPhaseContext, error) {
	runID := time.Now().Format("20060102-150405")

	contexts := make([]*fullPhaseContext, 0, len(fullPhaseDefinitions))
	for _, def := range fullPhaseDefinitions {
		if wanted := phaseSlugFilter(); wanted != nil && !wanted[def.slug] {
			continue
		}
		if includePhase != nil && !includePhase(def) {
			continue
		}
		rootDir := filepath.Join(tempRoot, def.slug)
		fixturesDir := filepath.Join(rootDir, "fixtures")
		runDir := filepath.Join(rootDir, "run")
		if err := os.MkdirAll(fixturesDir, 0o755); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			return nil, err
		}

		contexts = append(contexts, &fullPhaseContext{
			Name:             def.name,
			Command:          def.command,
			SeedProfile:      def.seedProfile,
			Slug:             def.slug,
			Args:             def.args,
			SkipSeed:         def.skipSeed,
			Datastore:        string(def.datastore),
			Project:          sanitizeProjectName(fmt.Sprintf("e2e-%s-%s", runID, def.slug)),
			RootDir:          rootDir,
			FixturesDir:      fixturesDir,
			RunDir:           runDir,
			RuntimePortsFile: filepath.Join(rootDir, "runtime-ports.json"),
			LogTail:          &lineTail{limit: 120},
			ExtraEnv:         def.extraEnv,
		})
	}
	states, err := allocateRuntimePortStates(len(contexts))
	if err != nil {
		return nil, err
	}
	for i, phase := range contexts {
		phase.RuntimePorts = states[i]
		if err := saveRuntimePortState(phase.RuntimePortsFile, states[i]); err != nil {
			return nil, fmt.Errorf("write %s runtime ports: %w", phase.Name, err)
		}
	}

	return contexts, nil
}

// countPreseedableFixtures counts the corpus once per profile. A full run may
// exercise that profile in several storage modes, but the pre-seeded NNTP
// article store is shared by all of them.
func countPreseedableFixtures(phases []*fullPhaseContext) (int, error) {
	profiles := make(map[string]struct{})
	for _, phase := range phases {
		if phase == nil || phase.SkipSeed || strings.TrimSpace(phase.SeedProfile) == "" {
			continue
		}
		profiles[phase.SeedProfile] = struct{}{}
	}

	total := 0
	for profile := range profiles {
		total += len(fixtureSlugsForSeedProfile(profile))
	}
	return total, nil
}

// prepareFullPreseededRuntimes turns each selected fixture profile into one
// immutable NNTP runtime before phases are started. On a cache hit we only copy
// the already-generated NZBs once; no phase posts articles.
func prepareFullPreseededRuntimes(
	ctx context.Context,
	tempRoot string,
	phases []*fullPhaseContext,
	dashboard *fullDashboard,
) error {
	if !nntpSeedImageCacheEnabled() {
		return nil
	}

	byProfile := make(map[string][]*fullPhaseContext)
	for _, phase := range phases {
		if phase == nil || phase.SkipSeed || strings.TrimSpace(phase.SeedProfile) == "" {
			continue
		}
		byProfile[phase.SeedProfile] = append(byProfile[phase.SeedProfile], phase)
	}

	profiles := make([]string, 0, len(byProfile))
	for profile := range byProfile {
		profiles = append(profiles, profile)
	}
	for _, profile := range uniqueSorted(profiles) {
		profilePhases := byProfile[profile]
		slugs := fixtureSlugsForSeedProfile(profile)
		set, err := nntpSeedImageSetForProfile(profile, slugs)
		if err != nil {
			return fmt.Errorf("prepare cache image identity for %s: %w", profile, err)
		}
		fixturesRoot := filepath.Join(tempRoot, "preseeded", profile, "fixtures")
		if set.ready() {
			if err := restoreSeededNZBBundle(set.Primary, fixturesRoot); err != nil {
				return fmt.Errorf("restore pre-seeded NZBs for %s: %w", profile, err)
			}
			// Pin only images that exist. The identity is a fingerprint over the
			// corpus files, and anything that rewrites one of them between here
			// and phase launch would otherwise make the phase recompute a
			// different name, find no such image, and quietly fall back to the
			// base store — serving articles that do not match the NZBs it is
			// about to run. Recording before this point would pin a name that
			// was never built, which is a promise nothing can keep.
			recordPreseededImageSet(profile, set)
			dashboard.updateSeed("pre-seeded "+profile, progressEvent{
				Kind:    "seed_done",
				Current: len(slugs),
				Total:   len(slugs),
				Status:  "pass",
				Detail:  "pre-seeded runtime ready",
			})
		} else {
			bootstrap, err := newFullPreseedBootstrap(tempRoot, profile, profilePhases[0], fixturesRoot)
			if err != nil {
				return err
			}

			seedResult := runSelfWithEnv(ctx, bootstrap, "seed-all", func(event progressEvent) {
				dashboard.updateSeed("pre-seed "+profile, event)
			})
			if seedResult.Err != nil {
				_ = cleanupFullPhaseContext(bootstrap)
				return fmt.Errorf("seed pre-seeded runtime for %s: %w", profile, seedResult.Err)
			}
			dashboard.setSeedDetail("running", "pre-seed "+profile+": baking NNTP images")
			if err := captureSeedImageCache(ctx, set, slugs, nntpSeedCacheCaptureConfig{
				Project:          bootstrap.Project,
				FixturesDir:      fixturesRoot,
				StageRoot:        tempRoot,
				LockRoot:         os.TempDir(),
				OwnerPID:         os.Getpid(),
				CommitContainers: true,
				Progress: func(_ int, _ int, detail string) {
					dashboard.setSeedDetail("running", "pre-seed "+profile+": "+detail)
				},
			}); err != nil {
				_ = cleanupFullPhaseContext(bootstrap)
				dashboard.setSeedDetail("fail", "pre-seed "+profile+": "+err.Error())
				return fmt.Errorf("capture NNTP images for %s: %w", profile, err)
			}
			// Captured: now the pin names something that exists.
			recordPreseededImageSet(profile, set)
			if err := cleanupFullPhaseContext(bootstrap); err != nil {
				return fmt.Errorf("clean up pre-seed runtime for %s: %w", profile, err)
			}
			dashboard.setSeedDetail("", "pre-seed "+profile+": ready")
		}

		for _, phase := range profilePhases {
			phase.FixturesDir = fixturesRoot
			phase.SkipSeed = true
		}
	}
	return nil
}

func newFullPreseedBootstrap(tempRoot, profile string, source *fullPhaseContext, fixturesRoot string) (*fullPhaseContext, error) {
	if source == nil {
		return nil, fmt.Errorf("prepare pre-seed bootstrap for %s: no source phase", profile)
	}
	rootDir := filepath.Join(tempRoot, "preseeded", profile)
	runDir := filepath.Join(rootDir, "run")
	if err := os.MkdirAll(fixturesRoot, 0o755); err != nil {
		return nil, fmt.Errorf("create pre-seed fixtures directory for %s: %w", profile, err)
	}
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return nil, fmt.Errorf("create pre-seed run directory for %s: %w", profile, err)
	}

	bootstrap := &fullPhaseContext{
		Name:             "Pre-seed " + profile,
		SeedProfile:      profile,
		Slug:             "preseed-" + profile,
		Datastore:        source.Datastore,
		Project:          sanitizeProjectName(source.Project + "-preseed"),
		RootDir:          rootDir,
		FixturesDir:      fixturesRoot,
		RunDir:           runDir,
		RuntimePortsFile: filepath.Join(rootDir, "runtime-ports.json"),
		RuntimePorts:     source.RuntimePorts,
		LogTail:          &lineTail{limit: 120},
		ExtraEnv:         source.ExtraEnv,
		SeedBootstrap:    true,
	}
	if err := saveRuntimePortState(bootstrap.RuntimePortsFile, bootstrap.RuntimePorts); err != nil {
		return nil, fmt.Errorf("write pre-seed runtime ports for %s: %w", profile, err)
	}
	return bootstrap, nil
}

const (
	// defaultFullPhaseJobs is how many suites of a full run execute at once,
	// the Product Behavior Gate included: the gate holds a slot of its own and
	// the other phases share the rest, so the default runs the gate beside
	// three other suites.
	defaultFullPhaseJobs = 4
	// Playwright flows have their own concurrency within the gate's suite
	// slot, unless the operator explicitly sets a width.
	fullRunReleaseGateJobs = 10
)

// fullPhaseJobs is how many suites of a full run execute at once, set with
// E2E_FULL_PHASE_JOBS. The count includes the Product Behavior Gate's own
// slot, so the phases other than the gate share one slot fewer than this.
func fullPhaseJobs(phaseCount int) int {
	requested := envInt("E2E_FULL_PHASE_JOBS", defaultFullPhaseJobs)
	if requested > phaseCount {
		requested = phaseCount
	}
	if requested < 1 {
		requested = 1
	}
	return requested
}

// fullPhaseSlots paces a full run's phases. The Product Behavior Gate runs its
// own concurrent release flows, so it holds a dedicated slot and never waits
// behind the other suites; every other phase, the torrent flows with rows of
// their own included, takes one of the general slots, which number one fewer
// than fullPhaseJobs and never fewer than one.
type fullPhaseSlots struct {
	general chan struct{}
	gate    chan struct{}
}

func newFullPhaseSlots(phaseCount int) fullPhaseSlots {
	return fullPhaseSlots{
		general: make(chan struct{}, fullGeneralPhaseJobs(phaseCount)),
		gate:    make(chan struct{}, 1),
	}
}

// fullOwnRowFlow reports whether phase is a release gate flow a full run
// gives a row of its own.
func fullOwnRowFlow(phase *fullPhaseContext) bool {
	return phase.Command == "release-gate" && len(phase.Args) == 1 &&
		slices.Contains(fullOwnRowReleaseFlows, phase.Args[0])
}

// fullRunReleaseGateJobsFor is a release gate phase's flow jobs: a flow
// split out of the Product Behavior Gate runs its datastores at once, and
// the gate keeps fullRunReleaseGateJobs less those.
func fullRunReleaseGateJobsFor(phase *fullPhaseContext) int {
	split := 0
	for _, name := range fullOwnRowReleaseFlows {
		runs := 1
		if spec, ok := weaverReleaseFlowSpecFor(name); ok {
			runs = max(1, len(spec.Datastores))
		}
		if len(phase.Args) == 1 && phase.Args[0] == name {
			return runs
		}
		split += runs
	}
	return max(1, fullRunReleaseGateJobs-split)
}

// fullGeneralPhaseJobs is how many phases other than the Product Behavior
// Gate execute at once: the suite count less the gate's own slot, never below
// one.
func fullGeneralPhaseJobs(phaseCount int) int {
	general := fullPhaseJobs(phaseCount) - 1
	if general < 1 {
		general = 1
	}
	return general
}

// slotFor is the slot channel a phase waits on before it starts.
func (s fullPhaseSlots) slotFor(phase *fullPhaseContext) chan struct{} {
	if phase.Command == "release-gate" && !fullOwnRowFlow(phase) {
		return s.gate
	}
	return s.general
}

// queues splits phases by the slot pool each waits on, keeping their order
// within each pool: the order the pool admits them in.
func (s fullPhaseSlots) queues(phases []*fullPhaseContext) map[chan struct{}][]*fullPhaseContext {
	queues := make(map[chan struct{}][]*fullPhaseContext, 2)
	for _, phase := range phases {
		slot := s.slotFor(phase)
		queues[slot] = append(queues[slot], phase)
	}
	return queues
}

func runFullPipeline(
	ctx context.Context,
	phases []*fullPhaseContext,
	dashboard *fullDashboard,
	keepStacks bool,
	images *fullRunImages,
) ([]childRunResult, []childRunResult) {
	seedResults := make(chan childRunResult, len(phases))
	phaseResults := make(chan childRunResult, len(phases))

	// Every phase brings up its own stack and drives it hard, so phases share
	// a fixed number of slots instead of all starting together. A phase holds
	// its slot from seeding through its own cleanup. Each pool of slots hands
	// them out in the order `phases` lists, which is the order of
	// fullPhaseDefinitions: a free slot goes to the earliest phase still
	// waiting for that pool, never to whichever goroutine wins a race.
	slots := newFullPhaseSlots(len(phases))

	var wg sync.WaitGroup
	for slot, queue := range slots.queues(phases) {
		wg.Add(1)
		go func(slot chan struct{}, queue []*fullPhaseContext) {
			defer wg.Done()
			for i, phase := range queue {
				select {
				case slot <- struct{}{}:
				case <-ctx.Done():
					canceledErr := fmt.Errorf("canceled before the phase started: %w", ctx.Err())
					for _, waiting := range queue[i:] {
						phaseResults <- recordPhaseSetupFailure(waiting, waiting.Command, time.Now(), canceledErr)
						dashboard.markPhaseResult(waiting.Name, "fail")
					}
					return
				}
				wg.Add(1)
				go func(phase *fullPhaseContext) {
					defer wg.Done()
					defer func() { <-slot }()
					runFullPhase(ctx, phase, dashboard, keepStacks, images, seedResults, phaseResults)
				}(phase)
			}
		}(slot, queue)
	}

	wg.Wait()
	close(seedResults)
	close(phaseResults)

	var seedOut []childRunResult
	for result := range seedResults {
		seedOut = append(seedOut, result)
	}

	var phaseOut []childRunResult
	for result := range phaseResults {
		phaseOut = append(phaseOut, result)
	}
	return seedOut, phaseOut
}

// runFullPhase runs one phase of a full run inside the slot it holds: its
// seed, its setup, the phase itself and its cleanup.
func runFullPhase(
	ctx context.Context,
	phase *fullPhaseContext,
	dashboard *fullDashboard,
	keepStacks bool,
	images *fullRunImages,
	seedResults, phaseResults chan<- childRunResult,
) {
	defer func() {
		if !keepStacks {
			if err := cleanupFullPhaseContext(phase); err != nil {
				phase.LogTail.Add("cleanup error: " + err.Error())
			}
		}
	}()

	if !phase.SkipSeed {
		seedResult := runSelfWithEnv(ctx, phase, "seed-all", func(event progressEvent) {
			dashboard.updateSeed(phase.Name, event)
		})
		seedResults <- seedResult
		if seedResult.Err != nil {
			dashboard.markPhaseResult(phase.Name, "fail")
			return
		}
	}

	setupStarted := time.Now()
	if phase.Command != "filesystem" {
		weaverBin, err := ensureE2EWeaverBinary()
		if err != nil {
			setupErr := fmt.Errorf("prepare e2e weaver binary: %w", err)
			phaseResults <- recordPhaseSetupFailure(phase, phase.Command, setupStarted, setupErr)
			dashboard.markPhaseResult(phase.Name, "fail")
			return
		}
		phase.WeaverBin = weaverBin
	}
	if images != nil {
		// No phase starts its stack while the run's images are still being
		// built, whichever images it uses.
		setupStarted = time.Now()
		dashboard.setPhaseDetail(phase.Name, "waiting for images")
		if err := images.await(phase); err != nil {
			phaseResults <- recordPhaseSetupFailure(phase, phase.Command, setupStarted, err)
			dashboard.markPhaseResult(phase.Name, "fail")
			return
		}
	}

	dashboard.setPhaseRunning(phase.Name, "booting")
	phaseResult := runSelfWithEnv(ctx, phase, phase.Command, func(event progressEvent) {
		dashboard.updatePhase(phase.Name, event)
	})
	phaseResults <- phaseResult
	if phaseResult.Err != nil {
		dashboard.markPhaseResult(phase.Name, "fail")
	} else {
		dashboard.markPhaseResult(phase.Name, "pass")
	}
}

func recordPhaseSetupFailure(
	phase *fullPhaseContext,
	command string,
	startedAt time.Time,
	setupErr error,
) childRunResult {
	duration := time.Since(startedAt).Round(time.Second)
	logLine := setupErr.Error()
	phase.LogTail.Add(logLine)

	logPath := filepath.Join(phase.RootDir, command+".log")
	statusPath := filepath.Join(phase.RootDir, command+".status.json")
	recorder, err := newPhaseRunRecorderAt(statusPath, phase, command, logPath, startedAt)
	if err != nil {
		return childRunResult{
			Phase:    phase.Name,
			Command:  command,
			Duration: duration,
			Err:      errors.Join(setupErr, fmt.Errorf("record phase setup failure: %w", err)),
		}
	}

	recordedErr := setupErr
	if err := os.WriteFile(logPath, []byte(logLine+"\n"), 0o644); err != nil {
		recordedErr = errors.Join(setupErr, fmt.Errorf("write phase setup failure log: %w", err))
	}
	recorder.UpdateLogLine(logLine)
	recorder.Finish("fail", duration, recordedErr)

	return childRunResult{
		Phase:    phase.Name,
		Command:  command,
		Duration: duration,
		Err:      recordedErr,
	}
}

func runSelfWithEnv(ctx context.Context, phase *fullPhaseContext, command string, onEvent func(progressEvent)) childRunResult {
	start := time.Now()

	exe, err := os.Executable()
	if err != nil {
		return childRunResult{Phase: phase.Name, Command: command, Err: fmt.Errorf("resolve current executable: %w", err)}
	}

	logPath := filepath.Join(phase.RootDir, command+".log")
	statusPath := filepath.Join(phase.RootDir, command+".status.json")
	recorder, err := newPhaseRunRecorder(statusPath, phase, command, logPath)
	if err != nil {
		return childRunResult{Phase: phase.Name, Command: command, Err: fmt.Errorf("create %s recorder: %w", command, err)}
	}

	logFile, err := os.Create(logPath)
	if err != nil {
		return childRunResult{Phase: phase.Name, Command: command, Err: fmt.Errorf("create %s log: %w", command, err)}
	}
	defer logFile.Close()

	argv := []string{command}
	if command == phase.Command {
		argv = append(argv, phase.Args...)
	}
	cmd := exec.CommandContext(ctx, exe, argv...)
	configureFullPhaseCommandCancellation(cmd)
	cmd.Dir = e2eDir()
	cmd.Env = mergeChildEnv(os.Environ(), phase.env())
	passFullRunLock(cmd)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return childRunResult{Phase: phase.Name, Command: command, Err: fmt.Errorf("stdout pipe: %w", err)}
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return childRunResult{Phase: phase.Name, Command: command, Err: fmt.Errorf("stderr pipe: %w", err)}
	}
	if err := cmd.Start(); err != nil {
		return childRunResult{Phase: phase.Name, Command: command, Err: fmt.Errorf("start %s: %w", command, err)}
	}
	recorder.SetPID(cmd.Process.Pid)

	var wg sync.WaitGroup
	var logMu sync.Mutex
	wg.Add(2)
	go streamChildOutput(stdout, logFile, &logMu, phase.LogTail, recorder, onEvent, &wg)
	go streamChildOutput(stderr, logFile, &logMu, phase.LogTail, recorder, onEvent, &wg)

	// Drain before reaping, not after. `cmd.Wait` closes the pipes returned by
	// StdoutPipe/StderrPipe as soon as it sees the child exit, so waiting first
	// races the readers and silently drops whatever the child wrote last — the
	// exact opposite of what a diagnostic log is for. That window swallowed a
	// phase's closing `phase_done` event and its direct-store counter line,
	// which read as "the code never ran" rather than "the output was lost".
	// The scanners end on EOF once the child exits, so this cannot hang on a
	// process that has already terminated.
	wg.Wait()
	waitErr := cmd.Wait()
	status := "pass"
	if waitErr != nil {
		status = "fail"
		if errors.Is(ctx.Err(), context.Canceled) {
			status = "canceled"
		}
	}
	recorder.Finish(status, time.Since(start).Round(time.Second), waitErr)

	return childRunResult{
		Phase:    phase.Name,
		Command:  command,
		Duration: time.Since(start).Round(time.Second),
		Err:      waitErr,
	}
}

// fullPhaseCancelGrace bounds how long a canceled phase may spend tearing
// itself down before it is killed. The release gate needs the longest: every
// running flow gets its own finalizer, each bounded at one minute.
const fullPhaseCancelGrace = 3 * time.Minute

// configureFullPhaseCommandCancellation interrupts a canceled phase instead of
// killing it. A killed release gate never runs its flow finalizers, so every
// flow stack it had up outlived the run.
func configureFullPhaseCommandCancellation(cmd *exec.Cmd) {
	cmd.Cancel = func() error {
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			if errors.Is(err, os.ErrProcessDone) {
				return err
			}
			return cmd.Process.Kill()
		}
		return nil
	}
	cmd.WaitDelay = fullPhaseCancelGrace
}

func streamChildOutput(reader io.Reader, logFile *os.File, logMu *sync.Mutex, tail *lineTail, recorder *phaseRunRecorder, onEvent func(progressEvent), wg *sync.WaitGroup) {
	defer wg.Done()
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if logFile != nil {
			logMu.Lock()
			_, _ = fmt.Fprintln(logFile, line)
			logMu.Unlock()
		}
		if event, ok := parseProgressEventLine(line); ok {
			if recorder != nil {
				recorder.UpdateEvent(event)
			}
			if onEvent != nil {
				onEvent(event)
			}
			continue
		}
		tail.Add(line)
		if recorder != nil {
			recorder.UpdateLogLine(line)
		}
	}
}

const defaultFullSeedJobs = "2"

func fullSeedJobsOverride() (string, bool) {
	if strings.TrimSpace(os.Getenv("E2E_SEED_JOBS")) != "" {
		return "", false
	}
	return defaultFullSeedJobs, true
}

func (p *fullPhaseContext) env() map[string]string {
	datastore := normalizedWeaverDatastoreForPhase(p.Datastore)
	env := map[string]string{
		"E2E_DIR":                e2eDir(),
		"E2E_PROJECT":            p.Project,
		"E2E_SEED_PROFILE":       p.SeedProfile,
		"E2E_WEAVER_DATASTORE":   datastore,
		"FIXTURES_DIR":           p.FixturesDir,
		"E2E_RUN_DIR":            p.RunDir,
		"E2E_RUNTIME_PORTS_FILE": p.RuntimePortsFile,
		"E2E_EVENT_STREAM":       "1",
		nntpSeedImageCaptureEnv:  "0",
	}
	if datastore == string(weaverDatastorePostgres) {
		applyWeaverPostgresPhaseEnv(env)
	}
	if validateRuntimePortState(p.RuntimePorts) == nil {
		for key, value := range runtimePortEnvValues(p.RuntimePorts) {
			env[key] = value
		}
	}
	if strings.TrimSpace(p.WeaverBin) != "" {
		env["WEAVER_BIN"] = p.WeaverBin
	}
	if seedJobs, ok := fullSeedJobsOverride(); ok {
		env["E2E_SEED_JOBS"] = seedJobs
	}
	// Two different things live behind this flag, and the seeding bootstrap
	// wants one of them but not the other: the preseeded-nntp compose overlay,
	// yes; the image pin, never.
	if nntpSeedImageCacheEnabled() && strings.TrimSpace(p.SeedProfile) != "" {
		if p.SeedBootstrap {
			// Seeding runs against the base article store — baking the corpus
			// into an image is the thing it is here to do — but it still needs
			// the overlay, whose `volumes: !override` drops the /data named
			// volume so articles land in the container layer. Without that the
			// capture commit has nothing to commit: `commitSeedImageCacheFromContainers`
			// sees a /data mount and refuses rather than bake an empty store.
			// So the overlay flag is shared; the pin below is not.
			env[nntpSeedImageActiveEnv] = "1"
		} else if set, ok := preseededImageSet(p.SeedProfile); ok {
			// Captured this run: the phase must use exactly that store. A miss
			// here means the image vanished or its identity moved underneath
			// us, and running anyway would serve the wrong articles to every
			// scenario — which looks like a product regression rather than the
			// harness fault it is.
			if !set.ready() {
				log.Fatalf(
					"pre-seeded NNTP images for profile %q are gone at phase launch (%s / %s); "+
						"refusing to fall back to the base store, which does not carry this run's corpus",
					p.SeedProfile, set.Primary, set.Backup)
			}
			set.applyToPhaseEnv(env, true)
		} else if set, err := nntpSeedImageSetForProfile(p.SeedProfile, fixtureSlugsForSeedProfile(p.SeedProfile)); err == nil {
			set.applyToPhaseEnv(env, set.ready())
		}
	}
	if p.Command == "container-restart" {
		env["E2E_WEAVER_ENCRYPTION_KEY"] = ""
	}
	if p.Command == "release-gate" {
		env["E2E_WEAVER_RELEASE_GATE_ROOT"] = filepath.Join(p.RunDir, "release-gate")
		if strings.TrimSpace(os.Getenv("E2E_WEAVER_RELEASE_GATE_JOBS")) == "" {
			env["E2E_WEAVER_RELEASE_GATE_JOBS"] = strconv.Itoa(fullRunReleaseGateJobsFor(p))
		}
	}
	if p.Command == "posting" {
		env[postingGateRootEnv] = filepath.Join(p.RunDir, "posting")
	}
	if p.Command == "restart-all" {
		env["E2E_SEED_RETRIES"] = "5"
	}
	if p.Command == "restart-all" && strings.TrimSpace(os.Getenv("E2E_RESTART_PROFILE")) == "" {
		env["E2E_RESTART_PROFILE"] = "hardened"
	}
	// Last, so a phase's own env wins over the defaults above.
	for key, value := range p.ExtraEnv {
		env[key] = value
	}
	return env
}

func mergeChildEnv(base []string, overrides map[string]string) []string {
	envMap := make(map[string]string, len(base)+len(overrides))
	for _, entry := range base {
		parts := strings.SplitN(entry, "=", 2)
		if len(parts) != 2 {
			continue
		}
		envMap[parts[0]] = parts[1]
	}
	for key, value := range overrides {
		envMap[key] = value
	}
	merged := make([]string, 0, len(envMap))
	for key, value := range envMap {
		merged = append(merged, key+"="+value)
	}
	return merged
}

// releaseFullRunStacks tears the run's stacks down and, once every phase came
// down cleanly, records that in the manifest so a later run's prune leaves the
// retained bundle alone instead of tearing it down again.
func releaseFullRunStacks(manifestPath string, phases []*fullPhaseContext, keepStacks bool) []error {
	errs := cleanupFullPhaseContexts(phases, keepStacks)
	if keepStacks || len(errs) > 0 {
		return errs
	}
	if err := markFullRunStacksReleased(manifestPath); err != nil {
		errs = append(errs, fmt.Errorf("record released stacks: %w", err))
	}
	return errs
}

func markFullRunStacksReleased(manifestPath string) error {
	body, err := os.ReadFile(manifestPath)
	if err != nil {
		return err
	}
	var manifest fullRunManifest
	if err := json.Unmarshal(body, &manifest); err != nil {
		return err
	}
	manifest.StacksReleased = true
	body, err = json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(manifestPath, body, 0o644)
}

func cleanupFullPhaseContexts(phases []*fullPhaseContext, keepStacks bool) []error {
	if keepStacks {
		return nil
	}
	var errs []error
	for _, phase := range phases {
		if err := cleanupFullPhaseContext(phase); err != nil {
			errs = append(errs, fmt.Errorf("%s cleanup: %w", phase.Name, err))
			phase.LogTail.Add("cleanup error: " + err.Error())
		}
	}
	return errs
}

func cleanupFullPhaseContext(phase *fullPhaseContext) error {
	phase.cleanMu.Lock()
	defer phase.cleanMu.Unlock()
	if phase.Cleaned {
		return nil
	}
	if phase.Command == "filesystem" {
		// The fixture owns its containers directly, without a Compose stack.
		// Retry its exact recorded cleanup if the child was interrupted.
		if err := cleanupFilesystemGateAt(phase.RunDir); err != nil {
			return err
		}
		phase.Cleaned = true
		return nil
	}
	var errs []error
	if err := capturePhaseDiagnostics(phase); err != nil {
		errs = append(errs, fmt.Errorf("capture diagnostics: %w", err))
	}
	if err := stopManagedLocalWeaverForPhase(phase); err != nil {
		errs = append(errs, fmt.Errorf("stop managed local weaver: %w", err))
	}
	cmd := containerengine.Command("compose", "-p", phase.Project, "down", "-v", "--remove-orphans")
	cmd.Dir = e2eDir()
	if err := runExternalCommand(cmd, "docker compose down"); err != nil {
		errs = append(errs, err)
	}
	if err := teardownUnfinishedReleaseFlows(phase); err != nil {
		errs = append(errs, err)
	}
	phase.Cleaned = true
	return errors.Join(errs...)
}

// teardownUnfinishedReleaseFlows removes the stacks of release-gate flows that
// never recorded a result. Each flow names its own Compose project, which the
// phase's project does not cover, and a flow only records its result after its
// finalizer ran; a gate that died mid-run leaves those flows at "running".
func teardownUnfinishedReleaseFlows(phase *fullPhaseContext) error {
	projects, errs := unfinishedReleaseFlowProjects(phase.RunDir)
	for _, project := range projects {
		if err := removeExactWeaverReleaseProjectContainers(project); err != nil {
			errs = append(errs, err)
		}
		cmd := containerengine.Command("compose", "-p", project, "down", "-v", "--remove-orphans")
		cmd.Dir = e2eDir()
		if err := runExternalCommand(cmd, "docker compose down "+project); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func unfinishedReleaseFlowProjects(runDir string) ([]string, []error) {
	if strings.TrimSpace(runDir) == "" {
		return nil, nil
	}
	statuses, err := filepath.Glob(filepath.Join(runDir, "release-gate", "*", "*", "status.json"))
	if err != nil {
		return nil, []error{err}
	}
	var projects []string
	var errs []error
	for _, statusPath := range statuses {
		body, err := os.ReadFile(statusPath)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		var status weaverReleasePhaseStatus
		if err := json.Unmarshal(body, &status); err != nil {
			errs = append(errs, fmt.Errorf("decode %s: %w", statusPath, err))
			continue
		}
		if project := strings.TrimSpace(status.Project); status.Status == "running" && project != "" {
			projects = append(projects, project)
		}
	}
	return projects, errs
}

func printFullSummary(
	summaryLabel string,
	phases []*fullPhaseContext,
	phaseResults []childRunResult,
	cleanupErrors []error,
	tempRoot string,
	seedResults []childRunResult,
	seedOnlyFailure bool,
	keepArtifacts bool,
) {
	if summaryLabel == "" {
		summaryLabel = "FULL SUITE"
	}
	fmt.Println()
	fmt.Println(strings.Repeat("=", 70))
	if seedOnlyFailure {
		fmt.Printf("%-14s %-10s %s\n", "STAGE", "RESULT", "DURATION")
		fmt.Println(strings.Repeat("-", 70))
		failed := 0
		for _, result := range seedResults {
			status := "PASS"
			if result.Err != nil {
				status = "FAIL"
				failed++
			}
			fmt.Printf("%-14s %-10s %s\n", result.Phase+" seed", status, result.Duration)
		}
		fmt.Println(strings.Repeat("-", 70))
		fmt.Printf("%s: 0 passed, %d failed during setup\n", summaryLabel, failed)
	} else {
		fmt.Printf("%-14s %-10s %s\n", "PHASE", "RESULT", "DURATION")
		fmt.Println(strings.Repeat("-", 70))
		resultsByName := make(map[string]childRunResult, len(phaseResults))
		for _, result := range phaseResults {
			resultsByName[result.Phase] = result
		}
		failed := 0
		for _, phase := range phases {
			result := resultsByName[phase.Name]
			status := "PASS"
			if result.Err != nil {
				status = "FAIL"
				failed++
			}
			fmt.Printf("%-14s %-10s %s\n", phase.Name, status, result.Duration)
		}
		fmt.Println(strings.Repeat("-", 70))
		fmt.Printf("%s: %d passed, %d failed\n", summaryLabel, len(phases)-failed, failed)
	}

	if len(cleanupErrors) > 0 {
		fmt.Println()
		fmt.Println("Cleanup warnings:")
		for _, err := range cleanupErrors {
			fmt.Printf("  - %v\n", err)
		}
	}

	for _, phase := range phases {
		lines := phase.LogTail.Lines()
		if len(lines) == 0 {
			continue
		}
		if !seedOnlyFailure {
			failed := false
			for _, result := range phaseResults {
				if result.Phase == phase.Name && result.Err != nil {
					failed = true
					break
				}
			}
			if !failed {
				continue
			}
		}
		fmt.Println()
		fmt.Printf("%s log tail:\n", phase.Name)
		start := len(lines) - 12
		if start < 0 {
			start = 0
		}
		for _, line := range lines[start:] {
			fmt.Printf("  %s\n", line)
		}
	}

	if keepArtifacts {
		fmt.Println()
		fmt.Printf("Artifacts kept at %s\n", tempRoot)
	}
}

func newPhaseRunRecorder(path string, phase *fullPhaseContext, command, logPath string) (*phaseRunRecorder, error) {
	return newPhaseRunRecorderAt(path, phase, command, logPath, time.Now())
}

func newPhaseRunRecorderAt(
	path string,
	phase *fullPhaseContext,
	command string,
	logPath string,
	startedAt time.Time,
) (*phaseRunRecorder, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	recorder := &phaseRunRecorder{
		path: path,
		state: phaseRunStatus{
			Phase:            phase.Name,
			Command:          command,
			Datastore:        normalizedWeaverDatastoreForPhase(phase.Datastore),
			Project:          phase.Project,
			RootDir:          phase.RootDir,
			RunDir:           phase.RunDir,
			RuntimePortsFile: phase.RuntimePortsFile,
			LogPath:          logPath,
			StartedAt:        startedAt,
			Status:           "running",
		},
	}
	if err := recorder.flushLocked(); err != nil {
		return nil, err
	}
	return recorder, nil
}

func (r *phaseRunRecorder) SetPID(pid int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state.PID = pid
	_ = r.flushLocked()
}

func (r *phaseRunRecorder) UpdateEvent(event progressEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	eventCopy := event
	r.state.LastEvent = &eventCopy
	r.state.LastEventAt = time.Now()
	_ = r.flushLocked()
}

func (r *phaseRunRecorder) UpdateLogLine(line string) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state.LastLogLine = trimmed
	_ = r.flushLocked()
}

func (r *phaseRunRecorder) Finish(status string, duration time.Duration, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state.Status = status
	r.state.Duration = duration
	r.state.FinishedAt = time.Now()
	if err != nil {
		r.state.Error = err.Error()
	}
	_ = r.flushLocked()
}

func (r *phaseRunRecorder) flushLocked() error {
	body, err := json.MarshalIndent(r.state, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(r.path, body, 0o644)
}

func capturePhaseDiagnostics(phase *fullPhaseContext) error {
	// A later run's prune re-enters cleanup for a bundle whose owner died. Its
	// stack may already be gone, so a second capture would replace the owner's
	// evidence with an empty log.
	if _, err := os.Stat(filepath.Join(phase.RootDir, "docker-compose.log")); err == nil {
		return nil
	}
	var errs []error

	logsCmd := containerengine.Command("compose", "-p", phase.Project, "logs", "--no-color", "--timestamps")
	logsCmd.Dir = e2eDir()
	if output, err := logsCmd.CombinedOutput(); err == nil {
		if writeErr := os.WriteFile(filepath.Join(phase.RootDir, "docker-compose.log"), output, 0o644); writeErr != nil {
			errs = append(errs, writeErr)
		}
	} else {
		errs = append(errs, fmt.Errorf("docker compose logs: %w", err))
	}

	psCmd := containerengine.Command("compose", "-p", phase.Project, "ps", "-a")
	psCmd.Dir = e2eDir()
	if output, err := psCmd.CombinedOutput(); err == nil {
		if writeErr := os.WriteFile(filepath.Join(phase.RootDir, "docker-compose.ps.txt"), output, 0o644); writeErr != nil {
			errs = append(errs, writeErr)
		}
	} else {
		errs = append(errs, fmt.Errorf("docker compose ps: %w", err))
	}

	return errors.Join(errs...)
}

func stopManagedLocalWeaverForPhase(phase *fullPhaseContext) error {
	pidPath := filepath.Join(phase.RunDir, "weaver", "weaver.pid")
	pidData, err := os.ReadFile(pidPath)
	if err == nil {
		if pid, parseErr := strconv.Atoi(strings.TrimSpace(string(pidData))); parseErr == nil && pid > 0 {
			if process, findErr := os.FindProcess(pid); findErr == nil {
				_ = process.Kill()
			}
		}
	}
	_ = os.Remove(pidPath)

	state, err := loadRuntimePortStateFromFile(phase.RuntimePortsFile)
	if err == nil && state.LocalWeaverPort > 0 {
		killWeaverListenersOnPort(strconv.Itoa(state.LocalWeaverPort))
	}
	return nil
}

func loadRuntimePortStateFromFile(path string) (runtimePortState, error) {
	var state runtimePortState
	body, err := os.ReadFile(path)
	if err != nil {
		return state, err
	}
	if err := json.Unmarshal(body, &state); err != nil {
		return state, err
	}
	return state, nil
}

func writeFullRunManifest(path, tempRoot string, phases []*fullPhaseContext) error {
	manifest := fullRunManifest{
		OwnerPID:   os.Getpid(),
		StartedAt:  time.Now(),
		TempRoot:   tempRoot,
		Phases:     make([]fullRunPhaseEntry, 0, len(phases)),
		KeepStacks: envBool("E2E_KEEP_STACKS", false),
	}
	for _, phase := range phases {
		manifest.Phases = append(manifest.Phases, fullRunPhaseEntry{
			Name:             phase.Name,
			Command:          phase.Command,
			Datastore:        normalizedWeaverDatastoreForPhase(phase.Datastore),
			Project:          phase.Project,
			RootDir:          phase.RootDir,
			RunDir:           phase.RunDir,
			RuntimePortsFile: phase.RuntimePortsFile,
		})
	}
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, body, 0o644)
}

func cleanupAbandonedFullRuns() error {
	return pruneFullRunBundles(os.TempDir(), processAlive, cleanupFullPhaseContext)
}

// Retain the newest three bundles, including the run that just wrote its
// manifest. Live owners are protected even when they fall outside that window.
// A dead owner's stacks come down whether or not its bundle is retained.
func pruneFullRunBundles(tempDir string, alive func(int) bool, cleanup func(*fullPhaseContext) error) error {
	matches, err := filepath.Glob(filepath.Join(tempDir, "weaver-e2e-full-*", "full-run.json"))
	if err != nil {
		return err
	}
	var errs []error
	type bundle struct {
		path     string
		manifest fullRunManifest
	}
	var bundles []bundle
	for _, manifestPath := range matches {
		body, err := os.ReadFile(manifestPath)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		var manifest fullRunManifest
		if err := json.Unmarshal(body, &manifest); err != nil {
			errs = append(errs, err)
			continue
		}
		bundles = append(bundles, bundle{path: filepath.Dir(manifestPath), manifest: manifest})
	}
	sort.Slice(bundles, func(i, j int) bool {
		if bundles[i].manifest.StartedAt.Equal(bundles[j].manifest.StartedAt) {
			return bundles[i].path < bundles[j].path
		}
		return bundles[i].manifest.StartedAt.After(bundles[j].manifest.StartedAt)
	})
	for index, candidate := range bundles {
		manifest := candidate.manifest
		if manifest.OwnerPID > 0 && alive(manifest.OwnerPID) {
			continue
		}
		// Retention keeps a bundle's evidence, never its stacks: an owner
		// that died before its own teardown left them running.
		retained := index < 3
		teardown := !manifest.StacksReleased && !(retained && manifest.KeepStacks)
		if retained && !teardown {
			if manifest.StacksReleased && !manifest.KeepStacks {
				if err := dropFullRunDownloads(manifest); err != nil {
					errs = append(errs, err)
				}
			}
			continue
		}
		phases := manifest.Phases
		if !teardown {
			phases = nil
		}
		cleaned := true
		for _, entry := range phases {
			phase := &fullPhaseContext{
				Name:             entry.Name,
				Command:          entry.Command,
				Project:          entry.Project,
				RootDir:          entry.RootDir,
				RunDir:           entry.RunDir,
				RuntimePortsFile: entry.RuntimePortsFile,
			}
			if err := cleanup(phase); err != nil {
				errs = append(errs, fmt.Errorf("%s cleanup: %w", entry.Name, err))
				cleaned = false
			}
		}
		switch {
		case !cleaned:
		case retained:
			if err := markFullRunStacksReleased(filepath.Join(candidate.path, "full-run.json")); err != nil {
				errs = append(errs, err)
			}
			if err := dropFullRunDownloads(manifest); err != nil {
				errs = append(errs, err)
			}
		default:
			if err := os.RemoveAll(candidate.path); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// dropFullRunDownloads removes what Weaver downloaded in each phase of a
// retained bundle whose stacks are gone: its complete and intermediate
// directories, nearly all of a bundle's size. The logs, database, compose
// evidence and Playwright artifacts stay.
func dropFullRunDownloads(manifest fullRunManifest) error {
	var errs []error
	for _, entry := range manifest.Phases {
		if strings.TrimSpace(entry.RunDir) == "" {
			continue
		}
		for _, dir := range []string{"complete", "intermediate"} {
			if err := os.RemoveAll(filepath.Join(entry.RunDir, "weaver", dir)); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	return process.Signal(syscall.Signal(0)) == nil
}
