// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"context"
	"encoding/base64"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ---- the seed-goal stage -------------------------------------------------------
//
// `ptr-rig seedgoals` runs one scenario on a profile once per client under
// test: a running Weaver (its goal on the tracker rule for the rig tracker's
// host) and a real qBittorrent, qbittorrent-client (its global share limit).
// Each run brings the rig up fresh with the seedgoals compose profile
// (qbittorrent-client, qbittorrent-leecher2) and the tracker's 300 s announce-interval config, so both
// clients meet the same tracker state. Neither profile's tracker is up while
// the other's is.
//
//   - ratio: the client downloads from the seeder, the seeder leaves;
//     leecher 1 takes the whole payload from the client alone (client ratio
//     1.0), the client must keep seeding and the tracker must credit about
//     1.0 and list it as a seeder after its next plain announce; leecher 2, a
//     fresh account, then downloads from the client, which must stop at ratio
//     2.0. Should leecher 2 finish with the client still short of the goal,
//     leecher 1 is wiped and downloads again, once.
//   - seedtime: the client downloads, the seeder leaves, and the client must
//     not stop before the goal's minutes have passed since its own
//     completion.
//
// Each run records the client's own figures at the stop, the announces in the
// tracker log and on the wire (a sniffer in the tracker proxy's namespace),
// and what the tracker credits the account, read from its database after the
// final announce.

const (
	scenarioRatio    = "ratio"
	scenarioSeedTime = "seedtime"
	seedGoalRatio    = 2.0

	countingCumulative  = "CUMULATIVE"
	countingConsecutive = "CONSECUTIVE"
)

// seedGoal is the goal under test; zero is "off". Counting is the seed-time
// counting, cumulative (wall clock) unless set.
type seedGoal struct {
	Ratio       float64 `json:"ratio,omitempty"`
	SeedMinutes int     `json:"seed_time_minutes,omitempty"`
	Counting    string  `json:"seed_time_counting,omitempty"`
}

func (g seedGoal) counting() string {
	if g.Counting == "" {
		return countingCumulative
	}
	return g.Counting
}

// sleepCase is a seed-time scenario with a freeze: the client seeds AwakeMinutes
// by its own count, is frozen (the engine pauses its container) for
// FreezeMinutes of wall clock with the tracker hearing nothing, and
// is thawed.
type sleepCase struct {
	Name          string `json:"name"`
	Counting      string `json:"seed_time_counting"`
	GoalMinutes   int    `json:"goal_minutes"`
	AwakeMinutes  int    `json:"awake_minutes_before_freeze"`
	FreezeMinutes int    `json:"freeze_minutes"`
	// WeaverOnly: qBittorrent has no consecutive counting.
	WeaverOnly bool `json:"weaver_only"`
}

// The sleep cases. seedtime-sleep: 2 min awake + 6 frozen + 2 awake crosses
// a 10 min goal by wall clock; the awake time alone (4 min) does not.
// continuous-sleep: the same shape counted consecutively; a gap over 5 min
// breaks the run, so the goal is met only 10 unbroken minutes after the wake.
// continuous-short: a 1 min freeze, under the 5 min limit, does not break the
// run.
var sleepCases = map[string]sleepCase{
	"seedtime-sleep":   {Name: "seedtime-sleep", Counting: countingCumulative, GoalMinutes: 10, AwakeMinutes: 2, FreezeMinutes: 6},
	"continuous-sleep": {Name: "continuous-sleep", Counting: countingConsecutive, GoalMinutes: 10, AwakeMinutes: 2, FreezeMinutes: 6, WeaverOnly: true},
	"continuous-short": {Name: "continuous-short", Counting: countingConsecutive, GoalMinutes: 5, AwakeMinutes: 2, FreezeMinutes: 1, WeaverOnly: true},
}

// continuousBreak is the gap that breaks a consecutive run (ruled for Weaver).
const continuousBreak = 5 * time.Minute

// clientStatus is the client's own view of the torrent at one poll.
type clientStatus struct {
	At             string  `json:"at"`
	State          string  `json:"state"`
	Stated         string  `json:"stated,omitempty"`
	Progress       float64 `json:"progress"`
	Uploaded       int64   `json:"uploaded"`
	Downloaded     int64   `json:"downloaded"`
	Ratio          float64 `json:"ratio"`
	SeedingSeconds int64   `json:"seeding_seconds"`
	// ConsecutiveSeconds is the current unbroken run (Weaver only).
	ConsecutiveSeconds *int64 `json:"consecutive_seeding_seconds,omitempty"`
	CompletedAt        string `json:"completed_at,omitempty"`
	Stopped            bool   `json:"stopped"`
	at                 time.Time
	completed          time.Time
}

// goalClient is the client under test, Weaver or qBittorrent.
type goalClient interface {
	name() string
	// prepare readies the client for a run on a rig just brought up.
	prepare(ctx context.Context) error
	// setGoal applies the goal and reads it back.
	setGoal(ctx context.Context, g seedGoal) (string, bool, error)
	add(ctx context.Context) error
	// policy reads the goal as the added torrent holds it.
	policy(ctx context.Context, g seedGoal) (string, bool, error)
	status(ctx context.Context) (clientStatus, error)
}

// goalAnnounce is one announce of the client under test, without its key.
type goalAnnounce struct {
	At         string `json:"at"`
	Event      string `json:"event"`
	Uploaded   int64  `json:"uploaded"`
	Downloaded int64  `json:"downloaded"`
	Left       int64  `json:"left"`
	PeerPrefix string `json:"peer_id_prefix"`
	Status     int    `json:"status,omitempty"`
	at         time.Time
}

func announceOf(a announceLine, at time.Time) goalAnnounce {
	num := func(s string) int64 {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return -1
		}
		return n
	}
	return goalAnnounce{At: mdt(at), Event: eventName(a.Event), Uploaded: num(a.Uploaded), Downloaded: num(a.Downloaded),
		Left: num(a.Left), PeerPrefix: peerPrefix(a.PeerID), Status: a.Status, at: at}
}

// trackerCredit is what the tracker's database holds for the client's
// account and the torrent.
type trackerCredit struct {
	Source string `json:"source"`
	// Record is a per-torrent row for the account (UNIT3D history, Ocelot
	// xbt_files_users).
	Record bool `json:"record"`
	// TorrentUploaded and TorrentDownloaded are the per-torrent credit where
	// the tracker keeps one (UNIT3D history.uploaded / downloaded, after its
	// factors); nil where only the account is credited (Ocelot).
	TorrentUploaded   *int64 `json:"torrent_credited_uploaded,omitempty"`
	TorrentDownloaded *int64 `json:"torrent_credited_downloaded,omitempty"`
	// Reported is the last uploaded the client announced, as stored.
	Reported     int64 `json:"reported_uploaded"`
	ReportedDown int64 `json:"reported_downloaded"`
	// AccountUploaded and AccountDownloaded are the account's totals.
	AccountUploaded   int64 `json:"account_uploaded"`
	AccountDownloaded int64 `json:"account_downloaded"`
	// Seeder: the tracker lists the client as an active seeder of the torrent.
	Seeder bool `json:"listed_seeder"`
	Active bool `json:"active"`
	// SeedSeconds is the seed time the tracker credits (UNIT3D
	// history.seedtime; Gazelle xbt_files_history.seedtime, in hours, times
	// 3600); InSwarmSeconds is Ocelot's timespent (since the first announce).
	SeedSeconds    int64  `json:"seed_seconds"`
	SeedSource     string `json:"seed_source"`
	InSwarmSeconds *int64 `json:"in_swarm_seconds,omitempty"`
	Row            string `json:"row"`
}

// uploaded is the upload the tracker credits for the torrent: its own
// per-torrent credit, or the account's gain since base.
func (c trackerCredit) uploaded(base trackerCredit) int64 {
	if c.TorrentUploaded != nil {
		return *c.TorrentUploaded
	}
	return c.AccountUploaded - base.AccountUploaded
}

func (c trackerCredit) downloaded(base trackerCredit) int64 {
	if c.TorrentDownloaded != nil {
		return *c.TorrentDownloaded
	}
	return c.AccountDownloaded - base.AccountDownloaded
}

// creditOracle reads a tracker's credit for one rig account.
type creditOracle interface {
	credit(ctx context.Context, role, infoHash string) (trackerCredit, error)
	// finalFlush makes every queued update durable; it reports whether the
	// caller must still wait for the final announce's row (Ocelot) or may
	// read once (UNIT3D-Announce flushes everything when it stops).
	finalFlush(ctx context.Context) (wait bool, err error)
	intervalText() string
}

// seedGoalRun is one client's run: seedgoals-<scenario>.json.
type seedGoalRun struct {
	Client          string        `json:"client"`
	Profile         string        `json:"profile"`
	Scenario        string        `json:"scenario"`
	Started         string        `json:"started"`
	Finished        string        `json:"finished"`
	Passed          bool          `json:"passed"`
	Goal            seedGoal      `json:"goal"`
	GoalAsSet       string        `json:"goal_as_set"`
	TrackerInterval string        `json:"tracker_announce_interval"`
	PayloadBytes    int64         `json:"payload_bytes"`
	Completion      *clientStatus `json:"at_completion,omitempty"`
	AfterLeecher1   *clientStatus `json:"after_leecher1,omitempty"`
	// CreditAfterLeecher1 is read after the client's first plain announce
	// once leecher 1 left.
	CreditAfterLeecher1 *trackerCredit `json:"credit_after_leecher1,omitempty"`
	BeforeStop          *clientStatus  `json:"last_seen_seeding,omitempty"`
	Stop                *clientStatus  `json:"first_seen_stopped,omitempty"`
	Final               *clientStatus  `json:"after_stopped_announce,omitempty"`
	// OvershootBytes is the upload at the stop past goal × downloaded, by
	// the client's own count; SecondsPastGoal the seed-time equivalent,
	// from the client's own completion.
	OvershootBytes   *int64         `json:"overshoot_bytes,omitempty"`
	SecondsPastGoal  *float64       `json:"seconds_past_goal,omitempty"`
	Leecher2Progress *float64       `json:"leecher2_progress_at_stop,omitempty"`
	Leecher2Complete *bool          `json:"leecher2_complete_at_stop,omitempty"`
	TopUp            string         `json:"top_up,omitempty"`
	Baseline         *trackerCredit `json:"tracker_baseline,omitempty"`
	Credit           *trackerCredit `json:"tracker_final,omitempty"`
	CreditedUploaded *int64         `json:"credited_uploaded,omitempty"`
	CreditedRatio    *float64       `json:"credited_ratio_of_payload,omitempty"`
	// CreditShortBytes is the client's final upload figure minus what the
	// tracker credits; SeedGapSeconds the client's seeding seconds minus the
	// tracker's credited seed time.
	CreditShortBytes *int64 `json:"credit_short_of_client_bytes,omitempty"`
	SeedGapSeconds   *int64 `json:"seed_gap_seconds,omitempty"`
	// The sleep cases: the case, the client's figures just before the freeze
	// and at its first changed reading after the thaw, and the freeze's span.
	Sleep        *sleepCase    `json:"sleep,omitempty"`
	BeforeFreeze *clientStatus `json:"before_freeze,omitempty"`
	AfterWake    *clientStatus `json:"after_wake,omitempty"`
	FrozenAt     string        `json:"frozen_at,omitempty"`
	ThawedAt     string        `json:"thawed_at,omitempty"`
	// WakeToStopSeconds is from the thaw to the first stopped reading.
	WakeToStopSeconds *float64 `json:"wake_to_stop_seconds,omitempty"`
	frozen, thawed    time.Time
	LogAnnounces      []goalAnnounce `json:"client_announces_tracker_log"`
	WireAnnounces     []goalAnnounce `json:"client_announces_wire"`
	Checks            []smokeCheck   `json:"checks"`
	Error             string         `json:"error,omitempty"`
}

func (res *seedGoalRun) check(name string, ok bool, format string, args ...any) {
	c := smokeCheck{Name: res.Client + ": " + name, OK: ok, Detail: fmt.Sprintf(format, args...), At: mdt(time.Now())}
	res.Checks = append(res.Checks, c)
	status := "ok  "
	if !ok {
		status = "FAIL"
	}
	logf("%s %s: %s", status, c.Name, c.Detail)
}

// seedGoalsResult is seedgoals-<scenario>.json at the top of -out.
type seedGoalsResult struct {
	Profile  string         `json:"profile"`
	Scenario string         `json:"scenario"`
	Started  string         `json:"started"`
	Finished string         `json:"finished"`
	Passed   bool           `json:"passed"`
	Runs     []*seedGoalRun `json:"runs"`
}

// seedGoals is the stage's entry point.
func (r *rig) seedGoals(out, scenario string, clients []string, seedMinutes int, cfg weaverConfig) error {
	goal := seedGoal{Ratio: seedGoalRatio}
	var sleep *sleepCase
	switch scenario {
	case scenarioRatio:
	case scenarioSeedTime:
		if seedMinutes <= 0 {
			return fmt.Errorf("-seed-minutes must be positive")
		}
		goal = seedGoal{SeedMinutes: seedMinutes}
	default:
		sc, ok := sleepCases[scenario]
		if !ok {
			return fmt.Errorf("-scenario %q: want %s, %s, seedtime-sleep, continuous-sleep or continuous-short", scenario, scenarioRatio, scenarioSeedTime)
		}
		sleep = &sc
		goal = seedGoal{SeedMinutes: sc.GoalMinutes, Counting: sc.Counting}
		for _, name := range clients {
			if sc.WeaverOnly && name != "weaver" {
				return fmt.Errorf("-scenario %s applies to weaver only (%s has no consecutive seed-time counting)", scenario, name)
			}
		}
	}
	oracle, ok := r.tracker.(creditOracle)
	if !ok {
		return fmt.Errorf("profile %s has no tracker credit oracle (seedgoals runs on private-tracker-unit3d and private-tracker-ocelot)", r.spec.name)
	}
	r.useSeedGoalServices()
	all := &seedGoalsResult{Profile: r.spec.name, Scenario: scenario, Started: mdt(time.Now()), Passed: true}
	// Each client's run has its own run dir under the profile's: the
	// containers leave files the rig's user cannot remove, so a second up in
	// the same dir would fail to empty it.
	baseRunDir := r.runDir
	for _, name := range clients {
		r.runDir = filepath.Join(baseRunDir, scenario+"-"+name)
		dir := filepath.Join(out, name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		res := &seedGoalRun{Client: name, Profile: r.spec.name, Scenario: scenario, Started: mdt(time.Now()), Goal: goal, TrackerInterval: oracle.intervalText(), Sleep: sleep}
		err := r.seedGoalRun(dir, name, res, oracle, cfg)
		if err != nil {
			res.Error = err.Error()
			logf("seedgoals %s: %v", name, err)
		}
		res.Finished = mdt(time.Now())
		res.Passed = err == nil
		for _, c := range res.Checks {
			if !c.OK {
				res.Passed = false
			}
		}
		// Weaver is what is under test. Another client's run is there to
		// compare against: it is reported, and does not decide the result.
		if name == "weaver" {
			all.Passed = all.Passed && res.Passed
		} else if !res.Passed {
			logf("seedgoals %s: its run did not pass; reported for comparison only", name)
		}
		all.Runs = append(all.Runs, res)
		if err := writeJSON(filepath.Join(dir, "seedgoals-"+scenario+".json"), res); err != nil {
			logf("seedgoals json: %v", err)
		}
	}
	all.Finished = mdt(time.Now())
	if err := writeJSON(filepath.Join(out, "seedgoals-"+scenario+".json"), all); err != nil {
		return err
	}
	table := comparisonTable(all)
	if err := writeRedacted(filepath.Join(out, "comparison-"+scenario+".txt"), []byte(table)); err != nil {
		return err
	}
	fmt.Fprint(os.Stderr, redactText(table))
	if !all.Passed {
		return fmt.Errorf("seedgoals failed; see %s", filepath.Join(out, "seedgoals-"+scenario+".json"))
	}
	return nil
}

// goalRunner holds one client's run.
type goalRunner struct {
	r      *rig
	c      goalClient
	leg    *weaverLeg
	res    *seedGoalRun
	oracle creditOracle
	out    string
	key    string
	// from is the tracker log's length, and fromCapture the proxy
	// capture's, when the client's run began: its lines come after them.
	from        int
	fromCapture int

	seeder, leecher, leecher2 *qbit
}

// seedGoalRun runs one client: up, the scenario, evidence, down.
func (r *rig) seedGoalRun(out, name string, res *seedGoalRun, oracle creditOracle, cfg weaverConfig) (err error) {
	leg := &weaverLeg{r: r, cfg: cfg, res: &weaverResult{Windows: map[string]weaverWindow{}}, out: out}
	g := &goalRunner{r: r, leg: leg, res: res, oracle: oracle, out: out}
	switch name {
	case "weaver":
		if cfg.base == "" || cfg.container == "" {
			return fmt.Errorf("the weaver run needs the Weaver under test's address and container")
		}
		if err := os.MkdirAll(filepath.Join(out, "weaver"), 0o755); err != nil {
			return err
		}
		transcript, terr := os.Create(filepath.Join(out, "weaver", "graphql.jsonl"))
		if terr != nil {
			return terr
		}
		defer transcript.Close()
		leg.w = &weaverAPI{base: strings.TrimRight(cfg.base, "/"), key: strings.TrimSpace(cfg.key), log: redactingWriter{transcript}}
		g.c = &weaverGoalClient{leg: leg}
	case "qbittorrent":
		// Its WebUI address is read once the rig is up (bind).
		g.c = &qbitGoalClient{r: r, q: newQbit("")}
	default:
		return fmt.Errorf("unknown client %q (weaver, qbittorrent)", name)
	}
	defer func() {
		if name == "weaver" {
			leg.collect()
		} else {
			dir := mkdir(out, "capture")
			matches, _ := filepath.Glob(filepath.Join(r.runDir, "capture", "sniff-*.jsonl"))
			for _, path := range matches {
				_ = copyRedacted(path, filepath.Join(dir, filepath.Base(path)))
			}
			for _, extra := range leg.extra {
				raw, _ := r.containerLogs(r.ctx, extra)
				_ = writeRedacted(filepath.Join(dir, strings.TrimPrefix(extra, r.project+"-")+".log"), raw)
			}
		}
		if evErr := r.collectEvidence(out, nil); evErr != nil {
			logf("evidence: %v", evErr)
		}
		leg.removeSidecars()
		err = r.teardown(err)
	}()
	return g.run()
}

// useSeedGoalServices adds the seed-goal stage's profile, clients and
// tracker settings to the run.
func (r *rig) useSeedGoalServices() {
	r.extraProfiles = []string{"seedgoals"}
	r.extraRoles = []string{"leecher2"}
	r.extraClients = []rigClient{{"client"}, {"leecher2"}}
	r.extraServices = []string{rigClient{"client"}.service(), rigClient{"leecher2"}.service()}
	switch r.spec.name {
	case "private-tracker-unit3d":
		r.extraEnv = []string{"PTR_UNIT3D_ANNOUNCE_ENV=" + filepath.Join(r.repo, "services", "ptr-unit3d", ".env.seedgoals")}
	case "private-tracker-ocelot":
		r.extraEnv = []string{"PTR_OCELOT_CONF=" + filepath.Join(r.repo, "services", "ptr-ocelot", "ocelot-seedgoals.conf")}
	}
}

func (g *goalRunner) run() error {
	r, res := g.r, g.res
	if err := r.up(); err != nil {
		return err
	}
	if err := g.leg.network(); err != nil {
		return err
	}
	s := r.state
	g.key = s.Keys["client"]
	res.PayloadBytes = s.Size
	for _, c := range []struct {
		role string
		q    **qbit
	}{{"seeder", &g.seeder}, {"leecher", &g.leecher}, {"leecher2", &g.leecher2}} {
		q, err := r.webUI(r.ctx, c.role)
		if err != nil {
			return err
		}
		*c.q = q
	}
	if q, ok := g.c.(*qbitGoalClient); ok {
		if err := q.bind(r.ctx); err != nil {
			return err
		}
	}
	for _, q := range []*qbit{g.seeder, g.leecher, g.leecher2} {
		if err := r.within(q.login); err != nil {
			return fmt.Errorf("qBittorrent login %s: %w", q.base, err)
		}
	}
	if err := r.within(g.c.prepare); err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error {
		base, err := g.oracle.credit(ctx, "client", s.InfoHash)
		res.Baseline = &base
		return err
	}); err != nil {
		return fmt.Errorf("tracker baseline: %w", err)
	}
	proxyFile := filepath.Join(r.runDir, "capture", "sniff-proxy-sg.jsonl")
	if err := g.leg.startSniffer(r.sidecar("capture-proxy-sg"), "container:"+g.leg.res.Network.ProxyContainer, proxyFile, "-http-ports", fmt.Sprint(g.leg.res.Network.ProxyPort)); err != nil {
		return err
	}

	// The goal, then the client downloads from the seeder.
	if err := r.within(func(ctx context.Context) error {
		text, ok, err := g.c.setGoal(ctx, res.Goal)
		if err != nil {
			return err
		}
		res.GoalAsSet = text
		res.check("goal set on the client", ok, "%s", text)
		return nil
	}); err != nil {
		return err
	}
	var err error
	if g.from, err = r.announceMark(); err != nil {
		return err
	}
	if g.fromCapture, err = captureMark(proxyFile); err != nil {
		return err
	}
	if err := r.within(g.c.add); err != nil {
		return err
	}
	var done clientStatus
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, g.c.name()+" seeding the torrent", time.Second, func() (bool, error) {
			st, err := g.c.status(ctx)
			if err != nil {
				return false, err
			}
			done = st
			// qBittorrent shows progress 1 a moment before its downloaded
			// counter catches up: wait for both.
			return (st.Progress >= 1 && st.Downloaded >= g.r.state.Size) || st.Stopped,
				fmt.Errorf("state %s progress %.3f downloaded %d", st.State, st.Progress, st.Downloaded)
		})
	}); err != nil {
		return err
	}
	res.Completion = &done
	if done.Stopped {
		return fmt.Errorf("%s stopped before it seeded: state %s %s, progress %.3f", g.c.name(), done.State, done.Stated, done.Progress)
	}
	if err := r.within(func(ctx context.Context) error {
		text, ok, err := g.c.policy(ctx, res.Goal)
		if err != nil {
			return err
		}
		res.check("the torrent holds the goal", ok, "%s", text)
		return nil
	}); err != nil {
		return err
	}
	started, _, err := r.waitAnnounceFrom(g.from, func(a announceLine) bool {
		return a.Key == g.key && a.Event == "started"
	})
	if err != nil {
		return fmt.Errorf("client's started announce: %w", err)
	}
	completed, err := r.waitAnnounce(func(a announceLine) bool {
		return a.Key == g.key && a.PeerID == started.PeerID && a.Event == "completed" && !a.Time.Before(started.Time)
	})
	if err != nil {
		return fmt.Errorf("client's completed announce: %w", err)
	}
	res.check("downloaded from the seeder, completed announced", done.Progress >= 1 && done.Downloaded >= s.Size,
		"downloaded %d of %d bytes; completed announce at %s (left %s)", done.Downloaded, s.Size, mdt(completed.Time), completed.Left)

	// The seeder leaves.
	stopAt, err := r.announceMark()
	if err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error { return g.seeder.stop(ctx, s.InfoHash) }); err != nil {
		return err
	}
	if _, _, err := r.waitAnnounceFrom(stopAt, func(a announceLine) bool {
		return a.Key == s.Keys["seeder"] && a.Event == "stopped"
	}); err != nil {
		return fmt.Errorf("seeder's stopped announce: %w", err)
	}

	var stopped announceLine
	switch res.Scenario {
	case scenarioRatio:
		stopped, err = g.ratio()
	default:
		if res.Sleep != nil {
			stopped, err = g.sleepRun()
		} else {
			stopped, err = g.seedTime()
		}
	}
	if err != nil {
		return err
	}
	return g.finish(stopped, proxyFile)
}

// ratio runs leecher 1, the check at ratio 1.0, and leecher 2 to the stop.
func (g *goalRunner) ratio() (announceLine, error) {
	r, res, s := g.r, g.res, g.r.state
	goal := res.Goal.Ratio
	l1Mark, err := r.announceMark()
	if err != nil {
		return announceLine{}, err
	}
	if _, err := g.leech(g.leecher, "leecher", "leecher 1", s.Torrents["leecher"], filepath.Join(r.runDir, "leecher", "downloads", s.Payload)); err != nil {
		return announceLine{}, err
	}
	_, l1StoppedAt, err := g.leaveSwarm(g.leecher, "leecher", "leecher 1")
	if err != nil {
		return announceLine{}, err
	}
	// A client's own count trails the transfer (qBittorrent's by up to its
	// statistics tick): the read waits for it to hold what leecher 1 took,
	// for the client to have stopped, or for the client's announces to have
	// reported it all (uploadAnnounced), after which a count still short
	// stays short. The check below fails the last two.
	var st clientStatus
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, g.c.name()+" counts what leecher 1 took", time.Second, func() (bool, error) {
			// The log before the client's count: the count is then read
			// after the announces that settle it.
			lines, err := r.tracker.announces(ctx)
			if err != nil {
				return false, err
			}
			announced := uploadAnnounced(lines, l1Mark, g.key, s.Keys["leecher"], s.Size)
			if st, err = g.c.status(ctx); err != nil {
				return false, err
			}
			return st.Stopped || st.Uploaded >= s.Size || announced, fmt.Errorf("uploaded %d of %d", st.Uploaded, s.Size)
		})
	}); err != nil {
		return announceLine{}, err
	}
	res.AfterLeecher1 = &st
	res.check("still seeding at ratio 1.0, after leecher 1 left", !st.Stopped && st.Uploaded >= s.Size,
		"state %s, uploaded %d, downloaded %d, client ratio %.4f", st.State, st.Uploaded, st.Downloaded, st.Ratio)

	// The client's next plain announce tells the tracker what leecher 1 took.
	// After leecher 1's stopped line in the log, one in the same
	// millisecond included.
	plain, _, err := r.waitAnnounceFrom(l1StoppedAt+1, func(a announceLine) bool {
		return a.Key == g.key && a.Event == "" && a.Left == "0"
	})
	if err != nil {
		return announceLine{}, fmt.Errorf("client's plain announce after leecher 1: %w", err)
	}
	plainUp, _ := strconv.ParseInt(plain.Uploaded, 10, 64)
	credit, err := g.waitCredit("the plain announce after leecher 1", func(c trackerCredit) bool { return c.Record && c.Reported == plainUp })
	if err != nil {
		return announceLine{}, err
	}
	res.CreditAfterLeecher1 = &credit
	credited := credit.uploaded(*res.Baseline)
	ratio1 := float64(credited) / float64(s.Size)
	res.check("tracker after leecher 1: credited ratio about 1.0, listed as a seeder", math.Abs(ratio1-1) <= 0.05 && credit.Seeder,
		"plain announce at %s with uploaded %d left %s; tracker credits %d uploaded (%.4f of the payload), listed seeder %t, active %t (%s)",
		mdt(plain.Time), plainUp, plain.Left, credited, ratio1, credit.Seeder, credit.Active, credit.Source)

	// Leecher 2, a fresh account, downloads from the client until it stops.
	mark, err := r.announceMark()
	if err != nil {
		return announceLine{}, err
	}
	if err := r.within(func(ctx context.Context) error { return g.leecher2.addTorrent(ctx, s.Torrents["leecher2"], false) }); err != nil {
		return announceLine{}, fmt.Errorf("leecher 2 add: %w", err)
	}
	stop, l2, short, err := g.untilStopped(goal, downloader{g.leecher2, s.Keys["leecher2"], mark, st.Uploaded})
	if err != nil {
		return announceLine{}, err
	}
	if short {
		// Leecher 2 finished with the client short of the goal: wipe
		// leecher 1 and have it download again, once.
		res.TopUp = fmt.Sprintf("leecher 2 finished with the client at ratio %.4f (uploaded %d, downloaded %d); leecher 1 wiped and downloaded again", l2.clientRatio, l2.clientUploaded, l2.clientDownloaded)
		if l2.uncounted > 0 {
			res.TopUp += fmt.Sprintf("; the client's own list never counted %d bytes that its announces reported and leecher 2 took", l2.uncounted)
		}
		logf("seedgoals: %s", res.TopUp)
		if _, _, err := g.leaveSwarm(g.leecher2, "leecher2", "leecher 2"); err != nil {
			return announceLine{}, err
		}
		if err := r.within(func(ctx context.Context) error {
			if err := g.leecher.deleteTorrent(ctx, s.InfoHash); err != nil {
				return err
			}
			return poll(ctx, "leecher 1 dropped the torrent and its files", func() (bool, error) {
				list, err := g.leecher.torrents(ctx)
				if err != nil {
					return false, err
				}
				for _, t := range list {
					if strings.EqualFold(t.Hash, s.InfoHash) {
						return false, nil
					}
				}
				_, statErr := os.Stat(filepath.Join(r.runDir, "leecher", "downloads", s.Payload))
				return os.IsNotExist(statErr), nil
			})
		}); err != nil {
			return announceLine{}, err
		}
		mark, err := r.announceMark()
		if err != nil {
			return announceLine{}, err
		}
		if err := r.within(func(ctx context.Context) error { return g.leecher.addTorrent(ctx, s.Torrents["leecher"], false) }); err != nil {
			return announceLine{}, err
		}
		var again bool
		stop, _, again, err = g.untilStopped(goal, downloader{g.leecher, s.Keys["leecher"], mark, l2.clientUploaded})
		if err != nil {
			return announceLine{}, err
		}
		if again {
			return announceLine{}, fmt.Errorf("leecher 1's second download finished with the client still short of ratio %.1f and not stopped", goal)
		}
	}
	res.Stop = &stop.at
	if stop.before.At != "" {
		res.BeforeStop = &stop.before
	}
	over := stop.at.Uploaded - goalBytes(goal, stop.at.Downloaded)
	res.OvershootBytes = &over
	res.Leecher2Progress, res.Leecher2Complete = &l2.progress, &l2.complete
	res.check("stopped at the ratio goal, by its own count", stop.at.Ratio >= goal && over >= 0,
		"first seen stopped at %s: state %s %s, uploaded %d, downloaded %d, ratio %.4f, %d bytes past %.1f × downloaded; leecher 2 progress %.4f",
		stop.at.At, stop.at.State, stop.at.Stated, stop.at.Uploaded, stop.at.Downloaded, stop.at.Ratio, over, goal, l2.progress)
	return g.waitStopped()
}

// seedTime waits for the client to stop at its seed-time goal.
func (g *goalRunner) seedTime() (announceLine, error) {
	r, res := g.r, g.res
	goalSecs := float64(res.Goal.SeedMinutes * 60)
	var stop, before clientStatus
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, g.c.name()+" stops at its seed-time goal", time.Second, func() (bool, error) {
			st, err := g.c.status(ctx)
			if err != nil {
				return false, err
			}
			if st.Stopped {
				stop = st
				return true, nil
			}
			before = st
			return false, nil
		})
	}); err != nil {
		return announceLine{}, err
	}
	res.Stop = &stop
	if before.At != "" {
		res.BeforeStop = &before
	}
	completedAt := res.Completion.completed
	if completedAt.IsZero() {
		completedAt = res.Completion.at
	}
	elapsed := stop.at.Sub(completedAt).Seconds()
	past := elapsed - goalSecs
	res.SecondsPastGoal = &past
	res.check("did not stop before the seed-time goal, from its own completion", elapsed >= goalSecs,
		"completed %s (client's record), first seen stopped %s: %.1f s, goal %.0f s; client seeding seconds at the stop %d, state %s %s",
		mdt(completedAt), stop.At, elapsed, goalSecs, stop.SeedingSeconds, stop.State, stop.Stated)
	return g.waitStopped()
}

// freezer is a client the rig can freeze: its process sees a gap while the
// wall clock runs and the tracker hears nothing.
type freezer interface {
	freeze(ctx context.Context) error
	thaw(ctx context.Context) error
	freezeText() string
}

// counted is the seed time a client counts toward its goal: the unbroken run
// under consecutive counting, else the cumulative figure.
func counted(st clientStatus, counting string) int64 {
	if counting == countingConsecutive && st.ConsecutiveSeconds != nil {
		return *st.ConsecutiveSeconds
	}
	return st.SeedingSeconds
}

// sleepRun is a seed-time goal with a freeze: the client seeds its awake
// minutes by its own count, is frozen for the case's span (the only fixed
// span in the rig), thawed, and polled until it stops.
func (g *goalRunner) sleepRun() (announceLine, error) {
	r, res, sc := g.r, g.res, *g.res.Sleep
	fz, ok := g.c.(freezer)
	if !ok {
		return announceLine{}, fmt.Errorf("%s cannot be frozen", g.c.name())
	}
	goalSecs := float64(sc.GoalMinutes * 60)
	freezeSecs := float64(sc.FreezeMinutes * 60)
	var before clientStatus
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, fmt.Sprintf("%s seeds %d min by its own count", g.c.name(), sc.AwakeMinutes), time.Second, func() (bool, error) {
			st, err := g.c.status(ctx)
			if err != nil {
				return false, err
			}
			before = st
			return st.Stopped || counted(st, sc.Counting) >= int64(sc.AwakeMinutes*60),
				fmt.Errorf("state %s, counted %d s", st.State, counted(st, sc.Counting))
		})
	}); err != nil {
		return announceLine{}, err
	}
	res.BeforeFreeze = &before
	if before.Stopped {
		return announceLine{}, fmt.Errorf("%s stopped before the freeze: state %s %s, counted %d s", g.c.name(), before.State, before.Stated, counted(before, sc.Counting))
	}
	if err := r.within(fz.freeze); err != nil {
		_ = r.within(fz.thaw)
		return announceLine{}, fmt.Errorf("freeze: %w", err)
	}
	res.frozen = time.Now()
	res.FrozenAt = mdt(res.frozen)
	logf("seedgoals: %s frozen (%s) for %d min at %s", g.c.name(), fz.freezeText(), sc.FreezeMinutes, res.FrozenAt)
	// The freeze is the case's one fixed span, the condition under test, not
	// a wait for one: the client must see a gap of this length on the wall
	// clock. The run's end cuts it short (and the thaw still runs).
	select {
	case <-time.After(time.Duration(sc.FreezeMinutes) * time.Minute):
	case <-r.ctx.Done():
		_ = fz.thaw(context.WithoutCancel(r.ctx))
		return announceLine{}, fmt.Errorf("frozen %s: %w", g.c.name(), r.ctx.Err())
	}
	if err := r.within(fz.thaw); err != nil {
		return announceLine{}, fmt.Errorf("thaw: %w", err)
	}
	res.thawed = time.Now()
	res.ThawedAt = mdt(res.thawed)
	logf("seedgoals: %s thawed at %s", g.c.name(), res.ThawedAt)

	// The first reading whose cumulative figure moved past the one before the
	// freeze: the client has ticked since the wake.
	var wake clientStatus
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, g.c.name()+" counts again after the thaw", time.Second, func() (bool, error) {
			st, err := g.c.status(ctx)
			if err != nil {
				return false, err
			}
			wake = st
			return st.Stopped || st.SeedingSeconds != before.SeedingSeconds, fmt.Errorf("state %s, seeding seconds %d", st.State, st.SeedingSeconds)
		})
	}); err != nil {
		return announceLine{}, err
	}
	res.AfterWake = &wake
	var stop, last clientStatus
	if wake.Stopped {
		stop = wake
	} else if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, g.c.name()+" stops at its seed-time goal", time.Second, func() (bool, error) {
			st, err := g.c.status(ctx)
			if err != nil {
				return false, err
			}
			if st.Stopped {
				stop = st
				return true, nil
			}
			last = st
			return false, nil
		})
	}); err != nil {
		return announceLine{}, err
	}
	res.Stop = &stop
	if last.At != "" {
		res.BeforeStop = &last
	}
	completedAt := res.Completion.completed
	if completedAt.IsZero() {
		completedAt = res.Completion.at
	}
	elapsed := stop.at.Sub(completedAt).Seconds()
	past := elapsed - goalSecs
	res.SecondsPastGoal = &past
	wakeToStop := stop.at.Sub(res.thawed).Seconds()
	res.WakeToStopSeconds = &wakeToStop
	gained := wake.SeedingSeconds - before.SeedingSeconds
	consec := func(st clientStatus) string {
		if st.ConsecutiveSeconds == nil {
			return "-"
		}
		return fmt.Sprint(*st.ConsecutiveSeconds)
	}
	summary := fmt.Sprintf("completed %s; before the freeze (%s) seeding %d s, run %s s; frozen %s to %s; after the wake (%s) seeding %d s, run %s s; first seen stopped %s (%s %s): %.1f s after completion, %.1f s after the wake; goal %d min %s",
		mdt(completedAt), before.At, before.SeedingSeconds, consec(before), res.FrozenAt, res.ThawedAt, wake.At, wake.SeedingSeconds, consec(wake),
		stop.At, stop.State, stop.Stated, elapsed, wakeToStop, sc.GoalMinutes, strings.ToLower(sc.Counting))
	res.check("did not stop before the seed-time goal, from its own completion", elapsed >= goalSecs, "%s", summary)
	// Slack for the client's own tick (Weaver's goal tick is 10 s).
	const slack = 30
	res.check("the cumulative seed time counts the freeze (wall clock)", float64(gained) >= freezeSecs-slack,
		"seeding seconds rose %d s across a %.0f s freeze", gained, freezeSecs)
	switch {
	case sc.Counting == countingCumulative:
		res.check("stopped at the goal by wall clock, the freeze counted", elapsed < goalSecs+freezeSecs/2,
			"%.1f s after completion; a client that left out the freeze would stop near %.0f s", elapsed, goalSecs+freezeSecs)
	case time.Duration(sc.FreezeMinutes)*time.Minute > continuousBreak:
		res.check("the freeze broke the run: it reads from zero after the wake", wake.ConsecutiveSeconds != nil && *wake.ConsecutiveSeconds <= 60,
			"run %s s at the first reading after the wake, %s s before the freeze", consec(wake), consec(before))
		res.check("goal met only after a full unbroken run following the wake", wakeToStop >= goalSecs,
			"stopped %.1f s after the wake, goal %.0f s; %.1f s after completion, where a cumulative goal would stop at %.0f s", wakeToStop, goalSecs, elapsed, goalSecs)
	default:
		res.check("a freeze under the limit does not break the run", wake.ConsecutiveSeconds != nil && before.ConsecutiveSeconds != nil && *wake.ConsecutiveSeconds >= *before.ConsecutiveSeconds,
			"run %s s before the freeze, %s s after the wake", consec(before), consec(wake))
		res.check("stopped before an unbroken run from the wake would reach the goal", wakeToStop < goalSecs,
			"stopped %.1f s after the wake, goal %.0f s", wakeToStop, goalSecs)
	}
	return g.waitStopped()
}

// waitStopped waits for the client's stopped announce and reads the client
// after it.
func (g *goalRunner) waitStopped() (announceLine, error) {
	r, res := g.r, g.res
	stopped, _, err := r.waitAnnounceFrom(g.from, func(a announceLine) bool {
		return a.Key == g.key && a.Event == "stopped"
	})
	if err != nil {
		return stopped, fmt.Errorf("client's stopped announce: %w", err)
	}
	var final clientStatus
	if err := r.within(func(ctx context.Context) (err error) {
		final, err = g.c.status(ctx)
		return err
	}); err != nil {
		return stopped, err
	}
	res.Final = &final
	return stopped, nil
}

// finish reads the tracker's credit after the final announce and judges the
// announces in the tracker log and on the wire.
func (g *goalRunner) finish(stopped announceLine, proxyFile string) error {
	r, res, s := g.r, g.res, g.r.state
	stoppedUp, _ := strconv.ParseInt(stopped.Uploaded, 10, 64)
	res.check("the stopped announce carries the client's own upload figure", res.Final != nil && stoppedUp == res.Final.Uploaded,
		"stopped announce at %s: uploaded %s downloaded %s left %s; client after it: uploaded %d (state %s)",
		mdt(stopped.Time), stopped.Uploaded, stopped.Downloaded, stopped.Left, res.Final.Uploaded, res.Final.State)

	var lines []announceLine
	if err := r.within(func(ctx context.Context) (err error) {
		lines, err = r.tracker.announces(ctx)
		return err
	}); err != nil {
		return err
	}
	for _, a := range lines[min(g.from, len(lines)):] {
		if a.Action == "announce" && a.Key == g.key {
			res.LogAnnounces = append(res.LogAnnounces, announceOf(a, a.Time))
		}
	}

	var wait bool
	if err := r.within(func(ctx context.Context) (err error) {
		wait, err = g.oracle.finalFlush(ctx)
		return err
	}); err != nil {
		return fmt.Errorf("tracker final flush: %w", err)
	}
	var credit trackerCredit
	if wait {
		var err error
		credit, err = g.waitCredit("the stopped announce", func(c trackerCredit) bool { return c.Record && c.Reported == stoppedUp && !c.Active })
		if err != nil {
			return err
		}
	} else if err := r.within(func(ctx context.Context) (err error) {
		credit, err = g.oracle.credit(ctx, "client", s.InfoHash)
		return err
	}); err != nil {
		return err
	}
	res.Credit = &credit
	credited := credit.uploaded(*res.Baseline)
	ratio := float64(credited) / float64(s.Size)
	short := res.Final.Uploaded - credited
	res.CreditedUploaded, res.CreditedRatio, res.CreditShortBytes = &credited, &ratio, &short
	gap := res.Final.SeedingSeconds - credit.SeedSeconds
	res.SeedGapSeconds = &gap
	res.check("the tracker stored the stopped announce's figure", credit.Reported == stoppedUp,
		"stored uploaded %d, stopped announce %d (%s)", credit.Reported, stoppedUp, credit.Source)
	res.check("the tracker credits every byte the client reports", short == 0,
		"client %d uploaded, tracker credits %d (%d short); downloaded credited %d, account %d up / %d down (baseline %d / %d)",
		res.Final.Uploaded, credited, short, credit.downloaded(*res.Baseline), credit.AccountUploaded, credit.AccountDownloaded,
		res.Baseline.AccountUploaded, res.Baseline.AccountDownloaded)
	if res.Scenario == scenarioRatio {
		res.check("the tracker credits at least the goal × the payload", ratio >= res.Goal.Ratio,
			"credited %d uploaded = %.4f × the %d-byte payload, goal %.1f", credited, ratio, s.Size, res.Goal.Ratio)
	}

	// The wire, as the tracker proxy's namespace saw it.
	if err := g.leg.stopSniffer(g.r.sidecar("capture-proxy-sg")); err != nil {
		return err
	}
	capture, err := readCaptureFile(proxyFile)
	if err != nil {
		return err
	}
	ok, detail := captureIntegrity(capture)
	res.check("the proxy capture is whole", ok, "%s", detail)
	res.WireAnnounces = wireAnnounces(capture, g.fromCapture, g.leg.res.Network.ProxyIP, g.key, routeFor(r.spec.name))
	completedAt := res.Completion.completed
	if completedAt.IsZero() {
		completedAt = res.Completion.at
	}
	for _, c := range judgeGoalAnnounces("tracker log", res.LogAnnounces, res.Goal, completedAt, res.Final.Uploaded) {
		res.check(c.Name, c.OK, "%s", c.Detail)
	}
	for _, c := range judgeGoalAnnounces("wire", res.WireAnnounces, res.Goal, completedAt, res.Final.Uploaded) {
		res.check(c.Name, c.OK, "%s", c.Detail)
	}
	return nil
}

// leech has a leecher download the torrent from the client alone and checks
// the payload.
func (g *goalRunner) leech(q *qbit, role, label, torrent, payload string) (qbitTorrent, error) {
	r, res, s := g.r, g.res, g.r.state
	if err := r.within(func(ctx context.Context) error { return q.addTorrent(ctx, torrent, false) }); err != nil {
		return qbitTorrent{}, fmt.Errorf("%s add: %w", label, err)
	}
	var got qbitTorrent
	if err := r.within(func(ctx context.Context) (err error) {
		got, err = q.waitTorrent(ctx, s.InfoHash, "complete", func(t qbitTorrent) bool { return t.Progress >= 1 && t.Downloaded >= s.Size })
		return err
	}); err != nil {
		return got, err
	}
	sum, err := fileSHA1(payload)
	res.check(label+" took the whole payload from the client alone", err == nil && sum == s.SHA1,
		"the seeder left first (its stopped announce in the tracker log); %s downloaded %d, sha1 %s, generated %s (err %v)", role, got.Downloaded, sum, s.SHA1, err)
	return got, nil
}

// leaveSwarm stops a leecher's torrent and waits for its stopped announce.
// It returns the announce and its line in the tracker log.
func (g *goalRunner) leaveSwarm(q *qbit, role, label string) (announceLine, int, error) {
	r, s := g.r, g.r.state
	mark, err := r.announceMark()
	if err != nil {
		return announceLine{}, -1, err
	}
	if err := r.within(func(ctx context.Context) error { return q.stop(ctx, s.InfoHash) }); err != nil {
		return announceLine{}, -1, err
	}
	line, at, err := r.waitAnnounceFrom(mark, func(a announceLine) bool {
		return a.Key == s.Keys[role] && a.Event == "stopped"
	})
	if err != nil {
		return line, at, fmt.Errorf("%s's stopped announce: %w", label, err)
	}
	return line, at, nil
}

type stopSeen struct {
	at, before clientStatus
}

// leecherSeen is a downloader's progress when the client stopped, or when it
// finished first.
type leecherSeen struct {
	progress, clientRatio            float64
	complete                         bool
	took                             int64
	clientUploaded, clientDownloaded int64
	// uncounted is what the client's own list still lacked of the bytes the
	// downloader took, once the client's announces had reported them all.
	uncounted int64
}

// downloader is who untilStopped watches beside the client: its passkey, the
// tracker log's length before it was added, and what the client's list had
// counted uploaded by then.
type downloader struct {
	client *qbit
	key    string
	mark   int
	base   int64
}

// waitSeen is what untilStopped last logged of the two it watches.
type waitSeen struct {
	state    string
	uploaded int64
	complete bool
	took     int64
}

// finishedShort reports a downloader that holds the whole payload, every
// byte of it counted on both sides, with the client still under its goal.
//
// Both readings must have caught up with the transfer. A client's list
// shows a torrent complete before it shows the bytes that completed it, so
// a downloader reading complete with less than the payload taken is a
// reading still in motion and decides nothing. The client has caught up
// when its list holds what the downloader took, or when its announces have
// reported it (uploadAnnounced): a client may never list a few of the bytes
// it announces.
func finishedShort(l leecherSeen, st clientStatus, base, payload int64, goal float64, announced bool) bool {
	return tookAll(l, payload) && (st.Uploaded-base >= l.took || announced) && st.Ratio < goal
}

func tookAll(l leecherSeen, payload int64) bool { return l.complete && l.took >= payload }

// uploadAnnounced reports that the client has told the tracker of everything
// the downloader took, and then announced once more. Only plain announces
// after the downloader's completed count, and the one after leaves the
// client a whole announce interval to update its own list, so a list read
// later is final. The bytes are measured against the client's last announce
// before mark, the log's length when the downloader was added.
func uploadAnnounced(list []announceLine, mark int, clientKey, downloaderKey string, took int64) bool {
	var base int64
	for _, a := range list[:min(max(mark, 0), len(list))] {
		if a.Action != "announce" || a.Key != clientKey {
			continue
		}
		if up, err := strconv.ParseInt(a.Uploaded, 10, 64); err == nil {
			base = up
		}
	}
	_, completed, ok := announceFrom(list, mark, func(a announceLine) bool {
		return a.Key == downloaderKey && a.Event == "completed"
	})
	if !ok {
		return false
	}
	plain := func(a announceLine) bool { return a.Key == clientKey && a.Event == "" && a.Left == "0" }
	_, told, ok := announceFrom(list, completed+1, func(a announceLine) bool {
		up, err := strconv.ParseInt(a.Uploaded, 10, 64)
		return plain(a) && err == nil && up-base >= took
	})
	if !ok {
		return false
	}
	_, _, ok = announceFrom(list, told+1, plain)
	return ok
}

// untilStopped polls the client and a downloader every second until the
// client stops, or the downloader finishes with the client short of goal
// (short = true).
//
// "Short" waits for the client's own counter to cover what the downloader
// took (uploaded since base >= the downloader's downloaded), since
// qBittorrent's counters trail a leecher's completion by a few seconds, or
// for the client's announces to have settled it.
func (g *goalRunner) untilStopped(goal float64, d downloader) (stopSeen, leecherSeen, bool, error) {
	r, s := g.r, g.r.state
	var seen stopSeen
	var l leecherSeen
	short, underGoal, announced := false, false, false
	var last waitSeen
	err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, g.c.name()+" stops at ratio "+fmt.Sprint(goal), time.Second, func() (bool, error) {
			// The log before the client's list: the list is then read after
			// the announces that settle it.
			if underGoal && !announced {
				lines, err := r.tracker.announces(ctx)
				if err != nil {
					return false, err
				}
				announced = uploadAnnounced(lines, d.mark, g.key, d.key, l.took)
			}
			st, err := g.c.status(ctx)
			if err != nil {
				return false, err
			}
			list, err := d.client.torrents(ctx)
			if err != nil {
				return false, err
			}
			for _, t := range list {
				if strings.EqualFold(t.Hash, s.InfoHash) {
					l.progress, l.complete, l.took = t.Progress, t.Progress >= 1, t.Downloaded
				}
			}
			l.clientRatio, l.clientUploaded, l.clientDownloaded = st.Ratio, st.Uploaded, st.Downloaded
			// One line per change of what is waited on, so a wait that never
			// ends shows where it stood.
			if now := (waitSeen{st.State, st.Uploaded, l.complete, l.took}); now != last {
				last = now
				logf("seedgoals: %s %s, uploaded %d, ratio %.4f; the downloader complete %t, took %d of %d",
					g.c.name(), st.State, st.Uploaded, st.Ratio, l.complete, l.took, s.Size)
			}
			if st.Stopped {
				seen.at = st
				return true, nil
			}
			seen.before = st
			underGoal = tookAll(l, s.Size) && st.Ratio < goal
			if finishedShort(l, st, d.base, s.Size, goal, announced) {
				short = true
				if l.uncounted = max(l.took-(st.Uploaded-d.base), 0); l.uncounted > 0 {
					logf("seedgoals: %s announced every byte the downloader took; its list lacks %d of them", g.c.name(), l.uncounted)
				}
				return true, nil
			}
			return false, nil
		})
	})
	return seen, l, short, err
}

// waitCredit polls the tracker's database every 2 s until cond holds.
func (g *goalRunner) waitCredit(what string, cond func(trackerCredit) bool) (trackerCredit, error) {
	var c trackerCredit
	err := g.r.within(func(ctx context.Context) error {
		return pollEvery(ctx, "the tracker's database holds "+what, 2*time.Second, func() (bool, error) {
			var err error
			c, err = g.oracle.credit(ctx, "client", g.r.state.InfoHash)
			if err != nil {
				return false, err
			}
			return cond(c), fmt.Errorf("stored uploaded %d, active %t", c.Reported, c.Active)
		})
	})
	return c, err
}

// goalBytes is the upload a ratio goal asks for over downloaded bytes,
// rounded up to a whole byte.
func goalBytes(goal float64, downloaded int64) int64 {
	return int64(math.Ceil(goal * float64(downloaded)))
}

// judgeGoalAnnounces holds the client's announces from one source (the
// tracker log or the wire), oldest first: exactly one stopped, the last; for
// a ratio goal its upload meets the goal over its own downloaded; for a
// seed-time goal it comes no earlier than the goal after completion; and it
// carries the client's final upload figure.
func judgeGoalAnnounces(source string, list []goalAnnounce, goal seedGoal, completedAt time.Time, finalUploaded int64) []smokeCheck {
	var checks []smokeCheck
	add := func(name string, ok bool, format string, args ...any) {
		checks = append(checks, smokeCheck{Name: source + ": " + name, OK: ok, Detail: fmt.Sprintf(format, args...)})
	}
	var events []string
	var stops []int
	for i, a := range list {
		events = append(events, a.Event)
		if a.Event == "stopped" {
			stops = append(stops, i)
		}
	}
	add("one stopped announce, the last", len(stops) == 1 && stops[0] == len(list)-1,
		"%d announces: %s", len(list), strings.Join(events, ", "))
	if len(stops) == 0 {
		return checks
	}
	first := list[stops[0]]
	if goal.Ratio > 0 {
		add("no stopped announce before the ratio goal", first.Uploaded >= goalBytes(goal.Ratio, first.Downloaded),
			"first stopped at %s: uploaded %d, downloaded %d, goal %.1f × downloaded = %d", first.At, first.Uploaded, first.Downloaded, goal.Ratio, goalBytes(goal.Ratio, first.Downloaded))
	}
	if goal.SeedMinutes > 0 {
		after := first.at.Sub(completedAt)
		add("no stopped announce before the seed-time goal", after >= time.Duration(goal.SeedMinutes)*time.Minute,
			"first stopped at %s, %.1f s after the client's completion at %s; goal %d min", first.At, after.Seconds(), mdt(completedAt), goal.SeedMinutes)
	}
	add("the stopped announce carries the client's final upload figure", first.Uploaded == finalUploaded,
		"stopped uploaded %d, client %d", first.Uploaded, finalUploaded)
	return checks
}

// comparisonTable lays the runs side by side.
func comparisonTable(all *seedGoalsResult) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s, scenario %s (%s to %s)\n", all.Profile, all.Scenario, all.Started, all.Finished)
	cols := []string{"field"}
	for _, run := range all.Runs {
		cols = append(cols, run.Client)
	}
	rows := [][]string{cols}
	row := func(label string, value func(*seedGoalRun) string) {
		line := []string{label}
		for _, run := range all.Runs {
			line = append(line, value(run))
		}
		rows = append(rows, line)
	}
	opt := func(f func(*seedGoalRun) string) func(*seedGoalRun) string {
		return func(run *seedGoalRun) string {
			defer func() { _ = recover() }()
			return f(run)
		}
	}
	row("passed", func(run *seedGoalRun) string { return fmt.Sprint(run.Passed) })
	row("tracker interval", func(run *seedGoalRun) string { return run.TrackerInterval })
	if all.Scenario == scenarioRatio {
		row("stop: uploaded bytes", opt(func(run *seedGoalRun) string { return fmt.Sprint(run.Stop.Uploaded) }))
		row("stop: downloaded bytes", opt(func(run *seedGoalRun) string { return fmt.Sprint(run.Stop.Downloaded) }))
		row("stop: client ratio", opt(func(run *seedGoalRun) string { return fmt.Sprintf("%.4f", run.Stop.Ratio) }))
		row("overshoot bytes (client count)", opt(func(run *seedGoalRun) string { return fmt.Sprint(*run.OvershootBytes) }))
		row("leecher 2 complete at stop", opt(func(run *seedGoalRun) string {
			return fmt.Sprintf("%t (%.4f)", *run.Leecher2Complete, *run.Leecher2Progress)
		}))
		row("top-up needed", func(run *seedGoalRun) string { return fmt.Sprint(run.TopUp != "") })
		row("tracker after leecher 1: credited ratio", opt(func(run *seedGoalRun) string {
			c := run.CreditAfterLeecher1
			return fmt.Sprintf("%.4f, seeder %t", float64(c.uploaded(*run.Baseline))/float64(run.PayloadBytes), c.Seeder)
		}))
	} else {
		row("goal seconds", func(run *seedGoalRun) string { return fmt.Sprint(run.Goal.SeedMinutes * 60) })
		row("stop: seconds past goal (from completion)", opt(func(run *seedGoalRun) string { return fmt.Sprintf("%.1f", *run.SecondsPastGoal) }))
		row("stop: client seeding seconds", opt(func(run *seedGoalRun) string { return fmt.Sprint(run.Stop.SeedingSeconds) }))
		row("counting", func(run *seedGoalRun) string { return strings.ToLower(run.Goal.counting()) })
		if len(all.Runs) > 0 && all.Runs[0].Sleep != nil {
			row("awake before freeze, frozen (min)", opt(func(run *seedGoalRun) string {
				return fmt.Sprintf("%d, %d", run.Sleep.AwakeMinutes, run.Sleep.FreezeMinutes)
			}))
			row("client seeding s / run s before freeze", opt(func(run *seedGoalRun) string {
				return fmt.Sprintf("%d / %s", run.BeforeFreeze.SeedingSeconds, int64Text(run.BeforeFreeze.ConsecutiveSeconds))
			}))
			row("client seeding s / run s after wake", opt(func(run *seedGoalRun) string {
				return fmt.Sprintf("%d / %s", run.AfterWake.SeedingSeconds, int64Text(run.AfterWake.ConsecutiveSeconds))
			}))
			row("frozen, thawed", func(run *seedGoalRun) string { return run.FrozenAt + " to " + run.ThawedAt })
			row("first seen stopped", opt(func(run *seedGoalRun) string { return run.Stop.At }))
			row("stop: seconds after wake", opt(func(run *seedGoalRun) string { return fmt.Sprintf("%.1f", *run.WakeToStopSeconds) }))
		}
	}
	row("final: client uploaded", opt(func(run *seedGoalRun) string { return fmt.Sprint(run.Final.Uploaded) }))
	row("tracker credited uploaded", opt(func(run *seedGoalRun) string { return fmt.Sprint(*run.CreditedUploaded) }))
	row("tracker credited ratio (of payload)", opt(func(run *seedGoalRun) string { return fmt.Sprintf("%.4f", *run.CreditedRatio) }))
	row("credited short of client (bytes)", opt(func(run *seedGoalRun) string { return fmt.Sprint(*run.CreditShortBytes) }))
	row("tracker credited seed time (s)", opt(func(run *seedGoalRun) string {
		return fmt.Sprintf("%d (%s)", run.Credit.SeedSeconds, run.Credit.SeedSource)
	}))
	row("seed time gap, client minus tracker (s)", opt(func(run *seedGoalRun) string { return fmt.Sprint(*run.SeedGapSeconds) }))
	row("announces in the tracker log", func(run *seedGoalRun) string { return eventList(run.LogAnnounces) })
	row("announces on the wire", func(run *seedGoalRun) string { return eventList(run.WireAnnounces) })
	widths := make([]int, len(cols))
	for _, line := range rows {
		for i, cell := range line {
			if len(cell) > widths[i] {
				widths[i] = len(cell)
			}
		}
	}
	for _, line := range rows {
		for i, cell := range line {
			if cell == "" {
				cell = "-"
			}
			fmt.Fprintf(&b, "%-*s", widths[i]+2, cell)
		}
		b.WriteString("\n")
	}
	return b.String()
}

func eventList(list []goalAnnounce) string {
	var events []string
	for _, a := range list {
		events = append(events, a.Event)
	}
	return fmt.Sprintf("%d: %s", len(list), strings.Join(events, ","))
}

// ---- the clients under test ----------------------------------------------------

// weaverGoalClient is Weaver, its goal on a tracker rule for the rig
// tracker's host.
type weaverGoalClient struct {
	leg *weaverLeg
	id  int
}

func (w *weaverGoalClient) name() string { return "weaver" }

// freeze pauses the Weaver under test's container (cgroup freezer): it sees
// a gap, the wall clock runs, the tracker hears nothing.
func (w *weaverGoalClient) freeze(ctx context.Context) error {
	_, err := w.leg.r.dockerOutput(ctx, "pause", w.leg.cfg.container)
	return err
}

func (w *weaverGoalClient) thaw(ctx context.Context) error {
	_, err := w.leg.r.dockerOutput(ctx, "unpause", w.leg.cfg.container)
	return err
}

func (w *weaverGoalClient) freezeText() string { return "pause of the Weaver container" }

func (w *weaverGoalClient) prepare(ctx context.Context) error {
	if err := w.leg.reset(); err != nil {
		return err
	}
	return w.leg.writeTorrent()
}

func goalLeaves(g seedGoal) map[string]any {
	off := map[string]any{"state": "OFF"}
	set := func(v any) map[string]any { return map[string]any{"state": "SET", "value": v} }
	seeding := map[string]any{
		"ratioGoal": off, "seedTimeGoalMinutes": off, "inactiveGoalMinutes": off,
		"mode": set("ANY"), "action": set("STOP"), "seedTimeCounting": set(g.counting()),
	}
	if g.Ratio > 0 {
		seeding["ratioGoal"] = set(g.Ratio)
	}
	if g.SeedMinutes > 0 {
		seeding["seedTimeGoalMinutes"] = set(g.SeedMinutes)
	}
	return seeding
}

// seedGoalRuleName is the name of the rule the seed-goal stage saves.
const seedGoalRuleName = "PTR Seed Goals"

// goalRuleInput is the TrackerRuleInput of the seed-goal rule: the goal for
// host, discovery off, and client as the tracker admits it (nil is Weaver).
func goalRuleInput(host string, client any, g seedGoal) map[string]any {
	off := false
	return map[string]any{
		"name": seedGoalRuleName, "hostPatterns": []string{host}, "seeding": goalLeaves(g),
		"neverPause": false, "torrentRoute": false, "forced": false,
		"client": client, "dht": off, "pex": off, "lsd": off,
	}
}

func (w *weaverGoalClient) setGoal(ctx context.Context, g seedGoal) (string, bool, error) {
	l := w.leg
	var client any
	if l.r.spec.name == "private-tracker-ocelot" {
		// Ocelot's whitelist admits the qBittorrent peer id only.
		client = "QBITTORRENT"
	}
	in := goalRuleInput(l.host, client, g)
	if err := l.w.must(ctx, "seedgoals: rule", opSaveRule,
		map[string]any{"id": nil, "input": in}, nil); err != nil {
		return "", false, err
	}
	rule, _, err := l.rule(ctx)
	if err != nil {
		return "", false, err
	}
	if rule.Seeding == nil {
		return "rule saved without seeding terms", false, nil
	}
	sp := rule.Seeding
	text := fmt.Sprintf("tracker rule %d %q for %s: ratio %s %v, seed time %s %v min, inactive %s, mode %v, action %v, counting %v, client %s",
		rule.ID, rule.Name, strings.Join(rule.HostPatterns, ","), sp.RatioGoal.State, sp.RatioGoal.Value, sp.SeedTimeGoalMinutes.State, sp.SeedTimeGoalMinutes.Value,
		sp.InactiveGoalMinutes.State, sp.Mode.Value, sp.Action.Value, sp.SeedTimeCounting.Value, strText(rule.Client))
	ok := slices.Contains(rule.HostPatterns, l.host) && sp.Action.Value == "STOP" && sp.InactiveGoalMinutes.State == "OFF" && sp.SeedTimeCounting.Value == g.counting() &&
		leafMatches(sp.RatioGoal, g.Ratio) && leafMatches(sp.SeedTimeGoalMinutes, float64(g.SeedMinutes))
	return text, ok, nil
}

// leafMatches: want 0 is "OFF"; otherwise SET to want.
func leafMatches(l gqlLeaf, want float64) bool {
	if want == 0 {
		return l.State == "OFF"
	}
	v, ok := l.Value.(float64)
	return l.State == "SET" && ok && math.Abs(v-want) < 1e-6
}

func (w *weaverGoalClient) add(ctx context.Context) error {
	raw, err := os.ReadFile(w.leg.torrentPath)
	if err != nil {
		return err
	}
	var added struct {
		Added submitReply `json:"submitTorrent"`
	}
	if err := w.leg.w.must(ctx, "seedgoals: submit", opSubmit,
		map[string]any{"b": base64.StdEncoding.EncodeToString(raw)}, &added); err != nil {
		return err
	}
	w.id = added.Added.Torrent.ID
	return nil
}

type gqlGoalTorrent struct {
	State           string          `json:"state"`
	Stated          *string         `json:"stateReason"`
	Progress        float64         `json:"progress"`
	TotalBytes      int64           `json:"totalBytes"`
	UploadedBytes   int64           `json:"uploadedBytes"`
	DownloadedBytes int64           `json:"downloadedBytes"`
	Ratio           float64         `json:"ratio"`
	SeedingSeconds  int64           `json:"seedingSeconds"`
	Consecutive     *int64          `json:"consecutiveSeedingSeconds"`
	CompletedAt     *string         `json:"completedAt"`
	SeedingLeft     *string         `json:"seedingGoalLeft"`
	TrackerRule     *gqlRuleRef     `json:"trackerRule"`
	SeedingPolicy   gqlSeedingTerms `json:"seedingPolicy"`
}

const goalTorrentFields = "state stateReason progress totalBytes uploadedBytes downloadedBytes ratio seedingSeconds consecutiveSeedingSeconds completedAt seedingGoalLeft " +
	"trackerRule { id name hostPatterns } " +
	"seedingPolicy { ratioGoal seedTimeGoalMinutes inactiveGoalMinutes mode action seedTimeCounting " +
	"levels { ratioGoal seedTimeGoalMinutes inactiveGoalMinutes mode action seedTimeCounting uploadCap } }"

var opGoalTorrent = "query($id: Int!) { torrent(id: $id) { " + goalTorrentFields + " } }"

func (w *weaverGoalClient) torrent(ctx context.Context) (gqlGoalTorrent, error) {
	var data struct {
		Torrent *gqlGoalTorrent `json:"torrent"`
	}
	if err := w.leg.w.must(ctx, "seedgoals: torrent", opGoalTorrent, map[string]any{"id": w.id}, &data); err != nil {
		return gqlGoalTorrent{}, err
	}
	if data.Torrent == nil {
		return gqlGoalTorrent{}, fmt.Errorf("no torrent %d", w.id)
	}
	return *data.Torrent, nil
}

func (w *weaverGoalClient) policy(ctx context.Context, g seedGoal) (string, bool, error) {
	t, err := w.torrent(ctx)
	if err != nil {
		return "", false, err
	}
	p, lv := t.SeedingPolicy, t.SeedingPolicy.Levels
	ok := t.TrackerRule.covers(w.leg.host) && p.Action == "STOP" && p.InactiveGoalMinutes == nil && p.SeedTimeCounting == g.counting()
	if g.Ratio > 0 {
		ok = ok && p.RatioGoal != nil && math.Abs(*p.RatioGoal-g.Ratio) < 1e-6 && lv["ratioGoal"] == "TRACKER_RULE" && p.SeedTimeGoalMinutes == nil
	}
	if g.SeedMinutes > 0 {
		ok = ok && p.SeedTimeGoalMinutes != nil && *p.SeedTimeGoalMinutes == g.SeedMinutes && lv["seedTimeGoalMinutes"] == "TRACKER_RULE" && p.RatioGoal == nil
	}
	return fmt.Sprintf("torrent %d under rule %s: ratio %s, seed time %s min, inactive %s, mode %s, action %s, counting %s; levels %v; seeding left %s",
		w.id, t.TrackerRule, floatText(p.RatioGoal), intText(p.SeedTimeGoalMinutes), intText(p.InactiveGoalMinutes), p.Mode, p.Action, p.SeedTimeCounting, lv, strText(t.SeedingLeft)), ok, nil
}

func (w *weaverGoalClient) status(ctx context.Context) (clientStatus, error) {
	t, err := w.torrent(ctx)
	if err != nil {
		return clientStatus{}, err
	}
	now := time.Now()
	st := clientStatus{At: mdt(now), at: now, State: t.State, Stated: strText(t.Stated), Progress: t.Progress, Uploaded: t.UploadedBytes,
		Downloaded: t.DownloadedBytes, Ratio: t.Ratio, SeedingSeconds: t.SeedingSeconds, ConsecutiveSeconds: t.Consecutive,
		Stopped: t.State == "STOPPED" || t.State == "PAUSED"}
	if t.Stated == nil {
		st.Stated = ""
	}
	if t.CompletedAt != nil {
		completed, err := time.Parse(time.RFC3339Nano, *t.CompletedAt)
		if err != nil {
			return clientStatus{}, fmt.Errorf("torrent %d completedAt %q: %w", w.id, *t.CompletedAt, err)
		}
		st.completed = completed
		st.CompletedAt = mdt(completed)
	}
	return st, nil
}

// qbitGoalClient is the real qBittorrent in qbittorrent-client, its goal the
// global share limit with the stop action.
type qbitGoalClient struct {
	r *rig
	q *qbit
	// container is qbittorrent-client's, once the rig is up.
	container string
}

// bind reads the client's published WebUI and its container once the rig
// is up.
func (c *qbitGoalClient) bind(ctx context.Context) error {
	q, err := c.r.webUI(ctx, "client")
	if err != nil {
		return err
	}
	c.q.base = q.base
	c.container, err = c.r.container(ctx, rigClient{"client"}.service())
	return err
}

func (c *qbitGoalClient) name() string { return "qbittorrent" }

// freeze pauses the qbittorrent-client container (cgroup freezer):
// qBittorrent sees a gap, the wall clock runs, the tracker hears nothing.
func (c *qbitGoalClient) freeze(ctx context.Context) error {
	_, err := c.r.dockerOutput(ctx, "pause", c.container)
	return err
}

func (c *qbitGoalClient) thaw(ctx context.Context) error {
	_, err := c.r.dockerOutput(ctx, "unpause", c.container)
	return err
}

func (c *qbitGoalClient) freezeText() string { return "pause of the qbittorrent-client container" }

func (c *qbitGoalClient) prepare(ctx context.Context) error { return c.q.login(ctx) }

func (c *qbitGoalClient) setGoal(ctx context.Context, g seedGoal) (string, bool, error) {
	ratio := -1.0
	if g.Ratio > 0 {
		ratio = g.Ratio
	}
	minutes := -1
	if g.SeedMinutes > 0 {
		minutes = g.SeedMinutes
	}
	// max_ratio_act 0 is "Stop torrent" in qBittorrent 5.x.
	prefs := map[string]any{
		"max_ratio_enabled": g.Ratio > 0, "max_ratio": ratio,
		"max_seeding_time_enabled": g.SeedMinutes > 0, "max_seeding_time": minutes,
		"max_inactive_seeding_time_enabled": false,
		"max_ratio_act":                     0,
	}
	if err := c.q.setPreferences(ctx, prefs); err != nil {
		return "", false, err
	}
	back, err := c.q.preferences(ctx)
	if err != nil {
		return "", false, err
	}
	var parts []string
	ok := true
	for _, k := range []string{"max_ratio_enabled", "max_ratio", "max_seeding_time_enabled", "max_seeding_time", "max_inactive_seeding_time_enabled", "max_ratio_act"} {
		got, present := back[k]
		parts = append(parts, fmt.Sprintf("%s=%v", k, got))
		want := prefs[k]
		switch w := want.(type) {
		case bool:
			b, isBool := got.(bool)
			ok = ok && present && isBool && b == w
		case float64:
			f, isNum := got.(float64)
			ok = ok && present && isNum && (w < 0 || math.Abs(f-w) < 1e-6)
		case int:
			f, isNum := got.(float64)
			ok = ok && present && isNum && (w < 0 || int(f) == w)
		}
	}
	return "app/preferences " + strings.Join(parts, " "), ok, nil
}

func (c *qbitGoalClient) add(ctx context.Context) error {
	s := c.r.state
	if err := c.q.addTorrent(ctx, s.Torrents["client-container"], false); err != nil {
		return err
	}
	return c.q.waitListed(ctx, s.InfoHash)
}

func (c *qbitGoalClient) torrent(ctx context.Context) (qbitTorrent, error) {
	list, err := c.q.torrents(ctx)
	if err != nil {
		return qbitTorrent{}, err
	}
	for _, t := range list {
		if strings.EqualFold(t.Hash, c.r.state.InfoHash) {
			return t, nil
		}
	}
	return qbitTorrent{}, fmt.Errorf("torrent %s not listed", c.r.state.InfoHash)
}

func (c *qbitGoalClient) policy(ctx context.Context, g seedGoal) (string, bool, error) {
	t, err := c.torrent(ctx)
	if err != nil {
		return "", false, err
	}
	// -2: the torrent follows the global share limits.
	ok := t.RatioLimit == -2 && t.SeedingTimeLimit == -2
	if g.Ratio > 0 {
		ok = ok && math.Abs(t.MaxRatio-g.Ratio) < 1e-6
	}
	return fmt.Sprintf("torrent ratio_limit %v seeding_time_limit %v; effective max_ratio %v max_seeding_time %v",
		t.RatioLimit, t.SeedingTimeLimit, t.MaxRatio, t.MaxSeedingTime), ok, nil
}

func (c *qbitGoalClient) status(ctx context.Context) (clientStatus, error) {
	t, err := c.torrent(ctx)
	if err != nil {
		return clientStatus{}, err
	}
	now := time.Now()
	st := clientStatus{At: mdt(now), at: now, State: t.State, Progress: t.Progress, Uploaded: t.Uploaded, Downloaded: t.Downloaded,
		Ratio: t.Ratio, SeedingSeconds: t.SeedingTime, Stopped: qbitStopped(t.State)}
	if t.CompletionOn > 0 {
		st.completed = time.Unix(t.CompletionOn, 0)
		st.CompletedAt = mdt(st.completed)
	}
	return st, nil
}

// ---- the trackers' credit ------------------------------------------------------

const unit3dCreditQuery = "SET time_zone = '+00:00'; " +
	"SELECT h.user_id IS NOT NULL, COALESCE(h.uploaded, 0), COALESCE(h.actual_uploaded, 0), COALESCE(h.client_uploaded, 0), " +
	"COALESCE(h.downloaded, 0), COALESCE(h.actual_downloaded, 0), COALESCE(h.client_downloaded, 0), " +
	"COALESCE(h.seeder, 0), COALESCE(h.active, 0), COALESCE(h.seedtime, 0), u.uploaded, u.downloaded, " +
	"(SELECT COUNT(*) FROM peers p WHERE p.user_id = u.id AND p.torrent_id = t.id AND p.seeder = 1 AND p.active = 1) " +
	"FROM users u JOIN torrents t ON LOWER(HEX(t.info_hash)) = '%s' " +
	"LEFT JOIN history h ON h.user_id = u.id AND h.torrent_id = t.id " +
	"WHERE u.username = 'ptr-%s' AND u.deleted_at IS NULL"

// credit reads the account's history row, its totals and whether its peer
// is an active seeder. The account is named by username, never by passkey.
func (t *unit3dTracker) credit(ctx context.Context, role, infoHash string) (trackerCredit, error) {
	if !isHex(infoHash, 40) || !isAlnum(role) {
		return trackerCredit{}, fmt.Errorf("refusing to query for role %q infohash %q", role, infoHash)
	}
	out, err := t.mysql(ctx, fmt.Sprintf(unit3dCreditQuery, strings.ToLower(infoHash), role))
	if err != nil {
		return trackerCredit{}, err
	}
	return parseUnit3DCredit(out)
}

// parseUnit3DCredit reads unit3dCreditQuery's one row.
func parseUnit3DCredit(out string) (trackerCredit, error) {
	line := strings.TrimSpace(out)
	f := strings.Split(line, "\t")
	if line == "" || len(f) != 13 {
		return trackerCredit{}, fmt.Errorf("UNIT3D credit row %q: want 13 fields", line)
	}
	n := make([]int64, len(f))
	for i, s := range f {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return trackerCredit{}, fmt.Errorf("UNIT3D credit row %q field %d: %v", line, i, err)
		}
		n[i] = v
	}
	up, down := n[1], n[4]
	return trackerCredit{
		Source: "UNIT3D history (uploaded, actual, client; downloaded, actual, client), users totals, peers",
		Record: n[0] == 1, TorrentUploaded: &up, TorrentDownloaded: &down, Reported: n[3], ReportedDown: n[6],
		AccountUploaded: n[10], AccountDownloaded: n[11], Seeder: n[12] > 0, Active: n[8] == 1,
		SeedSeconds: n[9], SeedSource: "history.seedtime", Row: line,
	}, nil
}

// finalFlush stops UNIT3D-Announce, which flushes every queued update
// before it exits.
func (t *unit3dTracker) finalFlush(ctx context.Context) (bool, error) {
	_, err := t.finalTable(ctx)
	return false, err
}

func (t *unit3dTracker) intervalText() string {
	return "UNIT3D-Announce ANNOUNCE_MIN = ANNOUNCE_MAX = 300 s, ANNOUNCE_MIN_ENFORCED 290 s (services/ptr-unit3d/.env.seedgoals)"
}

const ocelotCreditQuery = "SELECT " +
	"(SELECT COUNT(*) FROM xbt_files_users x WHERE x.uid = um.ID AND x.fid = t.ID), " +
	"COALESCE((SELECT x.uploaded FROM xbt_files_users x WHERE x.uid = um.ID AND x.fid = t.ID ORDER BY x.mtime DESC LIMIT 1), 0), " +
	"COALESCE((SELECT x.downloaded FROM xbt_files_users x WHERE x.uid = um.ID AND x.fid = t.ID ORDER BY x.mtime DESC LIMIT 1), 0), " +
	"COALESCE((SELECT x.remaining FROM xbt_files_users x WHERE x.uid = um.ID AND x.fid = t.ID ORDER BY x.mtime DESC LIMIT 1), -1), " +
	"COALESCE((SELECT x.active FROM xbt_files_users x WHERE x.uid = um.ID AND x.fid = t.ID ORDER BY x.mtime DESC LIMIT 1), 0), " +
	"COALESCE((SELECT x.timespent FROM xbt_files_users x WHERE x.uid = um.ID AND x.fid = t.ID ORDER BY x.mtime DESC LIMIT 1), 0), " +
	"COALESCE(uls.Uploaded, 0), COALESCE(uls.Downloaded, 0), " +
	"COALESCE((SELECT SUM(h.seedtime) FROM xbt_files_history h WHERE h.uid = um.ID AND h.fid = t.ID), 0), " +
	"COALESCE((SELECT s.Seeders FROM torrents_leech_stats s WHERE s.TorrentID = t.ID), 0) " +
	"FROM users_main um JOIN torrents t ON LOWER(HEX(t.info_hash)) = '%s' " +
	"LEFT JOIN users_leech_stats uls ON uls.UserID = um.ID WHERE um.Username = 'ptr%s'"

// credit reads Ocelot's peer row for the account, the account's totals and
// Gazelle's seed-time history. The account is named by username.
func (t *ocelotTracker) credit(ctx context.Context, role, infoHash string) (trackerCredit, error) {
	if !isHex(infoHash, 40) || !isAlnum(role) {
		return trackerCredit{}, fmt.Errorf("refusing to query for role %q infohash %q", role, infoHash)
	}
	out, err := t.mysql(ctx, fmt.Sprintf(ocelotCreditQuery, strings.ToLower(infoHash), role))
	if err != nil {
		return trackerCredit{}, err
	}
	return parseOcelotCredit(out)
}

// parseOcelotCredit reads ocelotCreditQuery's one row.
func parseOcelotCredit(out string) (trackerCredit, error) {
	line := strings.TrimSpace(out)
	f := strings.Split(line, "\t")
	if line == "" || len(f) != 10 {
		return trackerCredit{}, fmt.Errorf("Ocelot credit row %q: want 10 fields", line)
	}
	n := make([]int64, len(f))
	for i, s := range f {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return trackerCredit{}, fmt.Errorf("Ocelot credit row %q field %d: %v", line, i, err)
		}
		n[i] = v
	}
	spent := n[5]
	return trackerCredit{
		Source: "Ocelot xbt_files_users (latest row), users_leech_stats, Gazelle xbt_files_history, torrents_leech_stats.Seeders",
		Record: n[0] > 0, Reported: n[1], ReportedDown: n[2], Active: n[4] == 1, Seeder: n[0] > 0 && n[3] == 0 && n[4] == 1,
		AccountUploaded: n[6], AccountDownloaded: n[7], SeedSeconds: n[8] * 3600, SeedSource: "xbt_files_history.seedtime (hours) × 3600",
		InSwarmSeconds: &spent, Row: line,
	}, nil
}

// finalFlush: Ocelot writes its queues every schedule interval; the caller
// waits for the stopped announce's row.
func (t *ocelotTracker) finalFlush(ctx context.Context) (bool, error) { return true, nil }

func (t *ocelotTracker) intervalText() string {
	return "Ocelot announce_interval 300 s (jitter 1), peers_timeout 1200 s (services/ptr-ocelot/ocelot-seedgoals.conf)"
}

func int64Text(v *int64) string {
	if v == nil {
		return "-"
	}
	return strconv.FormatInt(*v, 10)
}

// clientLeg keeps the client's own leg of the tracker HTTP a sniffer in the
// proxy's namespace saw: requests to the proxy's address and its answers.
// The Ocelot proxy forwards on the same port, so its upstream leg (proxy to
// tracker) would otherwise show every announce twice.
// wireAnnounces are the announces with passkey key that reached the proxy
// at proxyIP (an address, not the service name) in the capture's lines from
// the mark from on, each with the proxy's answer status.
func wireAnnounces(capture []sniffLine, from int, proxyIP, key string, route func([]string) (string, string)) []goalAnnounce {
	var out []goalAnnounce
	for _, x := range exchanges(clientLeg(capture[min(from, len(capture)):], proxyIP), route) {
		if x.Request.Action != "announce" || x.Request.Key != key {
			continue
		}
		at, _ := time.Parse(time.RFC3339Nano, x.Time)
		a := announceOf(x.Request, at)
		a.Status = x.Status
		out = append(out, a)
	}
	return out
}

func clientLeg(capture []sniffLine, proxyIP string) []sniffLine {
	var out []sniffLine
	for _, ev := range capture {
		switch ev.Kind {
		case "http_request":
			if ipOf(ev.Dst) != proxyIP {
				continue
			}
		case "http_response":
			if ipOf(ev.Src) != proxyIP {
				continue
			}
		}
		out = append(out, ev)
	}
	return out
}
