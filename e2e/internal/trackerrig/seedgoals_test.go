// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A client's list shows a download complete before it shows the bytes, and
// the client under test counts an upload a moment after it is sent. Either
// reading still in motion must not pass for a finished download that left
// the client short of its goal.
func TestFinishedShortWaitsForSettledReadings(t *testing.T) {
	const payload = 67108864
	seeding := func(uploaded int64) clientStatus {
		return clientStatus{Uploaded: uploaded, Downloaded: payload, Ratio: float64(uploaded) / payload}
	}
	cases := []struct {
		name      string
		l         leecherSeen
		st        clientStatus
		base      int64
		announced bool
		wanted    bool
	}{
		{"complete in the list, no bytes counted yet, the client's upload not counted yet",
			leecherSeen{complete: true, took: 0}, seeding(payload), payload, false, false},
		{"complete with part of the bytes counted",
			leecherSeen{complete: true, took: payload / 2}, seeding(payload + payload/2), payload, false, false},
		{"the downloader settled, the client's upload not counted yet",
			leecherSeen{complete: true, took: payload}, seeding(payload), payload, false, false},
		{"still downloading",
			leecherSeen{complete: false, took: payload / 2}, seeding(payload + payload/2), payload, false, false},
		{"both settled, the client at its goal",
			leecherSeen{complete: true, took: payload}, seeding(2 * payload), payload, false, false},
		{"both settled, the client under its goal",
			leecherSeen{complete: true, took: payload},
			clientStatus{Uploaded: 2 * payload, Downloaded: payload + 16384, Ratio: 1.9995}, payload, false, true},
		{"the client's announces settled, its list short of what the downloader took",
			leecherSeen{complete: true, took: payload}, seeding(2*payload - 65536), payload, true, true},
		{"the client's announces settled, the downloader's bytes not counted yet",
			leecherSeen{complete: true, took: payload / 2}, seeding(payload + payload/2), payload, true, false},
		{"the client's announces settled, its list at the goal",
			leecherSeen{complete: true, took: payload}, seeding(2 * payload), payload, true, false},
	}
	for _, c := range cases {
		if got := finishedShort(c.l, c.st, c.base, payload, 2, c.announced); got != c.wanted {
			t.Errorf("%s: finishedShort = %t, want %t", c.name, got, c.wanted)
		}
	}
}

// The client's announces settle a wait only once they report every byte the
// downloader took, after it completed, and one more follows.
func TestUploadAnnouncedNeedsEveryByteAndOneMore(t *testing.T) {
	line := func(key, event, uploaded, left string) announceLine {
		return announceLine{Action: "announce", Key: key, Event: event, Uploaded: uploaded, Left: left}
	}
	list := []announceLine{
		line("client", "", "100", "0"),
		line("leecher", "started", "0", "100"),
		line("client", "", "150", "0"), // before the completed
		line("leecher", "completed", "0", "0"),
		line("client", "", "190", "0"), // short of the 100 taken
		line("client", "", "200", "0"),
		{Action: "health"},
		line("leecher", "", "0", "0"),
		line("client", "", "200", "0"),
	}
	for n := range list {
		if uploadAnnounced(list[:n], 1, "client", "leecher", 100) {
			t.Fatalf("settled by the first %d lines", n)
		}
	}
	if !uploadAnnounced(list, 1, "client", "leecher", 100) {
		t.Fatal("not settled by the whole log")
	}
	if uploadAnnounced(list, 1, "client", "leecher", 101) {
		t.Fatal("settled one byte short")
	}
	if uploadAnnounced(list, 1, "client", "another", 100) {
		t.Fatal("settled by another downloader's completed")
	}
	if uploadAnnounced(list, len(list)+1, "client", "leecher", 100) {
		t.Fatal("settled by lines before the mark")
	}
}

func TestGoalBytes(t *testing.T) {
	cases := []struct {
		goal       float64
		downloaded int64
		want       int64
	}{
		{2, 67108864, 134217728},
		{2, 67125248, 134250496},
		{1.5, 3, 5}, // 4.5 rounds up
		{2, 0, 0},
	}
	for _, c := range cases {
		if got := goalBytes(c.goal, c.downloaded); got != c.want {
			t.Errorf("goalBytes(%v, %d) = %d, want %d", c.goal, c.downloaded, got, c.want)
		}
	}
}

func TestParseUnit3DCredit(t *testing.T) {
	row := "1\t134217728\t134217728\t134217728\t67108864\t67108864\t67108864\t1\t1\t412\t134217728\t67108864\t1\n"
	c, err := parseUnit3DCredit(row)
	if err != nil {
		t.Fatal(err)
	}
	if !c.Record || c.TorrentUploaded == nil || *c.TorrentUploaded != 134217728 || *c.TorrentDownloaded != 67108864 ||
		c.Reported != 134217728 || c.ReportedDown != 67108864 || !c.Seeder || !c.Active || c.SeedSeconds != 412 ||
		c.AccountUploaded != 134217728 || c.InSwarmSeconds != nil {
		t.Fatalf("parsed %+v", c)
	}
	// No history row yet: the LEFT JOIN's COALESCE zeros.
	c, err = parseUnit3DCredit("0\t0\t0\t0\t0\t0\t0\t0\t0\t0\t0\t0\t0")
	if err != nil || c.Record || c.Seeder {
		t.Fatalf("empty row parsed %+v, %v", c, err)
	}
	for _, bad := range []string{"", "1\t2\t3", "1\t134217728\tx\t0\t0\t0\t0\t0\t0\t0\t0\t0\t0"} {
		if _, err := parseUnit3DCredit(bad); err == nil {
			t.Errorf("parseUnit3DCredit(%q) accepted", bad)
		}
	}
}

func TestParseOcelotCredit(t *testing.T) {
	// One peer row, complete (remaining 0) and active; 128 MiB credited to
	// the account; one hour of Gazelle seed-time history.
	c, err := parseOcelotCredit("1\t134217728\t67108864\t0\t1\t655\t134217728\t67108864\t1\t1\n")
	if err != nil {
		t.Fatal(err)
	}
	if !c.Record || c.TorrentUploaded != nil || c.Reported != 134217728 || !c.Seeder || !c.Active ||
		c.SeedSeconds != 3600 || c.InSwarmSeconds == nil || *c.InSwarmSeconds != 655 || c.AccountDownloaded != 67108864 {
		t.Fatalf("parsed %+v", c)
	}
	// Stopped: the row stays, inactive, so not listed as a seeder.
	c, err = parseOcelotCredit("1\t134217728\t67108864\t0\t0\t700\t134217728\t67108864\t0\t0")
	if err != nil || c.Seeder || c.Active {
		t.Fatalf("inactive row parsed %+v, %v", c, err)
	}
	// Still leeching: remaining > 0.
	c, _ = parseOcelotCredit("1\t0\t1000\t5000\t1\t10\t0\t1000\t0\t0")
	if c.Seeder {
		t.Fatalf("a leeching row read as a seeder: %+v", c)
	}
	if _, err := parseOcelotCredit("1\t2"); err == nil {
		t.Error("short Ocelot row accepted")
	}
}

func TestCreditUploaded(t *testing.T) {
	up, down := int64(500), int64(100)
	unit3d := trackerCredit{TorrentUploaded: &up, TorrentDownloaded: &down, AccountUploaded: 9000, AccountDownloaded: 9000}
	if got := unit3d.uploaded(trackerCredit{AccountUploaded: 1000}); got != 500 {
		t.Errorf("per-torrent credit: got %d, want 500", got)
	}
	ocelot := trackerCredit{AccountUploaded: 1500, AccountDownloaded: 300}
	base := trackerCredit{AccountUploaded: 1000, AccountDownloaded: 200}
	if got := ocelot.uploaded(base); got != 500 {
		t.Errorf("account gain: got %d, want 500", got)
	}
	if got := ocelot.downloaded(base); got != 100 {
		t.Errorf("account download gain: got %d, want 100", got)
	}
}

func goalList(completed time.Time, items ...goalAnnounce) []goalAnnounce {
	for i := range items {
		if items[i].at.IsZero() {
			items[i].at = completed.Add(time.Duration(i) * time.Minute)
		}
		items[i].At = mdt(items[i].at)
	}
	return items
}

func failedChecks(checks []smokeCheck) []string {
	var out []string
	for _, c := range checks {
		if !c.OK {
			out = append(out, c.Name+": "+c.Detail)
		}
	}
	return out
}

func TestJudgeGoalAnnouncesRatio(t *testing.T) {
	done := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	const size = 1000
	good := goalList(done,
		goalAnnounce{Event: "started", Left: size},
		goalAnnounce{Event: "completed", Downloaded: size},
		goalAnnounce{Event: "plain", Uploaded: size, Downloaded: size},
		goalAnnounce{Event: "stopped", Uploaded: 2010, Downloaded: size},
	)
	if bad := failedChecks(judgeGoalAnnounces("wire", good, seedGoal{Ratio: 2}, done, 2010)); len(bad) != 0 {
		t.Fatalf("good sequence failed: %v", bad)
	}
	// A stopped before the goal, then another.
	early := goalList(done,
		goalAnnounce{Event: "started", Left: size},
		goalAnnounce{Event: "stopped", Uploaded: 1500, Downloaded: size},
		goalAnnounce{Event: "started"},
		goalAnnounce{Event: "stopped", Uploaded: 2000, Downloaded: size},
	)
	bad := failedChecks(judgeGoalAnnounces("wire", early, seedGoal{Ratio: 2}, done, 2000))
	if len(bad) != 3 {
		t.Fatalf("early stop: want the count, the goal and the figure checks failed, got %v", bad)
	}
	// No stopped at all: only the count check, failed.
	none := goalList(done, goalAnnounce{Event: "started"})
	checks := judgeGoalAnnounces("tracker log", none, seedGoal{Ratio: 2}, done, 0)
	if len(checks) != 1 || checks[0].OK {
		t.Fatalf("no stopped: %+v", checks)
	}
	// The figure differs from the client's.
	if bad := failedChecks(judgeGoalAnnounces("wire", good, seedGoal{Ratio: 2}, done, 2011)); len(bad) != 1 ||
		!strings.Contains(bad[0], "final upload figure") {
		t.Fatalf("figure mismatch: %v", bad)
	}
}

func TestJudgeGoalAnnouncesSeedTime(t *testing.T) {
	done := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	list := []goalAnnounce{
		{Event: "started", at: done.Add(-time.Minute)},
		{Event: "completed", at: done},
		{Event: "stopped", Uploaded: 0, at: done.Add(6*time.Minute + time.Second)},
	}
	if bad := failedChecks(judgeGoalAnnounces("wire", list, seedGoal{SeedMinutes: 6}, done, 0)); len(bad) != 0 {
		t.Fatalf("on-time stop failed: %v", bad)
	}
	list[2].at = done.Add(5 * time.Minute)
	if bad := failedChecks(judgeGoalAnnounces("wire", list, seedGoal{SeedMinutes: 6}, done, 0)); len(bad) != 1 ||
		!strings.Contains(bad[0], "seed-time goal") {
		t.Fatalf("early stop: %v", bad)
	}
}

func TestLeafMatchesAndGoalLeaves(t *testing.T) {
	if !leafMatches(gqlLeaf{State: "OFF"}, 0) || leafMatches(gqlLeaf{State: "SET", Value: 2.0}, 0) {
		t.Error("off leaf")
	}
	if !leafMatches(gqlLeaf{State: "SET", Value: 2.0}, 2) || leafMatches(gqlLeaf{State: "SET", Value: 1.5}, 2) ||
		leafMatches(gqlLeaf{State: "INHERIT"}, 2) {
		t.Error("set leaf")
	}
	ratio := goalLeaves(seedGoal{Ratio: 2})
	if ratio["ratioGoal"].(map[string]any)["value"] != 2.0 || ratio["seedTimeGoalMinutes"].(map[string]any)["state"] != "OFF" ||
		ratio["action"].(map[string]any)["value"] != "STOP" || ratio["inactiveGoalMinutes"].(map[string]any)["state"] != "OFF" {
		t.Errorf("ratio leaves %v", ratio)
	}
	seed := goalLeaves(seedGoal{SeedMinutes: 6})
	if seed["seedTimeGoalMinutes"].(map[string]any)["value"] != 6 || seed["ratioGoal"].(map[string]any)["state"] != "OFF" {
		t.Errorf("seed-time leaves %v", seed)
	}
}

func TestComparisonTable(t *testing.T) {
	up, short, over := int64(2000), int64(0), int64(10)
	ratio, progress, complete := 2.0, 1.0, true
	all := &seedGoalsResult{Profile: "private-tracker-unit3d", Scenario: scenarioRatio, Runs: []*seedGoalRun{
		{Client: "weaver", Passed: true, PayloadBytes: 1000, Stop: &clientStatus{Uploaded: 2000, Downloaded: 1000, Ratio: 2},
			Final: &clientStatus{Uploaded: 2000}, OvershootBytes: &over, Leecher2Progress: &progress, Leecher2Complete: &complete,
			Baseline: &trackerCredit{}, Credit: &trackerCredit{SeedSeconds: 60, SeedSource: "history.seedtime"},
			CreditAfterLeecher1: &trackerCredit{TorrentUploaded: &up, Seeder: true},
			CreditedUploaded:    &up, CreditedRatio: &ratio, CreditShortBytes: &short,
			LogAnnounces: []goalAnnounce{{Event: "started"}, {Event: "stopped"}}},
		// A run that failed early: every missing field prints "-".
		{Client: "qbittorrent", Error: "boom"},
	}}
	table := comparisonTable(all)
	for _, want := range []string{"weaver", "qbittorrent", "2.0000", "2: started,stopped", "true (1.0000)"} {
		if !strings.Contains(table, want) {
			t.Errorf("table lacks %q:\n%s", want, table)
		}
	}
	lines := strings.Split(strings.TrimSpace(table), "\n")
	if len(lines) < 10 {
		t.Fatalf("table too short:\n%s", table)
	}
}

func envFile(t *testing.T, path string) map[string]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	out := map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			k, v, ok = strings.Cut(line, " = ")
		}
		if ok {
			out[strings.TrimSpace(k)] = strings.Trim(strings.TrimSpace(v), `"`)
		}
	}
	return out
}

// The seed-goal tracker configs: a 300 s interval that UNIT3D-Announce's
// config.rs accepts, everything else as the rig's own config.
func TestSeedGoalTrackerConfigs(t *testing.T) {
	repo := filepath.Join("..", "..")
	rigEnv := envFile(t, filepath.Join(repo, "services", "ptr-unit3d", ".env.rig"))
	env := envFile(t, filepath.Join(repo, "services", "ptr-unit3d", ".env.seedgoals"))
	n := func(k string) int {
		v, err := strconv.Atoi(env[k])
		if err != nil {
			t.Fatalf("%s=%q", k, env[k])
		}
		return v
	}
	if !(n("ANNOUNCE_MIN_ENFORCED") <= n("ANNOUNCE_MIN") && n("ANNOUNCE_MIN") <= n("ANNOUNCE_MAX") && n("ANNOUNCE_MAX") < n("ACTIVE_PEER_TTL")) {
		t.Errorf("config.rs ordering broken: %v", env)
	}
	if n("ANNOUNCE_MIN") != 300 || n("ANNOUNCE_MAX") != 300 {
		t.Errorf("interval %d..%d, want 300", n("ANNOUNCE_MIN"), n("ANNOUNCE_MAX"))
	}
	for k, v := range rigEnv {
		if strings.HasPrefix(k, "ANNOUNCE_") {
			continue
		}
		if env[k] != v {
			t.Errorf("%s: .env.seedgoals %q, .env.rig %q", k, env[k], v)
		}
	}
	if len(env) != len(rigEnv) {
		t.Errorf(".env.seedgoals has %d keys, .env.rig %d", len(env), len(rigEnv))
	}

	conf := envFile(t, filepath.Join(repo, "services", "ptr-ocelot", "ocelot-seedgoals.conf"))
	base := envFile(t, filepath.Join(repo, "services", "ptr-ocelot", "ocelot.conf"))
	if conf["announce_interval"] != "300" || conf["peers_timeout"] != "1200" {
		t.Errorf("ocelot-seedgoals.conf: interval %q, peers_timeout %q", conf["announce_interval"], conf["peers_timeout"])
	}
	for k, v := range base {
		if k == "announce_interval" || k == "peers_timeout" {
			continue
		}
		if conf[k] != v {
			t.Errorf("%s: ocelot-seedgoals.conf %q, ocelot.conf %q", k, conf[k], v)
		}
	}
}

// The sleep cases cross their goal only with the freeze counted, and the
// consecutive ones sit either side of the 5 minute break.
func TestSleepCases(t *testing.T) {
	for name, sc := range sleepCases {
		if sc.Name != name {
			t.Errorf("%s named %s", name, sc.Name)
		}
		awakeBefore := sc.AwakeMinutes
		if awakeBefore+sc.FreezeMinutes >= sc.GoalMinutes {
			t.Errorf("%s: the goal is met before the wake (%d awake + %d frozen >= %d)", name, awakeBefore, sc.FreezeMinutes, sc.GoalMinutes)
		}
		freeze := time.Duration(sc.FreezeMinutes) * time.Minute
		switch name {
		case "seedtime-sleep":
			if sc.Counting != countingCumulative || sc.WeaverOnly || 2*awakeBefore >= sc.GoalMinutes {
				t.Errorf("%s: %+v; the awake time alone must fall short of the goal", name, sc)
			}
		case "continuous-sleep":
			if sc.Counting != countingConsecutive || freeze <= continuousBreak || !sc.WeaverOnly {
				t.Errorf("%s: %+v", name, sc)
			}
		case "continuous-short":
			if sc.Counting != countingConsecutive || freeze >= continuousBreak || !sc.WeaverOnly {
				t.Errorf("%s: %+v", name, sc)
			}
		default:
			t.Errorf("unexpected case %s", name)
		}
	}
}

func TestCounted(t *testing.T) {
	run := int64(40)
	st := clientStatus{SeedingSeconds: 400, ConsecutiveSeconds: &run}
	if counted(st, countingCumulative) != 400 || counted(st, countingConsecutive) != 40 {
		t.Errorf("counted %+v", st)
	}
	if counted(clientStatus{SeedingSeconds: 9}, countingConsecutive) != 9 {
		t.Error("no run figure: falls back to the cumulative one")
	}
	leaves := goalLeaves(seedGoal{SeedMinutes: 10, Counting: countingConsecutive})
	if leaves["seedTimeCounting"].(map[string]any)["value"] != countingConsecutive {
		t.Errorf("counting leaf %v", leaves["seedTimeCounting"])
	}
	if goalLeaves(seedGoal{SeedMinutes: 10})["seedTimeCounting"].(map[string]any)["value"] != countingCumulative {
		t.Error("default counting is cumulative")
	}
}

// The Ocelot proxy forwards on the tracker's port: only the client's leg
// (to and from the proxy's address) is kept.
func TestClientLeg(t *testing.T) {
	capture := []sniffLine{
		{Kind: "capture_start"},
		{Kind: "http_request", Conn: "a", Src: "192.168.32.1:5000", Dst: "192.168.32.11:34000"},
		{Kind: "http_request", Conn: "b", Src: "192.168.32.11:6000", Dst: "192.168.32.10:34000"},
		{Kind: "http_response", Conn: "b", Src: "192.168.32.10:34000", Dst: "192.168.32.11:6000"},
		{Kind: "http_response", Conn: "a", Src: "192.168.32.11:34000", Dst: "192.168.32.1:5000"},
	}
	got := clientLeg(capture, "192.168.32.11")
	if len(got) != 3 || got[0].Kind != "capture_start" || got[1].Conn != "a" || got[2].Conn != "a" {
		t.Fatalf("kept %+v", got)
	}
}

// The proxy capture of a seed-goal run, in the shape the sniffer writes it
// (run 7, cut down, passkeys replaced): the start and stats lines before
// the mark, Weaver's started and completed exchanges with the proxy, the
// proxy's own leg to the tracker (opaque), and a leecher's announce under
// another passkey. The client's announces come back, read through the mark,
// only when the leg is chosen by the proxy's address.
func TestWireAnnouncesReadThroughTheCaptureMark(t *testing.T) {
	const (
		weaverKey  = "weaverpasskey000000000000000000a"
		leecherKey = "leecherpasskey00000000000000000b"
		proxyIP    = "10.250.198.28"
	)
	request := func(at, src, event, key, left string) string {
		conn := src + `<->` + proxyIP + ":6969"
		return `{"time":"` + at + `","kind":"http_request","conn":"` + conn + `","src":"` + src + `","dst":"` + proxyIP + `:6969","method":"GET","uri":"/announce/` + key +
			`?info_hash=%2F%0DP%03LS%09%28%F3%29v%99m%02%D9%11bR%B8d&peer_id=-WV0179-Xv5o29.ZsmY3&event=` + event +
			`&port=25817&uploaded=0&downloaded=0&left=` + left + `&compact=1","headers":{"host":"unit3d-proxy:6969","user-agent":"Weaver/0.17.9"}}`
	}
	response := func(at, src string) string {
		conn := src + `<->` + proxyIP + ":6969"
		return `{"time":"` + at + `","kind":"http_response","conn":"` + conn + `","src":"` + proxyIP + `:6969","dst":"` + src + `","status":200,"answer":{"interval":300}}`
	}
	opaque := `{"time":"2026-12-10T02:43:13.866756736Z","kind":"opaque","conn":"10.250.198.28:55474<->10.250.198.27:6970","src":"10.250.198.28:55474","dst":"10.250.198.27:6970","plaintext":false,"first_bytes":"474554202f616e6e6f756e63652f7074"}`
	before := []string{
		`{"time":"2026-12-10T02:42:46.685808686Z","kind":"start","conn":"","src":"","dst":"","note":"AF_PACKET open; following ports []; tracker HTTP ports [6969]"}`,
		`{"time":"2026-12-10T02:42:48.686920422Z","kind":"capture_stats","conn":"","src":"","dst":"","packets":19,"drops":0}`,
	}
	after := []string{
		`{"time":"2026-12-10T02:42:50.687338779Z","kind":"capture_stats","conn":"","src":"","dst":"","packets":23,"drops":0}`,
		request("2026-12-10T02:43:13.863652552Z", "10.250.198.4:38704", "started", weaverKey, "67108864"),
		opaque,
		response("2026-12-10T02:43:13.867264364Z", "10.250.198.4:38704"),
		request("2026-12-10T02:43:14.153003504Z", "10.250.198.4:38714", "completed", weaverKey, "0"),
		response("2026-12-10T02:43:14.155073349Z", "10.250.198.4:38714"),
		request("2026-12-10T02:43:15.091678463Z", "10.250.198.21:51751", "started", leecherKey, "67108864"),
		response("2026-12-10T02:43:15.093Z", "10.250.198.21:51751"),
	}
	path := filepath.Join(t.TempDir(), "sniff-proxy-sg.jsonl")
	if err := os.WriteFile(path, []byte(strings.Join(before, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mark, err := captureMark(path)
	if err != nil {
		t.Fatal(err)
	}
	if mark != len(before) {
		t.Fatalf("mark %d, want %d", mark, len(before))
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(strings.Join(after, "\n") + "\n"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	capture, err := readCaptureFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(capture) != len(before)+len(after) {
		t.Fatalf("read %d lines, want %d", len(capture), len(before)+len(after))
	}

	got := wireAnnounces(capture, mark, proxyIP, weaverKey, unit3dRoute)
	var events []string
	for _, a := range got {
		events = append(events, a.Event+" "+strconv.Itoa(a.Status))
	}
	if strings.Join(events, ", ") != "started 200, completed 200" {
		t.Fatalf("wire announces %q, want started and completed, each answered 200", events)
	}
	// The proxy's service name is no address: no request is sent to it.
	if got := wireAnnounces(capture, mark, "unit3d-proxy", weaverKey, unit3dRoute); len(got) != 0 {
		t.Fatalf("a service name selected %d announces", len(got))
	}
	// A mark past every line reads nothing.
	if got := wireAnnounces(capture, len(capture)+5, proxyIP, weaverKey, unit3dRoute); len(got) != 0 {
		t.Fatalf("a mark past the end read %d announces", len(got))
	}
}
