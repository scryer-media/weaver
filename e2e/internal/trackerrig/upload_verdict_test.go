// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"encoding/json"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
)

func strp(s string) *string { return &s }

func TestJudgePlanAndJob(t *testing.T) {
	l, _ := layoutOf("folder", false, folderFiles(true), "HYBRID", 0)
	plan := gqlPlan{Name: "folder", Format: "HYBRID", FileCount: l.FileCount, TotalBytes: l.TotalBytes, PieceLength: l.PieceLength, PieceCount: l.Pieces}
	if c := judgePlan("p", plan, l); !c[0].OK {
		t.Fatalf("a matching preview fails: %s", c[0].Detail)
	}
	off := plan
	off.PieceCount++
	if c := judgePlan("p", off, l); c[0].OK {
		t.Fatal("a preview with another piece count passes")
	}

	want := metainfoWant{Private: true, Source: "S", Trackers: [][]string{{"http://a.invalid/announce"}}, WebSeeds: []string{"https://w.invalid/"}}
	job := gqlUploadJob{ID: 4, Kind: "TORRENT", Name: "folder", Status: "CREATED", TotalBytes: plan.TotalBytes,
		Torrent: &gqlUploadTorrent{Format: "HYBRID", PieceLength: plan.PieceLength, TotalPieces: plan.PieceCount, Private: true,
			InfoHashV1: strp(strings.Repeat("a", 40)), InfoHashV2: strp(strings.Repeat("b", 64)), Source: strp("S"),
			Trackers: [][]string{{"http://a.invalid/announce"}}, WebSeeds: []string{"https://w.invalid/"}}}
	for _, c := range judgeJob("j", job, plan, want) {
		if !c.OK {
			t.Fatalf("a matching job fails %q: %s", c.Name, c.Detail)
		}
	}
	for name, mutate := range map[string]func(*gqlUploadJob){
		"failed":       func(j *gqlUploadJob) { j.Status = "FAILED" },
		"pieces":       func(j *gqlUploadJob) { j.Torrent.TotalPieces = 1 },
		"no v2 hash":   func(j *gqlUploadJob) { j.Torrent.InfoHashV2 = nil },
		"public":       func(j *gqlUploadJob) { j.Torrent.Private = false },
		"web seeds":    func(j *gqlUploadJob) { j.Torrent.WebSeeds = nil },
		"tracker tier": func(j *gqlUploadJob) { j.Torrent.Trackers = [][]string{{"http://b.invalid/announce"}} },
	} {
		bad := job
		tor := *job.Torrent
		bad.Torrent = &tor
		mutate(&bad)
		if !slices.ContainsFunc(judgeJob("j", bad, plan, want), func(c smokeCheck) bool { return !c.OK }) {
			t.Errorf("%s: passes", name)
		}
	}
}

func TestJudgeQbitLoad(t *testing.T) {
	v1, v2 := strings.Repeat("1", 40), strings.Repeat("2", 64)
	if !judgeQbitLoad("h", qbitHashes{Hash: v2[:40], V1: v1, V2: v2}, v1, v2).OK {
		t.Fatal("a hybrid under its cut v2 hash fails")
	}
	if judgeQbitLoad("h", qbitHashes{Hash: v1, V1: v1, V2: v2}, v1, v2).OK {
		t.Fatal("a hybrid under its v1 hash passes")
	}
	if !judgeQbitLoad("v1", qbitHashes{Hash: v1, V1: v1}, v1, "").OK {
		t.Fatal("a v1 torrent fails")
	}
}

func TestJudgeRefusal(t *testing.T) {
	body := []byte(`{"data":null,"errors":[{"message":"no","extensions":{"code":"TORRENT_LINK_LOOP"}}]}`)
	if !judgeRefusal("x", "TORRENT_LINK_LOOP", body).OK {
		t.Fatal("the code asked fails")
	}
	if judgeRefusal("x", "TORRENT_NO_FILES", body).OK {
		t.Fatal("another code passes")
	}
	if judgeRefusal("x", "TORRENT_NO_FILES", []byte(`{"data":{"createTorrentJob":{"id":1}}}`)).OK {
		t.Fatal("an answer with no error passes")
	}
}

func TestExpectedTaskOrder(t *testing.T) {
	jobs := []taskRef{{5, true}, {1, false}, {3, true}, {2, true}, {4, false}}
	if got := expectedTaskOrder(jobs, 256); !slices.Equal(got, []int{1, 4, 2, 3, 5}) {
		t.Fatalf("order %v", got)
	}
	// Past the cap the oldest settled go first.
	if got := expectedTaskOrder(jobs, 3); !slices.Equal(got, []int{1, 4, 5}) {
		t.Fatalf("capped %v", got)
	}
	tasks := []facadeTask{{TaskID: "1"}, {TaskID: "4"}, {TaskID: "2"}, {TaskID: "3"}, {TaskID: "5"}}
	if !judgeTaskList("l", tasks, jobs, 256).OK {
		t.Fatal("the order listed fails")
	}
	tasks[0], tasks[1] = tasks[1], tasks[0]
	if judgeTaskList("l", tasks, jobs, 256).OK {
		t.Fatal("another order passes")
	}
}

func TestJudgeFacadeTask(t *testing.T) {
	job := gqlUploadJob{ID: 7, Status: "CREATED", Torrent: &gqlUploadTorrent{Format: "V1", PieceLength: 65536, SourcePath: "/s"}}
	finished := int64(1)
	task := facadeTask{TaskID: "7", Status: "Finished", Format: "v1", PieceSize: 65536, SourcePath: "/s", TimeFinished: &finished}
	if c := judgeFacadeTask("t", task, job, 0); !c.OK {
		t.Fatalf("a finished task fails: %s", c.Detail)
	}
	task.PieceSize = 0
	if judgeFacadeTask("t", task, job, 0).OK {
		t.Fatal("a finished task reporting the asked size passes")
	}
	failed := gqlUploadJob{ID: 8, Status: "FAILED", ErrorCode: strp("TORRENT_INVALID_PIECE_SIZE"), Torrent: &gqlUploadTorrent{Format: "V1", PieceLength: 0, SourcePath: "/s"}}
	ft := facadeTask{TaskID: "8", Status: "Failed", Format: "v1", PieceSize: 12345, SourcePath: "/s", ErrorMessage: "bad size"}
	if c := judgeFacadeTask("t", ft, failed, 12345); !c.OK {
		t.Fatalf("a failed task with the asked size fails: %s", c.Detail)
	}
	ft.Status = "Finished"
	if judgeFacadeTask("t", ft, failed, 12345).OK {
		t.Fatal("a failed job shown finished passes")
	}
	if facadeStatus("CREATED", "TORRENT_SEED_FAILED") != "Failed" || facadeStatus("QUEUED", "") != "Queued" || facadeStatus("PREPARING", "") != "Running" {
		t.Fatal("facadeStatus maps a status wrong")
	}
}

func line(event, up, down, left string, at time.Time, raw string) announceLine {
	return announceLine{Action: "announce", Key: "k", InfoHash: "h", Event: event, Uploaded: up, Downloaded: down, Left: left, Status: 200, Time: at, Raw: raw}
}

func TestJudgeAnnounce(t *testing.T) {
	at := time.Unix(1000, 0)
	ok := line("started", "0", "0", "0", at, "")
	if !judgeAnnounce("a", ok, true, announceWant{"started", 0, 0, 0}).OK {
		t.Fatal("a started with zero counters fails")
	}
	if judgeAnnounce("a", line("started", "5", "0", "0", at, ""), true, announceWant{"started", 0, 0, 0}).OK {
		t.Fatal("a started with counters passes")
	}
	refused := ok
	refused.Status = 400
	if judgeAnnounce("a", refused, true, announceWant{"started", 0, 0, 0}).OK {
		t.Fatal("a refused announce passes")
	}
	if judgeAnnounce("a", ok, false, announceWant{"started", 0, 0, 0}).OK {
		t.Fatal("no announce passes")
	}
	if !judgeAnnounce("a", line("stopped", "9", "0", "0", at, ""), true, announceWant{"stopped", 9, 0, 0}).OK {
		t.Fatal("a stopped with its counters fails")
	}
	if !judgeAnnounce("a", line("stopped", "9", "0", "0", at, ""), true, announceWant{"stopped", -1, 0, 0}).OK {
		t.Fatal("an unchecked counter is checked")
	}
	lines := []announceLine{ok, {Action: "announce", Key: "other", InfoHash: "h"}, {Action: "scrape", Key: "k", InfoHash: "h"}}
	if got := uploadAnnounces(lines, "k", "H"); len(got) != 1 {
		t.Fatalf("uploadAnnounces kept %d", len(got))
	}
}

func TestJudgeNeverCompletedAndIntervals(t *testing.T) {
	t0 := time.Unix(1000, 0)
	lines := []announceLine{line("started", "0", "0", "0", t0, ""), line("", "5", "0", "0", t0.Add(300*time.Second), ""),
		line("stopped", "5", "0", "0", t0.Add(310*time.Second), ""), line("started", "0", "0", "0", t0.Add(320*time.Second), "")}
	if !judgeNeverCompleted("c", lines).OK {
		t.Fatal("no completed fails")
	}
	if judgeNeverCompleted("c", append(lines, line("completed", "0", "0", "0", t0, ""))).OK {
		t.Fatal("a completed passes")
	}
	if c := judgeIntervals("i", lines, minAnnounceGap); !c.OK || c.NotCompared {
		t.Fatalf("a regular announce at 300 s fails: %+v", c)
	}
	early := append(slices.Clone(lines), line("", "5", "0", "0", t0.Add(330*time.Second), ""))
	if judgeIntervals("i", early, minAnnounceGap).OK {
		t.Fatal("a regular announce 10 s after a started passes")
	}
	if !judgeIntervals("i", lines[:1], minAnnounceGap).NotCompared {
		t.Fatal("no regular announce is compared")
	}
}

func TestAnnounceShape(t *testing.T) {
	raw := func(q string) string { return `{"uri":"/announce/k?` + q + `"}` }
	t0 := time.Unix(1000, 0)
	plain := announceShape([]announceLine{line("started", "", "", "", t0, raw("info_hash=x&event=started&left=0&key=a")), line("", "", "", "", t0, raw("info_hash=x&left=0&key=a"))})
	same := announceShape([]announceLine{line("started", "", "", "", t0, raw("key=b&left=0&event=started&info_hash=y"))})
	if c := judgeSameShape("s", plain, same); !c.OK {
		t.Fatalf("the same names fail: %s", c.Detail)
	}
	more := announceShape([]announceLine{line("started", "", "", "", t0, raw("info_hash=y&event=started&left=0&key=b&supercrypto=1"))})
	if judgeSameShape("s", plain, more).OK {
		t.Fatal("an added parameter passes")
	}
	mixed := announceShape([]announceLine{line("started", "", "", "", t0, raw("info_hash=y&event=started&left=0&key=b")), line("started", "", "", "", t0, raw("info_hash=y&event=started"))})
	if judgeSameShape("s", plain, mixed).OK {
		t.Fatal("two shapes for one event pass")
	}
	if judgeSameShape("s", plain, map[string][]string{"completed": {"x"}}).OK {
		t.Fatal("nothing compared passes")
	}
}

func TestFindLeaks(t *testing.T) {
	secrets := map[string]string{"passkey": "ptrseeder00000000000000000000001", "short": "abc"}
	for _, text := range []string{
		"GET /announce/ptrseeder00000000000000000000001?x",
		`{"url":"http:\/\/h\/announce\/ptrseeder00000000000000000000001"}`,
	} {
		if got := findLeaks([]byte(text), secrets); !slices.Equal(got, []string{"passkey"}) {
			t.Errorf("%q: %v", text, got)
		}
	}
	if got := findLeaks([]byte("http://unit3d-proxy:6969 abc"), secrets); len(got) != 0 {
		t.Errorf("scheme, host and port leak: %v", got)
	}
	url := "http://unit3d-proxy:6969/announce/x?a=b"
	if got := findLeaks([]byte("tr="+urlQueryEscape(url)), map[string]string{"u": url}); len(got) != 1 {
		t.Errorf("a query-escaped URL is not found: %v", got)
	}
}

func urlQueryEscape(s string) string { return url.QueryEscape(s) }

func TestJudgeMagnet(t *testing.T) {
	clean := "magnet:?xt=urn:btih:" + strings.Repeat("a", 40) + "&dn=x"
	if !judgeMagnet("ADMIN", clean).OK {
		t.Fatal("a bare link fails")
	}
	seeded := clean + "&ws=https%3A%2F%2Fw.invalid%2F"
	if judgeMagnet("CONTROL", seeded+"&tr=http%3A%2F%2Ft.invalid%2Fannounce").OK {
		t.Fatal("a private link with a tracker passes")
	}
	if !judgeMagnet("ADMIN", seeded).OK {
		t.Fatal("a web seed fails the tracker check")
	}
	for _, torrent := range []string{"private", "public"} {
		if !judgeMagnetWebSeeds(torrent, "ADMIN", seeded).OK {
			t.Fatalf("%s: web seeds to ADMIN fail", torrent)
		}
		if judgeMagnetWebSeeds(torrent, "ADMIN", clean).OK {
			t.Fatalf("%s: no web seed to ADMIN passes", torrent)
		}
		for _, scope := range []string{"CONTROL", "READ"} {
			if !judgeMagnetWebSeeds(torrent, scope, clean).OK {
				t.Fatalf("%s %s: no web seed fails", torrent, scope)
			}
			if judgeMagnetWebSeeds(torrent, scope, seeded).OK {
				t.Fatalf("%s %s: a web seed passes", torrent, scope)
			}
		}
	}
	if judgeMagnet("READ", "not a magnet").OK {
		t.Fatal("not a magnet link passes")
	}
	pub := clean + "&tr=" + url.QueryEscape("http://t.invalid/announce")
	if !judgePublicMagnet("CONTROL", pub, []string{"http://t.invalid/announce"}, true).OK {
		t.Fatal("a public link naming its tracker to CONTROL fails")
	}
	if judgePublicMagnet("READ", pub, []string{"http://t.invalid/announce"}, false).OK {
		t.Fatal("a public link naming its tracker to READ passes")
	}
}

func TestJudgeTorrentRoute(t *testing.T) {
	seed := "https://u:pw@w.invalid/f/?t=1#x"
	stripped := webSeedWithoutSecrets(seed)
	if stripped != "https://w.invalid/f/" {
		t.Fatalf("stripped %q", stripped)
	}
	build := func(web string) []byte {
		return bencOrdered([]kv{{"announce", "http://t.invalid/a"}, {"info", []kv{{"length", 1}, {"name", "x"}}}, {"url-list", web}})
	}
	made, shown := build(seed), build(stripped)
	if c := judgeTorrentRoute("CONTROL", httpAnswer{Status: 200, Body: shown}, made, []string{stripped}); !c.OK {
		t.Fatalf("a stripped copy fails: %s", c.Detail)
	}
	if judgeTorrentRoute("CONTROL", httpAnswer{Status: 200, Body: made}, made, []string{stripped}).OK {
		t.Fatal("the web seed's secrets pass to CONTROL")
	}
	if !judgeTorrentRoute("ADMIN", httpAnswer{Status: 200, Body: made}, made, nil).OK {
		t.Fatal("the made file to ADMIN fails")
	}
	if !judgeTorrentRoute("READ", httpAnswer{Status: 403, Body: []byte(`{"code":"FORBIDDEN","error":"x"}`)}, made, nil).OK {
		t.Fatal("READ's refusal fails")
	}
	if judgeTorrentRoute("READ", httpAnswer{Status: 200, Body: made}, made, nil).OK {
		t.Fatal("the file to READ passes")
	}
}

func TestTrackerShownToRead(t *testing.T) {
	for in, want := range map[string]string{
		"http://t.invalid:6969/announce/ptrkey?pk=1": "http://t.invalid:6969/…",
		"https://user:pw@t.invalid/announce":         "https://t.invalid:443/…",
		"http://t.invalid/":                          "http://t.invalid:80/…",
		"udp://u.invalid:80/announce":                "udp://u.invalid:80/…",
		"udp://u.invalid/announce":                   "udp://u.invalid/…",
		"http://[::1]:6969/a":                        "http://[::1]:6969/…",
		"not a url":                                  "…",
	} {
		if got := trackerShownToRead(in); got != want {
			t.Errorf("%q: got %q, want %q", in, got, want)
		}
	}
}

// privacyRun3 is the answer each scope read in a real run (uploadJob and
// the creator facade's status), with the rig's own values.
func privacyRun3(trackerA, webSeed string) map[string]struct {
	trackers []string
	seeds    []string
} {
	return map[string]struct {
		trackers []string
		seeds    []string
	}{
		"ADMIN":   {[]string{trackerA}, []string{webSeed}},
		"CONTROL": {[]string{trackerA}, []string{"https://webseed.invalid/files/"}},
		"READ":    {[]string{"http://tracker-a.invalid:6969/…"}, []string{"https://webseed.invalid/files/"}},
	}
}

func TestJudgeJobAndFacadeScope(t *testing.T) {
	trackerA := "http://tracker-a.invalid:6969/announce/e2eprivatepasskey000000000000001"
	webSeed := "https://seeduser:e2eseedpassword0001@webseed.invalid/files/?token=e2eseedtoken0000000001#part"
	secrets := map[string]string{
		"e2e-tracker-passkey":      "e2eprivatepasskey000000000000001",
		"tracker URL with passkey": trackerA,
		"e2e-seed-password":        "e2eseedpassword0001",
		"e2e-seed-token":           "e2eseedtoken0000000001",
		"web seed with secrets":    webSeed,
	}
	control := map[string]string{
		"e2e-seed-password":     secrets["e2e-seed-password"],
		"e2e-seed-token":        secrets["e2e-seed-token"],
		"web seed with secrets": webSeed,
	}
	made := [][]string{{trackerA}}
	seeds := []string{webSeed}
	allOK := func(t *testing.T, what string, cs []smokeCheck, want bool) {
		t.Helper()
		ok := true
		for _, c := range cs {
			ok = ok && c.OK
		}
		if ok != want {
			t.Fatalf("%s: passed %t, want %t: %+v", what, ok, want, cs)
		}
	}
	jobOf := func(tr, ws []string) ([]byte, *gqlUploadTorrent) {
		job := &gqlUploadTorrent{Trackers: [][]string{tr}, WebSeeds: ws}
		raw, _ := json.Marshal(job)
		return raw, job
	}
	facadeOf := func(tr, ws []string) []byte {
		raw, _ := json.Marshal([]facadeTask{{TaskID: "1", Trackers: tr, URLSeeds: ws}})
		return raw
	}
	for scope, seen := range privacyRun3(trackerA, webSeed) {
		raw, job := jobOf(seen.trackers, seen.seeds)
		allOK(t, scope+" uploadJob as Weaver answers", judgeJobScope(scope, raw, job, made, seeds, secrets, control), true)
		allOK(t, scope+" facade as Weaver answers", judgeFacadeScope(scope, 200, facadeOf(seen.trackers, seen.seeds), made, seeds, secrets, control), true)
	}
	// READ given the tracker as made, or the path behind a marker: fails.
	for _, tr := range []string{trackerA, "http://tracker-a.invalid:6969/announce/<redacted>", "http://tracker-a.invalid:6969"} {
		raw, job := jobOf([]string{tr}, []string{"https://webseed.invalid/files/"})
		allOK(t, "READ uploadJob tracker "+tr, judgeJobScope("READ", raw, job, made, seeds, secrets, control), false)
		allOK(t, "READ facade tracker "+tr, judgeFacadeScope("READ", 200, facadeOf([]string{tr}, []string{"https://webseed.invalid/files/"}), made, seeds, secrets, control), false)
	}
	// CONTROL given the web seed's secrets, or the tracker redacted: fails.
	raw, job := jobOf([]string{trackerA}, []string{webSeed})
	allOK(t, "CONTROL web seed whole", judgeJobScope("CONTROL", raw, job, made, seeds, secrets, control), false)
	allOK(t, "CONTROL facade web seed whole", judgeFacadeScope("CONTROL", 200, facadeOf([]string{trackerA}, []string{webSeed}), made, seeds, secrets, control), false)
	raw, job = jobOf([]string{"http://tracker-a.invalid:6969/…"}, []string{"https://webseed.invalid/files/"})
	allOK(t, "CONTROL tracker redacted", judgeJobScope("CONTROL", raw, job, made, seeds, secrets, control), false)
	// ADMIN given the web seed stripped: fails. No torrent, or a refusal: fails.
	raw, job = jobOf([]string{trackerA}, []string{"https://webseed.invalid/files/"})
	allOK(t, "ADMIN web seed stripped", judgeJobScope("ADMIN", raw, job, made, seeds, secrets, control), false)
	allOK(t, "no torrent", judgeJobScope("READ", []byte(`{}`), nil, made, seeds, secrets, control), false)
	allOK(t, "facade refused", judgeFacadeScope("READ", 403, nil, made, seeds, secrets, control), false)
}

func TestUploadCaseForms(t *testing.T) {
	c := uploadCases()[0]
	f := c.form()
	if f.Get("trackers") != uploadTrackerA+"||"+uploadTrackerB || f.Get("format") != "v1" || f.Get("startSeeding") != "false" {
		t.Fatalf("form %v", f)
	}
	if got := folderFiles(true); len(got) != 3 {
		t.Fatalf("folder without dot files: %v", got)
	}
	if got := folderFiles(false); len(got) != 4 {
		t.Fatalf("folder with dot files: %v", got)
	}
	for _, c := range uploadCases() {
		if _, ok := c.want(); !ok {
			t.Errorf("%s: a piece size Weaver refuses", c.Label)
		}
	}
	a, b := uploadSHA1("x", 100), uploadSHA1("x", 100)
	if a != b || a == uploadSHA1("y", 100) {
		t.Fatal("payloads are not a function of their path")
	}
}

func TestLeecherDone(t *testing.T) {
	const size = 5000000
	// Run 2's reading: whole, but the tick that counts the bytes has not
	// come yet.
	if leecherDone(qbitTorrent{Progress: 1, Downloaded: 0}, size) {
		t.Fatal("a leecher whose downloaded is not yet counted is done")
	}
	if leecherDone(qbitTorrent{Progress: 1, Downloaded: size - 16384}, size) {
		t.Fatal("a leecher counting part of the payload is done")
	}
	if leecherDone(qbitTorrent{Progress: 0.99, Downloaded: size}, size) {
		t.Fatal("a leecher short of the payload is done")
	}
	if !leecherDone(qbitTorrent{Progress: 1, Downloaded: size}, size) || !leecherDone(qbitTorrent{Progress: 1, Downloaded: size + 16384}, size) {
		t.Fatal("a whole leecher counting the payload is not done")
	}
}
