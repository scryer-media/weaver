// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The upload stages' verdicts: each a pure function of what the stage read
// from the other side's own record, with passing and failing samples in
// upload_verdict_test.go.

// ---- plan, job and file ----------------------------------------------------------

// judgePlan holds Weaver's dry-run preview to the layout the flow expects.
func judgePlan(label string, plan gqlPlan, l expectedLayout) []smokeCheck {
	ok := plan.Name == l.Name && plan.SingleFile == l.SingleFile && plan.Format == l.Format &&
		plan.FileCount == l.FileCount && plan.TotalBytes == l.TotalBytes && plan.PieceLength == l.PieceLength && plan.PieceCount == l.Pieces
	return []smokeCheck{{Name: label + ": the dry-run preview is the expected layout", OK: ok,
		Detail: fmt.Sprintf("preview %+v; expected name %q single %t format %s files %d bytes %d piece %d pieces %d",
			plan, l.Name, l.SingleFile, l.Format, l.FileCount, l.TotalBytes, l.PieceLength, l.Pieces)}}
}

// judgeJob holds a made job to the preview Weaver gave for the same input
// and to what the flow asked.
func judgeJob(label string, job gqlUploadJob, plan gqlPlan, want metainfoWant) []smokeCheck {
	t := job.Torrent
	if t == nil {
		return []smokeCheck{{Name: label + ": the job is a torrent job", OK: false, Detail: fmt.Sprintf("job %d kind %s has no torrent", job.ID, job.Kind)}}
	}
	v1, v2 := deref(t.InfoHashV1), deref(t.InfoHashV2)
	hashes := (len(v1) == 40) == formatHasV1(plan.Format) && (len(v2) == 64) == formatHasV2(plan.Format)
	return []smokeCheck{
		{Name: label + ": the job is created", OK: job.Status == "CREATED" && job.Kind == "TORRENT",
			Detail: fmt.Sprintf("job %d %s %s, error %s %s", job.ID, job.Kind, job.Status, deref(job.ErrorCode), deref(job.ErrorText))},
		{Name: label + ": the job matches the preview: piece length, piece count, total size, format", OK: t.PieceLength == plan.PieceLength &&
			t.TotalPieces == plan.PieceCount && job.TotalBytes == plan.TotalBytes && t.Format == plan.Format && job.Name == plan.Name,
			Detail: fmt.Sprintf("job name %q piece %d pieces %d bytes %d format %s; preview %+v", job.Name, t.PieceLength, t.TotalPieces, job.TotalBytes, t.Format, plan)},
		{Name: label + ": the job holds the hashes its format has", OK: hashes, Detail: fmt.Sprintf("v1 %q v2 %q format %s", v1, v2, plan.Format)},
		{Name: label + ": the job keeps the options asked", OK: t.Private == want.Private && deref(t.Source) == want.Source &&
			deref(t.Comment) == want.Comment && tiersEqual(t.Trackers, nonEmptyTiers(want.Trackers)) && slices.Equal(nonNil(t.WebSeeds), nonNil(want.WebSeeds)),
			Detail: fmt.Sprintf("private %t source %q comment %q trackers %s web seeds %d", t.Private, deref(t.Source), deref(t.Comment), tiersText(t.Trackers), len(t.WebSeeds))},
	}
}

func nonEmptyTiers(t [][]string) [][]string {
	out := [][]string{}
	for _, tier := range t {
		if len(tier) > 0 {
			out = append(out, tier)
		}
	}
	return out
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// judgeQbitLoad holds qBittorrent's view of a loaded .torrent to Weaver's
// hashes: its id is libtorrent's best hash (qbitTorrentID), its
// infohash_v1/infohash_v2 the hashes it holds
// (qBittorrent src/webui/api/serialize/serialize_torrent.cpp).
func judgeQbitLoad(label string, got qbitHashes, v1, v2 string) smokeCheck {
	want := qbitTorrentID(v1, v2)
	ok := strings.EqualFold(got.Hash, want) && strings.EqualFold(got.V1, v1) && strings.EqualFold(got.V2, v2)
	return smokeCheck{Name: label + ": qBittorrent loads the .torrent under Weaver's hashes", OK: ok,
		Detail: fmt.Sprintf("qBittorrent hash %s v1 %q v2 %q; Weaver v1 %q v2 %q, id %s", got.Hash, got.V1, got.V2, v1, v2, want)}
}

// ---- refusals ------------------------------------------------------------------

// judgeRefusal holds one answer to the code the source defines for it.
func judgeRefusal(label, code string, body []byte) smokeCheck {
	ok, got := refusedWith(body, code)
	return smokeCheck{Name: "refusal " + label + ": " + code, OK: ok, Detail: got}
}

// ---- the facade --------------------------------------------------------------------

// taskRef is one torrent job as the flow knows it: its id and whether it
// is settled (created, failed or cancelled).
type taskRef struct {
	ID      int
	Settled bool
}

// expectedTaskOrder is the order torrentcreator/status lists tasks in:
// unsettled jobs by id, then settled ones by id, at most limit in all,
// past it the newest settled kept (PostingStore::torrent_tasks, after
// qBittorrent TorrentCreationManager's ByCompletion order, which drops the
// oldest finished task first).
func expectedTaskOrder(jobs []taskRef, limit int) []int {
	var unsettled, settled []int
	for _, j := range jobs {
		if j.Settled {
			settled = append(settled, j.ID)
		} else {
			unsettled = append(unsettled, j.ID)
		}
	}
	sort.Ints(unsettled)
	sort.Ints(settled)
	if len(unsettled) > limit {
		unsettled = unsettled[:limit]
	}
	room := limit - len(unsettled)
	if len(settled) > room {
		settled = settled[len(settled)-room:]
	}
	return append(unsettled, settled...)
}

func settledStatus(status string) bool {
	switch status {
	case "CREATED", "FAILED", "CANCELLED", "POSTED":
		return true
	}
	return false
}

// judgeTaskList holds a status answer's order to the expected one.
func judgeTaskList(label string, got []facadeTask, jobs []taskRef, limit int) smokeCheck {
	want := expectedTaskOrder(jobs, limit)
	ids := make([]int, 0, len(got))
	for _, t := range got {
		id, _ := strconv.Atoi(t.TaskID)
		ids = append(ids, id)
	}
	return smokeCheck{Name: label, OK: slices.Equal(ids, want),
		Detail: fmt.Sprintf("%d tasks listed, %d expected (cap %d); first listed %v, first expected %v; last listed %v, last expected %v",
			len(ids), len(want), limit, head(ids, 3), head(want, 3), tail(ids, 3), tail(want, 3))}
}

func head(s []int, n int) []int {
	if len(s) > n {
		return s[:n]
	}
	return s
}

func tail(s []int, n int) []int {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}

// facadeStatus is the status the facade gives a job: Running while it is
// made, Finished once made, Failed when made but not seeded, failed or
// cancelled, Queued otherwise (creator.rs task()).
func facadeStatus(status, errorCode string) string {
	switch status {
	case "PREPARING":
		return "Running"
	case "CREATED":
		if errorCode == "TORRENT_SEED_FAILED" {
			return "Failed"
		}
		return "Finished"
	case "FAILED", "CANCELLED":
		return "Failed"
	}
	return "Queued"
}

// facadeFormat is the facade's name for a format.
func facadeFormat(f string) string {
	switch f {
	case "V1":
		return "v1"
	case "V2":
		return "v2"
	}
	return "hybrid"
}

// judgeFacadeTask holds one task to its job: status, format, flags, and the
// piece size, which is the size asked (0 for automatic) until the job is
// made and the size it has after.
func judgeFacadeTask(label string, task facadeTask, job gqlUploadJob, asked int64) smokeCheck {
	t := job.Torrent
	if t == nil {
		return smokeCheck{Name: label, OK: false, Detail: fmt.Sprintf("job %d has no torrent", job.ID)}
	}
	piece := asked
	if job.Status == "CREATED" {
		piece = t.PieceLength
	}
	wantStatus := facadeStatus(job.Status, deref(job.ErrorCode))
	ok := task.TaskID == strconv.Itoa(job.ID) && task.Status == wantStatus && task.Format == facadeFormat(t.Format) &&
		task.PieceSize == piece && task.Private == t.Private && task.IgnoreDotfiles == t.IgnoreDotfiles && task.SourcePath == t.SourcePath
	if wantStatus == "Failed" {
		ok = ok && task.ErrorMessage != ""
	}
	if wantStatus == "Finished" {
		ok = ok && task.TimeFinished != nil
	}
	return smokeCheck{Name: label, OK: ok,
		Detail: fmt.Sprintf("task %s status %s format %s piece %d private %t dotfiles %t error %q; job %d %s %s piece %d (asked %d)",
			task.TaskID, task.Status, task.Format, task.PieceSize, task.Private, task.IgnoreDotfiles, task.ErrorMessage,
			job.ID, job.Status, t.Format, t.PieceLength, asked)}
}

// ---- announces ------------------------------------------------------------------

// uploadAnnounces are one key's announces for one info hash, in log order.
func uploadAnnounces(lines []announceLine, key, infoHash string) []announceLine {
	var out []announceLine
	for _, l := range lines {
		if l.Action == "announce" && l.Key == key && strings.EqualFold(l.InfoHash, infoHash) {
			out = append(out, l)
		}
	}
	return out
}

// firstAfter is the first announce at or after a watermark.
func firstAfter(lines []announceLine, after time.Time) (announceLine, bool) {
	for _, l := range lines {
		if !l.Time.Before(after) {
			return l, true
		}
	}
	return announceLine{}, false
}

// announceWant is what one announce must carry: the event and the
// counters; a negative number is not checked.
type announceWant struct {
	Event                string
	Uploaded, Downloaded int64
	Left                 int64
}

// judgeAnnounce holds one announce, accepted by the tracker (HTTP 200 at
// the proxy), to want.
func judgeAnnounce(name string, l announceLine, found bool, want announceWant) smokeCheck {
	if !found {
		return smokeCheck{Name: name, OK: false, Detail: "no such announce in the tracker proxy's log"}
	}
	num := func(s string) int64 {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return -1
		}
		return n
	}
	ok := l.Event == want.Event && l.Status == 200
	for _, c := range []struct{ got, want int64 }{{num(l.Uploaded), want.Uploaded}, {num(l.Downloaded), want.Downloaded}, {num(l.Left), want.Left}} {
		if c.want >= 0 && c.got != c.want {
			ok = false
		}
	}
	return smokeCheck{Name: name, OK: ok, Detail: fmt.Sprintf("event %q uploaded %s downloaded %s left %s HTTP %d at %s; want event %q uploaded %d downloaded %d left %d",
		l.Event, l.Uploaded, l.Downloaded, l.Left, l.Status, mdt(l.Time), want.Event, want.Uploaded, want.Downloaded, want.Left)}
}

// judgeNeverCompleted: a torrent added complete never sends completed
// (libtorrent torrent::announce_with_tracker sends completed only for a
// torrent that finished downloading in this session; AGENTS.md "Events are
// exact").
func judgeNeverCompleted(name string, lines []announceLine) smokeCheck {
	var bad []string
	for _, l := range lines {
		if l.Event == "completed" {
			bad = append(bad, mdt(l.Time))
		}
	}
	return smokeCheck{Name: name, OK: len(bad) == 0, Detail: fmt.Sprintf("%d announces, completed at %v", len(lines), bad)}
}

// judgeIntervals: each regular announce (no event) comes no sooner than the
// tracker's minimum interval after the announce before it (libtorrent
// announce_entry::min_announce, honoured by torrent::announce_with_tracker).
// With no regular announce in the window the check compares nothing.
func judgeIntervals(name string, lines []announceLine, minInterval time.Duration) smokeCheck {
	var gaps []string
	ok, regular := true, 0
	for i := 1; i < len(lines); i++ {
		if lines[i].Event != "" {
			continue
		}
		regular++
		gap := lines[i].Time.Sub(lines[i-1].Time)
		gaps = append(gaps, gap.Round(time.Second).String())
		if gap < minInterval {
			ok = false
		}
	}
	c := smokeCheck{Name: name, OK: ok, Detail: fmt.Sprintf("%d regular announces, gaps %v, minimum %s", regular, gaps, minInterval)}
	if regular == 0 {
		c.NotCompared = true
	}
	return c
}

// announceShape is the parameter names of one announce, sorted, by event.
func announceShape(lines []announceLine) map[string][]string {
	out := map[string][]string{}
	for _, l := range lines {
		ev := eventName(l.Event)
		names := make([]string, 0)
		for k := range rawQuery(l.Raw) {
			names = append(names, k)
		}
		sort.Strings(names)
		if _, seen := out[ev]; !seen {
			out[ev] = names
		} else if !slices.Equal(out[ev], names) {
			out[ev+" (differs within the stage)"] = names
		}
	}
	return out
}

// judgeSameShape holds super-seeding's announces to the parameter names of
// the plain seed's, event by event, values aside. An event only one side
// sent is not compared.
func judgeSameShape(name string, plain, super map[string][]string) smokeCheck {
	ok, compared := true, 0
	var diffs []string
	events := make([]string, 0, len(super))
	for ev := range super {
		events = append(events, ev)
	}
	sort.Strings(events)
	for _, ev := range events {
		if strings.Contains(ev, "differs") {
			ok = false
			diffs = append(diffs, ev)
			continue
		}
		p, has := plain[ev]
		if !has {
			continue
		}
		compared++
		if !slices.Equal(p, super[ev]) {
			ok = false
			diffs = append(diffs, fmt.Sprintf("%s: plain %v super %v", ev, p, super[ev]))
		}
	}
	return smokeCheck{Name: name, OK: ok && compared > 0, Detail: fmt.Sprintf("%d events compared; differences %v", compared, diffs)}
}

// ---- privacy ---------------------------------------------------------------------

// secretForms are the forms a passkey or a whole announce URL can take in
// text: as written, percent-encoded as a query value and as a path, and
// JSON-escaped.
func secretForms(secret string) []string {
	forms := []string{secret, url.QueryEscape(secret), url.PathEscape(secret)}
	if j := strings.ReplaceAll(secret, "/", `\/`); j != secret {
		forms = append(forms, j)
	}
	slices.Sort(forms)
	return slices.Compact(forms)
}

// findLeaks names each secret (by its label) any of whose forms the
// content holds.
func findLeaks(content []byte, secrets map[string]string) []string {
	var out []string
	for label, secret := range secrets {
		if len(secret) < 8 {
			continue
		}
		for _, f := range secretForms(secret) {
			if bytes.Contains(content, []byte(f)) {
				out = append(out, label)
				break
			}
		}
	}
	sort.Strings(out)
	return out
}

// magnetParts are a magnet link's trackers and web seeds.
func magnetParts(link string) (trackers, webSeeds []string, err error) {
	rest, ok := strings.CutPrefix(link, "magnet:?")
	if !ok {
		return nil, nil, fmt.Errorf("not a magnet link")
	}
	q, err := url.ParseQuery(rest)
	if err != nil {
		return nil, nil, err
	}
	return q["tr"], q["ws"], nil
}

// judgeMagnet: a private torrent's magnet link names no tracker for any
// caller (AGENTS.md: "An exported magnet link carries no trackers").
func judgeMagnet(scope, link string) smokeCheck {
	tr, _, err := magnetParts(link)
	return smokeCheck{Name: "private magnet link, " + scope + " key: no tracker", OK: err == nil && len(tr) == 0,
		Detail: fmt.Sprintf("%d tr= (%v)", len(tr), err)}
}

// judgeMagnetWebSeeds: a magnet link carries web seeds for an ADMIN caller,
// private torrent or public, and none for any other scope (magnet.rs).
func judgeMagnetWebSeeds(torrent, scope, link string) smokeCheck {
	_, ws, err := magnetParts(link)
	var shown []string
	for _, u := range ws {
		shown = append(shown, redactURL(u))
	}
	if scope == "ADMIN" {
		return smokeCheck{Name: torrent + " magnet link, ADMIN key: web seeds present", OK: err == nil && len(ws) > 0,
			Detail: fmt.Sprintf("%d ws= %v (%v)", len(ws), shown, err)}
	}
	return smokeCheck{Name: torrent + " magnet link, " + scope + " key: no web seed", OK: err == nil && len(ws) == 0,
		Detail: fmt.Sprintf("%d ws= %v (%v)", len(ws), shown, err)}
}

// judgePublicMagnet is the control: a public torrent's link names its
// trackers to a caller that may change them, and none to one that reads.
func judgePublicMagnet(scope, link string, trackers []string, canControl bool) smokeCheck {
	tr, _, err := magnetParts(link)
	want := []string{}
	if canControl {
		want = trackers
	}
	return smokeCheck{Name: "public magnet link, " + scope + " key: trackers as the scope reads them", OK: err == nil && slices.Equal(nonNil(tr), want),
		Detail: fmt.Sprintf("%d tr=, want %d (%v)", len(tr), len(want), err)}
}

// judgeTorrentRoute: GET /api/uploads/{id}/torrent refuses a READ key
// (403, code FORBIDDEN), gives a CONTROL key the .torrent with its web
// seeds' secrets stripped and its trackers whole, and an ADMIN key the file
// as made (SECURITY.md: tracker URLs to Admin and Control, web seed secrets
// to Admin only).
func judgeTorrentRoute(scope string, ans httpAnswer, made []byte, stripped []string) smokeCheck {
	name := ".torrent download, " + scope + " key"
	switch scope {
	case "READ":
		var body struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(ans.Body, &body)
		return smokeCheck{Name: name + ": refused", OK: ans.Status == 403 && body.Code == "FORBIDDEN", Detail: fmt.Sprintf("HTTP %d code %q", ans.Status, body.Code)}
	case "ADMIN":
		return smokeCheck{Name: name + ": the file as made", OK: ans.Status == 200 && bytes.Equal(ans.Body, made), Detail: fmt.Sprintf("HTTP %d, %d bytes, made %d", ans.Status, len(ans.Body), len(made))}
	}
	ok := ans.Status == 200
	root, err := parseBencode(ans.Body)
	got := []string{}
	if err == nil {
		u, _ := root.get("url-list")
		if u.kind == 's' {
			got = []string{string(u.str)}
		} else {
			got = stringList(u)
		}
		madeRoot, merr := parseBencode(made)
		mi, _ := madeRoot.get("info")
		gi, _ := root.get("info")
		ok = ok && merr == nil && bytes.Equal(mi.raw, gi.raw)
		ma, _ := madeRoot.get("announce")
		ga, _ := root.get("announce")
		ok = ok && bytes.Equal(ma.str, ga.str)
	}
	ok = ok && err == nil && slices.Equal(got, stripped)
	var shown []string
	for _, s := range got {
		shown = append(shown, redactURL(s))
	}
	return smokeCheck{Name: name + ": the same info and trackers, web seeds without their secrets", OK: ok,
		Detail: fmt.Sprintf("HTTP %d, web seeds %v, decode %v", ans.Status, shown, err)}
}

// webSeedWithoutSecrets is a web seed as Weaver shows it below admin: no
// user, password, query or fragment
// (weaver-server-torrent-store metainfo::web_seed_without_secrets).
func webSeedWithoutSecrets(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	u.User = nil
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

// trackerShownToRead is a tracker URL as Weaver shows it to a READ key:
// scheme, host and port (the scheme's default when the URL names none),
// then "/…", and nothing else (weaver-torrent tracker_comms.rs
// redacted_tracker_url; "…" for a URL that does not parse).
func trackerShownToRead(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "…"
	}
	host := u.Hostname()
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	port := u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443", "ws": "80", "wss": "443", "ftp": "21"}[strings.ToLower(u.Scheme)]
	}
	if port == "" {
		return strings.ToLower(u.Scheme) + "://" + host + "/…"
	}
	return strings.ToLower(u.Scheme) + "://" + host + ":" + port + "/…"
}

// scopeShows is what SECURITY.md ("Credentials stay with their scope")
// lets each key read of an upload's trackers and web seeds: a tracker URL
// with its passkey to ADMIN and CONTROL, the redacted form to READ; a web
// seed's secrets to ADMIN only, the URL without them to CONTROL and READ.
func scopeShows(scope string, trackers [][]string, webSeeds []string) ([][]string, []string) {
	tiers := make([][]string, 0, len(trackers))
	for _, tier := range trackers {
		shown := make([]string, 0, len(tier))
		for _, t := range tier {
			if scope == "READ" {
				t = trackerShownToRead(t)
			}
			shown = append(shown, t)
		}
		tiers = append(tiers, shown)
	}
	seeds := make([]string, 0, len(webSeeds))
	for _, s := range webSeeds {
		if scope != "ADMIN" {
			s = webSeedWithoutSecrets(s)
		}
		seeds = append(seeds, s)
	}
	return tiers, seeds
}

// shownText writes tracker or web seed URLs for a check's detail: READ's
// redacted forms as they are, any other through redactURL.
func shownText(scope string, urls []string) string {
	out := make([]string, 0, len(urls))
	for _, u := range urls {
		if scope != "READ" {
			u = redactURL(u)
		}
		out = append(out, strconv.Quote(u))
	}
	return "[" + strings.Join(out, " ") + "]"
}

// judgeJobScope: uploadJob's trackers and web seeds are exactly what the
// scope may read (scopeShows), and the answer holds no secret the scope
// may not read: none of secrets for READ, none but the tracker URL for CONTROL.
func judgeJobScope(scope string, reply []byte, got *gqlUploadTorrent, trackers [][]string, webSeeds []string, secrets map[string]string, controlSecrets map[string]string) []smokeCheck {
	var out []smokeCheck
	switch scope {
	case "READ":
		leaks := findLeaks(reply, secrets)
		out = append(out, smokeCheck{Name: "uploadJob as READ: no secret in the answer", OK: len(leaks) == 0, Detail: fmt.Sprintf("found %v", leaks)})
	case "CONTROL":
		leaks := findLeaks(reply, controlSecrets)
		out = append(out, smokeCheck{Name: "uploadJob as CONTROL: no secret but its tracker URL in the answer", OK: len(leaks) == 0, Detail: fmt.Sprintf("found %v", leaks)})
	}
	wantT, wantS := scopeShows(scope, trackers, webSeeds)
	if got == nil {
		return append(out, smokeCheck{Name: "uploadJob as " + scope + ": the torrent's trackers and web seeds", Detail: "no torrent in the answer"})
	}
	trackerRule := "trackers whole"
	if scope == "READ" {
		trackerRule = "trackers as scheme, host and port"
	}
	seedRule := "web seeds whole"
	if scope != "ADMIN" {
		seedRule = "web seeds without their secrets"
	}
	var gotFlat, wantFlat []string
	for _, t := range got.Trackers {
		gotFlat = append(gotFlat, t...)
	}
	for _, t := range wantT {
		wantFlat = append(wantFlat, t...)
	}
	return append(out,
		smokeCheck{Name: "uploadJob as " + scope + ": " + trackerRule, OK: tiersEqual(got.Trackers, wantT),
			Detail: fmt.Sprintf("trackers %s, want %s", shownText(scope, gotFlat), shownText(scope, wantFlat))},
		smokeCheck{Name: "uploadJob as " + scope + ": " + seedRule, OK: slices.Equal(nonNil(got.WebSeeds), wantS),
			Detail: fmt.Sprintf("web seeds %s, want %s", shownText("", got.WebSeeds), shownText("", wantS))})
}

// judgeFacadeScope: the creator facade's status answer for the task lists
// its trackers and url seeds as the scope may read them (scopeShows; the
// facade's one list keeps tiers apart with an empty entry), and holds no
// secret the scope may not read.
func judgeFacadeScope(scope string, status int, body []byte, trackers [][]string, webSeeds []string, secrets map[string]string, controlSecrets map[string]string) []smokeCheck {
	name := "facade status as " + scope
	if status != 200 {
		return []smokeCheck{{Name: name + ": answers", Detail: fmt.Sprintf("HTTP %d", status)}}
	}
	var out []smokeCheck
	switch scope {
	case "READ":
		leaks := findLeaks(body, secrets)
		out = append(out, smokeCheck{Name: name + ": no secret", OK: len(leaks) == 0, Detail: fmt.Sprintf("found %v", leaks)})
	case "CONTROL":
		leaks := findLeaks(body, controlSecrets)
		out = append(out, smokeCheck{Name: name + ": no secret but its tracker URL", OK: len(leaks) == 0, Detail: fmt.Sprintf("found %v", leaks)})
	}
	var tasks []facadeTask
	if err := json.Unmarshal(body, &tasks); err != nil || len(tasks) != 1 {
		return append(out, smokeCheck{Name: name + ": one task", Detail: fmt.Sprintf("%d tasks (%v)", len(tasks), err)})
	}
	wantT, wantS := scopeShows(scope, trackers, webSeeds)
	var flat []string
	for i, tier := range wantT {
		if i > 0 {
			flat = append(flat, "")
		}
		flat = append(flat, tier...)
	}
	t := tasks[0]
	return append(out,
		smokeCheck{Name: name + ": trackers as the scope reads them", OK: slices.Equal(nonNil(t.Trackers), nonNil(flat)),
			Detail: fmt.Sprintf("trackers %s, want %s", shownText(scope, t.Trackers), shownText(scope, flat))},
		smokeCheck{Name: name + ": url seeds as the scope reads them", OK: slices.Equal(nonNil(t.URLSeeds), wantS),
			Detail: fmt.Sprintf("url seeds %s, want %s", shownText("", t.URLSeeds), shownText("", wantS))})
}
