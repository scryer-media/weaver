// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bufio"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	t3Hash          = "89abcdef0123456789abcdef0123456789abcdef"
	t3LeecherPeerID = "-qB5230-leecher00001"
	t3SeederPeerID  = "-qB5230-seeder000001"
	t3Size          = 67108864
)

var t3Keys = map[string]string{"seeder": unit3dPasskeys["seeder"], "leecher": unit3dPasskeys["leecher"], "client": unit3dPasskeys["client"]}

type t3Announce struct {
	role, peer, event string
	up, down, left    uint64
	at                time.Duration
}

// t3Run is one add-complete-remove run: the seeder's started, the leecher's
// started, completed and stopped, the control's started, plain at once and
// stopped, then the seeder's stopped, each accepted.
func t3Run() []t3Announce {
	return []t3Announce{
		{"seeder", t3SeederPeerID, "started", 0, 0, 0, 0},
		{"leecher", t3LeecherPeerID, "started", 0, 0, t3Size, 10 * time.Second},
		{"leecher", t3LeecherPeerID, "completed", 0, t3Size, 0, 20 * time.Second},
		{"leecher", t3LeecherPeerID, "stopped", 0, t3Size, 0, 30 * time.Second},
		{"client", controlPeerID, "started", 0, 0, 0, 40 * time.Second},
		{"client", controlPeerID, "", 0, 0, 0, 41 * time.Second},
		{"client", controlPeerID, "stopped", 0, 0, 0, 42 * time.Second},
		{"seeder", t3SeederPeerID, "stopped", 0, 0, 0, 50 * time.Second},
	}
}

// t3Insert puts extra before index i of the run.
func t3Insert(i int, extra t3Announce) []t3Announce {
	run := t3Run()
	return append(run[:i], append([]t3Announce{extra}, run[i:]...)...)
}

var t3Base = time.Unix(1761598800, 0)

func t3Input(run []t3Announce) tableInput {
	in := tableInput{Passkeys: t3Keys, InfoHash: t3Hash, LeecherPeerID: t3LeecherPeerID}
	in.Requests = append(in.Requests, announceLine{Action: "health"})
	for i, a := range run {
		u := func(v uint64) string { return strconv.FormatUint(v, 10) }
		numwant, stored := "200", 15
		if a.peer == controlPeerID {
			numwant = strconv.Itoa(controlNumwant)
		}
		if a.event == "stopped" {
			stored = 0
		}
		req := announceLine{Action: "announce", Key: t3Keys[a.role], InfoHash: t3Hash, PeerID: a.peer, Event: a.event,
			Uploaded: u(a.up), Downloaded: u(a.down), Left: u(a.left), Port: "19682", Numwant: numwant, Time: t3Base.Add(a.at)}
		in.Requests = append(in.Requests, req)
		in.Rows = append(in.Rows, tableAnnounce{
			ID: int64(i + 1), Passkey: t3Keys[a.role], Username: "ptr-" + a.role, InfoHash: t3Hash,
			PeerID: hex.EncodeToString([]byte(a.peer)), Event: a.event, Uploaded: a.up, Downloaded: a.down, Left: a.left,
			Numwant: stored, Port: 19682, At: t3Base.Add(a.at),
		})
		if a.role == "leecher" {
			answer := map[string]any{"interval": 2400.0, "min interval": 1800.0, "peers_compact_count": 1.0, "complete": 1.0}
			in.Exchanges = append(in.Exchanges, exchange{Request: req, Status: 200, Answer: answer, Answered: true})
		}
	}
	in.Controls = []controlAnnounce{
		{Label: "C1 started", Event: "started", Numwant: controlNumwant, Status: 200,
			Answer: map[string]any{"complete": 2.0, "incomplete": 0.0, "interval": 2400.0, "min interval": 1800.0}},
		{Label: "C2 plain at once", Event: "", Numwant: controlNumwant, Status: 200,
			Answer: map[string]any{"complete": 0.0, "incomplete": 0.0, "interval": 2400.0, "min interval": 1800.0}},
		{Label: "C3 stopped", Event: "stopped", Numwant: controlNumwant, Status: 200,
			Answer: map[string]any{"complete": 1.0, "incomplete": 0.0}},
	}
	return in
}

func tableVerdicts(in tableInput) map[string]smokeCheck {
	out := map[string]smokeCheck{}
	for _, c := range judgeTable(in) {
		out[c.Name] = c
	}
	return out
}

const (
	chkInTable  = "every announce is in the tracker's announces table"
	chkOnce     = "started, completed, stopped once per torrent per peer (table)"
	chkVisible  = "seeder visible to the leecher"
	chkNumwant  = "numwant never above 15"
	chkInterval = "no announce before the interval"
	chkPasskey  = "every announce carries a seeded passkey"
)

func TestJudgeTablePassesAddCompleteRemove(t *testing.T) {
	got := tableVerdicts(t3Input(t3Run()))
	if len(got) != 6 {
		t.Fatalf("%d checks, want 6", len(got))
	}
	for name, c := range got {
		if !c.OK {
			t.Errorf("%s failed on a good run: %s", name, c.Detail)
		}
	}
}

// rowIndex finds the row for role and event in a t3Run input.
func rowIndex(in *tableInput, peer, event string) int {
	for i, r := range in.Rows {
		if r.PeerID == hex.EncodeToString([]byte(peer)) && r.Event == event {
			return i
		}
	}
	panic("no row for " + peer + " " + event)
}

func TestJudgeTableFailsEachCheck(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*tableInput)
		fails  []string
	}{
		{"accepted announce missing from the table", func(in *tableInput) {
			in.Rows = append(in.Rows[:2], in.Rows[3:]...)
		}, []string{chkInTable, chkOnce}},
		{"row with no request", func(in *tableInput) {
			row := in.Rows[0]
			row.ID, row.Event = 2, ""
			in.Rows = append(in.Rows, row)
		}, []string{chkInTable, chkInterval}},
		{"uploaded differs from the wire", func(in *tableInput) { in.Rows[2].Uploaded = 1 }, []string{chkInTable}},
		{"left differs from the wire", func(in *tableInput) { in.Rows[1].Left = 0 }, []string{chkInTable}},
		{"event differs from the wire", func(in *tableInput) { in.Rows[3].Event = "" }, []string{chkInTable, chkOnce, chkInterval}},
		{"empty table", func(in *tableInput) { in.Rows = nil }, []string{chkInTable, chkOnce, chkNumwant, chkInterval, chkPasskey}},
		{"completed twice", func(in *tableInput) {
			*in = t3Input(t3Insert(3, t3Announce{"leecher", t3LeecherPeerID, "completed", 0, t3Size, 0, 25 * time.Second}))
		}, []string{chkOnce, chkInterval}},
		{"plain announce right after completed", func(in *tableInput) {
			*in = t3Input(t3Insert(3, t3Announce{"leecher", t3LeecherPeerID, "", 0, t3Size, 0, 25 * time.Second}))
		}, []string{chkInterval}},
		{"plain announce 1739 s after completed", func(in *tableInput) {
			*in = t3Input(t3Insert(3, t3Announce{"leecher", t3LeecherPeerID, "", 0, t3Size, 0, (20 + 1739) * time.Second}))
		}, []string{chkInterval}},
		{"plain announce 1740 s after completed (cannot be told at 1 s resolution)", func(in *tableInput) {
			*in = t3Input(t3Insert(3, t3Announce{"leecher", t3LeecherPeerID, "", 0, t3Size, 0, (20 + 1740) * time.Second}))
		}, []string{chkInterval}},
		{"seeder started twice", func(in *tableInput) {
			*in = t3Input(append(t3Run(), t3Announce{"seeder", t3SeederPeerID, "started", 0, 0, 0, 3600 * time.Second}))
		}, []string{chkOnce}},
		{"seeder stopped missing", func(in *tableInput) {
			run := t3Run()
			*in = t3Input(run[:len(run)-1])
		}, []string{chkOnce}},
		{"control plain missing", func(in *tableInput) {
			run := t3Run()
			*in = t3Input(append(run[:5], run[6:]...))
		}, []string{chkOnce, chkInterval}},
		{"seeder not in the leecher's started answer", func(in *tableInput) {
			in.Exchanges[0].Answer["complete"] = 0.0
			in.Exchanges[0].Answer["peers_compact_count"] = 0.0
		}, []string{chkVisible}},
		{"no decoded leecher started answer", func(in *tableInput) { in.Exchanges[0].Answered = false }, []string{chkVisible}},
		{"numwant above 15 in the table", func(in *tableInput) { in.Rows[1].Numwant = 200 }, []string{chkNumwant}},
		{"numwant on stopped not 0", func(in *tableInput) { in.Rows[3].Numwant = 15 }, []string{chkNumwant}},
		{"control numwant stored uncapped", func(in *tableInput) {
			in.Rows[rowIndex(in, controlPeerID, "started")].Numwant = controlNumwant
		}, []string{chkNumwant}},
		{"no request above 15 (positive control absent)", func(in *tableInput) {
			for i := range in.Requests {
				if in.Requests[i].Numwant != "" {
					in.Requests[i].Numwant = "10"
				}
			}
			for i := range in.Rows {
				if in.Rows[i].Numwant == 15 {
					in.Rows[i].Numwant = 10
				}
			}
		}, []string{chkNumwant}},
		{"more than 15 peers on the wire", func(in *tableInput) { in.Exchanges[0].Answer["peers_compact_count"] = 16.0 }, []string{chkNumwant}},
		{"rate-limit warning on the wire", func(in *tableInput) { in.Exchanges[1].Answer["warning message"] = "" }, []string{chkInterval}},
		{"control plain answered in full (not rate-limited)", func(in *tableInput) { in.Controls[1].Answer["complete"] = 2.0 }, []string{chkInterval}},
		{"control plain refused", func(in *tableInput) { in.Controls[1].Failure = "Rate limited" }, []string{chkInterval}},
		{"control plain warned", func(in *tableInput) { in.Controls[1].Warning = "slow down" }, []string{chkInterval}},
		{"control started saw no seeder", func(in *tableInput) { in.Controls[0].Answer["complete"] = 0.0 }, []string{chkInterval}},
		{"control plain past the interval (rule limits nothing)", func(in *tableInput) {
			run := t3Run()
			run[5].at, run[6].at, run[7].at = 1800*time.Second, 1801*time.Second, 1810*time.Second
			*in = t3Input(run)
		}, []string{chkInterval}},
		{"control answers missing", func(in *tableInput) { in.Controls = nil }, []string{chkInterval}},
		{"interval below ANNOUNCE_MIN", func(in *tableInput) { in.Exchanges[0].Answer["interval"] = 900.0 }, []string{chkInterval}},
		{"interval missing", func(in *tableInput) { delete(in.Exchanges[0].Answer, "interval") }, []string{chkInterval}},
		{"min interval other than ANNOUNCE_MIN", func(in *tableInput) { in.Exchanges[0].Answer["min interval"] = 60.0 }, []string{chkInterval}},
		{"no decoded answers", func(in *tableInput) { in.Exchanges = nil }, []string{chkInterval, chkVisible}},
		{"unseeded passkey", func(in *tableInput) {
			in.Rows[0].Passkey = "stranger0000000000000000000000000"
			in.Requests[1].Key = "stranger0000000000000000000000000"
		}, []string{chkPasskey, chkOnce}},
		{"row for another torrent", func(in *tableInput) { in.Rows[0].InfoHash = strings.Repeat("0", 40) }, []string{chkPasskey, chkOnce, chkInTable}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := t3Input(t3Run())
			tc.mutate(&in)
			got := tableVerdicts(in)
			want := map[string]bool{}
			for _, name := range tc.fails {
				want[name] = true
				if c, ok := got[name]; !ok {
					t.Fatalf("check %q missing", name)
				} else if c.OK {
					t.Errorf("%s passed: %s", name, c.Detail)
				}
			}
			for name, c := range got {
				if !want[name] && !c.OK {
					t.Errorf("%s failed unexpectedly: %s", name, c.Detail)
				}
			}
		})
	}
}

func TestRateModelAllowsAfterInterval(t *testing.T) {
	row := func(id int64, ev string, at int64) tableAnnounce {
		return tableAnnounce{ID: id, Event: ev, At: t3Base.Add(time.Duration(at) * time.Second)}
	}
	got := rateModel([]tableAnnounce{row(1, "started", 0), row(2, "completed", 5), row(3, "", 1746), row(4, "", 1747), row(5, "stopped", 1748), row(6, "started", 1749)})
	want := []rateVerdict{rateFirst, rateExempt, rateAllowed, rateLimited, rateExempt, rateFirst}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d: %s, want %s", i+1, got[i], want[i])
		}
	}
}

func TestSummariseBencode(t *testing.T) {
	body := []byte("d8:completei2e10:incompletei0e8:intervali2400e12:min intervali1800e5:peers12:abcdefghijkl6:peers618:abcdefghijklmnopqre")
	got, err := summariseBencode(body)
	if err != nil {
		t.Fatal(err)
	}
	if got["complete"] != 2.0 || got["incomplete"] != 0.0 || got["interval"] != 2400.0 || got["peers_compact_count"] != 2.0 || got["peers6_count"] != 1.0 {
		t.Errorf("summary %v", got)
	}
	if _, err := summariseBencode([]byte("d8:completei2e")); err == nil {
		t.Error("unterminated dictionary accepted")
	}
	if f, _ := summariseBencode([]byte("d14:failure reason4:nopee")); f["failure reason"] != "nope" {
		t.Errorf("failure %v", f)
	}
}

func TestUnit3DRoute(t *testing.T) {
	cases := []struct {
		uri, action, key string
	}{
		{"/announce/" + unit3dPasskeys["leecher"] + "?event=started", "announce", unit3dPasskeys["leecher"]},
		{"/announce/health/ping", "health", ""},
		{"/announce/" + unit3dAPIKey + "/torrents/1", "site", ""},
		{"/announce/" + unit3dAPIKey + "/torrents", "site", ""},
		{"/announce", "other", ""},
		{"/scrape/k", "other", ""},
		{"/announce/k/extra", "other", "k"},
	}
	for _, c := range cases {
		got := requestFromURI(c.uri, unit3dRoute)
		if got.Action != c.action || got.Key != c.key {
			t.Errorf("%s -> %s/%q, want %s/%q", c.uri, got.Action, got.Key, c.action, c.key)
		}
	}
	got := requestFromURI("/announce/k?info_hash=%89%AB%CD%EF%01%23Eg%89%AB%CD%EF%01%23Eg%89%AB%CD%EF&peer_id=%2DqB5230%2Dabc&uploaded=1&downloaded=2&left=3&port=19682&numwant=200&event=completed", unit3dRoute)
	if got.InfoHash != t3Hash || got.PeerID != "-qB5230-abc" || got.Uploaded != "1" || got.Downloaded != "2" || got.Left != "3" || got.Numwant != "200" || got.Event != "completed" {
		t.Errorf("query fields %+v", got)
	}
}

func TestParseAnnounceRows(t *testing.T) {
	out := "7\tptrleecher0000000000000000000002\tptr-leecher\t" + t3Hash + "\t2d71423532333\tstarted\t0\t0\t67108864\t15\t19682\t1761598800\n" +
		"8\tptrleecher0000000000000000000002\tptr-leecher\t" + t3Hash + "\t2d71423532333\t\t5\t6\t0\t15\t19682\t1761598801\n"
	rows, err := parseAnnounceRows(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("%d rows, want 2", len(rows))
	}
	if r := rows[0]; r.ID != 7 || r.Event != "started" || r.Left != t3Size || r.Numwant != 15 || !r.At.Equal(time.Unix(1761598800, 0)) {
		t.Errorf("row 0 %+v", r)
	}
	if r := rows[1]; r.Event != "" || r.Uploaded != 5 || r.Downloaded != 6 {
		t.Errorf("row 1 (plain) %+v", r)
	}
	if _, err := parseAnnounceRows("1\tshort\n"); err == nil {
		t.Error("short row accepted")
	}
	if _, err := parseAnnounceRows("x\ta\tb\tc\td\te\t0\t0\t0\t0\t0\t0\n"); err == nil {
		t.Error("non-numeric id accepted")
	}
}

// readEnv reads KEY=VALUE lines of a dotenv file, unquoting values.
func readEnv(t *testing.T, path string) map[string]string {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	env := map[string]string{}
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		env[strings.TrimSpace(key)] = strings.Trim(strings.TrimSpace(value), `"`)
	}
	return env
}

// The passkeys, API key and database credentials live in the committed env
// files and in ptr-rig's constants; they must agree.
func TestUnit3DPasskeysMatchEnv(t *testing.T) {
	dir := filepath.Join("..", "..", "services", "ptr-unit3d")
	web := readEnv(t, filepath.Join(dir, "web.env.rig"))
	announce := readEnv(t, filepath.Join(dir, ".env.rig"))
	for role, key := range unit3dPasskeys {
		if got := web["PTR_PASSKEY_"+strings.ToUpper(role)]; got != key {
			t.Errorf("web.env.rig PTR_PASSKEY_%s = %q, ptr-rig has %q", strings.ToUpper(role), got, key)
		}
		if len(key) != 32 {
			t.Errorf("%s passkey %q is %d characters; UNIT3D-Announce takes 32", role, key, len(key))
		}
	}
	if web["TRACKER_KEY"] != unit3dAPIKey || announce["APIKEY"] != unit3dAPIKey || len(unit3dAPIKey) < 32 {
		t.Errorf("TRACKER_KEY %q, APIKEY %q, ptr-rig %q: want equal and at least 32 characters", web["TRACKER_KEY"], announce["APIKEY"], unit3dAPIKey)
	}
	if web["DB_USERNAME"] != unit3dDBUser || web["DB_PASSWORD"] != unit3dDBPass || web["DB_DATABASE"] != unit3dDBName {
		t.Errorf("web.env.rig database %s/%s/%s, ptr-rig %s/%s/%s", web["DB_USERNAME"], web["DB_PASSWORD"], web["DB_DATABASE"], unit3dDBUser, unit3dDBPass, unit3dDBName)
	}
	wantURL := "mysql://" + unit3dDBUser + ":" + unit3dDBPass + "@unit3d-db:3306/" + unit3dDBName
	if announce["DATABASE_URL"] != wantURL {
		t.Errorf(".env.rig DATABASE_URL %q, want %q", announce["DATABASE_URL"], wantURL)
	}
	for key, want := range map[string]string{
		"NUMWANT_MAX":                 strconv.Itoa(unit3dNumwantMax),
		"ANNOUNCE_MIN":                strconv.Itoa(unit3dAnnounceMin),
		"ANNOUNCE_MAX":                strconv.Itoa(unit3dAnnounceMax),
		"ANNOUNCE_MIN_ENFORCED":       strconv.Itoa(unit3dAnnounceEnforced),
		"IS_ANNOUNCE_LOGGING_ENABLED": "true",
		"LISTENING_IP_ADDRESS":        "0.0.0.0",
	} {
		if announce[key] != want {
			t.Errorf(".env.rig %s = %q, the oracle assumes %q", key, announce[key], want)
		}
	}
}

func TestParseProxyLogStatus(t *testing.T) {
	line := `{"time":"x","msec":"1793144340.800","uri":"/announce/k?event=started&info_hash=%89%AB%CD%EF%01%23Eg%89%AB%CD%EF%01%23Eg%89%AB%CD%EF","status":200}`
	got := parseProxyLog("prefix "+line+"\n", unit3dRoute)
	if len(got) != 1 || got[0].Status != 200 || got[0].InfoHash != t3Hash || got[0].Event != "started" {
		t.Fatalf("parsed %+v", got)
	}
}
