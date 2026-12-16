// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	wvWeaverIP = "172.30.0.1"
	wvPeer     = "172.30.0.1:19691"
	wvLeecher  = "172.30.0.3:40001"
	wvPeerID   = "-WV0170-weaver000001"
	wvProxyURI = "/announce/" + testClient
)

func benc(s string) string { return fmt.Sprintf("%d:%s", len(s), s) }

// testMetainfo is a metainfo with an announce-list and keys either side of
// announce, and its info dictionary.
func testMetainfo() ([]byte, string) {
	info := "d" + benc("length") + "i1024e" + benc("name") + benc("payload.bin") + benc("piece length") + "i262144e" +
		benc("pieces") + benc(strings.Repeat("x", 20)) + benc("private") + "i1ee"
	raw := "d" + benc("announce") + benc("http://unit3d-proxy:6969/announce/k") +
		benc("announce-list") + "ll" + benc("http://a/1") + "ee" +
		benc("comment") + benc("ptr") + benc("created by") + benc("ptr-tools") +
		benc("info") + info + "e"
	return []byte(raw), info
}

func TestRewriteAnnounceKeepsInfoBytes(t *testing.T) {
	raw, info := testMetainfo()
	out, hash, err := rewriteAnnounce(raw, "http://172.30.0.9:6969/announce/clientkey")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha1.Sum([]byte(info))
	if hash != hex.EncodeToString(sum[:]) {
		t.Fatalf("infohash %s, want %x", hash, sum)
	}
	if !bytes.Contains(out, []byte(info)) {
		t.Fatal("info dictionary bytes changed")
	}
	if bytes.Contains(out, []byte("announce-list")) || bytes.Contains(out, []byte("unit3d-proxy")) {
		t.Fatalf("old announce kept: %s", out)
	}
	decoded, rest, err := bdecode(out)
	if err != nil || len(rest) != 0 {
		t.Fatalf("rewritten metainfo does not decode: %v (%d bytes left)", err, len(rest))
	}
	dict := decoded.(map[string]any)
	if dict["announce"] != "http://172.30.0.9:6969/announce/clientkey" {
		t.Fatalf("announce %v", dict["announce"])
	}
	// Keys stay sorted: announce before comment.
	if bytes.Index(out, []byte("8:announce")) > bytes.Index(out, []byte("7:comment")) {
		t.Fatal("announce written after comment")
	}
}

func TestRewriteAnnounceAddsMissingAnnounce(t *testing.T) {
	info := "d" + benc("name") + benc("p") + "e"
	raw := []byte("d" + benc("comment") + benc("c") + benc("info") + info + "e")
	out, _, err := rewriteAnnounce(raw, "http://x/a")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(out, []byte("d8:announce10:http://x/a7:comment")) {
		t.Fatalf("got %s", out)
	}
}

func TestRewriteAnnounceRefusesTrailingBytes(t *testing.T) {
	raw, _ := testMetainfo()
	if _, _, err := rewriteAnnounce(append(raw, 'x'), "http://x/a"); err == nil {
		t.Fatal("trailing bytes accepted")
	}
}

func TestTrackerFileVariants(t *testing.T) {
	a := variantA("172.30.0.9").toml()
	for _, want := range []string{"version = 1\n", `host_patterns = ["172.30.0.9"]`, "[required]\ndht = false\npex = false\nlsd = false\n"} {
		if !strings.Contains(a, want) {
			t.Fatalf("variant A lacks %q:\n%s", want, a)
		}
	}
	for _, absent := range []string{"encryption", "[recommended]", "[archive_passwords]"} {
		if strings.Contains(a, absent) {
			t.Fatalf("variant A carries %q", absent)
		}
	}
	b := variantB("172.30.0.9").toml()
	for _, want := range []string{
		"lsd = false\nencryption = \"require\"\n",
		"[recommended]\nseeding = " + tfSeeding + "\n",
		`values = ["` + tfPasswordAlpha + `", "` + tfPasswordBravo + `"]`,
	} {
		if !strings.Contains(b, want) {
			t.Fatalf("variant B lacks %q:\n%s", want, b)
		}
	}
}

func TestRefusalCasesPlaceTheirKey(t *testing.T) {
	want := map[string]string{
		"client":                     "\nclient = \"QBITTORRENT\"\n\n[required]",
		"upload_limit":               "\nupload_limit = 1048576\n\n[required]",
		"required.seeding":           "lsd = false\nseeding = { ratio_goal = 1 }\n",
		"required.encryption strict": "lsd = false\nencryption = \"strict\"\n",
	}
	cases := refusalCases("h")
	if len(cases) != len(want) {
		t.Fatalf("%d cases", len(cases))
	}
	for _, c := range cases {
		if !strings.Contains(c.Spec.toml(), want[c.Label]) {
			t.Fatalf("%s: file lacks %q:\n%s", c.Label, want[c.Label], c.Spec.toml())
		}
	}
}

func TestRuleInputEchoesTheRule(t *testing.T) {
	f, enc := false, "REQUIRE"
	rule := gqlRule{ID: 3, Name: "T", HostPatterns: []string{"h"}, DHT: &f, PEX: &f, LSD: &f, Encryption: &enc,
		UploadCap: gqlLeaf{State: "INHERIT"},
		Seeding: &gqlSeedingPolicy{RatioGoal: gqlLeaf{State: "SET", Value: 1.0}, SeedTimeGoalMinutes: gqlLeaf{State: "SET", Value: 60.0},
			InactiveGoalMinutes: gqlLeaf{State: "INHERIT", Value: 5.0}, Mode: gqlLeaf{State: "SET", Value: "ALL"},
			Action: gqlLeaf{State: "SET", Value: "STOP"}, SeedTimeCounting: gqlLeaf{State: "SET", Value: "CONSECUTIVE"}}}
	in := ruleInput(rule, func(m map[string]any) { m["dht"] = true })
	if in["dht"] != true || in["pex"] != rule.PEX || in["encryption"] != rule.Encryption || !slices.Equal(in["hostPatterns"].([]string), []string{"h"}) || in["name"] != "T" {
		t.Fatalf("input %v", in)
	}
	seeding := in["seeding"].(map[string]any)
	if v := seeding["inactiveGoalMinutes"].(map[string]any); v["state"] != "INHERIT" || v["value"] != nil {
		t.Fatalf("inherit leaf carries a value: %v", v)
	}
	if v := seeding["ratioGoal"].(map[string]any); v["state"] != "SET" || v["value"] != 1.0 {
		t.Fatalf("ratio %v", v)
	}
	if _, ok := in["ssl"]; ok {
		t.Fatal("ssl sent: an absent ssl keeps the rule's certificate")
	}
}

func TestPasswordsIn(t *testing.T) {
	if got := passwordsIn([]byte(`{"archivePasswordCount":2}`)); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
	if got := passwordsIn([]byte(`{"x":"` + tfPasswordBravo + `"}`)); len(got) != 1 || got[0] != tfPasswordBravo {
		t.Fatalf("got %v", got)
	}
}

func TestReadProbe(t *testing.T) {
	hash, _ := hex.DecodeString(testHash)
	reply := append([]byte(btProtocolHeader), 0, 0, 0, 0, 0, 0x10, 0, 0x04)
	reply = append(append(reply, hash...), []byte(wvPeerID)...)
	res, err := readProbe(reply, nil)
	if err != nil || !res.Answered || res.DHTBit || res.InfoHash != testHash || res.Reserved != "0000000000100004" {
		t.Fatalf("plain answer: %+v %v", res, err)
	}
	reply[27] |= 0x01
	if res, _ := readProbe(reply, nil); !res.DHTBit {
		t.Fatal("DHT bit not read")
	}
	res, err = readProbe(nil, io.EOF)
	if err != nil || res.Answered || !res.Closed || res.Bytes != 0 {
		t.Fatalf("closed: %+v %v", res, err)
	}
	res, err = readProbe(nil, errors.New("read tcp 172.30.0.5:40000->172.30.0.9:6881: read: connection reset by peer"))
	if err != nil || res.Answered || !res.Closed || res.Bytes != 0 {
		t.Fatalf("reset: %+v %v", res, err)
	}
}

// TestParseProbeReport reads ptr-tools probe's report back into the same
// judgement as an in-process read.
func TestParseProbeReport(t *testing.T) {
	hash, _ := hex.DecodeString(testHash)
	reply := append([]byte(btProtocolHeader), 0, 0, 0, 0, 0, 0x10, 0, 0x04)
	reply = append(append(reply, hash...), []byte(wvPeerID)...)
	res, err := parseProbeReport([]byte(`{"bytes":"` + hex.EncodeToString(reply) + `","end":""}` + "\n"))
	if err != nil || !res.Answered || res.InfoHash != testHash {
		t.Fatalf("whole handshake: %+v %v", res, err)
	}
	res, err = parseProbeReport([]byte(`{"bytes":"","end":"eof"}`))
	if err != nil || res.Answered || !res.Closed {
		t.Fatalf("closed: %+v %v", res, err)
	}
	res, err = parseProbeReport([]byte(`{"bytes":"","end":"read: connection reset by peer"}`))
	if err != nil || res.Answered || !res.Closed {
		t.Fatalf("reset: %+v %v", res, err)
	}
	if _, err := parseProbeReport([]byte("dial tcp: refused")); err == nil {
		t.Fatal("a report that is not JSON was accepted")
	}
}

// wvCapture is one complete capture holding events.
func wvCapture(events ...sniffLine) []sniffLine {
	c := []sniffLine{{Kind: "start", Note: "AF_PACKET open"}}
	c = append(c, events...)
	return append(c, sniffLine{Kind: "capture_stats", Note: "final, at stop", Packets: u64(100), Drops: u64(0)})
}

func wvTime(sec int) string {
	return time.Date(2026, 10, 30, 2, 0, sec, 0, time.UTC).Format(time.RFC3339Nano)
}

func wvLines(events ...string) []announceLine {
	var out []announceLine
	for i, e := range events {
		uri := wvProxyURI + "?peer_id=" + wvPeerID + "&numwant=50&supportcrypto=1&requirecrypto=1"
		if e != "" {
			uri += "&event=" + e
		}
		out = append(out, announceLine{Time: time.Date(2026, 10, 30, 2, 0, 10+i, 0, time.UTC), Action: "announce", Key: testClient,
			Event: e, PeerID: wvPeerID, Numwant: "50", Status: 200, Raw: `{"uri":"` + uri + `","status":200}`})
	}
	return out
}

func wvProxy(events ...string) []sniffLine {
	var c []sniffLine
	for i, e := range events {
		conn := fmt.Sprintf("c%d", i)
		uri := wvProxyURI + "?peer_id=" + wvPeerID
		if e != "" {
			uri += "&event=" + e
		}
		c = append(c, sniffLine{Kind: "http_request", Conn: conn, URI: uri},
			sniffLine{Kind: "http_response", Conn: conn, Status: 200, Answer: map[string]any{"interval": 1800.0}})
	}
	return wvCapture(c...)
}

func wvHost(extra ...sniffLine) []sniffLine {
	return wvCapture(append([]sniffLine{{Kind: "lsd", Src: "172.30.0.3:6771", Dst: "239.192.152.143:6771", InfoHashes: []string{controlHash}}}, extra...)...)
}

func wvInput(variant string) weaverWireInput {
	in := weaverWireInput{
		Variant: variant, InfoHash: testHash, ControlHash: controlHash, WeaverIP: wvWeaverIP, WeaverPort: 19691,
		ClientKey: testClient, WeaverPeerID: wvPeerID, RequireEncryption: variant == "b",
		Proxy: wvProxy("started", "completed", "stopped"), Host: wvHost(),
		Lines: wvLines("started", "completed", "stopped"), Route: unit3dRoute,
		From: 0, Through: 2,
	}
	if variant == "b" {
		in.Leecher = wvCapture(
			sniffLine{Kind: "opaque", Conn: "p1", Src: wvPeer, Dst: wvLeecher},
			sniffLine{Kind: "opaque", Conn: "p1", Src: wvLeecher, Dst: wvPeer})
	} else {
		in.Leecher = wvCapture(
			sniffLine{Kind: "handshake", Conn: "p1", Src: wvPeer, Dst: wvLeecher, Reserved: "0000000000100004", DHTBit: boolp(false)},
			sniffLine{Kind: "handshake", Conn: "p1", Src: wvLeecher, Dst: wvPeer, Reserved: "0000000000100005", DHTBit: boolp(true)},
			sniffLine{Kind: "ext_handshake", Conn: "p1", Src: wvPeer, Dst: wvLeecher, M: map[string]int64{"ut_metadata": 2}, UTPex: boolp(false)},
			sniffLine{Kind: "ext_handshake", Conn: "p1", Src: wvLeecher, Dst: wvPeer, M: map[string]int64{"ut_pex": 1}, UTPex: boolp(true)})
	}
	return in
}

func failed(checks []smokeCheck) []string {
	var out []string
	for _, c := range checks {
		if !c.OK {
			out = append(out, c.Name+": "+c.Detail)
		}
	}
	return out
}

func hasFailure(checks []smokeCheck, name string) bool {
	for _, c := range checks {
		if c.Name == name {
			return !c.OK
		}
	}
	return false
}

func TestWeaverWireCleanVariants(t *testing.T) {
	for _, v := range []string{"a", "b"} {
		if bad := failed(judgeWeaverWire(wvInput(v))); len(bad) != 0 {
			t.Fatalf("variant %s: %v", v, bad)
		}
	}
	in := wvInput("a")
	in.Ocelot = true
	if !hasFailure(judgeWeaverWire(in), "A: Ocelot whitelist accepts -qB53 from Weaver under client = QBITTORRENT") {
		t.Fatal("a -WV17 peer id passed the -qB53 check")
	}
}

func TestWeaverWireCatchesDiscovery(t *testing.T) {
	in := wvInput("a")
	in.Leecher[1].DHTBit = boolp(true)
	if !hasFailure(judgeWeaverWire(in), "A: Weaver's handshake: DHT bit clear") {
		t.Fatal("Weaver's DHT bit passed")
	}
	in = wvInput("a")
	in.Leecher[3].UTPex, in.Leecher[3].M = boolp(true), map[string]int64{"ut_pex": 1}
	if !hasFailure(judgeWeaverWire(in), "A: Weaver's extension handshake offers no ut_pex") {
		t.Fatal("Weaver's ut_pex passed")
	}
	in = wvInput("a")
	in.Host = wvHost(sniffLine{Kind: "lsd", Src: wvWeaverIP + ":6771", Dst: "239.192.152.143:6771", InfoHashes: []string{testHash}})
	if !hasFailure(judgeWeaverWire(in), "A: no LSD or DHT from Weaver for the private torrent") {
		t.Fatal("LSD for the private torrent passed")
	}
	in = wvInput("a")
	in.Host = wvCapture(sniffLine{Kind: "dht", Src: "0.0.0.0:19691", Dst: "1.2.3.4:6881"})
	if !hasFailure(judgeWeaverWire(in), "A: no LSD or DHT from Weaver for the private torrent") {
		t.Fatal("a capture without the LSD control, carrying DHT, passed")
	}
}

func TestWeaverWireEncryption(t *testing.T) {
	in := wvInput("b")
	in.Leecher = wvInput("a").Leecher
	if !hasFailure(judgeWeaverWire(in), "B: Weaver's peer streams are MSE from the first bytes") {
		t.Fatal("plaintext under required encryption passed")
	}
	in = wvInput("b")
	in.Lines[1].Raw = strings.Replace(in.Lines[1].Raw, "requirecrypto=1", "requirecrypto=0", 1)
	if !hasFailure(judgeWeaverWire(in), "B: requirecrypto=1 on every announce") {
		t.Fatal("an announce without requirecrypto=1 passed")
	}
	// Announcing as qBittorrent: supportcrypto alone passes, requirecrypto fails.
	const check = "B: supportcrypto=1 and no requirecrypto on every announce, as qBittorrent sends"
	asQbit := func(query string) weaverWireInput {
		in := wvInput("b")
		in.WeaverPeerID = "-qB5300-abcdefghijkl"
		for i := range in.Lines {
			in.Lines[i].Raw = strings.Replace(in.Lines[i].Raw, wvPeerID, in.WeaverPeerID, 1)
			in.Lines[i].Raw = strings.Replace(in.Lines[i].Raw, "&supportcrypto=1&requirecrypto=1", query, 1)
			if in.Lines[i].PeerID == wvPeerID {
				in.Lines[i].PeerID = in.WeaverPeerID
			}
		}
		return in
	}
	if hasFailure(judgeWeaverWire(asQbit("&supportcrypto=1")), check) {
		t.Fatal("qBittorrent's announce was refused")
	}
	if !hasFailure(judgeWeaverWire(asQbit("&supportcrypto=1&requirecrypto=1")), check) {
		t.Fatal("requirecrypto under the qBittorrent client passed")
	}
}

func TestWeaverWireLifecycle(t *testing.T) {
	in := wvInput("a")
	in.Lines = wvLines("started", "completed", "", "stopped", "stopped")
	if !hasFailure(judgeWeaverWire(in), "A: Weaver's lifecycle in the tracker log, each once") {
		t.Fatal("two stopped announces passed")
	}
	in = wvInput("a")
	in.Lines = wvLines("started", "completed", "stopped")
	in.Through = 1
	if !hasFailure(judgeWeaverWire(in), "A: Weaver's lifecycle in the tracker log, each once") {
		t.Fatal("a stopped announce outside the window counted")
	}
	// The window is the log's lines, not its clock: lines stamped before
	// the session's start but logged after its mark count, and an earlier
	// session's stopped line before the mark does not.
	in = wvInput("a")
	in.Lines = append(wvLines("stopped"), wvLines("started", "completed", "stopped")...)
	for i := range in.Lines {
		in.Lines[i].Time = time.Date(2026, 10, 30, 2, 0, 0, 0, time.UTC)
	}
	in.From, in.Through = 1, 3
	if hasFailure(judgeWeaverWire(in), "A: Weaver's lifecycle in the tracker log, each once") {
		t.Fatal("the session's own lines, in one millisecond, did not count once each")
	}
	in.From = 0
	if !hasFailure(judgeWeaverWire(in), "A: Weaver's lifecycle in the tracker log, each once") {
		t.Fatal("a stopped line before the mark counted")
	}
	in = wvInput("a")
	in.Proxy = wvCapture(sniffLine{Kind: "http_request", Conn: "c", URI: wvProxyURI + "?event=started"},
		sniffLine{Kind: "http_response", Conn: "c", Status: 200, Answer: map[string]any{"failure reason": "Your client is not on the whitelist"}})
	if !hasFailure(judgeWeaverWire(in), "A: tracker accepted every Weaver announce on the wire") {
		t.Fatal("a failure answer passed")
	}
}

func TestWeaverWireCaptureIntegrity(t *testing.T) {
	in := wvInput("b")
	in.Leecher = in.Leecher[:len(in.Leecher)-1]
	if !hasFailure(judgeWeaverWire(in), "B: leecher capture complete") || !hasFailure(judgeWeaverWire(in), "B: Weaver's peer streams are MSE from the first bytes") {
		t.Fatal("a capture with no final stats passed")
	}
}

func TestJudgeWeaverTable(t *testing.T) {
	row := func(id int64, event string) tableAnnounce {
		return tableAnnounce{ID: id, Passkey: testClient, InfoHash: strings.ToUpper(testHash), Event: event, Numwant: 15}
	}
	rows := []tableAnnounce{row(1, "started"), row(2, "completed"), row(3, "stopped"), row(4, "started"), row(5, "completed"), row(6, "stopped"), row(7, "started")}
	if bad := failed(judgeWeaverTable(rows, testClient, testHash, 0, 3, "a")); len(bad) != 0 {
		t.Fatal(bad)
	}
	if bad := failed(judgeWeaverTable(rows, testClient, testHash, 3, 6, "b")); len(bad) != 0 {
		t.Fatal(bad)
	}
	if bad := failed(judgeWeaverTable(rows, testClient, testHash, 3, 7, "b")); len(bad) == 0 {
		t.Fatal("two started rows passed")
	}
}

func TestRawQuery(t *testing.T) {
	q := rawQuery(`{"uri":"/k/announce?peer_id=-qB5300-abc&requirecrypto=1&numwant=50","status":200}`)
	if q.Get("requirecrypto") != "1" || q.Get("numwant") != "50" || peerPrefix(q.Get("peer_id")) != "-qB53" {
		t.Fatalf("query %v", q)
	}
	if len(rawQuery("not json")) != 0 {
		t.Fatal("garbage parsed")
	}
}

// A wait after an action matches the log's lines from the mark taken
// before it, whatever their times say against the harness clock.
func TestAnnounceFromMark(t *testing.T) {
	at := func(ms int) time.Time { return time.Date(2026, 12, 10, 0, 37, 31, ms*int(time.Millisecond), time.UTC) }
	list := []announceLine{
		{Time: at(100), Action: "announce", Key: "s", Event: "started"},
		{Time: at(200), Action: "health"},
		{Time: at(762), Action: "announce", Key: "s", Event: "stopped"},
		{Time: at(762), Action: "announce", Key: "s", Event: ""},
	}
	stopped := func(a announceLine) bool { return a.Key == "s" && a.Event == "stopped" }
	// The harness read 31.800 before stopping; the tracker logged the
	// stopped at 31.762 on its own clock, after the mark.
	if a, i, ok := announceFrom(list, 2, stopped); !ok || i != 2 || !a.Time.Equal(at(762)) {
		t.Fatalf("stopped after the mark: %v %d %v", a, i, ok)
	}
	// One logged before the mark does not match.
	early := append([]announceLine{{Time: at(900), Action: "announce", Key: "s", Event: "stopped"}}, list[:2]...)
	if _, _, ok := announceFrom(early, 1, stopped); ok {
		t.Fatal("a stopped line before the mark matched")
	}
	// A follow-up in the same millisecond as its anchor matches by line.
	plain := func(a announceLine) bool { return a.Key == "s" && a.Event == "" }
	if _, i, ok := announceFrom(list, 2+1, plain); !ok || i != 3 {
		t.Fatalf("same-millisecond follow-up: %d %v", i, ok)
	}
	// Only announces match, and a mark past the log matches nothing.
	if _, _, ok := announceFrom(list, 1, func(a announceLine) bool { return a.Action == "health" }); ok {
		t.Fatal("a health line matched")
	}
	if _, _, ok := announceFrom(list, len(list), stopped); ok {
		t.Fatal("a mark past the log matched")
	}
}

func TestSessionLines(t *testing.T) {
	lines := wvLines("started", "completed", "", "stopped")
	if got := sessionLines(lines, 1, 2); len(got) != 2 || got[0].Event != "completed" || got[1].Event != "" {
		t.Fatalf("lines 1 through 2: %v", got)
	}
	if got := sessionLines(lines, 0, 99); len(got) != 4 {
		t.Fatalf("through past the log: %d", len(got))
	}
	if got := sessionLines(lines, 3, 2); got != nil {
		t.Fatalf("empty window: %v", got)
	}
}
