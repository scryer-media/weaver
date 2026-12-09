// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"strings"
	"testing"
	"time"
)

const (
	testHash    = "0123456789abcdef0123456789abcdef01234567"
	controlHash = "fedcba9876543210fedcba9876543210fedcba98"
	testPeerID  = "-qB5230-leecher00001"
	testLeecher = "leecherkey"
	testSeeder  = "seederkey"
	testClient  = "clientkey"
	seederAddr  = "10.0.0.2:19681"
	leecherAddr = "10.0.0.3:40001"
	leecherHTTP = "10.0.0.3:50000"
	trackerHTTP = "10.0.0.9:6969"
)

func u64(v uint64) *uint64 { return &v }
func boolp(v bool) *bool   { return &v }

var lifecycle = []string{"started", "completed", "", "stopped"}

func announceURI(key, event string) string {
	uri := "/announce/" + key + "?peer_id=" + testPeerID + "&port=19682&left=0"
	if event != "" {
		uri += "&event=" + event
	}
	return uri
}

// goodCapture is a complete capture of one proxied-tracker run: the seeder's
// plaintext BEP 10 handshake without ut_pex, and an answered request per
// lifecycle step.
func goodCapture() []sniffLine {
	c := []sniffLine{
		{Kind: "start", Note: "AF_PACKET on eth0"},
		{Kind: "handshake", Src: seederAddr, Dst: leecherAddr, InfoHash: testHash},
		{Kind: "handshake", Src: leecherAddr, Dst: seederAddr, InfoHash: testHash},
		{Kind: "ext_handshake", Src: seederAddr, Dst: leecherAddr, Client: "qBittorrent/5.2.3", M: map[string]int64{"ut_metadata": 2}, UTPex: boolp(false)},
		{Kind: "lsd", Src: "10.0.0.3:6771", Dst: "239.192.152.143:6771", InfoHash: controlHash, InfoHashes: []string{controlHash}},
	}
	for i, ev := range lifecycle {
		conn := "c" + string(rune('0'+i))
		c = append(c,
			sniffLine{Kind: "http_request", Conn: conn, Src: leecherHTTP, Dst: trackerHTTP, URI: announceURI(testLeecher, ev)},
			sniffLine{Kind: "http_response", Conn: conn, Src: trackerHTTP, Dst: leecherHTTP, Status: 200, Answer: map[string]any{"interval": 15.0}},
		)
	}
	return append(c, sniffLine{Kind: "capture_stats", Packets: u64(900), Drops: u64(0), Note: "final, at SIGTERM; 0 frames drained from the kernel buffer after the signal"})
}

func goodRequests() []announceLine {
	out := []announceLine{{Action: "health"}}
	for _, ev := range lifecycle {
		out = append(out, announceLine{Action: "announce", Key: testLeecher, PeerID: testPeerID, Event: ev})
	}
	return append(out, announceLine{Action: "announce", Key: testSeeder, PeerID: "-qB5230-seeder000001", Event: "started"})
}

func goodInput() verdictInput {
	return verdictInput{
		Profile:       "private-tracker-unit3d",
		InfoHash:      testHash,
		Keys:          map[string]string{"seeder": testSeeder, "leecher": testLeecher, "client": testClient},
		LeecherPeerID: testPeerID,
		Requests:      goodRequests(),
		Capture:       goodCapture(),
		Route:         unit3dRoute,
		PEX:           map[string]bool{"seeder": true, "leecher": true},
		Prefs: map[string]map[string]bool{
			"seeder":  {"pex": true, "dht": false, "lsd": true},
			"leecher": {"pex": true, "dht": false, "lsd": true},
		},
		ControlHash:  controlHash,
		RequirePlain: true,
	}
}

func verdicts(in verdictInput) map[string]smokeCheck {
	checks, _ := judge(in)
	out := map[string]smokeCheck{}
	for _, c := range checks {
		out[c.Name] = c
	}
	return out
}

func TestJudgePassesCompleteRuns(t *testing.T) {
	checks, answers := judge(goodInput())
	for _, c := range checks {
		if !c.OK {
			t.Errorf("%s failed on a good run: %s", c.Name, c.Detail)
		}
	}
	if len(answers) != len(lifecycle) {
		t.Errorf("%d tracker answers recorded, want %d", len(answers), len(lifecycle))
	}
}

func dropKind(c []sniffLine, kind string) []sniffLine {
	var out []sniffLine
	for _, ev := range c {
		if ev.Kind != kind {
			out = append(out, ev)
		}
	}
	return out
}

func TestJudgeFailsEachCheck(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*verdictInput)
		fails  []string
	}{
		{"final stats missing (capture still running)", func(in *verdictInput) {
			in.Capture = dropKind(in.Capture, "capture_stats")
			in.Capture = append(in.Capture, sniffLine{Kind: "capture_stats", Packets: u64(10), Drops: u64(0), Note: "periodic"})
		}, []string{"capture complete", "private flag suppresses ut_pex", "private torrent stays off LSD and DHT"}},
		{"kernel drops in the final stats", func(in *verdictInput) {
			in.Capture[len(in.Capture)-1].Drops = u64(3)
		}, []string{"capture complete", "private flag suppresses ut_pex", "private torrent stays off LSD and DHT"}},
		{"capture error", func(in *verdictInput) {
			in.Capture = append(in.Capture, sniffLine{Kind: "capture_error", Note: "PACKET_STATISTICS getsockopt failed"})
		}, []string{"capture complete", "private flag suppresses ut_pex", "private torrent stays off LSD and DHT"}},
		{"gap on a rig-peer stream", func(in *verdictInput) {
			in.Capture = append(in.Capture, sniffLine{Kind: "gap", Src: seederAddr, Dst: leecherAddr, Note: "FIN at seq 9 but bytes end at 5"})
		}, []string{"capture complete", "private flag suppresses ut_pex", "private torrent stays off LSD and DHT"}},
		{"unfollowed tracker connection", func(in *verdictInput) {
			in.Capture = append(in.Capture, sniffLine{Kind: "unfollowed", Src: leecherHTTP, Dst: trackerHTTP})
		}, []string{"capture complete", "private flag suppresses ut_pex", "private torrent stays off LSD and DHT"}},
		{"no start event", func(in *verdictInput) { in.Capture = dropKind(in.Capture, "start") }, []string{"capture complete", "private flag suppresses ut_pex", "private torrent stays off LSD and DHT"}},
		{"LSD announce for the torrent", func(in *verdictInput) {
			in.Capture = append(in.Capture, sniffLine{Kind: "lsd", Src: "10.0.0.3:6771", Dst: "239.192.152.143:6771", InfoHash: testHash})
		}, []string{"private torrent stays off LSD and DHT"}},
		{"LSD datagram naming the control and the private torrent", func(in *verdictInput) {
			in.Capture = append(in.Capture, sniffLine{Kind: "lsd", Src: "10.0.0.3:6771", Dst: "239.192.152.143:6771", InfoHash: controlHash, InfoHashes: []string{controlHash, testHash}})
		}, []string{"private torrent stays off LSD and DHT"}},
		{"LSD datagram naming another torrent", func(in *verdictInput) {
			in.Capture = append(in.Capture, sniffLine{Kind: "lsd", Src: "10.0.0.3:6771", Dst: "239.192.152.143:6771", InfoHash: strings.Repeat("ab", 20)})
		}, []string{"private torrent stays off LSD and DHT"}},
		{"silent capture: no LSD for the public control", func(in *verdictInput) { in.Capture = dropKind(in.Capture, "lsd") },
			[]string{"private torrent stays off LSD and DHT"}},
		{"LSD off in the leecher", func(in *verdictInput) { in.Prefs["leecher"]["lsd"] = false }, []string{"private torrent stays off LSD and DHT"}},
		{"DHT on in the seeder", func(in *verdictInput) { in.Prefs["seeder"]["dht"] = true }, []string{"private torrent stays off LSD and DHT"}},
		{"leecher preferences unread", func(in *verdictInput) { delete(in.Prefs, "leecher") }, []string{"private torrent stays off LSD and DHT"}},
		{"DHT datagram", func(in *verdictInput) {
			in.Capture = append(in.Capture, sniffLine{Kind: "dht", Src: "10.0.0.3:19682", Dst: "10.0.0.7:6881"})
		}, []string{"private torrent stays off LSD and DHT"}},
		{"plain announce missing where required", func(in *verdictInput) {
			var keep []announceLine
			for _, r := range in.Requests {
				if !(r.Action == "announce" && r.Event == "") {
					keep = append(keep, r)
				}
			}
			in.Requests = keep
			in.Capture = dropConn(in.Capture, "c2")
		}, []string{"lifecycle accepted exactly once"}},
		{"opaque rig-peer stream", func(in *verdictInput) {
			in.Capture = append(in.Capture, sniffLine{Kind: "opaque", Src: leecherAddr, Dst: seederAddr})
		}, []string{"plaintext peer connection captured", "private flag suppresses ut_pex"}},
		{"no handshake for the infohash", func(in *verdictInput) { in.Capture = dropKind(in.Capture, "handshake") }, []string{"plaintext peer connection captured"}},
		{"seeder offers ut_pex", func(in *verdictInput) {
			in.Capture = append(in.Capture, sniffLine{Kind: "ext_handshake", Src: seederAddr, Dst: leecherAddr, M: map[string]int64{"ut_pex": 1}})
		}, []string{"private flag suppresses ut_pex"}},
		{"ut_pex message", func(in *verdictInput) {
			in.Capture = append(in.Capture, sniffLine{Kind: "ut_pex", Src: seederAddr, Dst: leecherAddr})
		}, []string{"private flag suppresses ut_pex"}},
		{"PEX disabled on a client", func(in *verdictInput) { in.PEX["seeder"] = false }, []string{"private flag suppresses ut_pex"}},
		{"PEX preference unread", func(in *verdictInput) { delete(in.PEX, "leecher") }, []string{"private flag suppresses ut_pex"}},
		{"no seeder BEP 10 handshake", func(in *verdictInput) { in.Capture = dropKind(in.Capture, "ext_handshake") }, []string{"private flag suppresses ut_pex"}},
		{"unrouted request", func(in *verdictInput) {
			in.Requests = append(in.Requests, announceLine{Action: "unrouted"})
		}, []string{"every tracker request carries a registered key"}},
		{"mangled path", func(in *verdictInput) {
			in.Requests = append(in.Requests, announceLine{Action: "other", Key: ""})
		}, []string{"every tracker request carries a registered key"}},
		{"foreign key", func(in *verdictInput) {
			in.Requests = append(in.Requests, announceLine{Action: "announce", Key: "stranger"})
		}, []string{"every tracker request carries a registered key"}},
		{"no requests at all", func(in *verdictInput) { in.Requests = []announceLine{{Action: "health"}} },
			[]string{"every tracker request carries a registered key", "lifecycle accepted exactly once"}},
		{"started twice", func(in *verdictInput) {
			in.Requests = append(in.Requests, announceLine{Action: "announce", Key: testLeecher, PeerID: testPeerID, Event: "started"})
		}, []string{"lifecycle accepted exactly once"}},
		{"stopped missing", func(in *verdictInput) {
			var keep []announceLine
			for _, r := range in.Requests {
				if r.Event != "stopped" {
					keep = append(keep, r)
				}
			}
			in.Requests = keep
		}, []string{"lifecycle accepted exactly once"}},
		{"refused lifecycle step on the wire", func(in *verdictInput) {
			for i, ev := range in.Capture {
				if ev.Kind == "http_response" && ev.Conn == "c0" {
					in.Capture[i].Answer = map[string]any{"failure reason": "unregistered torrent"}
				}
			}
		}, []string{"lifecycle accepted exactly once", "tracker answers decoded, none refused"}},
		{"unanswered request", func(in *verdictInput) {
			in.Capture = append(in.Capture, sniffLine{Kind: "http_request", Conn: "c9", Src: leecherHTTP, Dst: trackerHTTP, URI: "/scrape/" + testLeecher})
		}, []string{"tracker answers decoded, none refused"}},
		{"undecodable answer", func(in *verdictInput) {
			for i, ev := range in.Capture {
				if ev.Kind == "http_response" && ev.Conn == "c2" {
					in.Capture[i].Note = "gzip: invalid header"
				}
			}
		}, []string{"lifecycle accepted exactly once", "tracker answers decoded, none refused"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := goodInput()
			tc.mutate(&in)
			got := verdicts(in)
			want := map[string]bool{}
			for _, name := range tc.fails {
				want[name] = true
				c, ok := got[name]
				if !ok {
					t.Fatalf("check %q missing", name)
				}
				if c.OK {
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

func TestJudgeWithoutPlainRequirement(t *testing.T) {
	in := goodInput()
	in.RequirePlain = false
	var keep []announceLine
	for _, r := range in.Requests {
		if !(r.Action == "announce" && r.Event == "") {
			keep = append(keep, r)
		}
	}
	in.Requests = keep
	in.Capture = dropConn(in.Capture, "c2")
	for name, c := range verdicts(in) {
		if !c.OK {
			t.Errorf("%s failed without a plain announce where none is required: %s", name, c.Detail)
		}
	}
}

func dropConn(c []sniffLine, conn string) []sniffLine {
	var out []sniffLine
	for _, ev := range c {
		if ev.Conn != conn {
			out = append(out, ev)
		}
	}
	return out
}

func TestParseProxyLog(t *testing.T) {
	raw := strings.Join([]string{
		`ptr-ocelot-proxy {"msec":"1761598800.123","uri":"/k1/announce?event=completed&peer_id=p"}`,
		`ptr-ocelot-proxy {"msec":"1761598801.5","uri":"/` + ocelotSiteSecret + `/update?action=add_user"}`,
		`ptr-ocelot-proxy {"msec":"1761598802","uri":"/announce"}`,
		`ptr-ocelot-proxy {"msec":"1761598803","uri":""}`,
	}, "\n")
	got := parseProxyLog(raw, ocelotRoute)
	if len(got) != 3 {
		t.Fatalf("%d requests, want 3: %+v", len(got), got)
	}
	if g := got[0]; g.Action != "announce" || g.Key != "k1" || g.Event != "completed" {
		t.Errorf("announce %+v", g)
	}
	if got[1].Action != "site" || got[2].Action != "other" || got[2].Key != "" {
		t.Errorf("site/other %+v %+v", got[1], got[2])
	}
	if want := time.Unix(1761598800, 123*int64(time.Millisecond)); !got[0].Time.Equal(want) {
		t.Errorf("time %v, want %v", got[0].Time, want)
	}
}

func TestMsecTime(t *testing.T) {
	cases := map[string]time.Time{
		"1761598800.123": time.Unix(1761598800, 123e6),
		"1761598800.5":   time.Unix(1761598800, 500e6),
		"1761598800":     time.Unix(1761598800, 0),
		"garbage":        {},
	}
	for raw, want := range cases {
		if got := msecTime(raw); !got.Equal(want) {
			t.Errorf("msecTime(%q) = %v, want %v", raw, got, want)
		}
	}
}
