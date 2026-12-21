// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

const (
	shProxy     = "10.89.0.5"
	shOcelot    = "10.89.0.6"
	shQbitKey   = "qbitleecherkey00000000000000000a"
	shWeaverKey = "weaverclientkey0000000000000000b"
	shWeaverPID = "-qB5300-WvTail0000001"
)

// shHash is a 20-byte info hash with bytes either side of every escaping
// rule (alphanumerics, unreserved marks, controls, high bytes).
var shHash = []byte{0x12, 0x34, 'V', 0x78, 0x9a, '-', '.', '_', '~', 0x00, 0xff, 'z', 'Q', 0x20, 0x2f, 0xab, 0xcd, 0xef, '7', 0x80}

// shEscape escapes as the fixture's qBittorrent does: alphanumerics and
// -._~ bare, everything else %XX in upper hex.
func shEscape(b []byte) string {
	var sb strings.Builder
	for _, c := range b {
		if isAlnumByte(c) || strings.IndexByte("-._~", c) >= 0 {
			sb.WriteByte(c)
		} else {
			fmt.Fprintf(&sb, "%%%02X", c)
		}
	}
	return sb.String()
}

// lowerEscapes lower-cases the hex digits of every %XX, nothing else.
func lowerEscapes(raw string) string {
	var sb strings.Builder
	for _, e := range escapes(raw) {
		if len(e.written) == 3 {
			sb.WriteString(strings.ToLower(e.written))
		} else {
			sb.WriteString(e.written)
		}
	}
	return sb.String()
}

// shapeFixture is one recorded announce request.
type shapeFixture struct {
	key, dst    string
	requestLine string // "" builds GET <target> HTTP/1.1
	proto       string
	args        []queryArg
	headers     []string
}

func (f shapeFixture) line() sniffLine {
	parts := make([]string, len(f.args))
	for i, a := range f.args {
		parts[i] = a.Name + "=" + a.Raw
	}
	target := "/" + f.key + "/announce?" + strings.Join(parts, "&")
	proto := f.proto
	if proto == "" {
		proto = "HTTP/1.1"
	}
	return sniffLine{Kind: "http_request", Src: "10.89.0.3:40001", Dst: f.dst + ":34000", URI: target,
		RequestLine: "GET " + target + " " + proto, HeaderLines: append([]string{}, f.headers...)}
}

func (f *shapeFixture) set(name, raw string) {
	for i := range f.args {
		if f.args[i].Name == name {
			f.args[i].Raw = raw
			return
		}
	}
	f.args = append(f.args, queryArg{name, raw})
}

func (f *shapeFixture) drop(name string) {
	var keep []queryArg
	for _, a := range f.args {
		if a.Name != name {
			keep = append(keep, a)
		}
	}
	f.args = keep
}

func (f *shapeFixture) header(i int, line string) { f.headers[i] = line }

// qbitFixture is a qBittorrent-shaped announce for one event.
func qbitFixture(event string) shapeFixture {
	args := []queryArg{
		{"info_hash", shEscape(shHash)}, {"peer_id", shEscape([]byte("-qB5300-a.B_c~D0e1F2g"))},
		{"port", "19682"}, {"uploaded", "0"}, {"downloaded", "0"}, {"left", "1048576"}, {"corrupt", "0"},
		{"key", "AEB9ABBF"},
	}
	if event != "" {
		args = append(args, queryArg{"event", event})
	}
	args = append(args, []queryArg{{"numwant", "200"}, {"compact", "1"}, {"no_peer_id", "1"}, {"supportcrypto", "1"}, {"redundant", "0"}}...)
	return shapeFixture{key: shQbitKey, dst: shProxy, args: args,
		headers: []string{"Host: ocelot-proxy:34000", "User-Agent: qBittorrent/5.3.0", "Accept-Encoding: gzip", "Connection: close"}}
}

// weaverFixture is the same shape from Weaver: its own peer id tail, key,
// port, counts and Host value.
func weaverFixture(event string) shapeFixture {
	f := qbitFixture(event)
	f.key = shWeaverKey
	f.set("peer_id", shEscape([]byte(shWeaverPID)))
	f.set("key", "1C2D3E4F")
	f.set("port", "19691")
	f.set("left", "0")
	f.set("uploaded", "1048576")
	f.header(0, "Host: "+shProxy+":34000")
	return f
}

func shapeInput(qb, wv func(*shapeFixture)) qbitShapeInput {
	in := qbitShapeInput{Variant: "a", InfoHash: hex.EncodeToString(shHash), WeaverKey: shWeaverKey, WeaverPeerID: shWeaverPID,
		QbitKeys: []string{"qbitseederkey", shQbitKey}, ProxyIP: shProxy, Route: ocelotRoute}
	for _, e := range shapeEvents {
		q, w := qbitFixture(e), weaverFixture(e)
		if qb != nil {
			qb(&q)
		}
		if wv != nil {
			wv(&w)
		}
		in.Capture = append(in.Capture, q.line(), w.line())
	}
	return in
}

// failed lists the dimensions that failed, by the name after the tag.
func shapeFailed(checks []smokeCheck) map[string]string {
	out := map[string]string{}
	for _, c := range checks {
		if !c.OK {
			out[strings.TrimPrefix(c.Name, "A: qBittorrent announce shape: ")] = c.Detail
		}
	}
	return out
}

func shapeNotCompared(checks []smokeCheck) []string {
	var out []string
	for _, c := range checks {
		if c.NotCompared {
			out = append(out, strings.TrimPrefix(c.Name, "A: qBittorrent announce shape: "))
		}
	}
	return out
}

func findCheck(checks []smokeCheck, suffix string) (smokeCheck, bool) {
	for _, c := range checks {
		if strings.HasSuffix(c.Name, suffix) {
			return c, true
		}
	}
	return smokeCheck{}, false
}

func TestQbitShapeIdenticalPasses(t *testing.T) {
	checks := judgeQbitShape(shapeInput(nil, nil))
	if f := shapeFailed(checks); len(f) != 0 {
		t.Fatalf("failed %v", f)
	}
	// Every event paired; only the URL placement is not compared (no
	// query of its own in the tracker URLs).
	if nc := shapeNotCompared(checks); fmt.Sprint(nc) != "[tracker URL query placement not compared]" {
		t.Fatalf("not compared %v", nc)
	}
	if _, ok := findCheck(checks, "(accepted)"); ok {
		t.Fatalf("known difference reported without an Accept header")
	}
	c, _ := findCheck(checks, "header names, order and letter case")
	if !strings.Contains(c.Detail, "same on started, completed, plain, stopped") || !strings.Contains(c.Detail, "Host, User-Agent, Accept-Encoding, Connection") {
		t.Fatalf("detail %q", c.Detail)
	}
}

func TestQbitShapeAcceptAlonePassesAndIsReported(t *testing.T) {
	checks := judgeQbitShape(shapeInput(nil, func(f *shapeFixture) {
		f.headers = []string{f.headers[0], f.headers[1], "Accept: */*", f.headers[2], f.headers[3]}
	}))
	if f := shapeFailed(checks); len(f) != 0 {
		t.Fatalf("failed %v", f)
	}
	c, ok := findCheck(checks, "known difference: Weaver adds Accept: */* (accepted)")
	if !ok || !c.OK || c.NotCompared || !strings.Contains(c.Detail, "on started, completed, plain, stopped") {
		t.Fatalf("known difference %+v (found %t)", c, ok)
	}
}

func TestQbitShapeDifferencesFail(t *testing.T) {
	const (
		present = "query argument names present"
		order   = "query argument order"
		escape  = "info_hash and peer_id escaping"
		forms   = "argument forms"
		reqLine = "request line"
		names   = "header names, order and letter case"
		values  = "User-Agent, Accept-Encoding and Connection values, Host by form"
	)
	cases := []struct {
		name string
		wv   func(*shapeFixture)
		want map[string]string // failing dimension -> a substring of its detail
	}{
		{"argument order", func(f *shapeFixture) { f.args[0], f.args[1] = f.args[1], f.args[0] },
			map[string]string{order: "started: argument order: qBittorrent info_hash,peer_id,port"}},
		{"argument missing", func(f *shapeFixture) { f.drop("numwant") },
			map[string]string{present: `numwant: qBittorrent sends it ("200"), Weaver does not`}},
		{"argument extra", func(f *shapeFixture) { f.set("requirecrypto", "1") },
			map[string]string{present: `requirecrypto: Weaver sends it ("1"), qBittorrent does not`}},
		{"info_hash hex case", func(f *shapeFixture) { f.set("info_hash", lowerEscapes(shEscape(shHash))) },
			map[string]string{escape: "info_hash/peer_id escape hex case: qBittorrent upper, Weaver lower"}},
		{"info_hash escapes a mark", func(f *shapeFixture) {
			f.set("info_hash", strings.Replace(shEscape(shHash), "~", "%7E", 1))
		}, map[string]string{escape: `byte 0x7e: qBittorrent "~", Weaver "%7E"`}},
		{"peer_id escapes the dash", func(f *shapeFixture) {
			f.set("peer_id", strings.ReplaceAll(shEscape([]byte(shWeaverPID)), "-", "%2D"))
		}, map[string]string{escape: `byte 0x2d: qBittorrent "-", Weaver "-" and "%2D"`}},
		{"key decimal", func(f *shapeFixture) { f.set("key", "2931043263") },
			map[string]string{forms: `key: qBittorrent 8 upper hex, Weaver 10 decimal digits`}},
		{"key lower hex", func(f *shapeFixture) { f.set("key", "aeb9abbf") },
			map[string]string{forms: `key: qBittorrent 8 upper hex, Weaver 8 lower hex`}},
		{"compact", func(f *shapeFixture) { f.set("compact", "0") },
			map[string]string{forms: `compact: qBittorrent "1", Weaver "0"`}},
		{"no_peer_id", func(f *shapeFixture) { f.drop("no_peer_id") },
			map[string]string{present: "no_peer_id: qBittorrent sends it"}},
		{"numwant", func(f *shapeFixture) { f.set("numwant", "50") },
			map[string]string{forms: `numwant: qBittorrent "200", Weaver "50"`}},
		{"supportcrypto", func(f *shapeFixture) { f.drop("supportcrypto") },
			map[string]string{present: "supportcrypto: qBittorrent sends it"}},
		{"count form", func(f *shapeFixture) { f.set("left", "1.0e6") },
			map[string]string{forms: `left: qBittorrent "1048576" (7 decimal digits), Weaver "1.0e6" (5 text)`}},
		{"HTTP version", func(f *shapeFixture) { f.proto = "HTTP/1.0" },
			map[string]string{reqLine: `HTTP version: qBittorrent "HTTP/1.1", Weaver "HTTP/1.0"`}},
		{"header re-cased", func(f *shapeFixture) { f.header(1, "user-agent: qBittorrent/5.3.0") },
			map[string]string{names: `re-cased: qBittorrent "User-Agent", Weaver "user-agent"`}},
		{"header reordered", func(f *shapeFixture) { f.headers[2], f.headers[3] = f.headers[3], f.headers[2] },
			map[string]string{names: "started: reordered; started: qBittorrent [Host, User-Agent, Accept-Encoding, Connection], Weaver [Host, User-Agent, Connection, Accept-Encoding]"}},
		{"header extra", func(f *shapeFixture) { f.headers = append(f.headers, "Accept-Language: en") },
			map[string]string{names: `extra Accept-Language: "en" (Weaver sends it, qBittorrent does not)`}},
		{"Accept with another value", func(f *shapeFixture) { f.headers = append(f.headers, "Accept: text/plain") },
			map[string]string{names: `extra Accept: "text/plain"`}},
		{"header missing", func(f *shapeFixture) { f.headers = f.headers[:3] },
			map[string]string{names: "missing Connection (qBittorrent sends it, Weaver does not)", values: `Connection: qBittorrent "close", Weaver absent`}},
		{"User-Agent value", func(f *shapeFixture) { f.header(1, "User-Agent: qBittorrent/5.2.1") },
			map[string]string{values: `User-Agent: qBittorrent "qBittorrent/5.3.0", Weaver "qBittorrent/5.2.1"`}},
		{"Accept-Encoding value", func(f *shapeFixture) { f.header(2, "Accept-Encoding: gzip, deflate") },
			map[string]string{values: `Accept-Encoding: qBittorrent "gzip", Weaver "gzip, deflate"`}},
		{"Connection value", func(f *shapeFixture) { f.header(3, "Connection: keep-alive") },
			map[string]string{values: `Connection: qBittorrent "close", Weaver "keep-alive"`}},
		{"Host form", func(f *shapeFixture) { f.header(0, "Host: "+shProxy) },
			map[string]string{values: "Host: qBittorrent host:port"}},
		{"no header lines in the capture", func(f *shapeFixture) { f.headers = nil },
			map[string]string{names: "header lines not in the capture (qBittorrent true, Weaver false)", values: "header lines not in the capture"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := shapeFailed(judgeQbitShape(shapeInput(nil, tc.wv)))
			if len(got) != len(tc.want) {
				t.Fatalf("failed %v, want only %v", got, tc.want)
			}
			for dim, sub := range tc.want {
				if !strings.Contains(got[dim], sub) {
					t.Fatalf("%s: detail %q, want it to name %q", dim, got[dim], sub)
				}
			}
		})
	}
}

// Values two clients differ in are compared by form only.
func TestQbitShapeValuesByForm(t *testing.T) {
	checks := judgeQbitShape(shapeInput(nil, func(f *shapeFixture) {
		f.set("key", "90817263") // digits alone fit upper hex
		f.set("port", "6881")
		f.set("downloaded", "123456789")
		f.header(0, "Host: tracker.example:34000")
	}))
	if f := shapeFailed(checks); len(f) != 0 {
		t.Fatalf("failed %v", f)
	}
}

func TestQbitShapeNotComparedPairings(t *testing.T) {
	in := shapeInput(nil, nil)
	var keep []sniffLine
	for _, ev := range in.Capture {
		req := requestFromURI(ev.URI, ocelotRoute)
		// qBittorrent's only regular announce and its stopped are lost;
		// Weaver's completed is lost.
		if (req.Key == shQbitKey && (req.Event == "" || req.Event == "stopped")) || (req.Key == shWeaverKey && req.Event == "completed") {
			continue
		}
		keep = append(keep, ev)
	}
	in.Capture = keep
	checks := judgeQbitShape(in)
	if f := shapeFailed(checks); len(f) != 0 {
		t.Fatalf("failed %v", f)
	}
	nc := shapeNotCompared(checks)
	if fmt.Sprint(nc) != "[completed not compared plain not compared stopped not compared tracker URL query placement not compared]" {
		t.Fatalf("not compared %v", nc)
	}
	c, _ := findCheck(checks, "completed not compared")
	if c.Detail != "the proxy capture holds 1 completed announces from qBittorrent and 0 from Weaver; a pairing needs one of each" {
		t.Fatalf("detail %q", c.Detail)
	}
	c, _ = findCheck(checks, "query argument order")
	if !strings.HasPrefix(c.Detail, "same on started;") {
		t.Fatalf("compared on %q", c.Detail)
	}
}

func TestQbitShapeNothingComparedFails(t *testing.T) {
	in := shapeInput(nil, nil)
	var keep []sniffLine
	for _, ev := range in.Capture {
		if requestFromURI(ev.URI, ocelotRoute).Key == shWeaverKey {
			keep = append(keep, ev)
		}
	}
	in.Capture = keep
	got := shapeFailed(judgeQbitShape(in))
	if !strings.Contains(got["compared on at least one event"], "qBittorrent started 0, completed 0, plain 0, stopped 0, Weaver started 1") {
		t.Fatalf("failed %v", got)
	}
}

func TestQbitShapeWeaverAsItselfDoesNotRun(t *testing.T) {
	in := shapeInput(nil, nil)
	in.WeaverPeerID = "-WV0170-weaver000001"
	checks := judgeQbitShape(in)
	if len(checks) != 1 || !checks[0].NotCompared || !strings.Contains(checks[0].Detail, `Weaver announced as itself (peer id prefix "-WV01")`) {
		t.Fatalf("checks %+v", checks)
	}
}

// The proxy's own request on to the tracker (another destination) is not a
// client's announce.
func TestQbitShapeIgnoresTheProxysUpstreamRequests(t *testing.T) {
	in := shapeInput(nil, nil)
	for _, e := range shapeEvents {
		up := weaverFixture(e)
		up.dst = shOcelot
		up.headers = []string{"Host: ocelot:34000", "X-Forwarded-For: 10.89.0.1", "X-Real-IP: 10.89.0.1", "Connection: close"}
		in.Capture = append([]sniffLine{up.line()}, in.Capture...)
	}
	if f := shapeFailed(judgeQbitShape(in)); len(f) != 0 {
		t.Fatalf("failed %v", f)
	}
}

func TestQbitShapeTrackerQueryPlacement(t *testing.T) {
	withPasskey := func(first bool) func(*shapeFixture) {
		return func(f *shapeFixture) {
			pk := queryArg{"passkey", "abc"}
			if first {
				f.args = append([]queryArg{pk}, f.args...)
			} else {
				f.args = append(f.args, pk)
			}
		}
	}
	in := shapeInput(withPasskey(true), withPasskey(true))
	in.OwnQuery = []string{"passkey"}
	checks := judgeQbitShape(in)
	if f := shapeFailed(checks); len(f) != 0 {
		t.Fatalf("failed %v", f)
	}
	if c, ok := findCheck(checks, "tracker URL query placement"); !ok || c.NotCompared || !strings.Contains(c.Detail, "before the announce arguments") {
		t.Fatalf("placement %+v", c)
	}

	in = shapeInput(withPasskey(true), withPasskey(false))
	in.OwnQuery = []string{"passkey"}
	got := shapeFailed(judgeQbitShape(in))
	if len(got) != 1 || !strings.Contains(got["tracker URL query placement"], "started: tracker URL query: qBittorrent before the announce arguments, Weaver after the announce arguments") {
		t.Fatalf("failed %v", got)
	}
	if queryNames("http://t:1/announce?passkey=abc&x=1")[1] != "x" || queryNames("http://t:1/k/announce") != nil {
		t.Fatalf("queryNames")
	}
}
