// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"encoding/json"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func goodWebTorrentProof() webTorrentProof {
	return webTorrentProof{
		Size: 100, Received: 141, Sent: 124, Expected: "abc", WeaverSHA256: "abc", RecipientSHA256: "abc",
		Seed: "js-seed", Recipient: "qbt-fetch",
		Events: map[string]webTorrentPeer{
			// In the tracker's order: the seed starts (1), Weaver starts (2),
			// the seed answers (3), Weaver completes (4), the recipient
			// starts (5), Weaver answers (6), the recipient completes (7).
			"js-seed": {Starts: 1, Answers: 1, Closed: true, StartedAt: 1, AnswerAt: []int{3}},
			"weaver": {Starts: 1, Completions: 1, Stops: 1, Offers: 1, Answers: 1, PeerID: "2d5756",
				StartedAt: 2, CompletedAt: 4, AnswerAt: []int{6},
				Started:   &announceCounters{Left: 100},
				Completed: &announceCounters{Downloaded: 100},
				Stopped:   &announceCounters{Downloaded: 100, Uploaded: 100}},
			"qbt-fetch": {Starts: 1, Offers: 1, Completions: 1, StartedAt: 5, CompletedAt: 7},
		},
	}
}

// goodReversedProof is the other start order: Weaver starts (1), the seed
// starts (2), Weaver answers (3) and completes (4), Weaver is paused, the
// recipient starts (6), Weaver starts again (7), the recipient answers (8)
// and completes (9).
func goodReversedProof() webTorrentProof {
	return webTorrentProof{
		Size: 100, Received: 141, Sent: 124, Expected: "abc", WeaverSHA256: "abc", RecipientSHA256: "abc",
		Seed: "js-late-seed", Recipient: "qbt-early-fetch", Reversed: true,
		Events: map[string]webTorrentPeer{
			"js-late-seed": {Starts: 1, Offers: 1, Closed: true, StartedAt: 2},
			"weaver": {Starts: 2, Completions: 1, Stops: 2, Offers: 2, Answers: 1, PeerID: "2d5756",
				StartedAt: 7, CompletedAt: 4, AnswerAt: []int{3},
				Started:   &announceCounters{},
				Completed: &announceCounters{Downloaded: 100},
				Stopped:   &announceCounters{Uploaded: 100}},
			"qbt-early-fetch": {Starts: 1, Offers: 1, Answers: 1, Completions: 1, StartedAt: 6, CompletedAt: 9, AnswerAt: []int{8}},
		},
	}
}

// Each start order proves its own pair of roles, and neither passes as the
// other.
func TestWebTorrentProvesWhoAnsweredEachTransfer(t *testing.T) {
	if err := goodReversedProof().verify(); err != nil {
		t.Fatal(err)
	}
	edit := func(role string, change func(*webTorrentPeer)) func(*webTorrentProof) {
		return func(p *webTorrentProof) {
			if role == "seed" {
				role = p.Seed
			} else if role == "recipient" {
				role = p.Recipient
			}
			a := p.Events[role]
			change(&a)
			p.Events[role] = a
		}
	}
	for name, c := range map[string]struct {
		good   func() webTorrentProof
		change func(*webTorrentProof)
	}{
		"forward run read as reversed": {goodWebTorrentProof, func(p *webTorrentProof) { p.Reversed = true }},
		"reversed run read as forward": {goodReversedProof, func(p *webTorrentProof) { p.Reversed = false }},
		"forward, the seed never answered": {goodWebTorrentProof,
			edit("seed", func(a *webTorrentPeer) { a.AnswerAt = nil })},
		"forward, the seed answered after the download": {goodWebTorrentProof,
			edit("seed", func(a *webTorrentPeer) { a.AnswerAt = []int{5} })},
		"forward, Weaver also answered the seed": {goodWebTorrentProof,
			edit("weaver", func(a *webTorrentPeer) { a.AnswerAt = []int{3, 6} })},
		"forward, the recipient also answered": {goodWebTorrentProof,
			edit("recipient", func(a *webTorrentPeer) { a.AnswerAt = []int{6} })},
		"forward, Weaver answered after the upload": {goodWebTorrentProof,
			edit("weaver", func(a *webTorrentPeer) { a.AnswerAt = []int{8} })},
		"reversed, Weaver never answered": {goodReversedProof,
			edit("weaver", func(a *webTorrentPeer) { a.AnswerAt = nil })},
		"reversed, the seed also answered": {goodReversedProof,
			edit("seed", func(a *webTorrentPeer) { a.AnswerAt = []int{3} })},
		"reversed, the recipient never answered": {goodReversedProof,
			edit("recipient", func(a *webTorrentPeer) { a.AnswerAt = nil })},
		"reversed, the recipient answered before the resume": {goodReversedProof,
			edit("recipient", func(a *webTorrentPeer) { a.AnswerAt = []int{6} })},
		"reversed, Weaver also answered the recipient": {goodReversedProof,
			edit("weaver", func(a *webTorrentPeer) { a.AnswerAt = []int{3, 8} })},
		"reversed, no resume": {goodReversedProof,
			edit("weaver", func(a *webTorrentPeer) { a.Starts, a.Stops = 1, 1 })},
		"reversed, the resume reports the download again": {goodReversedProof,
			edit("weaver", func(a *webTorrentPeer) { a.Started = &announceCounters{Downloaded: 100} })},
		"reversed, the stop reports the download of an earlier start": {goodReversedProof,
			edit("weaver", func(a *webTorrentPeer) { a.Stopped = &announceCounters{Downloaded: 100, Uploaded: 100} })},
		"reversed, completed sent again on resume": {goodReversedProof,
			edit("weaver", func(a *webTorrentPeer) { a.Completions = 2 })},
	} {
		t.Run(name, func(t *testing.T) {
			p := c.good()
			c.change(&p)
			if p.verify() == nil {
				t.Fatal("accepted the wrong roles or events")
			}
		})
	}
}

func TestWebTorrentRequiresBothTransfersAndExactEvents(t *testing.T) {
	if err := goodWebTorrentProof().verify(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*webTorrentProof){
		"insufficient WebRTC download": func(p *webTorrentProof) { p.Received = 99 },
		"insufficient WebRTC upload":   func(p *webTorrentProof) { p.Sent = 99 },
		"wrong swarm":                  func(p *webTorrentProof) { p.Events = nil },
		"original seed still present":  func(p *webTorrentProof) { p.Events[p.Seed] = webTorrentPeer{Starts: 1, Answers: 1} },
		"wrong recipient":              func(p *webTorrentProof) { p.Recipient = "js-fetch" },
		"wrong local file":             func(p *webTorrentProof) { p.WeaverSHA256 = "def" },
		"wrong remote file":            func(p *webTorrentProof) { p.RecipientSHA256 = "def" },
		"no expected hash":             func(p *webTorrentProof) { p.Expected, p.WeaverSHA256, p.RecipientSHA256 = "", "", "" },
		"empty fixture":                func(p *webTorrentProof) { p.Size = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			p := goodWebTorrentProof()
			p.Events = maps.Clone(p.Events)
			change(&p)
			if p.verify() == nil {
				t.Fatal("accepted incomplete relay")
			}
		})
	}
	for name, change := range map[string]func(*webTorrentPeer){
		"incorrect event order":         func(w *webTorrentPeer) { w.BadSequence = true },
		"identity":                      func(w *webTorrentPeer) { w.WrongIdentity = true },
		"no peer id":                    func(w *webTorrentPeer) { w.PeerID = "" },
		"scrape":                        func(w *webTorrentPeer) { w.Scrapes = 1 },
		"duplicate started":             func(w *webTorrentPeer) { w.Starts++ },
		"duplicate completed":           func(w *webTorrentPeer) { w.Completions++ },
		"missing stopped":               func(w *webTorrentPeer) { w.Stops = 0 },
		"not started empty":             func(w *webTorrentPeer) { w.Started = &announceCounters{Left: 0} },
		"started with downloaded":       func(w *webTorrentPeer) { w.Started = &announceCounters{Left: 100, Downloaded: 1} },
		"started with uploaded":         func(w *webTorrentPeer) { w.Started = &announceCounters{Left: 100, Uploaded: 1} },
		"no started counters":           func(w *webTorrentPeer) { w.Started = nil },
		"wrong left":                    func(w *webTorrentPeer) { w.Completed = &announceCounters{Left: 1, Downloaded: 100} },
		"incorrect download":            func(w *webTorrentPeer) { w.Completed = &announceCounters{Downloaded: 99} },
		"uploaded before the recipient": func(w *webTorrentPeer) { w.Completed = &announceCounters{Downloaded: 100, Uploaded: 1} },
		"no completed counters":         func(w *webTorrentPeer) { w.Completed = nil },
		"incorrect upload":              func(w *webTorrentPeer) { w.Stopped = &announceCounters{Downloaded: 100, Uploaded: 99} },
		"upload reported twice":         func(w *webTorrentPeer) { w.Stopped = &announceCounters{Downloaded: 100, Uploaded: 200} },
		"download lost at stop":         func(w *webTorrentPeer) { w.Stopped = &announceCounters{Uploaded: 100} },
		"seed left at stop":             func(w *webTorrentPeer) { w.Stopped = &announceCounters{Left: 1, Downloaded: 100, Uploaded: 100} },
		"no stopped counters":           func(w *webTorrentPeer) { w.Stopped = nil },
		"missing offer":                 func(w *webTorrentPeer) { w.Offers = 0 },
		"missing answer":                func(w *webTorrentPeer) { w.AnswerAt = nil },
	} {
		t.Run(name, func(t *testing.T) {
			p := goodWebTorrentProof()
			w := p.Events["weaver"]
			change(&w)
			p.Events["weaver"] = w
			if p.verify() == nil {
				t.Fatal("accepted invalid announce")
			}
		})
	}
}

// The record tracker.mjs publishes decodes into the fields verify reads.
func TestWebTorrentTrackerRecordDecodes(t *testing.T) {
	raw := `{"*":{"weaver":{"starts":0,"completions":0,"stops":0,"offers":0,"answers":0,"scrapes":2}},
	"0a1b":{"weaver":{"starts":1,"completions":1,"stops":1,"offers":3,"answers":2,"scrapes":0,"peerId":"2d5756",
	"startedAt":4,"completedAt":9,"answerAt":[11,12],
	"wrongIdentity":true,"badSequence":true,"closed":true,
	"started":{"left":100,"downloaded":0,"uploaded":0},
	"completed":{"left":0,"downloaded":100,"uploaded":0},
	"stopped":{"left":0,"downloaded":100,"uploaded":100}}}}`
	var all map[string]map[string]webTorrentPeer
	if err := json.Unmarshal([]byte(raw), &all); err != nil {
		t.Fatal(err)
	}
	if all["*"]["weaver"].Scrapes != 2 {
		t.Fatalf("hashless scrapes = %+v", all["*"]["weaver"])
	}
	w := all["0a1b"]["weaver"]
	if w.Starts != 1 || w.Completions != 1 || w.Stops != 1 || w.Offers != 3 || w.Answers != 2 || w.PeerID != "2d5756" ||
		w.StartedAt != 4 || w.CompletedAt != 9 || !slices.Equal(w.AnswerAt, []int{11, 12}) ||
		!w.WrongIdentity || !w.BadSequence || !w.Closed ||
		!reported(w.Started, 100, 0, 0) || !reported(w.Completed, 0, 100, 0) || !reported(w.Stopped, 0, 100, 100) {
		t.Fatalf("decoded %+v", w)
	}
}

// The compose file, the tracker and the Go rig agree on every address, and
// nothing in the swarm names a host outside its internal network.
func TestWebTorrentSwarmIsClosedAndAgreesOnAddresses(t *testing.T) {
	read := func(parts ...string) string {
		raw, err := os.ReadFile(filepath.Join(append([]string{"..", ".."}, parts...)...))
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	compose := read("docker-compose.webtorrent.yml")
	rig := map[string]string{
		"client.mjs":  read("services", "webtorrent", "client.mjs"),
		"peer.sh":     read("services", "webtorrent", "peer.sh"),
		"tracker.mjs": read("services", "webtorrent", "tracker.mjs"),
	}
	swarmNet := netip.MustParsePrefix("192.88.99.0/28")
	if !strings.Contains(compose, "internal: true") || !strings.Contains(compose, "subnet: "+swarmNet.String()) {
		t.Fatalf("the wt network is not internal on %s", swarmNet)
	}

	// Each service's fixed address.
	addrs := map[string]string{}
	service := ""
	inServices := false
	for _, line := range strings.Split(compose, "\n") {
		switch {
		case line == "services:":
			inServices = true
		case inServices && regexp.MustCompile(`^  [a-z0-9-]+:$`).MatchString(line):
			service = strings.TrimSuffix(strings.TrimSpace(line), ":")
		case inServices && strings.Contains(line, "ipv4_address:"):
			addrs[service] = strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
		}
	}
	if len(addrs) != len(webTorrentRoles) {
		t.Fatalf("compose addresses %v, want one per role %v", addrs, webTorrentRoles)
	}
	for i, role := range webTorrentRoles {
		if got := addrs[webTorrentService(role)]; got != webTorrentIP(i) || !swarmNet.Contains(netip.MustParseAddr(got)) {
			t.Fatalf("%s is at %q in the compose file, want %s in %s", role, got, webTorrentIP(i), swarmNet)
		}
	}
	m := regexp.MustCompile(`new Map\(\[([^\]]*)\]`).FindStringSubmatch(rig["tracker.mjs"])
	if m == nil {
		t.Fatal("tracker.mjs has no role list")
	}
	var roles []string
	for _, q := range regexp.MustCompile(`"([^"]+)"`).FindAllStringSubmatch(m[1], -1) {
		roles = append(roles, q[1])
	}
	if !slices.Equal(roles, webTorrentRoles) || !strings.Contains(rig["tracker.mjs"], `"192.88.99." + (i + 2)`) {
		t.Fatalf("tracker.mjs roles %v, want %v at 192.88.99.(i+2)", roles, webTorrentRoles)
	}

	// The tracker's two listeners are the ones the rig and the peers name.
	stunHost, stunPort, _ := net.SplitHostPort(webTorrentSTUN)
	wsHost, wsPort, _ := strings.Cut(strings.TrimPrefix(strings.TrimSuffix(webTorrentAnnounce, "/announce"), "ws://"), ":")
	if stunHost != webTorrentIP(1) || wsHost != webTorrentIP(1) {
		t.Fatalf("STUN %s and tracker %s are not the tracker container %s", webTorrentSTUN, webTorrentAnnounce, webTorrentIP(1))
	}
	for file, want := range map[string]string{
		"tracker.mjs": `const host = "` + webTorrentIP(1) + `"`,
		"client.mjs":  `"stun:` + webTorrentSTUN + `"`,
		"peer.sh":     `WebTorrentSTUNServer=` + webTorrentSTUN,
	} {
		if !strings.Contains(rig[file], want) {
			t.Fatalf("%s lacks %s", file, want)
		}
	}
	for _, want := range []string{"stun.bind(" + stunPort + ", host", "tracker.listen(" + wsPort + ", host"} {
		if !strings.Contains(rig["tracker.mjs"], want) {
			t.Fatalf("tracker.mjs lacks %s", want)
		}
	}

	// Every address and every URL host is in the swarm or on loopback.
	local := func(host string) bool {
		a, err := netip.ParseAddr(host)
		return err == nil && (swarmNet.Contains(a) || a.IsLoopback())
	}
	ip := regexp.MustCompile(`\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b`)
	url := regexp.MustCompile(`(?i)\b(?:wss?|https?|stuns?|turns?|udp)://?([^/:"'\s\]]+)`)
	rig["docker-compose.webtorrent.yml"] = compose
	rig["webtorrent.go"] = webTorrentAnnounce + " " + webTorrentSTUN
	for file, text := range rig {
		for _, a := range ip.FindAllString(text, -1) {
			if !local(a) {
				t.Errorf("%s names %s, outside %s", file, a, swarmNet)
			}
		}
		for _, u := range url.FindAllStringSubmatch(text, -1) {
			if !local(u[1]) {
				t.Errorf("%s names host %q in %q; the swarm reaches no host but its own", file, u[1], u[0])
			}
		}
	}
}
