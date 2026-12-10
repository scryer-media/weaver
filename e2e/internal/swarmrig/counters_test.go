// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"slices"
	"strings"
	"testing"
)

// The first swarm-public run's tracker log: check 1's v1 and v2 legs, both
// of 3 MiB + 12345 and 5 MiB files in 64 KiB pieces (8400953 bytes).
const (
	run1Weaver = "10.89.4.8"
	run1QbtA   = "10.89.4.4"
	run1QbtB   = "10.89.4.6"
	run1V1     = "738fcf24727be9819cf7c64b7ee8e3fb927d5131"
	run1V2     = "4363eb44d1cf44d3805bbec366cd4485cb88ea57"
	run1Bytes  = 8400953
)

func run1Events() []trackerEvent {
	ev := func(seq int64, hash, ip, event string, left, up, down int64) trackerEvent {
		return trackerEvent{Sequence: seq, Infohash: hash, IP: ip, Event: event, Left: left, Uploaded: up, Downloaded: down}
	}
	return []trackerEvent{
		ev(1, run1V1, run1Weaver, "started", 8400953, 0, 0),
		ev(2, run1V1, run1QbtA, "started", 0, 0, 0),
		ev(3, run1V1, run1Weaver, "completed", 0, 0, 8400953),
		ev(4, run1V1, run1QbtA, "stopped", 0, 8400953, 0),
		ev(5, run1V1, run1QbtB, "started", 8400953, 0, 0),
		ev(6, run1V1, run1QbtB, "completed", 0, 0, 8400953),
		ev(7, run1V1, run1QbtB, "stopped", 0, 0, 8400953),
		ev(8, run1V1, run1Weaver, "stopped", 0, 8400953, 8400953),
		ev(9, run1V2, run1QbtA, "started", 0, 0, 0),
		ev(10, run1V2, run1Weaver, "started", 8454144, 0, 0),
		ev(11, run1V2, run1Weaver, "completed", 0, 0, 8454144),
		ev(12, run1V2, run1QbtA, "stopped", 0, 8454144, 0),
		ev(13, run1V2, run1QbtB, "started", 8454144, 0, 0),
		ev(14, run1V2, run1QbtB, "completed", 0, 0, 8400953),
		ev(15, run1V2, run1QbtB, "stopped", 0, 0, 8400953),
		ev(16, run1V2, run1Weaver, "stopped", 0, 8400953, 8454144),
	}
}

func run1Leg(label, hash string) CounterLeg {
	return CounterLeg{Label: label, Hashes: []string{hash}, Payload: run1Bytes, Downloaded: run1Bytes, Leecher: run1QbtB, LeecherRequired: true, Served: run1QbtB}
}

func TestAnnounceCountersRun1(t *testing.T) {
	events := run1Events()
	r, err := AnnounceCounters(events, run1Weaver, run1Leg("v1", run1V1))
	if err != nil {
		t.Fatalf("run 1's v1 leg failed: %v", err)
	}
	if !slices.Equal(r.WeaverHashes, []string{run1V1}) || len(r.Weaver) != 3 || len(r.Leecher) != 3 {
		t.Fatalf("v1 reading %+v", r)
	}
	// Weaver's v2 announces count the 53191 bytes past file a's end in its
	// last piece: 8454144 reported, 8400953 payload, 8400953 by qbt-b.
	_, err = AnnounceCounters(events, run1Weaver, run1Leg("v2", run1V2))
	if err == nil {
		t.Fatal("run 1's v2 leg passed with Weaver reporting downloaded 8454144 for 8400953 payload bytes")
	}
	for _, want := range []string{
		"completed under " + run1V2 + " reports downloaded 8454144, want 8400953",
		"stopped under " + run1V2 + " reports downloaded 8454144, want 8400953",
		"the qBittorrent leecher " + run1QbtB + " reports 8400953",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("v2 failure lacks %q:\n%v", want, err)
		}
	}
	if strings.Contains(err.Error(), "uploaded") {
		t.Errorf("v2 uploaded matched qbt-b's download, yet failed: %v", err)
	}
}

func TestAnnounceCountersRules(t *testing.T) {
	v1, v2 := "aa"+strings.Repeat("0", 38), "bb"+strings.Repeat("0", 38)
	leg := CounterLeg{Label: "hybrid", Hashes: []string{v1, v2}, Payload: 90, Downloaded: 100, Leecher: "q", LeecherRequired: true, Served: "q"}
	good := []trackerEvent{
		{Infohash: v1, IP: "w", Event: "completed", Downloaded: 100},
		{Infohash: strings.ToUpper(v2), IP: "w", Event: "completed", Downloaded: 100},
		{Infohash: v1, IP: "q", Event: "completed", Downloaded: 100},
		{Infohash: v2, IP: "q", Event: "completed", Downloaded: 100},
		{Infohash: v1, IP: "w", Event: "stopped", Downloaded: 100, Uploaded: 100},
		{Infohash: v2, IP: "w", Event: "stopped", Downloaded: 100, Uploaded: 100},
		{Infohash: "cc" + strings.Repeat("0", 38), IP: "w", Event: "completed", Downloaded: 7},
	}
	r, err := AnnounceCounters(good, "w", leg)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.WeaverHashes, []string{v1, v2}) {
		t.Fatalf("a hybrid announced under both hashes reads %v", r.WeaverHashes)
	}
	// Under the v1 hash alone, for a hybrid, is enough, and says so.
	if r, err := AnnounceCounters(slices.DeleteFunc(slices.Clone(good), func(ev trackerEvent) bool { return ev.IP == "w" && ev.Infohash != v1 }), "w", leg); err != nil || !slices.Equal(r.WeaverHashes, []string{v1}) {
		t.Fatalf("v1 hash alone: %v %v", r.WeaverHashes, err)
	}
	cases := map[string]func([]trackerEvent) []trackerEvent{
		"left on completed": func(ev []trackerEvent) []trackerEvent { ev[0].Left = 1; return ev },
		"one hash wrong":    func(ev []trackerEvent) []trackerEvent { ev[1].Downloaded = 101; ev[5].Downloaded = 101; return ev },
		"stopped wrong":     func(ev []trackerEvent) []trackerEvent { ev[4].Downloaded = 99; return ev },
		"uploaded wrong":    func(ev []trackerEvent) []trackerEvent { ev[5].Uploaded = 150; return ev },
		"leecher differs":   func(ev []trackerEvent) []trackerEvent { ev[2].Downloaded, ev[3].Downloaded = 90, 90; return ev },
		"no completed": func(ev []trackerEvent) []trackerEvent {
			return slices.DeleteFunc(ev, func(e trackerEvent) bool { return e.IP == "w" && e.Event == "completed" })
		},
		"no stopped": func(ev []trackerEvent) []trackerEvent {
			return slices.DeleteFunc(ev, func(e trackerEvent) bool { return e.IP == "w" && e.Event == "stopped" })
		},
		"leecher never completed": func(ev []trackerEvent) []trackerEvent {
			return slices.DeleteFunc(ev, func(e trackerEvent) bool { return e.IP == "q" })
		},
	}
	for name, mutate := range cases {
		if _, err := AnnounceCounters(mutate(slices.Clone(good)), "w", leg); err == nil {
			t.Errorf("%s passed", name)
		}
	}
	// A leecher that need not have finished in its leg is compared only
	// when it did.
	loose := leg
	loose.LeecherRequired, loose.Served = false, ""
	if _, err := AnnounceCounters(slices.DeleteFunc(slices.Clone(good), func(e trackerEvent) bool { return e.IP == "q" }), "w", loose); err != nil {
		t.Fatalf("an unfinished optional leecher failed the leg: %v", err)
	}
	if !stoppedFor(good, "w", leg) || stoppedFor(good[:4], "w", leg) {
		t.Fatal("stoppedFor")
	}
}

func TestCounterLegPayloadExcludesPads(t *testing.T) {
	fix, err := Build(t.TempDir(), Spec{Name: "h", Format: Hybrid, Piece: 32 << 10, Files: twoFiles(40<<10, 70<<10), Seed: "s"})
	if err != nil {
		t.Fatal(err)
	}
	leg := counterLeg("h", fix)
	// File a ends 8 KiB into a block: of its 24 KiB of padding, 8 KiB
	// shares that block and 16 KiB is a block of padding alone.
	if leg.Payload != 110<<10 || leg.Downloaded != 118<<10 || len(leg.Hashes) != 2 {
		t.Fatalf("leg %+v", leg)
	}
}

// What a leecher announces for the torrents checks 1 and 2 build: the
// payload, and for a hybrid the padding of the block file a ends in. Of
// file a's 53191 bytes of padding in check 1, 4039 share its last block;
// of its 65536-777 in check 2, 15607.
func TestCounterLegDownloadedCountsTheBlockFilesEndIn(t *testing.T) {
	for _, c := range []struct {
		format Format
		a, b   int64
		want   int64
	}{
		{V1, 3<<20 + 12345, 5 << 20, 8400953},
		{V2, 3<<20 + 12345, 5 << 20, 8400953},
		{Hybrid, 3<<20 + 12345, 5 << 20, 8400953 + 4039},
		{V2, 2<<20 + 777, 3 << 20, 5243657},
		{Hybrid, 2<<20 + 777, 3 << 20, 5243657 + 15607},
	} {
		fix, err := Build(t.TempDir(), Spec{Name: "d", Format: c.format, Piece: 64 << 10, Files: twoFiles(c.a, c.b), Seed: "s"})
		if err != nil {
			t.Fatal(err)
		}
		leg := counterLeg("d", fix)
		if leg.Payload != c.a+c.b || leg.Downloaded != c.want {
			t.Errorf("%s %d+%d: payload %d downloaded %d, want %d and %d", c.format, c.a, c.b, leg.Payload, leg.Downloaded, c.a+c.b, c.want)
		}
	}
}
