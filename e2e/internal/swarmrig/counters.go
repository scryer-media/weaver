// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// CounterLeg is one download by Weaver in checks 1 and 2 whose tracker
// announces the announce-counters check reads.
type CounterLeg struct {
	Label string `json:"label"`
	// Hashes are the infohashes a tracker may see the torrent under: v1's,
	// the truncated v2, or both for a hybrid.
	Hashes []string `json:"hashes"`
	// Payload is the bytes of the torrent's files, pad files excluded.
	Payload int64 `json:"payload"`
	// Downloaded is what a leecher that took the torrent whole announces:
	// the payload, and for a hybrid the padding of each block a file ends
	// in, which is asked for with that block. A block of padding alone is
	// never asked for (libtorrent `piece_picker::payload_blocks_in_piece`).
	Downloaded int64 `json:"downloaded"`
	// Leecher, when set, is a qBittorrent that took the same torrent in
	// the leg, by address; LeecherRequired, that it took it whole there.
	Leecher         string `json:"leecher,omitempty"`
	LeecherRequired bool   `json:"leecher_required,omitempty"`
	// Served, when set, is the one client that took the torrent from
	// Weaver while Weaver alone held it, by address.
	Served string `json:"served,omitempty"`
}

func counterLeg(label string, fix *Fixture) CounterLeg {
	var payload, padding int64
	for i, f := range fix.Spec.Files {
		payload += f.Size
		// The pad files Build writes for a hybrid (BEP 47): one after
		// every file but the last that ends short of a piece. A v2-only
		// torrent asks for a block up to its file's end.
		if fix.Spec.Format == Hybrid && len(fix.Spec.Files) > 1 && i < len(fix.Spec.Files)-1 {
			pad := (fix.Spec.Piece - f.Size%fix.Spec.Piece) % fix.Spec.Piece
			padding += pad % blockSize
		}
	}
	return CounterLeg{Label: label, Hashes: fix.AnnounceHashes(), Payload: payload, Downloaded: payload + padding}
}

// CounterReading is what the tracker recorded for one leg.
type CounterReading struct {
	Leg CounterLeg `json:"leg"`
	// WeaverHashes are the hashes Weaver announced the torrent under.
	WeaverHashes []string       `json:"weaver_hashes"`
	Weaver       []trackerEvent `json:"weaver"`
	Leecher      []trackerEvent `json:"leecher,omitempty"`
	Served       []trackerEvent `json:"served,omitempty"`
}

// AnnounceCounters judges Weaver's announces for one leg. Weaver's
// `completed` reports left 0 and downloaded equal to the leg's Downloaded
// (only bytes that moved: the payload, and for a hybrid the padding in the
// blocks files end in, as libtorrent counts); its `stopped` reports the
// same downloaded; that downloaded equals the qBittorrent
// leecher's own for the same torrent; and the uploaded on Weaver's `stopped`
// equals what the client Weaver alone served reports as downloaded. For a
// hybrid, every hash Weaver announced under is judged, and the reading
// names them.
func AnnounceCounters(events []trackerEvent, weaverIP string, leg CounterLeg) (CounterReading, error) {
	r := CounterReading{Leg: leg}
	of := func(ip string) []trackerEvent {
		var out []trackerEvent
		for _, ev := range events {
			if ev.IP == ip && slices.ContainsFunc(leg.Hashes, func(h string) bool { return strings.EqualFold(h, ev.Infohash) }) {
				out = append(out, ev)
			}
		}
		return out
	}
	r.Weaver = of(weaverIP)
	for _, ev := range r.Weaver {
		if h := strings.ToLower(ev.Infohash); !slices.Contains(r.WeaverHashes, h) {
			r.WeaverHashes = append(r.WeaverHashes, h)
		}
	}
	var errs []error
	fail := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf("%s: "+format, append([]any{leg.Label}, args...)...))
	}
	var completed, stopped []trackerEvent
	for _, ev := range r.Weaver {
		switch ev.Event {
		case "completed":
			completed = append(completed, ev)
		case "stopped":
			stopped = append(stopped, ev)
		}
	}
	if len(completed) == 0 {
		fail("Weaver announced no completed under %s", strings.Join(leg.Hashes, " or "))
	}
	if len(stopped) == 0 {
		fail("Weaver announced no stopped under %s", strings.Join(leg.Hashes, " or "))
	}
	for _, ev := range completed {
		if ev.Left != 0 {
			fail("Weaver's completed under %s reports left %d, want 0", ev.Infohash, ev.Left)
		}
		if ev.Downloaded != leg.Downloaded {
			fail("Weaver's completed under %s reports downloaded %d, want %d", ev.Infohash, ev.Downloaded, leg.Downloaded)
		}
	}
	for _, ev := range stopped {
		if ev.Downloaded != leg.Downloaded {
			fail("Weaver's stopped under %s reports downloaded %d, want %d", ev.Infohash, ev.Downloaded, leg.Downloaded)
		}
	}
	if leg.Leecher != "" {
		r.Leecher = of(leg.Leecher)
		var theirs []trackerEvent
		for _, ev := range r.Leecher {
			if ev.Event == "completed" {
				theirs = append(theirs, ev)
			}
		}
		if len(theirs) == 0 && leg.LeecherRequired {
			fail("the qBittorrent leecher %s announced no completed", leg.Leecher)
		}
		for _, q := range theirs {
			for _, w := range append(slices.Clone(completed), stopped...) {
				if w.Downloaded != q.Downloaded {
					fail("Weaver's %s under %s reports downloaded %d; the qBittorrent leecher %s reports %d for the same torrent (%s under %s)", w.Event, w.Infohash, w.Downloaded, leg.Leecher, q.Downloaded, q.Event, q.Infohash)
				}
			}
		}
	}
	if leg.Served != "" {
		r.Served = of(leg.Served)
		var took int64
		for _, ev := range r.Served {
			took = max(took, ev.Downloaded)
		}
		if took == 0 {
			fail("%s, which Weaver alone served, reports no byte downloaded", leg.Served)
		}
		for _, w := range stopped {
			if w.Uploaded != took {
				fail("Weaver's stopped under %s reports uploaded %d; %s, which Weaver alone served, reports downloaded %d", w.Infohash, w.Uploaded, leg.Served, took)
			}
		}
	}
	return r, errors.Join(errs...)
}

// stoppedFor reports whether Weaver announced stopped for the leg.
func stoppedFor(events []trackerEvent, weaverIP string, leg CounterLeg) bool {
	for _, ev := range events {
		if ev.IP == weaverIP && ev.Event == "stopped" && slices.ContainsFunc(leg.Hashes, func(h string) bool { return strings.EqualFold(h, ev.Infohash) }) {
			return true
		}
	}
	return false
}

// ---- 14. announce counters ----

// checkAnnounceCounters judges, from the tracker's event log, the counters
// Weaver announced for every download checks 1 and 2 recorded. Each leg's
// torrent was removed at the end of its leg; the check waits until Weaver's
// stopped for each has reached the tracker (a stopped never sent is a
// failure the wait shows by name).
func checkAnnounceCounters(ctx context.Context, s *swarm, e *evidence) error {
	if len(s.counterLegs) == 0 {
		return errors.New("no Weaver download was recorded: checks qbittorrent-transfer and other-clients did not run or took nothing")
	}
	var events []trackerEvent
	if err := waitFor(ctx, "Weaver's stopped announce for every recorded download", func() (bool, string, error) {
		var err error
		if events, _, err = s.tr.events(ctx, 0); err != nil {
			return false, "", err
		}
		var owed []string
		for _, leg := range s.counterLegs {
			if !stoppedFor(events, s.w.ip, leg) {
				owed = append(owed, leg.Label)
			}
		}
		return len(owed) == 0, "owed: " + strings.Join(owed, ", "), nil
	}); err != nil {
		return err
	}
	var readings []CounterReading
	var errs []error
	for _, leg := range s.counterLegs {
		r, err := AnnounceCounters(events, s.w.ip, leg)
		readings = append(readings, r)
		if err != nil {
			errs = append(errs, err)
		}
	}
	e.json("counters.json", readings)
	return errors.Join(errs...)
}
