// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"maps"
	"testing"
)

func TestWebTorrentRequiresBothTransfersAndExactEvents(t *testing.T) {
	good := webTorrentProof{
		Size: 100, Received: 141, Sent: 124, Expected: "abc", WeaverSHA256: "abc", RecipientSHA256: "abc",
		Seed: "js-seed", Recipient: "qbt-fetch",
		Events: map[string]webTorrentPeer{
			"js-seed":   {Starts: 1, Answers: 1, Closed: true},
			"weaver":    {Starts: 1, Initial: 100, Completions: 1, Downloaded: 100, Uploaded: 100, Offers: 1, Answers: 1, Stops: 1},
			"qbt-fetch": {Starts: 1, Offers: 1, Completions: 1},
		},
	}
	if err := good.verify(); err != nil {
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
	} {
		t.Run(name, func(t *testing.T) {
			p := good
			p.Events = maps.Clone(good.Events)
			change(&p)
			if p.verify() == nil {
				t.Fatal("accepted incomplete relay")
			}
		})
	}
	for name, change := range map[string]func(*webTorrentPeer){
		"incorrect event order": func(w *webTorrentPeer) { w.BadSequence = true },
		"identity":              func(w *webTorrentPeer) { w.WrongIdentity = true },
		"not started empty":     func(w *webTorrentPeer) { w.Initial = 0 },
		"wrong left":            func(w *webTorrentPeer) { w.Left = 1 },
		"duplicate completed":   func(w *webTorrentPeer) { w.Completions++ },
		"missing stopped":       func(w *webTorrentPeer) { w.Stops = 0 },
		"incorrect download":    func(w *webTorrentPeer) { w.Downloaded-- },
		"incorrect upload":      func(w *webTorrentPeer) { w.Uploaded-- },
		"missing offer":         func(w *webTorrentPeer) { w.Offers = 0 },
		"missing answer":        func(w *webTorrentPeer) { w.Answers = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			p := good
			p.Events = maps.Clone(good.Events)
			w := p.Events["weaver"]
			change(&w)
			p.Events["weaver"] = w
			if p.verify() == nil {
				t.Fatal("accepted invalid announce")
			}
		})
	}
}
