// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"testing"
)

func TestParseEvent(t *testing.T) {
	line := `seq=42 time=2026-12-09T10:00:00.5Z conn=7 user="e2e" cmd=post id="<a b@x>" stage=reply reply="240 article received ok" stored=true fault=3`
	e, err := parseEvent(line)
	if err != nil {
		t.Fatal(err)
	}
	if e.Seq != 42 || e.Conn != 7 || e.User != "e2e" || e.Cmd != "POST" || e.ID != "a b@x" ||
		e.Stage != "reply" || e.Reply != "240 article received ok" || !e.Stored || e.Fault != 3 || e.Time.IsZero() {
		t.Fatalf("parsed %+v", e)
	}
	if e.replyCode() != 240 {
		t.Fatalf("reply code %d", e.replyCode())
	}

	peer, err := parseEvent(`seq=1 cmd=IHAVE id="x@y" stage=peer reply="127.0.0.1:1190 235 ok"`)
	if err != nil || peer.replyCode() != 235 {
		t.Fatalf("peer event %+v %v", peer, err)
	}
	dash, err := parseEvent(`seq=2 cmd=- stage=greeting reply="200 hi"`)
	if err != nil || dash.Cmd != "" || dash.replyCode() != 200 {
		t.Fatalf("no-command event %+v %v", dash, err)
	}
	if _, err := parseEvent(`seq=x`); err == nil {
		t.Fatal("a bad seq parsed")
	}
	if _, err := parseEvent(`junk`); err == nil {
		t.Fatal("a line with no key parsed")
	}
	if _, err := parseEvent(`id="unterminated`); err == nil {
		t.Fatal("an unterminated quote parsed")
	}
}

func TestEventChecks(t *testing.T) {
	for _, c := range []struct {
		cmd  string
		want bool
	}{{"STAT", true}, {"HEAD", true}, {"BODY", false}, {"ARTICLE", false}} {
		if got := (postingEvent{Cmd: c.cmd, Stage: "check"}).isWeaverCheck(); got != c.want {
			t.Errorf("%s: %v", c.cmd, got)
		}
	}
}

func TestStoreLogOrdersBySequence(t *testing.T) {
	log := newStoreLog(map[string][]postingEvent{
		"a": {
			{Seq: 3, Cmd: "STAT", ID: "1", Stage: "check"},
			{Seq: 1, Cmd: "POST", ID: "1", Stage: "reply", Stored: true},
			{Seq: 2, Cmd: "IHAVE", ID: "2", Stage: "reply", Stored: true},
		},
	})
	if got := log.Events["a"]; got[0].Seq != 1 || got[2].Seq != 3 {
		t.Fatalf("order %+v", got)
	}
	if log.Stored["a"]["2"] != 1 || len(log.PostedTo["2"]) != 0 {
		t.Fatal("an IHAVE store counts as stored, not as posted")
	}
	if len(log.Checks["1"]) != 1 || log.Checks["1"][0] != "a" {
		t.Fatalf("checks %v", log.Checks)
	}
	if n := log.count("a", func(e postingEvent) bool { return e.Stored }); n != 2 {
		t.Fatalf("count %d", n)
	}
}
