// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"reflect"
	"testing"
)

func TestParseStatus(t *testing.T) {
	code, text, err := parseStatus("290 ok done")
	if err != nil || code != 290 || text != "ok done" {
		t.Fatalf("%d %q %v", code, text, err)
	}
	if _, _, err := parseStatus("29"); err == nil {
		t.Fatal("a short line parsed")
	}
	if _, _, err := parseStatus("abc def"); err == nil {
		t.Fatal("a line with no code parsed")
	}
}

func TestControlAnswersBlock(t *testing.T) {
	for _, c := range []struct {
		command, text string
		want          bool
	}{
		{"EVENTS 1024", "events", true},
		{"FAULT LIST", "faults", true},
		{"limit", "limits", true},
		{"FAULT ADD greeting reply=502", "fault 3 added", false},
		{"POSTING", "posting settings follow", true},
		{"RESET", "reset", false},
	} {
		if got := controlAnswersBlock(c.command, c.text); got != c.want {
			t.Errorf("%q %q: %v", c.command, c.text, got)
		}
	}
}

func TestSplitArticleAndHeaderNames(t *testing.T) {
	raw := []byte("From: a\r\nSubject: b\r\n c continued\r\nMessage-ID: <x@y>\r\n\r\n=ybegin line\r\n")
	header, body := splitArticle(raw)
	if string(body) != "=ybegin line\r\n" {
		t.Fatalf("body %q", body)
	}
	if got := headerNames(header); !reflect.DeepEqual(got, []string{"From", "Subject", "Message-ID"}) {
		t.Fatalf("names %v", got)
	}
	if bracket("x@y") != "<x@y>" || bracket("<x@y>") != "<x@y>" || unbracket(" <x@y> ") != "x@y" {
		t.Fatal("brackets")
	}
}
