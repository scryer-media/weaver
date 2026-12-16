// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"regexp"
	"slices"
	"strings"
	"testing"
)

var caseID = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

func TestCaseTable(t *testing.T) {
	groups := map[string]bool{}
	for _, g := range Groups {
		groups[g] = true
	}
	seen := map[string]bool{}
	for _, c := range Table() {
		if !caseID.MatchString(c.ID) {
			t.Errorf("case id %q is not a stable kebab-case id", c.ID)
		}
		if seen[c.ID] {
			t.Errorf("case id %q is used twice", c.ID)
		}
		seen[c.ID] = true
		if groups[c.ID] || c.ID == "all" {
			t.Errorf("case id %q is also a group name", c.ID)
		}
		if !groups[c.Group] {
			t.Errorf("%s: group %q is not a gate group", c.ID, c.Group)
		}
		if c.Claim == "" {
			t.Errorf("%s: no claim", c.ID)
		}
		if c.Blocked != "" {
			continue
		}
		if len(c.Asserts) == 0 {
			t.Errorf("%s: no assertion", c.ID)
		}
		asserted := map[string]bool{}
		for _, a := range c.Asserts {
			if a == "" {
				t.Errorf("%s: an empty assertion name", c.ID)
			}
			if asserted[a] {
				t.Errorf("%s: assertion %q listed twice", c.ID, a)
			}
			asserted[a] = true
		}
		if c.Spec.custom == nil && c.Spec.inputs == nil {
			t.Errorf("%s: a standard case with no inputs", c.ID)
		}
	}
}

func TestEveryGroupRunsAlone(t *testing.T) {
	total := 0
	for _, g := range Groups {
		cases, err := Select(g, nil)
		if err != nil {
			t.Fatalf("%s: %v", g, err)
		}
		if len(cases) == 0 {
			t.Fatalf("%s: no cases", g)
		}
		for _, c := range cases {
			if c.Group != g {
				t.Fatalf("%s selected %s of %s", g, c.ID, c.Group)
			}
		}
		total += len(cases)
		if GroupServices(g) == nil {
			t.Fatalf("%s: no services", g)
		}
	}
	if total != len(Table()) {
		t.Fatalf("groups hold %d cases, the table %d", total, len(Table()))
	}
}

func TestSelectAndResolve(t *testing.T) {
	one, err := Select("checks", []string{"check-hide-short"})
	if err != nil || len(one) != 1 || one[0].ID != "check-hide-short" {
		t.Fatalf("%v %v", one, err)
	}
	if _, err := Select("checks", []string{"rt-raw-file"}); err == nil {
		t.Fatal("a case of another group was selected")
	}
	if _, err := Select("nope", nil); err == nil {
		t.Fatal("an unknown group was selected")
	}
	all, err := Resolve("all")
	if err != nil || len(all) != len(Groups) {
		t.Fatalf("all: %v %v", all, err)
	}
	group, err := Resolve("faults")
	if err != nil || len(group) != 1 || group["faults"] != nil {
		t.Fatalf("group: %v %v", group, err)
	}
	single, err := Resolve("rt-raw-file")
	if err != nil || len(single["roundtrip"]) != 1 {
		t.Fatalf("case: %v %v", single, err)
	}
	if _, err := Resolve("no-such-case"); err == nil {
		t.Fatal("an unknown argument resolved")
	}
}

func TestBlockedCasesSayWhy(t *testing.T) {
	for _, c := range Table() {
		if c.Blocked != "" && len(c.Blocked) < 20 {
			t.Errorf("%s: blocked reason %q is too thin to act on", c.ID, c.Blocked)
		}
	}
}

// A job lists its renamed files only while it is live, so every rename case
// reads them from the held job as well as from the plan.
func TestRenameCasesReadTheLiveJob(t *testing.T) {
	seen := 0
	for _, c := range Table() {
		if len(c.Spec.renames) == 0 {
			continue
		}
		seen++
		if !slices.Contains(c.Asserts, aRenames) || !slices.Contains(c.Asserts, aRenamesLive) {
			t.Errorf("%s asserts %v", c.ID, c.Asserts)
		}
	}
	if seen == 0 {
		t.Fatal("no rename case")
	}
}

func TestOracleAndRouteServices(t *testing.T) {
	has := func(g, s string) bool { return contains(GroupServices(g), s) }
	if !has("oracle", "nyuu") || has("faults", "nyuu") {
		t.Fatal("Nyuu runs in the oracle group only")
	}
	if !has("route", "proxy-fixture") || !has("route", "posting-capture") || has("roundtrip", "proxy-fixture") {
		t.Fatal("the proxy fixture runs in the route group only")
	}
	if !has("roundtrip", "sabnzbd") || !has("roundtrip", "nzbget") {
		t.Fatal("the round trip needs SABnzbd and NZBGet")
	}
}

func TestRecreateStepsFreeServerANamespaceFirst(t *testing.T) {
	steps := recreateSteps([]string{"nntp-b", "nyuu"})
	want := [][]string{
		{"rm", "--stop", "--force", "nntp-b", "nyuu"},
		{"up", "-d", "--force-recreate", "--no-deps", "--wait", "nntp"},
		{"up", "-d", "--force-recreate", "--no-deps", "--wait", "nntp-b", "nyuu"},
	}
	if len(steps) != len(want) {
		t.Fatalf("steps %v, want %v", steps, want)
	}
	for i := range want {
		if !slices.Equal(steps[i], want[i]) {
			t.Errorf("step %d %v, want %v", i, steps[i], want[i])
		}
	}
}

func TestCheckHoldsCountTheServersChecks(t *testing.T) {
	want := map[string]string{
		"check-hide-short": "checks=2 ",
		"check-hide-long":  "checks=4 ",
	}
	for _, c := range Table() {
		hold, ok := want[c.ID]
		if !ok {
			continue
		}
		if len(c.Spec.arms) != 1 || !strings.Contains(c.Spec.arms[0].Command, hold) {
			t.Errorf("%s: arms %v, want a hold of %q (STAT and HEAD per try)", c.ID, c.Spec.arms, hold)
		}
		delete(want, c.ID)
	}
	if len(want) != 0 {
		t.Errorf("cases missing: %v", want)
	}
}

func TestPostedIDsCountsAnsweredPostsOnce(t *testing.T) {
	events := []postingEvent{
		{Cmd: "POST", Stage: "propagation", ID: "a@x"},
		{Cmd: "POST", Stage: "reply", ID: "a@x", Stored: true},
		{Cmd: "POST", Stage: "reply", ID: "b@x", Stored: true},
		{Cmd: "STAT", Stage: "check", ID: "c@x"},
		{Cmd: "-", Stage: "release"},
	}
	if got := postedIDs(events); len(got) != 2 || !got["a@x"] || !got["b@x"] {
		t.Fatalf("posted %v", got)
	}
}
