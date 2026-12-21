// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"path/filepath"
	"sort"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/gqlcheck"
)

// Every operation the rig sends Weaver is one the schema in this tree
// answers: its fields, arguments, input fields and enum values exist.
func TestWeaverOperationsMatchTheSchema(t *testing.T) {
	root, err := repoRoot()
	if err != nil {
		t.Fatal(err)
	}
	schema, err := gqlcheck.Load(filepath.Join(root, "..", "api", "graphql", "schema.graphql"))
	if err != nil {
		t.Fatal(err)
	}
	ops := weaverOperations()
	names := make([]string, 0, len(ops))
	for name := range ops {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if err := schema.Check(ops[name]); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}

	// The rule inputs the leg and the seed-goal stage send as $input.
	f, enc, client := false, "REQUIRE", "QBITTORRENT"
	rule := gqlRule{ID: 3, Name: tfName, HostPatterns: []string{"ptr-tracker-proxy"}, DHT: &f, PEX: &f, LSD: &f,
		Encryption: &enc, Client: &client, UploadCap: gqlLeaf{State: "INHERIT"},
		Seeding: &gqlSeedingPolicy{RatioGoal: gqlLeaf{State: "SET", Value: 1.0}, SeedTimeGoalMinutes: gqlLeaf{State: "SET", Value: 60.0},
			InactiveGoalMinutes: gqlLeaf{State: "INHERIT"}, Mode: gqlLeaf{State: "SET", Value: "ALL"},
			Action: gqlLeaf{State: "SET", Value: "STOP"}, SeedTimeCounting: gqlLeaf{State: "SET", Value: "CONSECUTIVE"}}}
	inputs := map[string]map[string]any{
		"saveRule: echo":         ruleInput(rule, nil),
		"saveRule: dht":          ruleInput(rule, func(in map[string]any) { in["dht"] = true }),
		"saveRule: client unset": ruleInput(rule, func(in map[string]any) { in["client"] = nil }),
		"saveRule: moved host":   ruleInput(rule, func(in map[string]any) { in["hostPatterns"] = []string{"ptr-moved.invalid"} }),
		"seedgoals: ratio":       goalRuleInput("ptr-tracker-proxy", nil, seedGoal{Ratio: 1, Counting: countingConsecutive}),
		"seedgoals: seedtime":    goalRuleInput("ptr-tracker-proxy", "QBITTORRENT", seedGoal{SeedMinutes: 6, Counting: countingCumulative}),
	}
	for name, in := range inputs {
		if err := schema.CheckVariable("TrackerRuleInput!", in); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}
