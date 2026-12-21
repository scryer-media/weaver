// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"path/filepath"
	"runtime"
	"sort"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/gqlcheck"
)

// Every operation the gate sends Weaver, and every input it sends as a
// variable, is one the schema in this tree answers.
func TestWeaverOperationsMatchTheSchema(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	schema, err := gqlcheck.Load(filepath.Join(filepath.Dir(file), "..", "..", "..", "api", "graphql", "schema.graphql"))
	if err != nil {
		t.Fatal(err)
	}
	ops := Operations()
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
	cap := int64(1 << 20)
	inputs := []struct {
		name, typ string
		v         any
	}{
		{"settings", "GeneralSettingsInput!", map[string]any{"torrent": weaverSettings()}},
		{"settings: plaintext", "GeneralSettingsInput!", map[string]any{"torrent": map[string]any{"encryption": "DISABLED"}}},
		{"settings: prefer", "GeneralSettingsInput!", map[string]any{"torrent": map[string]any{"encryption": "PREFER"}}},
		{"rule: no PEX", "TrackerRuleInput!", noPEXRule()},
		{"rule: no DHT", "TrackerRuleInput!", noDHTRule()},
		{"rule: SSL", "TrackerRuleInput!", sslRule("cert", "key")},
		{"submit: file", "SubmitTorrentInput!", map[string]any{"source": map[string]any{"metainfoBase64": "ZA=="}, "paused": true}},
		{"submit: magnet", "SubmitTorrentInput!", map[string]any{"source": map[string]any{"magnet": "magnet:?xt=urn:btih:00"}, "paused": false}},
		{"settings: I2P", "GeneralSettingsInput!", map[string]any{"torrent": i2pWeaverSettings()}},
		{"I2P proxy", "ProxyProfileInput!", i2pProxy()},
		{"I2P route", "RouteInput!", i2pRoute(1)},
		{"bandwidth", "BandwidthInput!", map[string]any{"uploadBps": cap}},
		{"bandwidth: none", "BandwidthInput!", map[string]any{"uploadBps": nil}},
		{"priorities", "[TorrentFilePriorityInput!]!", []any{map[string]any{"index": 1, "priority": "IGNORED"}, map[string]any{"index": 0, "priority": "NORMAL"}}},
		{"create", "TorrentJobInput!", map[string]any{"name": "x", "sourcePath": weaverSrc + "/x", "format": "HYBRID", "startSeeding": true, "trackers": [][]string{{announceURL(trackerHost)}}}},
	}
	for _, in := range inputs {
		if err := schema.CheckVariable(in.typ, in.v); err != nil {
			t.Errorf("%s: %v", in.name, err)
		}
	}
}
