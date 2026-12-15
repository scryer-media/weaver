// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/postingrig"
)

func TestPostingGateJobs(t *testing.T) {
	for _, c := range []struct {
		raw  string
		want int
		ok   bool
	}{{"", 4, true}, {"2", 2, true}, {"8", 8, true}, {"20", 8, true}, {"0", 0, false}, {"x", 0, false}} {
		got, err := postingGateJobs(func(string) string { return c.raw })
		if (err == nil) != c.ok || got != c.want {
			t.Errorf("%q: %d %v", c.raw, got, err)
		}
	}
}

func TestPostingHostAddrFromComposePort(t *testing.T) {
	for raw, want := range map[string]string{
		"0.0.0.0:41234\n":               "127.0.0.1:41234",
		"127.0.0.1:5000":                "127.0.0.1:5000",
		"[::]:41234\n0.0.0.0:41234\n":   "127.0.0.1:41234",
		"[::]:41234\n127.0.0.1:41235\n": "127.0.0.1:41235",
		"[::]:41236\n":                  "127.0.0.1:41236",
	} {
		got, err := hostAddrFromComposePort(raw)
		if err != nil || got != want {
			t.Errorf("%q: %q %v", raw, got, err)
		}
	}
	if _, err := hostAddrFromComposePort(""); err == nil {
		t.Error("no port parsed")
	}
}

func TestPostingRouteNetworkPinsTheProxy(t *testing.T) {
	dir := t.TempDir()
	p := &postingGroupPhase{Group: "route", Subnet: "10.250.7.0/24", Override: filepath.Join(dir, "o.yml")}
	if err := os.WriteFile(p.Override, []byte("networks: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writePostingRouteNetwork(p); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(p.Override)
	if !strings.Contains(string(data), "ipv4_address: 10.250.7.250") || !strings.Contains(string(data), "PROXY_FIXTURE_IP: 10.250.7.250") {
		t.Fatalf("override:\n%s", data)
	}
	if strings.Contains(string(data), "resolv.conf") {
		t.Fatal("the posting route group does not replace Weaver's resolver")
	}
}

func TestPostingGroupEnvIsolatesEachGroup(t *testing.T) {
	a := (&postingGroupPhase{Group: "faults", Project: "pa", RunDir: "/r/a", Override: "/r/a/o.yml", PortsFile: "/r/a/p.json"}).env("s")
	b := (&postingGroupPhase{Group: "route", Project: "pb", RunDir: "/r/b", Override: "/r/b/o.yml", PortsFile: "/r/b/p.json"}).env("s")
	if a["E2E_PROJECT"] == b["E2E_PROJECT"] || a["E2E_RUN_DIR"] == b["E2E_RUN_DIR"] || a["COMPOSE_FILE"] == b["COMPOSE_FILE"] {
		t.Fatal("two groups share a project, run dir or compose files")
	}
	if !strings.Contains(a["COMPOSE_FILE"], postingGateComposeFile) {
		t.Fatalf("compose files %q", a["COMPOSE_FILE"])
	}
	if a[stackNetworkOverrideEnv] == "" || b[stackNetworkOverrideEnv] != "" {
		t.Fatal("only a group without a pinned address may move its subnet")
	}
}

func TestPostingWebGroupRunsTheBrowserSpec(t *testing.T) {
	web := (&postingGroupPhase{Group: "web", Project: "pw", RootDir: "/r/web", RunDir: "/r/web/run", Override: "/r/web/o.yml", PortsFile: "/r/web/p.json"}).env("s")
	if web[postingPlaywrightDirEnv] != "/r/web/playwright" {
		t.Fatalf("web artifacts %q", web[postingPlaywrightDirEnv])
	}
	other := (&postingGroupPhase{Group: "faults", Project: "pf", RootDir: "/r/f", RunDir: "/r/f/run", Override: "/r/f/o.yml", PortsFile: "/r/f/p.json"}).env("s")
	if _, ok := other[postingPlaywrightDirEnv]; ok {
		t.Fatal("a group without browser cases got a browser artifacts folder")
	}
	if postingrig.GroupServices("web") == nil {
		t.Fatal("the web group starts no stack")
	}
	args := postingPlaywrightArgs(map[string]string{"E2E_POSTING_STAGE": "held", "E2E_POSTING_CASE": "web-held-shows-code"}, "web-held-shows-code")
	want := []string{"run", "--rm", "--no-deps",
		"-e", "E2E_POSTING_CASE=web-held-shows-code", "-e", "E2E_POSTING_STAGE=held",
		"weaver-playwright", "npm", "run", "test:ui-posting", "--", "--grep", "web-held-shows-code"}
	if !slices.Equal(args, want) {
		t.Fatalf("args %q", args)
	}
}

func TestPostingLinePrefixWriter(t *testing.T) {
	var out bytes.Buffer
	w := &linePrefixWriter{prefix: "[g] ", out: &out}
	_, _ = w.Write([]byte("one\ntw"))
	_, _ = w.Write([]byte("o\n"))
	if out.String() != "[g] one\n[g] two\n" {
		t.Fatalf("%q", out.String())
	}
}
