// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSwarmFlowOverrideKeepsOneNetworksMap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "network.compose.override.yml")
	if err := os.WriteFile(path, []byte("stale\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	phase := &weaverReleasePhase{
		Project:         "weaver-e2e-1-swarm-public-sqlite",
		NetworkSubnet:   "10.250.205.0/24",
		ComposeOverride: path,
	}
	if err := writeSwarmFlowOverride(phase); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := `networks:
  default:
    ipam:
      config:
        - subnet: "10.250.205.0/24"

services:
  weaver:
    extra_hosts:
`
	if !strings.HasPrefix(string(body), want) {
		t.Fatalf("override:\n%s\nwant it to start:\n%s", body, want)
	}
	if strings.Count(string(body), "networks:") != 1 || strings.Count(string(body), "\nservices:") != 1 {
		t.Fatalf("override repeats a top-level key:\n%s", body)
	}
}

func TestSwarmStackUpErrorNamesTheBridgesWhenThePortGaveNoAnswer(t *testing.T) {
	bridges := map[string]string{"p_default": "podman3", "p_swarm": "wswabc"}
	bridge := func(network string) (string, error) {
		if name, ok := bridges[network]; ok {
			return name, nil
		}
		return "", errors.New("no such network")
	}
	silent := &httpWaitError{URL: "http://localhost:51682", Timeout: 90 * time.Second, Last: "connection reset"}
	got := swarmStackUpError(silent, "p", bridge).Error()
	for _, part := range []string{
		"a published port did not answer from the host",
		"http://localhost:51682",
		"p_default on bridge podman3",
		"p_swarm on bridge wswabc",
	} {
		if !strings.Contains(got, part) {
			t.Fatalf("error %q lacks %q", got, part)
		}
	}

	answered := &httpWaitError{URL: "http://localhost:51682", Answered: true, Last: "status 503"}
	if err := swarmStackUpError(answered, "p", bridge); err != error(answered) {
		t.Fatalf("an answering port's error became %v", err)
	}
	other := errors.New("compose up failed")
	if err := swarmStackUpError(other, "p", bridge); err != other {
		t.Fatalf("another error became %v", err)
	}
}

func TestExactProjectRemovalPassesPutNamespaceJoinersFirst(t *testing.T) {
	inspected := "id-weaver weaver\nid-cap swarm-capture\nid-qbt swarm-qbt-b\nid-qcap swarm-qbt-b-capture\nid-one-off \n"
	want := [][]string{{"id-cap", "id-qcap"}, {"id-weaver", "id-qbt", "id-one-off"}}
	if got := exactProjectRemovalPasses(inspected); !reflect.DeepEqual(got, want) {
		t.Fatalf("passes %v, want %v", got, want)
	}
	// A joiner whose namespace owner is already gone has nothing to wait
	// for, and one pass holds everything.
	if got := exactProjectRemovalPasses("id-cap swarm-capture\nid-nntp nntp\n"); !reflect.DeepEqual(got, [][]string{{"id-cap", "id-nntp"}}) {
		t.Fatalf("passes %v, want one", got)
	}
	if got := exactProjectRemovalPasses(""); got != nil {
		t.Fatalf("passes %v for no containers", got)
	}
}

func TestSwarmFlowTeardownRemovesEveryNamespaceJoinerFirst(t *testing.T) {
	dependents, rest := splitNamespaceDependents(swarmFlowServices)
	want := []string{"swarm-capture", "swarm-qbt-b-capture", "swarm-transmission-capture"}
	if !reflect.DeepEqual(dependents, want) {
		t.Fatalf("dependents %v, want %v", dependents, want)
	}
	if len(dependents)+len(rest) != len(swarmFlowServices) {
		t.Fatalf("split lost services: %v + %v", dependents, rest)
	}
}
