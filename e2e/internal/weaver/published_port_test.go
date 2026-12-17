// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func fakeWeaverNetworks() ([]string, error) { return []string{"p_default", "p_swarm"}, nil }

func fakeNetworkBridge(network string) (string, error) {
	bridges := map[string]string{"p_default": "podman7", "p_swarm": "wbrabc"}
	if name, ok := bridges[network]; ok {
		return name, nil
	}
	return "", errors.New("no such network")
}

func TestPublishedPortErrorNamesTheBridgesWhenThePortGaveNoAnswer(t *testing.T) {
	silent := &httpWaitError{URL: "http://localhost:51682", Timeout: 90 * time.Second, Last: "connection reset"}
	got := publishedPortError(silent, fakeWeaverNetworks, fakeNetworkBridge).Error()
	for _, part := range []string{
		"a published port did not answer from the host",
		"http://localhost:51682",
		"p_default on bridge podman7",
		"p_swarm on bridge wbrabc",
		"10-netavark-<bridge>.conf",
	} {
		if !strings.Contains(got, part) {
			t.Fatalf("error %q lacks %q", got, part)
		}
	}

	unknown := publishedPortError(silent, func() ([]string, error) { return nil, errors.New("no container") }, fakeNetworkBridge).Error()
	if !strings.Contains(unknown, "Weaver's networks: unknown (no container)") {
		t.Fatalf("error without networks = %q", unknown)
	}

	answered := &httpWaitError{URL: "http://localhost:51682", Answered: true, Last: "status 503"}
	if err := publishedPortError(answered, fakeWeaverNetworks, fakeNetworkBridge); err != error(answered) {
		t.Fatalf("an answering port's error became %v", err)
	}
	other := errors.New("compose up failed")
	if err := publishedPortError(other, fakeWeaverNetworks, fakeNetworkBridge); err != other {
		t.Fatalf("another error became %v", err)
	}
	if err := publishedPortError(nil, fakeWeaverNetworks, fakeNetworkBridge); err != nil {
		t.Fatalf("a wait that ended well became %v", err)
	}
}

// A Weaver that never answers ends the group with its result written, the
// bridge named in it, and the stack torn down: the process does not exit
// from inside the wait.
func TestPostingGroupReadinessFailureReachesTheGroupResult(t *testing.T) {
	runDir := t.TempDir()
	t.Setenv("E2E_RUN_DIR", runDir)
	t.Setenv("E2E_KEEP_STACKS", "")
	t.Setenv("WEAVER_URL", "http://127.0.0.1:51682")
	t.Setenv(postingGateOnlyEnv, "")
	t.Setenv(postingGateCaseTimeoutEnv, "")
	teardowns := 0
	stack := postingGroupStack{
		up:           func(...string) error { return nil },
		serviceReady: func(string, time.Duration) error { return nil },
		weaverReady: func(url string, timeout time.Duration) error {
			silent := &httpWaitError{URL: url, Timeout: timeout, Last: "connection reset"}
			return publishedPortError(silent, fakeWeaverNetworks, fakeNetworkBridge)
		},
		teardown: func() error { teardowns++; return nil },
	}
	if code := runPostingGroupOn(context.Background(), "two-servers", stack); code != postingGroupExitFailed {
		t.Fatalf("exit code %d, want %d", code, postingGroupExitFailed)
	}
	if teardowns != 1 {
		t.Fatalf("stack torn down %d times, want 1", teardowns)
	}
	p := &postingGroupPhase{Group: "two-servers", RunDir: runDir, LogPath: filepath.Join(runDir, "group.log")}
	got := readPostingGroupResult(p, errors.New("exit status 1"))
	if !got.Failed() || got.Group != "two-servers" {
		t.Fatalf("group result %+v", got)
	}
	for _, part := range []string{"http://127.0.0.1:51682", "p_default on bridge podman7", "a published port did not answer"} {
		if !strings.Contains(got.Error, part) {
			t.Fatalf("group error %q lacks %q", got.Error, part)
		}
	}
	if strings.Contains(got.Error, "group wrote no result") {
		t.Fatalf("group result is missing: %q", got.Error)
	}
}
