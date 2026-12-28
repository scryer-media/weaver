// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package containerengine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestClassifyFailureReadsTheEngineMessage(t *testing.T) {
	for _, tc := range []struct {
		name    string
		message string
		want    FailureCause
	}{
		{
			name:    "podman machine socket EOF from the 0.16.11 gate run",
			message: "docker compose up: exit status 1\n\nLast command output:\nerror during connect: Put \"http://%2Fvar%2Ffolders%2F8x%2Ftq_8ldy17r734s057p4l4xkm0000gn%2FT%2Fpodman%2Fpodman-machine-default-api.sock/v1.44/containers/a2d91c017595e807dc1b4afed970f76253668e444fa56a10e96bb6a6aee9c570/archive?noOverwriteDirNonDir=true&path=%2F\": EOF",
			want:    FailureTransport,
		},
		{
			name:    "docker daemon unreachable",
			message: "error during connect: Get \"http://%2Fvar%2Frun%2Fdocker.sock/v1.44/containers/json\": dial unix /var/run/docker.sock: connect: no such file or directory",
			want:    FailureTransport,
		},
		{
			name:    "engine socket reset",
			message: "Post \"http://d/v4.0.0/libpod/containers/create\": read unix @->/run/podman/podman.sock: read: connection reset by peer",
			want:    FailureTransport,
		},
		{
			name:    "engine socket broken pipe",
			message: "write unix @->/var/run/docker.sock: write: broken pipe",
			want:    FailureTransport,
		},
		{
			name:    "engine socket unexpected EOF",
			message: "Put \"http://d/v1.44/containers/x/archive\": read unix /tmp/podman.sock: unexpected EOF",
			want:    FailureTransport,
		},
		{
			name:    "EOF not on the engine socket",
			message: "docker compose up: exit status 1\n\nLast command output:\nnntp-health: read tcp 127.0.0.1:55482: EOF",
			want:    FailureOther,
		},
		{
			name:    "unhealthy dependency",
			message: "docker compose up: exit status 1\n\nLast command output:\ndependency failed to start: container weaver is unhealthy",
			want:    FailureOther,
		},
		{
			name:    "invalid compose file",
			message: "docker compose up: invalid compose file",
			want:    FailureOther,
		},
		{
			name:    "host port collision",
			message: "failed to bind host port 0.0.0.0:55482/tcp: address already in use",
			want:    FailureOther,
		},
		{
			name:    "engine ping EOF from the posting gate",
			message: "error during connect: Get \"http://%2Fvar%2Ffolders%2F8x%2FT%2Fpodman%2Fpodman-machine-default-api.sock/_ping\": EOF",
			want:    FailureTransport,
		},
		{
			name:    "daemon refused from the posting gate",
			message: "Cannot connect to the Docker daemon at unix:///var/folders/8x/T/podman/podman-machine-default-api.sock. Is the docker daemon running?",
			want:    FailureTransport,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inError := ClassifyFailure(context.Background(), errors.New(tc.message), "")
			if got := CauseOf(inError); got != tc.want {
				t.Fatalf("message in the error: cause %v, want %v", got, tc.want)
			}
			inOutput := ClassifyFailure(context.Background(), errors.New("exit status 1"), tc.message)
			if got := CauseOf(fmt.Errorf("recreate servers: %w", inOutput)); got != tc.want {
				t.Fatalf("message in the output, error wrapped: cause %v, want %v", got, tc.want)
			}
		})
	}
}

func TestClassifyFailureTellsADeadlineFromACancel(t *testing.T) {
	killed := errors.New("signal: killed")
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancelExpired()
	err := ClassifyFailure(expired, killed, "")
	if CauseOf(err) != FailureDeadline || !errors.Is(err, killed) || err.Error() != killed.Error() {
		t.Fatalf("killed at its deadline: cause %v, error %v", CauseOf(err), err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if got := CauseOf(ClassifyFailure(canceled, killed, "")); got != FailureOther {
		t.Fatalf("killed by a cancel: cause %v", got)
	}
	if ClassifyFailure(expired, nil, "Cannot connect to the Docker daemon") != nil {
		t.Fatal("a command that succeeded has no failure")
	}
	if got := CauseOf(errors.New("error during connect")); got != FailureOther {
		t.Fatalf("an error never classified: cause %v", got)
	}
}

func TestRetryIdempotentRepeatsOnlyADroppedCall(t *testing.T) {
	fail := func(cause FailureCause) error { return &CommandError{Cause: cause, Err: errors.New("exit status 1")} }
	for _, tc := range []struct {
		name string
		// answers are what the calls return in turn; the last one repeats.
		answers []error
		calls   int
		want    FailureCause
		ok      bool
	}{
		{name: "success", answers: []error{nil}, calls: 1, ok: true},
		{name: "one drop", answers: []error{fail(FailureTransport), nil}, calls: 2, ok: true},
		{name: "drops to the bound", answers: []error{fail(FailureTransport)}, calls: 1 + MaxTransientRetries, want: FailureTransport},
		{name: "deadline", answers: []error{fail(FailureDeadline)}, calls: 1, want: FailureDeadline},
		{name: "other", answers: []error{fail(FailureOther)}, calls: 1, want: FailureOther},
		{name: "drop then other", answers: []error{fail(FailureTransport), fail(FailureOther)}, calls: 2, want: FailureOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			err := RetryIdempotent("a test call", func() error {
				answer := tc.answers[min(calls, len(tc.answers)-1)]
				calls++
				return answer
			})
			if calls != tc.calls || (err == nil) != tc.ok || (!tc.ok && CauseOf(err) != tc.want) {
				t.Fatalf("%d calls, error %v (cause %v)", calls, err, CauseOf(err))
			}
		})
	}
}
