// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
)

// flakyEngine fails its first call for a cause and answers the rest.
type flakyEngine struct {
	cause containerengine.FailureCause
	calls [][]string
	stdin [][]byte
}

func (e *flakyEngine) call(stdin []byte, args []string) (string, error) {
	e.calls = append(e.calls, args)
	e.stdin = append(e.stdin, stdin)
	if len(e.calls) == 1 {
		return "", &containerengine.CommandError{Cause: e.cause, Err: errors.New("exit status 1")}
	}
	return "", nil
}

func (e *flakyEngine) hooks() Hooks {
	return Hooks{
		Compose: func(_ context.Context, args ...string) (string, error) { return e.call(nil, args) },
		Exec: func(_ context.Context, service string, stdin []byte, argv ...string) (string, error) {
			return e.call(stdin, append([]string{service}, argv...))
		},
	}
}

func TestRecreateServersRepeatsADroppedStep(t *testing.T) {
	steps := recreateSteps([]string{"nntp-b", "nyuu"})
	for _, tc := range []struct {
		cause containerengine.FailureCause
		want  [][]string
		ok    bool
	}{
		{containerengine.FailureTransport, append([][]string{steps[0]}, steps...), true},
		{containerengine.FailureDeadline, steps[:1], false},
		{containerengine.FailureOther, steps[:1], false},
	} {
		t.Run(tc.cause.String(), func(t *testing.T) {
			engine := &flakyEngine{cause: tc.cause}
			g := &group{cfg: Config{Group: "oracle", Hooks: engine.hooks()}}
			err := g.recreateServers(context.Background())
			if (err == nil) != tc.ok || !slices.EqualFunc(engine.calls, tc.want, slices.Equal[[]string]) {
				t.Fatalf("error %v, calls %v, want %v", err, engine.calls, tc.want)
			}
		})
	}
}

func TestPlaceInputsRepeatsADroppedCallWithTheSameTarball(t *testing.T) {
	for _, tc := range []struct {
		cause    containerengine.FailureCause
		services []string
		ok       bool
	}{
		{containerengine.FailureTransport, []string{"weaver", "weaver", "nyuu"}, true},
		{containerengine.FailureDeadline, []string{"weaver"}, false},
		{containerengine.FailureOther, []string{"weaver"}, false},
	} {
		t.Run(tc.cause.String(), func(t *testing.T) {
			engine := &flakyEngine{cause: tc.cause}
			cfg := Config{Group: "oracle", Seed: "test", Hooks: engine.hooks()}
			r := &caseRun{cfg: cfg, g: &group{cfg: cfg}, c: Case{ID: "place-inputs"}}
			_, err := r.placeInputs(context.Background(), oneArticleSet())
			var services []string
			for i, call := range engine.calls {
				services = append(services, call[0])
				if len(engine.stdin[i]) == 0 || !bytes.Equal(engine.stdin[i], engine.stdin[0]) {
					t.Fatalf("call %d was given another tarball", i+1)
				}
			}
			if (err == nil) != tc.ok || !slices.Equal(services, tc.services) {
				t.Fatalf("error %v, calls to %v, want %v", err, services, tc.services)
			}
		})
	}
}
