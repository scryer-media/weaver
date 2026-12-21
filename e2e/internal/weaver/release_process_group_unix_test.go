// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//go:build darwin || linux

package weaver

import (
	"context"
	"io"
	"os"
	"os/exec"
	"testing"
)

func TestCanceledWeaverReleaseCommandKillsDescendantsBeforeFinalization(t *testing.T) {
	// The descendant reports once it runs, so the cancel finds it already
	// in the group.
	cancelLeavesNoDescendant(t, `(printf r >&3; sleep 5; printf leaked >&3) & wait`)
}

// The shell reports just before it forks, so the cancel lands while the
// descendant is being made: the first signal to the group can miss it. Each
// round is the whole claim; the rounds are there to meet the instant.
func TestCanceledWeaverReleaseCommandKillsADescendantBeingForked(t *testing.T) {
	for range 25 {
		cancelLeavesNoDescendant(t, `printf r >&3; (sleep 5; printf leaked >&3) & wait`)
	}
}

// cancelLeavesNoDescendant runs script as a release command, cancels it once
// it has written its ready byte to descriptor 3, and fails if anything of it
// outlives the run. The command and its descendants hold the write end of a
// pipe; one that outlives the cancel writes "leaked" before it ends. The read
// end reaches its end only once every holder is gone, so the test waits on
// the processes themselves and on no clock.
func cancelLeavesNoDescendant(t *testing.T, script string) {
	t.Helper()
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", script)
	cmd.ExtraFiles = []*os.File{write}

	done := make(chan error, 1)
	go func() {
		done <- runWeaverReleaseCommand(cmd)
	}()

	ready := make([]byte, 1)
	if _, err := io.ReadFull(read, ready); err != nil {
		write.Close()
		t.Fatalf("release command did not report ready: %v", err)
	}

	cancel()
	if err := <-done; err == nil {
		write.Close()
		t.Fatal("canceled release command unexpectedly succeeded")
	}
	if err := write.Close(); err != nil {
		t.Fatal(err)
	}

	rest, err := io.ReadAll(read)
	if err != nil {
		t.Fatalf("read the descendants' pipe: %v", err)
	}
	if len(rest) != 0 {
		t.Fatalf("release command descendant survived cancellation: it wrote %q", rest)
	}
}
