// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//go:build darwin || linux

package weaver

import (
	"errors"
	"os"
	"os/exec"
	"sync/atomic"
	"syscall"
	"time"
)

// runWeaverReleaseCommand runs a release child in a process group of its
// own, so canceling the parent cannot leave an orphaned docker compose
// command racing the exact-project finalizer. A cancel kills the group, and
// the group is killed again after the child is reaped until it is empty: a
// process the child was forking when the first signal went out is in the
// group and was not signalled (seen on macOS, where it outlived the cancel).
func runWeaverReleaseCommand(cmd *exec.Cmd) error {
	var canceled atomic.Bool
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return os.ErrProcessDone
		}
		canceled.Store(true)
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	err := cmd.Run()
	if canceled.Load() && cmd.Process != nil {
		emptyProcessGroup(cmd.Process.Pid)
	}
	return err
}

// emptyProcessGroup kills the group until the kernel answers that it holds
// no process. The group's id is not given to another process while a member
// is left, so each signal goes to the child's own descendants. Between
// signals it yields for the killed members to be reaped; no event tells of
// that.
func emptyProcessGroup(pgid int) {
	for syscall.Kill(-pgid, syscall.SIGKILL) == nil {
		time.Sleep(time.Millisecond)
	}
}
