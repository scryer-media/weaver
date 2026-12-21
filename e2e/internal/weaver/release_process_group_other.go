// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//go:build !darwin && !linux

package weaver

import "os/exec"

// runWeaverReleaseCommand runs a release child. CommandContext's
// direct-child cancellation is the portable fallback.
func runWeaverReleaseCommand(cmd *exec.Cmd) error { return cmd.Run() }
