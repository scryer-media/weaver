// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Command ptr-rig drives the private-tracker rig by hand
// (docker-compose.private-tracker.yml); see package trackerrig.
package main

import (
	"os"

	"github.com/scryer-media/weaver/e2e/internal/trackerrig"
)

func main() {
	trackerrig.Main(os.Args[1:])
}
