// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//go:build !linux

package main

import "fmt"

func capture(*sniffer) error {
	return fmt.Errorf("sniff runs only on Linux (inside the rig's capture container)")
}
