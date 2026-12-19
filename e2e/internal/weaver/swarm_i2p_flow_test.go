// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The gate looks for the images the compose file runs, and for every service
// it has.
func TestI2PSwarmFlowMatchesItsComposeFile(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(e2eDir(), "docker-compose.swarm-i2p.yml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, image := range swarmI2PFlowLocalImages {
		if !strings.Contains(string(raw), image.fallback) {
			t.Errorf("the compose file does not run %s", image.fallback)
		}
	}
	for _, service := range swarmI2PFlowServices {
		if strings.HasPrefix(service, "swarm-") && !strings.Contains(string(raw), "\n  "+service+":\n") {
			t.Errorf("the compose file has no service %s", service)
		}
	}
}
