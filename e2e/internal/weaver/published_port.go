// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
)

// waitForWeaverHTTP waits until the Weaver container's published url
// answers 200 from the host. It returns an error, never exits, so the
// caller's evidence capture and teardown still run; when the port gave no
// answer at all, the error names the bridge of each network Weaver is on.
func waitForWeaverHTTP(url string, timeout time.Duration) error {
	return publishedPortError(waitForHTTPErr(url, timeout), weaverServiceNetworks, composeNetworkBridge)
}

// publishedPortError explains a readiness wait in which Weaver's published
// port never answered from the host although its container came up: it
// names the bridge of each network Weaver is on. Any other error is
// returned as it is.
func publishedPortError(err error, networks func() ([]string, error), bridge func(network string) (string, error)) error {
	var waitErr *httpWaitError
	if !errors.As(err, &waitErr) || waitErr.Answered {
		return err
	}
	var described []string
	names, networksErr := networks()
	if networksErr != nil {
		described = append(described, fmt.Sprintf("unknown (%v)", networksErr))
	}
	for _, network := range names {
		name, bridgeErr := bridge(network)
		if bridgeErr != nil {
			name = fmt.Sprintf("unknown (%v)", bridgeErr)
		}
		described = append(described, fmt.Sprintf("%s on bridge %s", network, name))
	}
	return fmt.Errorf("a published port did not answer from the host: Weaver at %s gave no HTTP answer within %s after its container reported ready (last: %s); Weaver's networks: %s; on Podman, a forwarding = 0 line in /run/sysctl.d/10-netavark-<bridge>.conf in the engine's VM stops a bridge's published ports",
		waitErr.URL, waitErr.Timeout, waitErr.Last, strings.Join(described, ", "))
}

// weaverServiceNetworks are the networks the compose project's Weaver
// container is on.
func weaverServiceNetworks() ([]string, error) {
	container, err := dockerComposeServiceContainerID("weaver")
	if err != nil {
		return nil, err
	}
	cmd := containerengine.Command("inspect", "--format", `{{range $name, $settings := .NetworkSettings.Networks}}{{$name}}{{"\n"}}{{end}}`, container)
	output, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("inspect the Weaver container's networks: %w", err)
	}
	return strings.Fields(string(output)), nil
}

// composeNetworkBridge is the Linux bridge the engine made for a network.
func composeNetworkBridge(network string) (string, error) {
	format := `{{.NetworkInterface}}`
	if containerengine.Current().Kind != containerengine.Podman {
		format = `{{index .Options "com.docker.network.bridge.name"}} {{.Id}}`
	}
	cmd := containerengine.Command("network", "inspect", "--format", format, network)
	cmd.Dir = e2eDir()
	output, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("inspect network %s: %w", network, err)
	}
	fields := strings.Fields(string(output))
	switch {
	case len(fields) == 0:
		return "", fmt.Errorf("network %s names no bridge", network)
	case len(fields) == 1 && containerengine.Current().Kind == containerengine.Podman:
		return fields[0], nil
	case len(fields) == 1:
		// Docker without the option names the bridge br-<first 12 of the id>.
		return "br-" + fields[0][:min(12, len(fields[0]))], nil
	default:
		return fields[0], nil
	}
}
