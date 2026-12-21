// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
)

// Host is what the flow hands the rig of its compose project: a service's
// container and the host port the engine published for one of its ports.
type Host interface {
	ContainerID(service string) (string, error)
	HostPort(service, containerPort string) (int, error)
}

// WeaverAPI is the flow's way to Weaver: GraphQL through its session, and an
// authenticated GET for the HTTP routes the gate reads (a made .torrent).
type WeaverAPI struct {
	Base        string
	PostGraphQL func(payload []byte) (*http.Response, error)
	Get         func(path string) (*http.Response, error)
}

// Config is one run of the gate.
type Config struct {
	Host   Host
	Weaver WeaverAPI
	// RunDir is the run's swarm directory; the compose file bind-mounts its
	// subdirectories into the clients.
	RunDir string
	// Out is the artifact directory; each check writes under Out/<check>/.
	Out string
	// Only, when set, runs those checks alone (by name).
	Only []string
}

// Services, as named in docker-compose.swarm.yml.
const (
	svcWeaver       = "weaver"
	svcCapture      = "swarm-capture"
	svcQbtA         = "swarm-qbt-a"
	svcQbtB         = "swarm-qbt-b"
	svcQbtC         = "swarm-qbt-c"
	svcQbtBCap      = "swarm-qbt-b-capture"
	svcRqbit        = "swarm-rqbit"
	svcTransmission = "swarm-transmission"
	svcTrCap        = "swarm-transmission-capture"
	svcTracker      = "swarm-tracker"
	svcWebSeed      = "swarm-webseed"
	svcAPI          = "swarm-api"
	swarmSuffix     = "swarm"
	webSuffix       = "swarm-web"
)

// API ports on the swarm-api proxy (one per control API it carries), and the
// in-network names and ports the clients use.
const (
	apiQbtA         = "8081/tcp"
	apiQbtB         = "8082/tcp"
	apiQbtC         = "8083/tcp"
	apiRqbit        = "8084/tcp"
	apiTracker      = "8085/tcp"
	apiTransmission = "8086/tcp"

	peerPort            = 6881
	weaverPeer          = 6881
	weaverSSL           = 4443
	qbtSSLPort          = 4443
	transmissionPort    = 6881
	transmissionRPCPort = 9091
	// transmissionDownloads is its download folder in its container.
	transmissionDownloads = "/downloads"
	trackerPort           = 8080
)

// DHT-only nodes: dhtNodes more Transmission daemons (swarm-dht-1 ...
// swarm-dht-8) that hold no torrent and only answer and route on the DHT,
// so the peer Transmission's table can reach the state in which it
// announces and searches. tr-dht.cc swarm_status: below 4 good nodes, or 8
// or fewer good and dubious ones, it is Broken, and on_announce_timer does
// nothing until one family is Poor or better. The mainline nodes besides it
// are Weaver, qbt-a and qbt-b (qbt-c and rqbit run without DHT), so it needs
// 3 + N >= 9: N >= 6, and 8 with a margin of two.
const dhtNodes = 8

// dhtNodeService is the service name of DHT-only node i (1-based).
func dhtNodeService(i int) string { return fmt.Sprintf("swarm-dht-%d", i) }

// dhtNodeConfigDir is node i's config directory under the run directory.
func dhtNodeConfigDir(i int) string { return fmt.Sprintf("dht-%d-config", i) }

// Tracker names, all one fixture tracker: a Weaver tracker rule matches a
// torrent by its tracker's host, so the PEX check and the SSL check each
// announce under a name of their own.
const (
	trackerHost      = "tracker"
	trackerNoPEXHost = "tracker-nopex"
	trackerNoDHTHost = "tracker-nodht"
	trackerSSLHost   = "tracker-ssl"
)

func announceURL(host string) string {
	return fmt.Sprintf("http://%s:%d/announce", host, trackerPort)
}

// tick is how often a wait re-reads its condition. A wait ends when its
// condition holds or the flow's context ends; it has no deadline of its own.
const tick = 500 * time.Millisecond

// waitFor checks cond every tick until it holds, cond answers an error made
// by settled, or ctx ends. Any other error is taken as passing (an API that
// is not answering yet) and the wait goes on. The last progress note and
// error are in the failure. The flow's log gets one line when the wait
// starts and one when it ends, naming what it waits on.
func waitFor(ctx context.Context, what string, cond func() (bool, string, error)) error {
	logf("wait: %s ...", what)
	start := time.Now()
	err := waitLoop(ctx, what, cond)
	took := time.Since(start).Round(time.Second)
	if err != nil {
		logf("wait: %s: not met after %s: %v", what, took, err)
	} else {
		logf("wait: %s: met after %s", what, took)
	}
	return err
}

func waitLoop(ctx context.Context, what string, cond func() (bool, string, error)) error {
	t := time.NewTicker(tick)
	defer t.Stop()
	var note string
	var last error
	for {
		done, n, err := cond()
		if done && err == nil {
			return nil
		}
		var end *settledError
		if errors.As(err, &end) {
			return fmt.Errorf("waiting for %s: %w", what, end.err)
		}
		if n != "" {
			note = n
		}
		if err != nil {
			last = err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for %s (last: %s): %w (last error: %v)", what, note, ctx.Err(), last)
		case <-t.C:
		}
	}
}

// settledError ends a wait at once: the client reports a state the wait's
// condition can no longer reach from (a failed job, a local error).
type settledError struct{ err error }

func (e *settledError) Error() string { return e.err.Error() }
func (e *settledError) Unwrap() error { return e.err }

// settled marks err as ending the wait it is answered to.
func settled(err error) error { return &settledError{err: err} }

// startLeg logs a leg's start and answers the function that logs its end, so a
// stalled run names the leg it is in.
func startLeg(name string) func() {
	logf("leg: %s ...", name)
	start := time.Now()
	ended := false
	// Called again (an explicit end, then a deferred one), it logs nothing.
	return func() {
		if !ended {
			ended = true
			logf("leg: %s: ended after %s", name, time.Since(start).Round(time.Second))
		}
	}
}

// engineOut runs one engine command and answers its stdout.
func engineOut(ctx context.Context, args ...string) ([]byte, error) {
	cmd := containerengine.CommandContext(ctx, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return out, fmt.Errorf("%s: %w: %s", containerengine.Current().CommandLine(args...), err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

// execIn runs argv inside a container, stdin given, and answers stdout.
func execIn(ctx context.Context, container string, stdin []byte, argv ...string) ([]byte, error) {
	args := append([]string{"exec", "-i", container}, argv...)
	cmd := containerengine.CommandContext(ctx, args...)
	cmd.Stdin = bytes.NewReader(stdin)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return out, fmt.Errorf("exec %v in %s: %w: %s", argv, container, err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

// networks is a container's address on each network it is attached to.
func networks(ctx context.Context, container string) (map[string]string, error) {
	out, err := engineOut(ctx, "inspect", "-f", `{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{$v.IPAddress}}{{"\n"}}{{end}}`, container)
	if err != nil {
		return nil, err
	}
	nets := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if name, ip, ok := strings.Cut(strings.TrimSpace(line), " "); ok && ip != "" {
			nets[name] = ip
		}
	}
	return nets, nil
}

// swarmNetwork picks the project's swarm network out of a container's
// networks: the one compose named <project>_swarm.
func swarmNetwork(nets map[string]string) (name, ip string, ok bool) {
	return networkNamed(nets, swarmSuffix)
}

// webNetwork picks the project's web-seed network the same way: the one
// compose named <project>_swarm-web.
func webNetwork(nets map[string]string) (name, ip string, ok bool) {
	return networkNamed(nets, webSuffix)
}

func networkNamed(nets map[string]string, suffix string) (name, ip string, ok bool) {
	for n, addr := range nets {
		if n == suffix || strings.HasSuffix(n, "_"+suffix) {
			return n, addr, true
		}
	}
	return "", "", false
}

// subnets is every subnet of a network.
func subnets(ctx context.Context, network string) ([]*net.IPNet, error) {
	out, err := engineOut(ctx, "network", "inspect", "-f", containerengine.Current().NetworkSubnetTemplate(), network)
	if err != nil {
		return nil, err
	}
	var nets []*net.IPNet
	for _, line := range strings.Fields(string(out)) {
		_, n, err := net.ParseCIDR(line)
		if err != nil {
			return nil, fmt.Errorf("network %s subnet %q: %w", network, line, err)
		}
		nets = append(nets, n)
	}
	if len(nets) == 0 {
		return nil, fmt.Errorf("network %s has no subnet", network)
	}
	return nets, nil
}

// evidence is one check's artifact directory.
type evidence struct{ dir string }

func newEvidence(out, check string) (*evidence, error) {
	dir := filepath.Join(out, "swarm", check)
	return &evidence{dir: dir}, os.MkdirAll(dir, 0o755)
}

// json writes v, indented, as name (which carries its own .json).
func (e *evidence) json(name string, v any) {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		raw = []byte(fmt.Sprintf("{\"encode_error\": %q}", err.Error()))
	}
	if err := os.WriteFile(filepath.Join(e.dir, name), raw, 0o644); err != nil {
		log.Printf("swarm evidence %s/%s: %v", e.dir, name, err)
	}
}

// file writes raw as name.
func (e *evidence) file(name string, raw []byte) {
	if err := os.WriteFile(filepath.Join(e.dir, name), raw, 0o644); err != nil {
		log.Printf("swarm evidence %s/%s: %v", e.dir, name, err)
	}
}

func logf(format string, args ...any) { log.Printf("swarm: "+format, args...) }
