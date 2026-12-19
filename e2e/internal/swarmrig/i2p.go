// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/trackerrig"
)

// The I2P swarm gate (docker-compose.swarm-i2p.yml): Weaver and a qBittorrent
// exchange torrents over a closed I2P network of i2pd routers, each through a
// router of its own. The tracker has an I2P address, so its event log names
// the destination that really announced.

// Services, as named in docker-compose.swarm-i2p.yml.
const (
	svcI2PRouter = "swarm-i2pd-weaver"
	svcI2PQbtSAM = "swarm-i2pd-qbt"
	svcI2PQbt    = "swarm-qbt"
	svcI2PClear  = "swarm-clear"

	apiI2PQbt     = "8081/tcp"
	apiI2PTracker = "8082/tcp"
	apiI2PClear   = "8083/tcp"

	samPort = 7656
	dirMesh = "mesh"
	dirQbt  = "qbt"
)

// The tunnels each client asks its router for: one hop, which five routers
// can always build.
const (
	i2pTunnels = 2
	i2pHops    = 1
)

// PrepareI2P makes the run directory docker-compose.swarm-i2p.yml mounts.
func PrepareI2P(runDir string) error {
	for _, d := range []string{dirCapture, dirMesh, dirQbt, dirWeaver, dirFixtures} {
		if err := mkdirOpen(filepath.Join(runDir, d)); err != nil {
			return err
		}
	}
	return nil
}

type i2pSwarm struct {
	*swarm
	q        *qbt
	tracker  *tracker // at an I2P address
	clear    *tracker // off I2P
	announce string
	router   string // the container of Weaver's router
	// sam is every address the router's SAM bridge has had: a restart may
	// give it another.
	sam []string
}

type i2pCheck struct {
	name string
	run  func(context.Context, *i2pSwarm, *evidence) error
}

func i2pChecks() []i2pCheck {
	return []i2pCheck{
		{"i2p-from-qbittorrent", checkI2PFromQbt},
		{"i2p-from-weaver", checkI2PFromWeaver},
		{"i2p-router-restart", checkI2PRouterRestart},
	}
}

// RunI2P runs the gate's checks, then holds every flow Weaver opened to its
// router's SAM bridge.
func RunI2P(ctx context.Context, cfg Config) error {
	s, err := setupI2P(ctx, cfg)
	if err != nil {
		return fmt.Errorf("I2P swarm setup: %w", err)
	}
	only := map[string]bool{}
	for _, n := range cfg.Only {
		only[n] = true
	}
	var results []Result
	var failed []string
	record := func(name string, start time.Time, err error) {
		r := Result{Check: name, Pass: err == nil, Took: time.Since(start).Round(time.Second).String()}
		if err != nil {
			r.Error = err.Error()
			failed = append(failed, name)
			logf("%s FAILED: %v", name, err)
		} else {
			logf("%s passed", name)
		}
		results = append(results, r)
	}
	for _, c := range i2pChecks() {
		if len(only) > 0 && !only[c.name] {
			continue
		}
		e, err := newEvidence(cfg.Out, c.name)
		if err != nil {
			return err
		}
		start := time.Now()
		logf("%s ...", c.name)
		record(c.name, start, c.run(ctx, s, e))
		if ctx.Err() != nil {
			break
		}
	}
	start := time.Now()
	e, err := newEvidence(cfg.Out, "i2p-network")
	if err != nil {
		return err
	}
	record("i2p-network", start, checkI2PNetwork(ctx, s, e))
	summary, err := newEvidence(cfg.Out, "")
	if err != nil {
		return err
	}
	summary.json("summary.json", results)
	if len(failed) > 0 {
		return fmt.Errorf("I2P swarm checks failed: %s", strings.Join(failed, ", "))
	}
	return nil
}

func setupI2P(ctx context.Context, cfg Config) (*i2pSwarm, error) {
	s := &i2pSwarm{swarm: &swarm{cfg: cfg, known: map[string]string{"127.0.0.11": "the engine's DNS resolver"}}}
	id, err := cfg.Host.ContainerID(svcWeaver)
	if err != nil {
		return nil, err
	}
	nets, err := networks(ctx, id)
	if err != nil {
		return nil, err
	}
	name, ip, ok := swarmNetwork(nets)
	if !ok {
		return nil, fmt.Errorf("Weaver is not on the swarm network (%v)", nets)
	}
	if s.nets, err = subnets(ctx, name); err != nil {
		return nil, err
	}
	for _, addr := range nets {
		s.weaverIPs = append(s.weaverIPs, addr)
	}
	s.w = &weaver{api: cfg.Weaver, ip: ip, ctr: id}
	if s.router, err = cfg.Host.ContainerID(svcI2PRouter); err != nil {
		return nil, err
	}
	if err := s.noteRouter(ctx); err != nil {
		return nil, err
	}
	url := func(port string) (string, error) {
		p, err := cfg.Host.HostPort(svcAPI, port)
		return fmt.Sprintf("http://127.0.0.1:%d", p), err
	}
	qbase, err := url(apiI2PQbt)
	if err != nil {
		return nil, err
	}
	tbase, err := url(apiI2PTracker)
	if err != nil {
		return nil, err
	}
	cbase, err := url(apiI2PClear)
	if err != nil {
		return nil, err
	}
	s.q = &qbt{name: "qbt", service: svcI2PQbt, api: trackerrig.NewQBit(qbase), dir: filepath.Join(cfg.RunDir, dirQbt)}
	s.tracker = &tracker{base: tbase, http: &http.Client{}}
	s.clear = &tracker{base: cbase, http: &http.Client{}}

	// The tracker has an address once its router has built tunnels through
	// the others: the I2P network carries traffic.
	err = waitFor(ctx, "the tracker has an I2P address", func() (bool, string, error) {
		name, err := i2pDestination(ctx, s.tracker)
		s.announce = "http://" + name + "/announce"
		return name != "", "", err
	})
	if err != nil {
		return nil, err
	}
	if err := s.q.api.Login(ctx); err != nil {
		return nil, err
	}
	// qBittorrent has I2P only with libtorrent 2 (sessionimpl.cpp,
	// QBT_USES_LIBTORRENT2). A build on libtorrent 1.2 keeps the settings and
	// does nothing with them.
	var build struct {
		Libtorrent string `json:"libtorrent"`
	}
	if err := s.q.getJSON(ctx, "/api/v2/app/buildInfo", &build); err != nil {
		return nil, err
	}
	if !strings.HasPrefix(build.Libtorrent, "2.") {
		return nil, fmt.Errorf("the I2P gate needs a qBittorrent built with libtorrent 2, not %s", build.Libtorrent)
	}
	// Set after the network is up: libtorrent opens its SAM session when the
	// setting is made.
	if err := s.q.api.SetPreferences(ctx, qbtI2PPreferences()); err != nil {
		return nil, fmt.Errorf("qBittorrent's I2P settings: %w", err)
	}
	if err := s.w.settings(i2pWeaverSettings()); err != nil {
		return nil, err
	}
	return s, s.w.routeTorrentsOverI2P()
}

// noteRouter adds the router's address now to those it has had.
func (s *i2pSwarm) noteRouter(ctx context.Context) error {
	nets, err := networks(ctx, s.router)
	if err != nil {
		return err
	}
	_, ip, ok := swarmNetwork(nets)
	if !ok {
		return fmt.Errorf("Weaver's router is not on the swarm network (%v)", nets)
	}
	s.sam = append(s.sam, net.JoinHostPort(ip, fmt.Sprint(samPort)))
	return nil
}

func i2pDestination(ctx context.Context, t *tracker) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.base+"/destination", nil)
	if err != nil {
		return "", err
	}
	resp, err := t.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var out struct {
		Destination string `json:"destination"`
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("the tracker answered HTTP %d", resp.StatusCode)
	}
	return out.Destination, json.NewDecoder(resp.Body).Decode(&out)
}

func qbtI2PPreferences() map[string]any {
	return map[string]any{
		"i2p_enabled": true, "i2p_address": svcI2PQbtSAM, "i2p_port": samPort, "i2p_mixed_mode": false,
		"i2p_inbound_quantity": i2pTunnels, "i2p_outbound_quantity": i2pTunnels,
		"i2p_inbound_length": i2pHops, "i2p_outbound_length": i2pHops,
	}
}

// i2pWeaverSettings leaves DHT and peer exchange on, so that it is the
// torrent being on I2P, not a switch, that keeps Weaver from them.
func i2pWeaverSettings() map[string]any {
	return map[string]any{"enabled": true, "dht": true, "pex": true, "lsd": false, "upnp": false, "dhtBootstrapNodes": fmt.Sprintf("%s:%d", svcI2PClear, trackerPort)}
}

func i2pProxy() map[string]any {
	return map[string]any{
		"name": "i2p", "kind": "I2P", "enabled": true, "host": svcI2PRouter, "port": samPort, "timeoutSeconds": 300,
		"i2pMode": "EXTERNAL",
		"i2p": map[string]any{
			"inboundQuantity": i2pTunnels, "outboundQuantity": i2pTunnels, "inboundLength": i2pHops, "outboundLength": i2pHops,
		},
	}
}

// i2pRoute is a route through proxy alone, with no way round it.
func i2pRoute(proxy int) map[string]any {
	return map[string]any{"failover": "HOLD", "legs": []map[string]any{{
		"egressId": 0, "weight": 100,
		"path": map[string]any{"ladder": map[string]any{"rungs": []map[string]any{{"proxy": proxy}}, "directFallback": false}},
	}}}
}

// routeTorrentsOverI2P sends every torrent through Weaver's I2P router.
func (w *weaver) routeTorrentsOverI2P() error {
	var saved struct {
		Proxy struct {
			ID int `json:"id"`
		} `json:"saveProxyProfile"`
	}
	if err := w.gql(opI2PProxy, map[string]any{"input": i2pProxy()}, &saved); err != nil {
		return fmt.Errorf("save the I2P proxy: %w", err)
	}
	if err := w.gql(opI2PRoute, map[string]any{"input": i2pRoute(saved.Proxy.ID)}, nil); err != nil {
		return fmt.Errorf("route torrents over I2P: %w", err)
	}
	return nil
}

// i2pFixture is a torrent on I2P that also lists a tracker and a web seed off
// it.
func (s *i2pSwarm) i2pFixture(name string) (*Fixture, error) {
	fix, err := s.fixture(Spec{Name: name, Format: V1, Piece: 64 << 10, Files: twoFiles(3<<20+17, 1<<20+5), Announce: s.announce})
	if err != nil {
		return nil, err
	}
	addClearSources(fix)
	return fix, fix.WriteVariant(fix.TorrentPath, s.announce)
}

func addClearSources(fix *Fixture) {
	clear := fmt.Sprintf("http://%s:%d/", svcI2PClear, trackerPort)
	fix.top["announce-list"] = []any{[]any{fix.Spec.Announce}, []any{clear + "announce"}}
	fix.top["url-list"] = []any{clear}
}

// startedOn waits for the first `started` of fix the tracker logged after
// mark that also satisfies want, and answers who sent it.
func (s *i2pSwarm) startedOn(ctx context.Context, mark int64, what string, fix *Fixture, want func(trackerEvent) bool) (string, error) {
	var who string
	err := waitFor(ctx, "the I2P tracker records "+what, func() (bool, string, error) {
		events, _, err := s.tracker.events(ctx, mark)
		for _, ev := range events {
			if ev.Infohash == fix.V1Hash && ev.Event == "started" && want(ev) {
				who = ev.IP
				return true, "", nil
			}
		}
		return false, fmt.Sprintf("%d announces", len(events)), err
	})
	return who, err
}

// completedAnswered waits until the I2P tracker has logged Weaver's
// `completed` for fix, from Weaver's address, and Weaver has no announce
// out to that tracker.
func (s *i2pSwarm) completedAnswered(ctx context.Context, id int, fix *Fixture, weaver string) error {
	return waitFor(ctx, "Weaver's completed answered by the I2P tracker", func() (bool, string, error) {
		events, _, err := s.tracker.events(ctx, 0)
		if err != nil {
			return false, "", err
		}
		logged := false
		for _, ev := range events {
			if ev.Infohash == fix.V1Hash && ev.Event == "completed" && ev.IP == weaver {
				logged = true
				break
			}
		}
		if !logged {
			return false, "no completed logged", nil
		}
		trackers, err := s.w.trackers(id)
		if err != nil {
			return false, "", err
		}
		want := urlHost(s.announce)
		for _, tr := range trackers {
			if urlHost(tr.URL) == want {
				if tr.Updating {
					return false, "completed logged, its answer not yet in", nil
				}
				return true, "", nil
			}
		}
		return false, fmt.Sprintf("Weaver lists no tracker %s", s.announce), nil
	})
}

// urlHost is the host name of a tracker URL, however its port is written.
func urlHost(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	return u.Hostname()
}

// takeFromQbt has qBittorrent seed a new torrent and Weaver fetch it, and
// answers Weaver's torrent and both destinations.
func (s *i2pSwarm) takeFromQbt(ctx context.Context, e *evidence, name string) (got *wTorrent, fix *Fixture, weaver, qbt string, err error) {
	if fix, err = s.i2pFixture(name); err != nil {
		return
	}
	mark, err := s.tracker.mark(ctx)
	if err != nil {
		return
	}
	if err = s.qbtSeeds(ctx, s.q, fix, fix.TorrentPath); err != nil {
		return
	}
	if qbt, err = s.startedOn(ctx, mark, "qBittorrent's started for "+name, fix, func(ev trackerEvent) bool { return ev.Left == 0 }); err != nil {
		return
	}
	got, err = s.weaverHolds(ctx, fix.TorrentPath, fix)
	events, _, logErr := s.tracker.events(ctx, mark)
	e.json("announces.json", events)
	if err = errors.Join(err, logErr); err != nil {
		return
	}
	if weaver, err = s.startedOn(ctx, mark, "Weaver's started for "+name, fix, func(ev trackerEvent) bool { return ev.IP != qbt }); err != nil {
		return
	}
	files, err := s.weaverFiles(ctx, got, fix)
	if err == nil {
		err = errors.Join(Transfer(TransferEvidence{Want: fix.FileSHA256, Got: files}), I2PAnnounces(events, fix.V1Hash, []string{weaver, qbt}))
	}
	return
}

func checkI2PFromQbt(ctx context.Context, s *i2pSwarm, e *evidence) error {
	t, fix, weaver, qbt, err := s.takeFromQbt(ctx, e, "i2p-from-qbt")
	if err != nil {
		return err
	}
	peers, err := s.w.peers(t.ID)
	if err != nil {
		return err
	}
	e.json("weaver-peers.json", peers)
	e.json("destinations.json", map[string]string{"weaver": weaver, "qbittorrent": qbt})
	// Removing a torrent tells the tracker Weaver left, from the address it
	// came with. A tracker whose announce is still out when the torrent goes
	// is owed no `stopped`, as in libtorrent (`can_announce` refuses while
	// `updating`): the remove waits until the tracker has Weaver's
	// `completed` and Weaver has its answer.
	if err := s.completedAnswered(ctx, t.ID, fix, weaver); err != nil {
		return err
	}
	mark, err := s.tracker.mark(ctx)
	if err != nil {
		return err
	}
	if err := s.w.remove(t.ID); err != nil {
		return err
	}
	return errors.Join(waitFor(ctx, "the I2P tracker records Weaver's stopped", func() (bool, string, error) {
		events, _, err := s.tracker.events(ctx, mark)
		for _, ev := range events {
			if ev.Infohash == fix.V1Hash && ev.Event == "stopped" && ev.IP == weaver {
				return true, "", nil
			}
		}
		return false, "", err
	}), s.q.drop(ctx, fix.ClientHash()))
}

// checkI2PFromWeaver has Weaver make a torrent with the I2P tracker and seed
// it, and qBittorrent take it.
func checkI2PFromWeaver(ctx context.Context, s *i2pSwarm, e *evidence) error {
	fix, err := s.fixture(Spec{Name: "i2p-from-weaver", Format: V1, Piece: 64 << 10, Files: twoFiles(3<<20+29, 1<<20+7), Announce: s.announce})
	if err != nil {
		return err
	}
	if err := place(fix, filepath.Join(s.cfg.RunDir, dirWeaver)); err != nil {
		return err
	}
	mark, err := s.tracker.mark(ctx)
	if err != nil {
		return err
	}
	job, err := s.w.createTorrent(fix.Spec.Name, weaverSrc+"/"+fix.Spec.Name, "V1", []string{s.announce})
	if err != nil {
		return err
	}
	var made *uploadJob
	err = waitFor(ctx, "Weaver seeds the torrent it made", func() (bool, string, error) {
		j, err := s.w.uploadJob(job)
		if err != nil || j == nil {
			return false, "", err
		}
		if j.ErrorCode != nil {
			return false, "", settled(fmt.Errorf("the torrent job failed: %s", *j.ErrorCode))
		}
		made = j
		return j.Torrent != nil && j.Torrent.V1 != nil && j.Torrent.SeedID != nil, j.Status, nil
	})
	if err != nil {
		return err
	}
	hash := strings.ToLower(*made.Torrent.V1)
	raw, err := s.w.madeTorrent(job)
	if err != nil {
		return err
	}
	path := filepath.Join(fix.Dir, "made.torrent")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		return err
	}
	seeded := *fix
	seeded.V1Hash = hash
	weaver, err := s.startedOn(ctx, mark, "Weaver's started for the torrent it made", &seeded, func(ev trackerEvent) bool { return ev.Left == 0 })
	if err != nil {
		return err
	}
	mainMark, peerMark, err := s.q.logMark(ctx)
	if err != nil {
		return err
	}
	if err := s.q.addFile(ctx, path, false); err != nil {
		return err
	}
	if _, err := s.q.wait(ctx, hash, "holds the torrent Weaver made", complete); err != nil {
		return err
	}
	wasted, err := s.q.wasted(ctx, hash)
	if err != nil {
		return err
	}
	logPeers, err := s.q.logPeers(ctx, peerMark)
	if err != nil {
		return err
	}
	logLines, err := s.q.logMain(ctx, mainMark)
	if err != nil {
		return err
	}
	qbt, err := s.startedOn(ctx, mark, "qBittorrent's started", &seeded, func(ev trackerEvent) bool { return ev.IP != weaver })
	if err != nil {
		return err
	}
	events, _, err := s.tracker.events(ctx, mark)
	if err != nil {
		return err
	}
	e.json("announces.json", events)
	e.json("qbt-log.json", map[string]any{"main": logLines, "peers": logPeers, "wasted": wasted})
	e.json("destinations.json", map[string]string{"weaver": weaver, "qbittorrent": qbt})
	return errors.Join(
		Transfer(TransferEvidence{
			Want: fix.FileSHA256, Got: hashesIn(fix, s.q.dir), Wasted: wasted,
			LogPeers: logPeers, LogLines: logLines, WeaverIP: weaver, FromWeaver: true,
		}),
		I2PAnnounces(events, hash, []string{weaver, qbt}),
	)
}

// checkI2PRouterRestart restarts Weaver's router, which ends Weaver's
// session, then has Weaver take another torrent.
func checkI2PRouterRestart(ctx context.Context, s *i2pSwarm, e *evidence) error {
	if _, err := engineOut(ctx, "restart", s.router); err != nil {
		return err
	}
	if err := s.noteRouter(ctx); err != nil {
		return err
	}
	_, _, weaver, qbt, err := s.takeFromQbt(ctx, e, "i2p-after-restart")
	e.json("destinations.json", map[string]string{"weaver": weaver, "qbittorrent": qbt})
	return err
}

func checkI2PNetwork(ctx context.Context, s *i2pSwarm, e *evidence) error {
	events, err := s.events()
	if err != nil {
		return err
	}
	clear, _, err := s.clear.events(ctx, 0)
	if err != nil {
		return err
	}
	leaks, contacts := ClosedNetwork(events, s.weaverIPs, s.nets, s.known)
	inside := I2POnly(events, s.weaverIPs, s.nets, s.sam)
	e.json("contacts.json", contacts)
	e.json("leaks.json", append(leaks, inside...))
	e.json("clear-tracker.json", clear)
	var errs []error
	for _, leak := range append(leaks, inside...) {
		errs = append(errs, errors.New(leak))
	}
	for _, ev := range clear {
		if ev.IP == s.w.ip {
			errs = append(errs, fmt.Errorf("Weaver announced to the tracker off I2P (%s)", ev.Event))
		}
	}
	return errors.Join(errs...)
}

// I2POnly is the gate's leak verdict inside the swarm network: every flow
// Weaver opened there went to its router's SAM bridge, and at least one did.
func I2POnly(events []event, weaverIPs []string, swarm []*net.IPNet, sam []string) []string {
	router := map[string]bool{}
	for _, at := range sam {
		router[at] = true
	}
	own := map[string]bool{}
	for _, ip := range weaverIPs {
		own[ip] = true
	}
	bad := map[string]bool{}
	reached := false
	for _, ev := range events {
		dst := hostOf(ev.Dst)
		if !own[hostOf(ev.Src)] || own[dst] || !inNets(dst, swarm) {
			continue
		}
		switch {
		case ev.Kind == "flow" && ev.Proto == "tcp" && router[ev.Dst]:
			reached = true
		case ev.Kind == "flow" && portOf(ev.Dst) != "53", swarmKinds[ev.Kind] && !router[ev.Dst]:
			bad[fmt.Sprintf("Weaver reached %s %s past its I2P router (%s)", ev.Proto, ev.Dst, ev.Kind)] = true
		}
	}
	var out []string
	for what := range bad {
		out = append(out, what)
	}
	sort.Strings(out)
	if !reached {
		out = append(out, "the capture shows no connection from Weaver to its I2P router at "+strings.Join(sam, ", "))
	}
	return out
}

// I2PAnnounces holds when every announce for hash came from one of the
// clients' destinations and named, where it named one, the destination it
// came from.
func I2PAnnounces(events []trackerEvent, hash string, clients []string) error {
	known := map[string]bool{}
	for _, c := range clients {
		known[c] = true
	}
	var errs []error
	for _, ev := range events {
		if ev.Infohash != hash {
			continue
		}
		if !known[ev.IP] {
			errs = append(errs, fmt.Errorf("an announce came from %s, neither client's address", ev.IP))
		}
		if ev.Named != "" && ev.Named != ev.IP {
			errs = append(errs, fmt.Errorf("%s announced the address %s", ev.IP, ev.Named))
		}
	}
	return errors.Join(errs...)
}
