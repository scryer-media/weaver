// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/trackerrig"
)

// Run directory layout, as docker-compose.swarm.yml mounts it.
const (
	dirCapture  = "capture" // swarm-capture, swarm-qbt-b-capture and swarm-transmission-capture write here
	dirQbtA     = "qbt-a"   // /qbittorrent-downloads of each qBittorrent
	dirQbtB     = "qbt-b"
	dirQbtC     = "qbt-c"
	dirRqbit    = "rqbit"               // /payload of rqbit
	dirTr       = "transmission"        // /downloads of Transmission
	dirTrCfg    = "transmission-config" // its /config, settings.json
	dirWebSeed  = "webseed"             // the web seed's document root
	dirWeaver   = "weaver-src"          // weaverSrc in Weaver's container
	dirFixtures = "fixtures"
)

// weaverSrc is where Weaver's container sees dirWeaver: inside its
// completed-downloads folder, since a torrent job's source must lie strictly
// inside a folder the caller may place downloads in (TorrentJobInput).
const weaverSrc = "/data/complete/swarm-src"

// Prepare makes the run directory the compose file mounts, every
// Transmission's settings.json and dht.bootstrap included. The flow calls it
// before the stack starts.
func Prepare(runDir string) error {
	for _, d := range []string{dirCapture, dirQbtA, dirQbtB, dirQbtC, dirRqbit, dirTr, dirWebSeed, dirWeaver, dirFixtures} {
		if err := os.MkdirAll(filepath.Join(runDir, d), 0o777); err != nil {
			return err
		}
		// The clients run as their own users; the directories are theirs to
		// write.
		_ = os.Chmod(filepath.Join(runDir, d), 0o777)
	}
	return writeTransmissionConfigs(runDir)
}

// swarm is one run: every client, its address on the swarm network, and the
// captures.
type swarm struct {
	cfg        Config
	w          *weaver
	qa, qb, qc *qbt
	rq         *rqbit
	tm         *transmission
	tr         *tracker
	// dhtNodeIPs is each DHT-only node's address on the swarm network, by
	// service.
	dhtNodeIPs map[string]string
	weaverIPs  []string
	nets       []*net.IPNet
	webSeedIP  string
	// trackerIP is the tracker container's address on the swarm network:
	// the gate's KRPC probes leave from it.
	trackerIP string
	known     map[string]string
	ruleIDs   map[string]int
	seq       int
	// counterLegs are checks 1 and 2's downloads by Weaver, for the
	// announce-counters check.
	counterLegs []CounterLeg
}

func (s *swarm) capturePath() string { return filepath.Join(s.cfg.RunDir, dirCapture, "weaver.jsonl") }
func (s *swarm) qbCapturePath() string {
	return filepath.Join(s.cfg.RunDir, dirCapture, "qbt-b.jsonl")
}

// trCapturePath is the capture in the peer Transmission's namespace.
func (s *swarm) trCapturePath() string {
	return filepath.Join(s.cfg.RunDir, dirCapture, "transmission.jsonl")
}

// captures is every capture the gate writes: Weaver's, qbt-b's and the peer
// Transmission's.
func (s *swarm) captures() []string {
	return []string{s.capturePath(), s.qbCapturePath(), s.trCapturePath()}
}

// captureMarks counts the events each capture holds now, in captures order.
func (s *swarm) captureMarks() ([]int, error) {
	var marks []int
	for _, path := range s.captures() {
		events, err := readEvents(path)
		if err != nil {
			return nil, err
		}
		marks = append(marks, len(events))
	}
	return marks, nil
}

// announcedSince reports whether any capture, after its mark, shows src
// sending announce_peer for hash. A client announces to every node of its
// closest set at once, so one capture seeing it is enough.
func (s *swarm) announcedSince(marks []int, src, hash string) (bool, error) {
	for i, path := range s.captures() {
		events, err := readEvents(path)
		if err != nil {
			return false, err
		}
		if AnnouncedOnDHT(eventsSince(events, marks[i]), src, hash) {
			return true, nil
		}
	}
	return false, nil
}

// events reads Weaver's capture as it stands.
func (s *swarm) events() ([]event, error) { return readEvents(s.capturePath()) }

// eventMark counts the events Weaver's capture holds now, for eventsSince.
func (s *swarm) eventMark() (int, error) {
	events, err := s.events()
	return len(events), err
}

// since is what Weaver's capture recorded after mark (from eventMark): a
// leg's verdict reads only what the leg caused.
func (s *swarm) since(mark int) ([]event, error) {
	events, err := s.events()
	return eventsSince(events, mark), err
}

func setup(ctx context.Context, cfg Config) (*swarm, error) {
	s := &swarm{cfg: cfg, known: map[string]string{}, ruleIDs: map[string]int{}, dhtNodeIPs: map[string]string{}}
	ip := func(service string) (string, string, error) {
		id, err := cfg.Host.ContainerID(service)
		if err != nil {
			return "", "", err
		}
		nets, err := networks(ctx, id)
		if err != nil {
			return "", "", err
		}
		_, addr, ok := swarmNetwork(nets)
		if !ok {
			return "", "", fmt.Errorf("%s is not on the swarm network (%v)", service, nets)
		}
		return id, addr, nil
	}
	wid, wip, err := ip(svcWeaver)
	if err != nil {
		return nil, err
	}
	wnets, err := networks(ctx, wid)
	if err != nil {
		return nil, err
	}
	name, _, _ := swarmNetwork(wnets)
	if s.nets, err = subnets(ctx, name); err != nil {
		return nil, err
	}
	// The web seed's network is part of the closed network too.
	webName, _, ok := webNetwork(wnets)
	if !ok {
		return nil, fmt.Errorf("Weaver is not on the web-seed network (%v)", wnets)
	}
	webNets, err := subnets(ctx, webName)
	if err != nil {
		return nil, err
	}
	s.nets = append(s.nets, webNets...)
	for _, addr := range wnets {
		s.weaverIPs = append(s.weaverIPs, addr)
	}
	s.w = &weaver{api: cfg.Weaver, ip: wip, ctr: wid}
	for _, svc := range []string{"nntp", "nntp2"} {
		if id, err := cfg.Host.ContainerID(svc); err == nil {
			if nets, err := networks(ctx, id); err == nil {
				for _, a := range nets {
					s.known[a] = svc
				}
			}
		}
	}
	s.known["127.0.0.11"] = "the engine's DNS resolver"
	hostURL := func(port string) (string, error) {
		p, err := cfg.Host.HostPort(svcAPI, port)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("http://127.0.0.1:%d", p), nil
	}
	mk := func(name, service, api, dir string) (*qbt, error) {
		_, addr, err := ip(service)
		if err != nil {
			return nil, err
		}
		base, err := hostURL(api)
		if err != nil {
			return nil, err
		}
		q := &qbt{name: name, service: service, api: trackerrig.NewQBit(base), ip: addr, dir: filepath.Join(cfg.RunDir, dir)}
		return q, q.api.Login(ctx)
	}
	if s.qa, err = mk("qbt-a", svcQbtA, apiQbtA, dirQbtA); err != nil {
		return nil, err
	}
	if s.qb, err = mk("qbt-b", svcQbtB, apiQbtB, dirQbtB); err != nil {
		return nil, err
	}
	if s.qc, err = mk("qbt-c", svcQbtC, apiQbtC, dirQbtC); err != nil {
		return nil, err
	}
	_, rip, err := ip(svcRqbit)
	if err != nil {
		return nil, err
	}
	rbase, err := hostURL(apiRqbit)
	if err != nil {
		return nil, err
	}
	s.rq = &rqbit{base: rbase, ip: rip, dir: filepath.Join(cfg.RunDir, dirRqbit), http: &http.Client{}}
	_, tip, err := ip(svcTransmission)
	if err != nil {
		return nil, err
	}
	tmbase, err := hostURL(apiTransmission)
	if err != nil {
		return nil, err
	}
	s.tm = &transmission{base: tmbase, ip: tip, dir: filepath.Join(cfg.RunDir, dirTr), http: &http.Client{}}
	for i := 1; i <= dhtNodes; i++ {
		_, addr, err := ip(dhtNodeService(i))
		if err != nil {
			return nil, err
		}
		s.dhtNodeIPs[dhtNodeService(i)] = addr
	}
	if err := s.tm.ready(ctx); err != nil {
		return nil, err
	}
	tbase, err := hostURL(apiTracker)
	if err != nil {
		return nil, err
	}
	s.tr = &tracker{base: tbase, http: &http.Client{}}
	wsid, _, err := ip(svcWebSeed)
	if err != nil {
		return nil, err
	}
	wsnets, err := networks(ctx, wsid)
	if err != nil {
		return nil, err
	}
	if _, s.webSeedIP, ok = webNetwork(wsnets); !ok {
		return nil, fmt.Errorf("%s is not on the web-seed network (%v)", svcWebSeed, wsnets)
	}
	if _, s.trackerIP, err = ip(svcTracker); err != nil {
		return nil, err
	}
	return s, nil
}

// configure sets every client's discovery to the swarm: Weaver's DHT
// bootstraps from the two qBittorrent DHT nodes and two DHT-only nodes, and
// theirs from Weaver, each other and the same two DHT-only nodes (the
// Transmissions' dht.bootstrap files are written by Prepare). Weaver keeps
// its default encryption (PREFER).
func (s *swarm) configure(ctx context.Context) error {
	var saved struct {
		UpdateSettings struct {
			Torrent struct {
				BasePort       int  `json:"basePort"`
				BasePortPinned bool `json:"basePortPinned"`
			} `json:"torrent"`
		} `json:"updateSettings"`
	}
	if err := s.w.gql(opSettings, map[string]any{"input": map[string]any{"torrent": weaverSettings()}}, &saved); err != nil {
		return fmt.Errorf("Weaver torrent settings: %w", err)
	}
	t := saved.UpdateSettings.Torrent
	if err := WeaverListensOn(t.BasePort, t.BasePortPinned, weaverPeer); err != nil {
		return err
	}
	for _, rule := range []map[string]any{noPEXRule(), noDHTRule()} {
		var out struct {
			Rules []struct {
				ID   int    `json:"id"`
				Name string `json:"name"`
			} `json:"saveTrackerRule"`
		}
		if err := s.w.gql(opRule, map[string]any{"input": rule}, &out); err != nil {
			return fmt.Errorf("tracker rule %s: %w", rule["name"], err)
		}
		for _, r := range out.Rules {
			s.ruleIDs[r.Name] = r.ID
		}
	}
	extra := extraBootstrapNodes()
	nodes := map[*qbt]string{
		s.qa: fmt.Sprintf("%s:%d,%s:%d,%s", svcWeaver, weaverPeer, svcQbtB, peerPort, extra),
		s.qb: fmt.Sprintf("%s:%d,%s:%d,%s", svcWeaver, weaverPeer, svcQbtA, peerPort, extra),
	}
	for q, n := range nodes {
		if err := q.api.SetPreferences(ctx, map[string]any{"dht_bootstrap_nodes": n}); err != nil {
			return fmt.Errorf("%s DHT bootstrap nodes: %w", q.name, err)
		}
	}
	return nil
}

// weaverSettings is the gate's torrent settings: torrents on; DHT and PEX on
// (their checks); LSD, UPnP and uTP off, so every peer connection is a TCP
// stream the capture reads and no multicast leaves; the SSL listener on; DHT
// bootstrap from the swarm only.
func weaverSettings() map[string]any {
	return map[string]any{
		"enabled": true, "dht": true, "pex": true, "lsd": false, "upnp": false, "peerUtp": false, "peerTcp": true,
		"dhtBootstrapNodes": fmt.Sprintf("%s:%d,%s:%d,%s", svcQbtA, peerPort, svcQbtB, peerPort, extraBootstrapNodes()),
		"sslEnabled":        true, "sslPort": weaverSSL,
	}
}

// extraBootstrapNodes is the two DHT-only nodes Weaver and the qBittorrents
// bootstrap from besides each other, as "host:port,host:port".
func extraBootstrapNodes() string {
	return fmt.Sprintf("%s:%d,%s:%d", dhtNodeService(1), transmissionPort, dhtNodeService(2), transmissionPort)
}

// noPEXRule turns off Weaver's PEX, DHT and LSD for torrents on
// tracker-nopex: Weaver learns only the peers its tracker names, and no peer
// learns Weaver but from the tracker or from a third peer's PEX.
func noPEXRule() map[string]any {
	return map[string]any{"name": "swarm-nopex", "hostPatterns": []string{trackerNoPEXHost}, "pex": false, "dht": false, "lsd": false}
}

// noDHTRule turns off Weaver's DHT and LSD for torrents on tracker-nodht:
// Weaver learns peers from its tracker and from PEX only.
func noDHTRule() map[string]any {
	return map[string]any{"name": "swarm-nodht", "hostPatterns": []string{trackerNoDHTHost}, "dht": false, "lsd": false}
}

// sslRule hands Weaver its peer certificate for torrents on tracker-ssl.
func sslRule(cert, key string) map[string]any {
	return map[string]any{"name": "swarm-ssl", "hostPatterns": []string{trackerSSLHost},
		"ssl": map[string]any{"certificatePem": cert, "privateKeyPem": key}}
}

// fixture builds a torrent under the run's fixtures.
func (s *swarm) fixture(spec Spec) (*Fixture, error) {
	s.seq++
	if spec.Seed == "" {
		spec.Seed = "swarm-" + spec.Name
	}
	return Build(filepath.Join(s.cfg.RunDir, dirFixtures, fmt.Sprintf("%02d-%s", s.seq, spec.Name)), spec)
}

// place copies a fixture's payload into a client's directory, where a client
// that adds it finds it whole. The clients run as users of their own (rqbit
// as root, Transmission as nobody, qBittorrent and Weaver as theirs), and
// rqbit opens a file it seeds read-write (storage/filesystem/fs.rs), so
// every folder and file is opened to all, whatever the umask: a client may
// open, check and later delete what it was handed.
func place(fix *Fixture, dir string) error {
	src, dst := filepath.Join(fix.Dir, fix.Spec.Name), filepath.Join(dir, fix.Spec.Name)
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return mkdirOpen(target)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := mkdirOpen(filepath.Dir(target)); err != nil {
			return err
		}
		return writeOpen(target, raw)
	})
}

// mkdirOpen makes dir and every folder it adds, mode 0777.
func mkdirOpen(dir string) error {
	if _, err := os.Stat(dir); err == nil {
		return nil
	}
	if err := mkdirOpen(filepath.Dir(dir)); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0o777); err != nil && !os.IsExist(err) {
		return err
	}
	return os.Chmod(dir, 0o777)
}

// writeOpen writes a file, mode 0666.
func writeOpen(path string, raw []byte) error {
	if err := os.WriteFile(path, raw, 0o666); err != nil {
		return err
	}
	return os.Chmod(path, 0o666)
}

// hashesIn hashes a fixture's files as a client saved them under dir.
func hashesIn(fix *Fixture, dir string) map[string]string {
	got := map[string]string{}
	for _, f := range fix.Spec.Files {
		path := filepath.Join(dir, fix.Spec.Name)
		if len(fix.Spec.Files) > 1 {
			path = filepath.Join(path, filepath.FromSlash(f.Path))
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			got[f.Path] = "unreadable: " + err.Error()
			continue
		}
		sum := sha256.Sum256(raw)
		got[f.Path] = hex.EncodeToString(sum[:])
	}
	return got
}

// weaverPath is where Weaver saved one of a fixture's files: the listing of
// its storage directory is matched on the file's path inside the torrent.
func (s *swarm) weaverFiles(ctx context.Context, t *wTorrent, fix *Fixture) (map[string]string, error) {
	if t == nil || t.StorageDir == nil {
		return nil, errors.New("Weaver reports no storage directory")
	}
	dir := *t.StorageDir
	out, err := execIn(ctx, s.w.ctr, nil, "find", dir, "-type", "f")
	if err != nil {
		return nil, err
	}
	listing := strings.Fields(string(out))
	got := map[string]string{}
	for _, f := range fix.Spec.Files {
		want := "/" + fix.Spec.Name
		if len(fix.Spec.Files) > 1 {
			want += "/" + f.Path
		}
		for _, p := range listing {
			if strings.HasSuffix(p, want) {
				raw, err := execIn(ctx, s.w.ctr, nil, "cat", p)
				if err != nil {
					return nil, err
				}
				sum := sha256.Sum256(raw)
				got[f.Path] = hex.EncodeToString(sum[:])
			}
		}
	}
	return got, nil
}

// weaverFilePath is the path in Weaver's container of one fixture file.
func (s *swarm) weaverFilePath(ctx context.Context, t *wTorrent, fix *Fixture, i int) (string, error) {
	out, err := execIn(ctx, s.w.ctr, nil, "find", *t.StorageDir, "-type", "f")
	if err != nil {
		return "", err
	}
	want := "/" + fix.Spec.Name
	if len(fix.Spec.Files) > 1 {
		want += "/" + fix.Spec.Files[i].Path
	}
	for _, p := range strings.Fields(string(out)) {
		if strings.HasSuffix(p, want) {
			return p, nil
		}
	}
	return "", fmt.Errorf("%s not under %s", want, *t.StorageDir)
}

// weaverHolds adds the fixture to Weaver and waits for it whole, from
// whoever holds it.
func (s *swarm) weaverHolds(ctx context.Context, path string, fix *Fixture) (*wTorrent, error) {
	t, err := s.w.submitFile(path)
	if err != nil {
		return nil, err
	}
	return s.w.wait(ctx, t.ID, "holds "+fix.Spec.Name, (*wTorrent).complete)
}

// qbtSeeds places the payload with q and adds the torrent complete.
func (s *swarm) qbtSeeds(ctx context.Context, q *qbt, fix *Fixture, torrentPath string) error {
	if err := place(fix, q.dir); err != nil {
		return err
	}
	if err := q.addFile(ctx, torrentPath, true); err != nil {
		return err
	}
	_, err := q.wait(ctx, fix.ClientHash(), "seeds "+fix.Spec.Name, complete)
	return err
}

// trackerKnows waits until the tracker has recorded, after mark, the
// `started` with which who (at ip) announced fix. A client added only after
// it finds who in its first announce's answer; added before it, it finds no
// one and waits out its announce interval (300 s at least for Weaver).
func (s *swarm) trackerKnows(ctx context.Context, mark int64, who, ip string, fix *Fixture) error {
	return waitFor(ctx, "the tracker records "+who+"'s started for "+fix.Spec.Name, func() (bool, string, error) {
		events, _, err := s.tr.events(ctx, mark)
		if err != nil {
			return false, "", err
		}
		return StartedFrom(events, fix.AnnounceHashes(), ip), "", nil
	})
}

// variant writes a copy of the torrent with only the announce given (none
// when empty) beside the fixture.
func variant(fix *Fixture, label, announce string) (string, error) {
	path := filepath.Join(fix.Dir, fix.Spec.Name+"."+label+".torrent")
	return path, fix.WriteVariant(path, announce)
}

func peerAddr(ip string, port int) string { return net.JoinHostPort(ip, fmt.Sprint(port)) }

// qbtFromWeaver is the bytes q's peer view shows it took from Weaver.
func (s *swarm) qbtFromWeaver(ctx context.Context, q *qbt, hash string) (int64, *qbtPeer, error) {
	peers, err := q.peers(ctx, hash)
	if err != nil {
		return 0, nil, err
	}
	for _, p := range peers {
		if p.IP == s.w.ip {
			p := p
			return p.Downloaded, &p, nil
		}
	}
	return 0, nil, nil
}

func readAll(resp *http.Response) []byte {
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return raw
}

// b64File is a file's bytes in base64, for submitTorrent's metainfoBase64.
func b64File(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(raw)
}

func since(t time.Time) int64 { return time.Since(t).Milliseconds() }
