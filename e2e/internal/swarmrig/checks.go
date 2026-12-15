// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/trackerrig"
)

// check is one stage of the gate. known, when set, names the Weaver source
// that keeps the check from passing today; the check still runs whole and
// its failure still fails the gate. Every wait in such a check also ends on
// something observable that says Weaver will not get there (web-seed and
// magnet-incoming: Weaver's second announce of the torrent), so it never
// stalls the run.
type check struct {
	name  string
	known string
	run   func(ctx context.Context, s *swarm, e *evidence) error
}

func checks() []check {
	return []check{
		{name: "qbittorrent-transfer", run: checkQbtTransfer},
		{name: "other-clients", run: checkOtherClients},
		{name: "reciprocity", run: checkReciprocity},
		{name: "pex", run: checkPEX},
		{name: "dht", run: checkDHT},
		{name: "magnet", run: checkMagnet},
		{name: "magnet-incoming", run: checkMagnetIncoming,
			// libtorrent takes an incoming connection for a magnet still
			// fetching its metadata (the torrent is in the session from the
			// add); Weaver's is not.
			known: "engines/weaver-torrent/src/session/add.rs:526,703 (a magnet enters the session's torrent table only after resolve_magnet has its metadata) and session/listeners.rs:152-158 (an incoming handshake for a hash not in that table is answered UnknownTorrent), so the seeder's dial is refused and Weaver finds it only at its next announce"},
		{name: "encryption", run: checkEncryption},
		{name: "web-seed", run: checkWebSeed,
			// A web seed the torrent names is refused at a private address
			// by design (SECURITY.md); an operator-named one may be asked
			// anywhere, but Weaver's API offers no way to name one.
			known: "engines/weaver-torrent/src/core/net.rs:276-289 (NamedBy::Torrent.may_ask answers is_public; web seeds stay under it even with WEAVER_E2E_LOCAL_TRACKERS) and torrent_state/live/web_seed.rs:1010-1036 (a seed whose host has no public address is disabled). No API adds an operator-named seed: GraphQL has no web-seed mutation, the qBittorrent facade answers addWebSeeds as unavailable (server/app/weaver/src/http/torrent_facade.rs:1350), and the one caller of add_web_seeds, a tracker copy's duplicate add (server/crates/weaver-server-torrent-create/src/service.rs:826-836), hands the session the seeds re-read from the stored metainfo (server/crates/weaver-server-torrents/src/torrents/service/trackers.rs:264-266, session_web_seeds), which WebSeed::new names Torrent (engines/weaver-torrent/src/core/torrent_metainfo.rs:199-209)"},
		{name: "fair-serving", run: checkFairServing},
		{name: "leaving", run: checkLeaving},
		{name: "verified-only", run: checkVerifiedOnly},
		{name: "created-torrents", run: checkCreated},
		{name: "ssl", run: checkSSL},
		{name: "announce-counters", run: checkAnnounceCounters},
	}
}

// Result is one check's outcome, as summary.json records it.
type Result struct {
	Check string `json:"check"`
	Pass  bool   `json:"pass"`
	Error string `json:"error,omitempty"`
	Known string `json:"known,omitempty"`
	Took  string `json:"took"`
}

// Run runs the gate against a started stack: every check in order, then the
// closed-network verdict over Weaver's whole capture. Evidence goes under
// Out/swarm/<check>/, and the outcome to Out/swarm/summary.json.
func Run(ctx context.Context, cfg Config) error {
	s, err := setup(ctx, cfg)
	if err != nil {
		return fmt.Errorf("swarm setup: %w", err)
	}
	if err := s.configure(ctx); err != nil {
		return fmt.Errorf("swarm configure: %w", err)
	}
	only := map[string]bool{}
	for _, n := range cfg.Only {
		only[n] = true
	}
	var results []Result
	var failed []string
	record := func(name, known string, start time.Time, err error) {
		r := Result{Check: name, Pass: err == nil, Known: known, Took: time.Since(start).Round(time.Second).String()}
		if err != nil {
			r.Error = err.Error()
			failed = append(failed, name)
			logf("%s FAILED: %v", name, err)
		} else {
			logf("%s passed", name)
		}
		results = append(results, r)
	}
	for _, c := range checks() {
		if len(only) > 0 && !only[c.name] {
			continue
		}
		e, err := newEvidence(cfg.Out, c.name)
		if err != nil {
			return err
		}
		start := time.Now()
		logf("%s ...", c.name)
		err = c.run(ctx, s, e)
		if err != nil && c.known != "" {
			err = fmt.Errorf("%w [cannot pass today: %s]", err, c.known)
		}
		record(c.name, c.known, start, err)
		if ctx.Err() != nil {
			break
		}
	}
	start := time.Now()
	e, err := newEvidence(cfg.Out, "network")
	if err != nil {
		return err
	}
	record("network", "", start, checkNetwork(s, e))
	summary, _ := newEvidence(cfg.Out, "")
	summary.json("summary.json", results)
	if len(failed) > 0 {
		return fmt.Errorf("swarm checks failed: %s", strings.Join(failed, ", "))
	}
	return nil
}

// ---- shared steps ----

func twoFiles(a, b int64) []FileSpec {
	return []FileSpec{{Path: "a.bin", Size: a}, {Path: "b.bin", Size: b}}
}

// clear takes a torrent off every qBittorrent and Weaver, at the end of a
// check: each check works with torrents of its own, and a later check's
// "Weaver alone" holds only when no client still serves an earlier one.
func (s *swarm) clear(ctx context.Context, e *evidence, hash string, weaverIDs ...int) {
	var notes []string
	for _, q := range []*qbt{s.qa, s.qb, s.qc} {
		if t, err := q.torrent(ctx, hash); err == nil && t != nil {
			if err := q.drop(ctx, hash); err != nil {
				notes = append(notes, q.name+": "+err.Error())
			}
		}
	}
	for _, id := range weaverIDs {
		if id != 0 {
			if err := s.w.remove(id); err != nil {
				notes = append(notes, fmt.Sprintf("weaver %d: %v", id, err))
			}
		}
	}
	if len(notes) > 0 {
		e.json("cleanup-"+hash+".json", notes)
	}
}

// qbtLogs reads what q logged since a mark.
func (s *swarm) qbtLogs(ctx context.Context, q *qbt, main, peers int64) ([]qbtLogPeer, []qbtLogLine, error) {
	lp, err := q.logPeers(ctx, peers)
	if err != nil {
		return nil, nil, err
	}
	lm, err := q.logMain(ctx, main)
	return lp, lm, err
}

// toWeaver has seeder seed fix (its own .torrent) and Weaver take it; the
// verdict reads Weaver's files and the seeder's ban, block and main logs.
func (s *swarm) toWeaver(ctx context.Context, e *evidence, label string, fix *Fixture, seeder *qbt) (*wTorrent, error) {
	defer startLeg(label + ": " + seeder.name + " seeds " + fix.Spec.Name + ", Weaver takes it")()
	main, peers, err := seeder.logMark(ctx)
	if err != nil {
		return nil, err
	}
	mark, err := s.tr.mark(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.qbtSeeds(ctx, seeder, fix, fix.TorrentPath); err != nil {
		return nil, err
	}
	if err := s.trackerKnows(ctx, mark, seeder.name, seeder.ip, fix); err != nil {
		return nil, err
	}
	t, err := s.weaverHolds(ctx, fix.TorrentPath, fix)
	if err != nil {
		return t, err
	}
	got, err := s.weaverFiles(ctx, t, fix)
	if err != nil {
		return t, err
	}
	in := TransferEvidence{Want: fix.FileSHA256, Got: got, WeaverIP: s.w.ip}
	if in.LogPeers, in.LogLines, err = s.qbtLogs(ctx, seeder, main, peers); err != nil {
		return t, err
	}
	e.json(label+".json", in)
	return t, Transfer(in)
}

// fromWeaver has leecher take fix from Weaver alone (the seeder has let go)
// and judges it from the leecher's files, wasted bytes and logs.
func (s *swarm) fromWeaver(ctx context.Context, e *evidence, label string, fix *Fixture, leecher *qbt) error {
	defer startLeg(label + ": " + leecher.name + " takes " + fix.Spec.Name + " from Weaver")()
	hash := fix.ClientHash()
	main, peers, err := leecher.logMark(ctx)
	if err != nil {
		return err
	}
	if err := leecher.addFile(ctx, fix.TorrentPath, false); err != nil {
		return err
	}
	if _, err := leecher.wait(ctx, hash, "takes "+fix.Spec.Name+" from Weaver", complete); err != nil {
		return err
	}
	in := TransferEvidence{Want: fix.FileSHA256, Got: hashesIn(fix, leecher.dir), WeaverIP: s.w.ip, FromWeaver: true}
	if in.Wasted, err = leecher.wasted(ctx, hash); err != nil {
		return err
	}
	if in.LogPeers, in.LogLines, err = s.qbtLogs(ctx, leecher, main, peers); err != nil {
		return err
	}
	e.json(label+".json", in)
	return Transfer(in)
}

// ---- 1. qBittorrent, v1, v2 and hybrid, both directions ----

func checkQbtTransfer(ctx context.Context, s *swarm, e *evidence) error {
	var errs []error
	for _, f := range []Format{V1, V2, Hybrid} {
		fix, err := s.fixture(Spec{Name: "qbt-" + string(f), Format: f, Piece: 64 << 10, Files: twoFiles(3<<20+12345, 5<<20), Announce: announceURL(trackerHost)})
		if err != nil {
			return err
		}
		hash := fix.ClientHash()
		t, err := s.toWeaver(ctx, e, string(f)+"-qbt-a-to-weaver", fix, s.qa)
		id := 0
		if t != nil {
			id = t.ID
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s qbt-a to Weaver: %w", f, err))
			s.clear(ctx, e, hash, id)
			continue
		}
		if err := s.qa.drop(ctx, hash); err != nil {
			return err
		}
		leg := counterLeg(string(f)+" qbt-a to Weaver to qbt-b", fix)
		leg.Leecher = s.qb.ip
		if err := s.fromWeaver(ctx, e, string(f)+"-weaver-to-qbt-b", fix, s.qb); err != nil {
			errs = append(errs, fmt.Errorf("%s Weaver to qbt-b: %w", f, err))
		} else {
			leg.LeecherRequired, leg.Served = true, s.qb.ip
		}
		s.clear(ctx, e, hash, id)
		s.counterLegs = append(s.counterLegs, leg)
	}
	return errors.Join(errs...)
}

// ---- 2. Transmission and rqbit ----

func checkOtherClients(ctx context.Context, s *swarm, e *evidence) error {
	var errs []error
	if err := s.rqbitBoth(ctx, e); err != nil {
		errs = append(errs, fmt.Errorf("rqbit: %w", err))
	}
	for _, f := range []Format{V1, Hybrid} {
		if err := s.trBoth(ctx, e, f); err != nil {
			errs = append(errs, fmt.Errorf("Transmission %s: %w", f, err))
		}
	}
	return errors.Join(errs...)
}

// rqbitBoth: rqbit seeds and Weaver takes it beside a qBittorrent leecher;
// then Weaver, having taken a second torrent from qBittorrent, is the only
// holder rqbit is told of. rqbit has no BEP 52 support (librqbit_core reads
// the v1 info dictionary only), so v1 alone.
func (s *swarm) rqbitBoth(ctx context.Context, e *evidence) error {
	return errors.Join(s.rqbitSeeds(ctx, e), s.rqbitTakes(ctx, e))
}

// rqbitSeeds: rqbit seeds, Weaver takes it beside qbt-c.
func (s *swarm) rqbitSeeds(ctx context.Context, e *evidence) error {
	defer startLeg("other-clients: rqbit seeds, Weaver takes it beside qbt-c")()
	fix, err := s.fixture(Spec{Name: "rqbit-seeds", Format: V1, Piece: 64 << 10, Files: twoFiles(2<<20, 3<<20), Announce: announceURL(trackerHost)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	if err := place(fix, s.rq.dir); err != nil {
		return err
	}
	mark, err := s.tr.mark(ctx)
	if err != nil {
		return err
	}
	if err := s.rq.add(ctx, fix, "/payload", nil); err != nil {
		return err
	}
	defer func() { _ = s.rq.forget(ctx, hash) }()
	if err := s.rq.wait(ctx, hash, "seeds "+fix.Spec.Name); err != nil {
		return err
	}
	if err := s.trackerKnows(ctx, mark, "rqbit", s.rq.ip, fix); err != nil {
		return err
	}
	if err := s.qc.addFile(ctx, fix.TorrentPath, false); err != nil {
		return err
	}
	t, err := s.weaverHolds(ctx, fix.TorrentPath, fix)
	id := 0
	if t != nil {
		id = t.ID
	}
	defer s.clear(ctx, e, hash, id)
	if err != nil {
		return fmt.Errorf("rqbit to Weaver: %w", err)
	}
	got, err := s.weaverFiles(ctx, t, fix)
	if err != nil {
		return err
	}
	st, _ := s.rq.stats(ctx, hash)
	in := TransferEvidence{Want: fix.FileSHA256, Got: got}
	e.json("rqbit-to-weaver.json", map[string]any{"transfer": in, "rqbit": st})
	leg := counterLeg("rqbit to Weaver beside qbt-c", fix)
	leg.Leecher = s.qc.ip
	s.counterLegs = append(s.counterLegs, leg)
	if err := Transfer(in); err != nil {
		return fmt.Errorf("rqbit to Weaver: %w", err)
	}
	if st == nil || st.UploadedBytes == 0 {
		return errors.New("rqbit to Weaver: rqbit reports no byte uploaded")
	}
	return nil
}

// rqbitTakes: Weaver takes a torrent from qbt-a, qbt-a lets go, and rqbit,
// told of Weaver alone, takes it beside qbt-c.
func (s *swarm) rqbitTakes(ctx context.Context, e *evidence) error {
	defer startLeg("other-clients: Weaver to rqbit beside qbt-c")()
	back, err := s.fixture(Spec{Name: "rqbit-takes", Format: V1, Piece: 64 << 10, Files: twoFiles(2<<20, 3<<20), Announce: announceURL(trackerHost)})
	if err != nil {
		return err
	}
	bhash := back.V1Hash
	t2, err := s.toWeaver(ctx, e, "qbt-a-to-weaver", back, s.qa)
	id2 := 0
	if t2 != nil {
		id2 = t2.ID
	}
	defer s.clear(ctx, e, bhash, id2)
	if err != nil {
		return err
	}
	// Weaver serves rqbit and qbt-c at once, and they may trade with each
	// other, so no one client's download is what Weaver uploaded.
	bleg := counterLeg("qbt-a to Weaver to rqbit and qbt-c", back)
	bleg.Leecher = s.qc.ip
	defer func() { s.counterLegs = append(s.counterLegs, bleg) }()
	if err := s.qa.drop(ctx, bhash); err != nil {
		return err
	}
	// A qBittorrent leecher is in the swarm beside rqbit.
	if err := s.qc.addFile(ctx, back.TorrentPath, false); err != nil {
		return err
	}
	if err := s.rq.add(ctx, back, "/payload/from-weaver", []string{peerAddr(s.w.ip, weaverPeer)}); err != nil {
		return err
	}
	defer func() { _ = s.rq.forget(ctx, bhash) }()
	if err := s.rq.wait(ctx, bhash, "takes "+back.Spec.Name+" from Weaver"); err != nil {
		return err
	}
	in := TransferEvidence{Want: back.FileSHA256, Got: hashesIn(back, filepath.Join(s.rq.dir, "from-weaver"))}
	e.json("weaver-to-rqbit.json", in)
	if err := Transfer(in); err != nil {
		return fmt.Errorf("Weaver to rqbit: %w", err)
	}
	return nil
}

// trBoth: Transmission seeds and Weaver takes it from Transmission alone;
// then Transmission takes a second torrent that only Weaver holds. Its
// metainfo parser keeps the v1 info only (libtransmission/torrent-metainfo.cc
// ignores "file tree" and "piece layers" and refuses a torrent with no
// "pieces"), so a v2-only torrent does not load and a hybrid loads as v1:
// v1 and hybrid. It reads BEP 47 pad files as ordinary files, so a hybrid it
// seeds needs them on disk.
func (s *swarm) trBoth(ctx context.Context, e *evidence, f Format) error {
	return errors.Join(s.trSeeds(ctx, e, f), s.trTakes(ctx, e, f))
}

// trSeeds: Transmission seeds, Weaver takes it from Transmission alone.
func (s *swarm) trSeeds(ctx context.Context, e *evidence, f Format) error {
	defer startLeg("other-clients: Transmission seeds " + string(f) + ", Weaver takes it")()
	fix, err := s.fixture(Spec{Name: "tr-seeds-" + string(f), Format: f, Piece: 64 << 10, Files: twoFiles(2<<20+777, 3<<20), Announce: announceURL(trackerHost)})
	if err != nil {
		return err
	}
	if err := place(fix, s.tm.dir); err != nil {
		return err
	}
	if err := placePads(fix, s.tm.dir); err != nil {
		return err
	}
	mark, err := s.tr.mark(ctx)
	if err != nil {
		return err
	}
	hash, err := s.tm.add(ctx, fix.TorrentPath, transmissionDownloads)
	if err != nil {
		return err
	}
	defer func() { _ = s.tm.remove(ctx, hash) }()
	if _, err := s.tm.wait(ctx, hash, "seeds "+fix.Spec.Name); err != nil {
		return err
	}
	if err := s.trackerKnows(ctx, mark, "Transmission", s.tm.ip, fix); err != nil {
		return err
	}
	t, err := s.weaverHolds(ctx, fix.TorrentPath, fix)
	id := 0
	if t != nil {
		id = t.ID
	}
	defer s.clear(ctx, e, fix.ClientHash(), id)
	if err != nil {
		return fmt.Errorf("Transmission to Weaver: %w", err)
	}
	got, err := s.weaverFiles(ctx, t, fix)
	if err != nil {
		return err
	}
	seed := newTransmissionReading()
	if tt, err := s.tm.get(ctx, hash); err == nil && tt != nil {
		seed.observe(tt)
	}
	in := TransferEvidence{Want: fix.FileSHA256, Got: got}
	s.counterLegs = append(s.counterLegs, counterLeg(string(f)+" Transmission to Weaver", fix))
	e.json(string(f)+"-transmission-to-weaver.json", map[string]any{"transfer": in, "transmission": seed})
	if err := errors.Join(Transfer(in), TransmissionSent(seed)); err != nil {
		return fmt.Errorf("Transmission to Weaver: %w", err)
	}
	return nil
}

// trTakes: Weaver takes a torrent from qbt-a, qbt-a lets go, and
// Transmission takes it from Weaver alone.
func (s *swarm) trTakes(ctx context.Context, e *evidence, f Format) error {
	defer startLeg("other-clients: Weaver to Transmission, " + string(f))()
	back, err := s.fixture(Spec{Name: "tr-takes-" + string(f), Format: f, Piece: 64 << 10, Files: twoFiles(2<<20+777, 3<<20), Announce: announceURL(trackerHost)})
	if err != nil {
		return err
	}
	bhash := back.ClientHash()
	t2, err := s.toWeaver(ctx, e, string(f)+"-qbt-a-to-weaver", back, s.qa)
	id2 := 0
	if t2 != nil {
		id2 = t2.ID
	}
	defer s.clear(ctx, e, bhash, id2)
	if err != nil {
		return err
	}
	bleg := counterLeg(string(f)+" qbt-a to Weaver to Transmission", back)
	defer func() { s.counterLegs = append(s.counterLegs, bleg) }()
	if err := s.qa.drop(ctx, bhash); err != nil {
		return err
	}
	thash, err := s.tm.add(ctx, back.TorrentPath, transmissionDownloads+"/from-weaver")
	if err != nil {
		return err
	}
	defer func() { _ = s.tm.remove(ctx, thash) }()
	r, err := s.tm.wait(ctx, thash, "takes "+back.Spec.Name+" from Weaver")
	tr := TransferEvidence{Want: back.FileSHA256, Got: hashesIn(back, filepath.Join(s.tm.dir, "from-weaver"))}
	var uploaded int64
	if wt, werr := s.w.torrent(id2); werr == nil && wt != nil {
		uploaded = wt.Uploaded
	}
	e.json(string(f)+"-weaver-to-transmission.json", map[string]any{"transfer": tr, "transmission": r, "weaver_uploaded": uploaded})
	if err != nil {
		return err
	}
	bleg.Served = s.tm.ip
	if err := errors.Join(Transfer(tr), TransmissionTook(r, uploaded)); err != nil {
		return fmt.Errorf("Weaver to Transmission: %w", err)
	}
	return nil
}

// placePads writes a hybrid fixture's BEP 47 pad files (zeros, at
// .pad/<length> under its root, as Build names them) under dir.
func placePads(fix *Fixture, dir string) error {
	if fix.Spec.Format != Hybrid {
		return nil
	}
	for _, f := range fix.Spec.Files[:len(fix.Spec.Files)-1] {
		pad := (fix.Spec.Piece - f.Size%fix.Spec.Piece) % fix.Spec.Piece
		if pad == 0 {
			continue
		}
		path := filepath.Join(dir, fix.Spec.Name, ".pad", fmt.Sprint(pad))
		if err := mkdirOpen(filepath.Dir(path)); err != nil {
			return err
		}
		if err := writeOpen(path, make([]byte, pad)); err != nil {
			return err
		}
	}
	return nil
}

// ---- 3. reciprocity ----

// checkReciprocity: qbt-c seeds a two-file torrent; Weaver takes file a
// only and qbt-a takes file b only; qbt-c lets go; then each wants the other
// half, which only the other holds. Weaver's download of it is held slow, so
// a reading of qbt-a's peer view can show bytes from Weaver while Weaver is
// short of the whole.
func checkReciprocity(ctx context.Context, s *swarm, e *evidence) error {
	defer startLeg("reciprocity: Weaver and qbt-a trade halves")()
	const half = 4 << 20
	fix, err := s.fixture(Spec{Name: "halves", Format: V1, Piece: 64 << 10, Files: twoFiles(half, half), Announce: announceURL(trackerHost)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	mark, err := s.tr.mark(ctx)
	if err != nil {
		return err
	}
	if err := s.qbtSeeds(ctx, s.qc, fix, fix.TorrentPath); err != nil {
		return err
	}
	if err := s.trackerKnows(ctx, mark, s.qc.name, s.qc.ip, fix); err != nil {
		return err
	}
	t, err := s.w.submitAs(map[string]any{"metainfoBase64": b64File(fix.TorrentPath)}, true)
	if err != nil {
		return err
	}
	defer s.clear(ctx, e, hash, t.ID)
	if err := s.w.priorities(t.ID, map[int]string{1: "IGNORED"}); err != nil {
		return err
	}
	if err := s.w.resume(t.ID); err != nil {
		return err
	}
	if _, err := s.w.wait(ctx, t.ID, "holds file a", func(t *wTorrent) bool { return t.HaveBytes >= half }); err != nil {
		return err
	}
	if err := s.qa.addStopped(ctx, fix.TorrentPath, hash); err != nil {
		return err
	}
	if err := s.qa.filePrio(ctx, hash, []int{0}, 0); err != nil {
		return err
	}
	if err := s.qa.api.Start(ctx, hash); err != nil {
		return err
	}
	if _, err := s.qa.wait(ctx, hash, "holds file b", func(t *qbtTorrent) bool { return t.Completed >= half }); err != nil {
		return err
	}
	if err := s.qc.drop(ctx, hash); err != nil {
		return err
	}
	slow := int64(512 << 10)
	if err := s.w.rates(t.ID, nil, &slow); err != nil {
		return err
	}
	if err := s.w.priorities(t.ID, map[int]string{1: "NORMAL"}); err != nil {
		return err
	}
	if err := s.qa.filePrio(ctx, hash, []int{0}, 1); err != nil {
		return err
	}
	var samples []Sample
	err = waitFor(ctx, "Weaver and qbt-a both whole", func() (bool, string, error) {
		peers, err := s.qa.peers(ctx, hash)
		if err != nil {
			return false, "", err
		}
		sm := Sample{FromWeaver: map[string]int64{}, Complete: map[string]bool{}}
		for _, p := range peers {
			if p.IP == s.w.ip {
				sm.FromWeaver[s.qa.name] = p.Downloaded
				sm.Complete["weaver"] = p.Progress >= 1
			}
		}
		qt, err := s.qa.torrent(ctx, hash)
		if err != nil || qt == nil {
			return false, "", err
		}
		sm.Complete[s.qa.name] = complete(qt)
		samples = append(samples, sm)
		wt, err := s.w.torrent(t.ID)
		if err != nil {
			return false, "", err
		}
		return complete(qt) && wt.complete(), fmt.Sprintf("qbt-a %.3f, Weaver %s", qt.Progress, wt.summary()), nil
	})
	e.json("samples.json", samples)
	if err != nil {
		return err
	}
	_ = s.w.rates(t.ID, nil, nil)
	var errs []error
	if err := Reciprocity(samples, s.qa.name); err != nil {
		errs = append(errs, err)
	}
	wt, _ := s.w.torrent(t.ID)
	got, err := s.weaverFiles(ctx, wt, fix)
	if err != nil {
		return err
	}
	for _, in := range []TransferEvidence{
		{Want: fix.FileSHA256, Got: got},
		{Want: fix.FileSHA256, Got: hashesIn(fix, s.qa.dir)},
	} {
		if err := Transfer(in); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ---- 4. PEX ----

// checkPEX runs with every client in plaintext, so the capture reads the
// ut_pex messages (an MSE stream is opaque to it).
func checkPEX(ctx context.Context, s *swarm, e *evidence) error {
	restore, err := s.plaintext(ctx)
	if err != nil {
		return err
	}
	defer restore()
	return errors.Join(s.pexWeaverLearns(ctx, e), s.pexQbtLearns(ctx, e))
}

// pexWeaverLearns: qbt-a seeds a torrent on tracker-nodht (Weaver's DHT and
// LSD off for it); qbt-c is handed a trackerless copy and qbt-a's address,
// and takes it slowly; Weaver, told only of qbt-a by the tracker, must
// connect to qbt-c from qbt-a's ut_pex (BEP 11). qbt-c runs with DHT, PEX
// and LSD off, so nothing else can name it.
func (s *swarm) pexWeaverLearns(ctx context.Context, e *evidence) error {
	defer startLeg("pex: Weaver learns qbt-c from qbt-a")()
	fix, err := s.fixture(Spec{Name: "pex-weaver", Format: V1, Piece: 64 << 10, Files: twoFiles(8<<20, 8<<20), Announce: announceURL(trackerNoDHTHost)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	mark, err := s.tr.mark(ctx)
	if err != nil {
		return err
	}
	cmark, err := s.eventMark()
	if err != nil {
		return err
	}
	if err := s.qbtSeeds(ctx, s.qa, fix, fix.TorrentPath); err != nil {
		return err
	}
	bare, err := variant(fix, "trackerless", "")
	if err != nil {
		return err
	}
	if err := s.qc.addStopped(ctx, bare, hash); err != nil {
		return err
	}
	if err := s.qc.downloadLimit(ctx, hash, 128<<10); err != nil {
		return err
	}
	if err := s.qc.api.Start(ctx, hash); err != nil {
		return err
	}
	if err := s.qc.api.AddPeers(ctx, hash, peerAddr(s.qa.ip, peerPort)); err != nil {
		return err
	}
	if err := s.trackerKnows(ctx, mark, s.qa.name, s.qa.ip, fix); err != nil {
		return err
	}
	t, err := s.w.submitAs(map[string]any{"metainfoBase64": b64File(fix.TorrentPath)}, true)
	if err != nil {
		return err
	}
	defer s.clear(ctx, e, hash, t.ID)
	slow := int64(128 << 10)
	if err := s.w.rates(t.ID, nil, &slow); err != nil {
		return err
	}
	if err := s.w.resume(t.ID); err != nil {
		return err
	}
	qcAddr := peerAddr(s.qc.ip, peerPort)
	var peers []wPeer
	// The wait ends on Weaver's capture, or, with that not yet shown, on
	// Weaver holding the torrent whole (PEXWaitOver).
	err = waitFor(ctx, "Weaver connects to qbt-c from qbt-a's PEX", func() (bool, string, error) {
		// Read before the capture, so a capture that still fails was read
		// after Weaver was whole.
		wt, err := s.w.torrent(t.ID)
		if err != nil {
			return false, "", err
		}
		whole := wt != nil && wt.complete()
		events, err := s.since(cmark)
		if err != nil {
			return false, "", err
		}
		done, verdict := PEXWaitOver(PEXLearned(events, s.qa.ip, s.w.ip, qcAddr, hash), whole, "Weaver", hash)
		switch {
		case done && verdict != nil:
			return false, "", settled(verdict)
		case !done:
			return false, verdict.Error(), nil
		}
		peers, err = s.w.peers(t.ID)
		return true, "", err
	})
	e.json("weaver-peers.json", peers)
	if err != nil {
		return err
	}
	tevents, _, err := s.tr.events(ctx, mark)
	if err != nil {
		return err
	}
	e.json("tracker-events.json", tevents)
	events, _ := s.since(cmark)
	e.json("ut_pex.json", filterKinds(events, "ut_pex"))
	var errs []error
	if err := PEXLearned(events, s.qa.ip, s.w.ip, qcAddr, hash); err != nil {
		errs = append(errs, err)
	}
	if err := NeverAnnounced(tevents, hash, s.qc.ip); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// pexQbtLearns: qbt-a seeds a torrent on tracker-nopex (Weaver's PEX, DHT
// and LSD off for it); Weaver takes it slowly from qbt-a; qbt-b is handed a
// trackerless copy and qbt-a's address. Weaver is on neither the DHT nor
// qbt-b's tracker for it, so qbt-b can learn Weaver only from qbt-a's
// ut_pex, which qbt-b's capture reads: qbt-a's ut_pex reaches qbt-b, then
// qbt-b connects to Weaver for the hash (PEXLearned).
func (s *swarm) pexQbtLearns(ctx context.Context, e *evidence) error {
	defer startLeg("pex: qbt-b learns Weaver from qbt-a")()
	fix, err := s.fixture(Spec{Name: "pex-qbt", Format: V1, Piece: 64 << 10, Files: twoFiles(8<<20, 8<<20), Announce: announceURL(trackerNoPEXHost)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	mark, err := s.tr.mark(ctx)
	if err != nil {
		return err
	}
	qbAll, err := readEvents(s.qbCapturePath())
	if err != nil {
		return err
	}
	qbMark := len(qbAll)
	if err := s.qbtSeeds(ctx, s.qa, fix, fix.TorrentPath); err != nil {
		return err
	}
	if err := s.trackerKnows(ctx, mark, s.qa.name, s.qa.ip, fix); err != nil {
		return err
	}
	t, err := s.w.submitAs(map[string]any{"metainfoBase64": b64File(fix.TorrentPath)}, true)
	if err != nil {
		return err
	}
	defer s.clear(ctx, e, hash, t.ID)
	slow := int64(128 << 10)
	if err := s.w.rates(t.ID, nil, &slow); err != nil {
		return err
	}
	if err := s.w.resume(t.ID); err != nil {
		return err
	}
	if _, err := s.w.wait(ctx, t.ID, "takes from qbt-a", func(t *wTorrent) bool { return t.HaveBytes > 0 }); err != nil {
		return err
	}
	bare, err := variant(fix, "trackerless", "")
	if err != nil {
		return err
	}
	// qbt-b takes it slowly, as qbt-c does in pexWeaverLearns: qbt-a sends its
	// first ut_pex on its plugin's tick, and a qbt-b already whole by then
	// is a seed beside a seed, whose connection qbt-a closes unsent.
	if err := s.qb.addStopped(ctx, bare, hash); err != nil {
		return err
	}
	if err := s.qb.downloadLimit(ctx, hash, 128<<10); err != nil {
		return err
	}
	if err := s.qb.api.Start(ctx, hash); err != nil {
		return err
	}
	if err := s.qb.api.AddPeers(ctx, hash, peerAddr(s.qa.ip, peerPort)); err != nil {
		return err
	}
	// The wait ends on qbt-b's capture: qbt-a's ut_pex, then qbt-b's
	// connection to Weaver for the hash; or, with that not yet shown, on
	// qbt-b holding the torrent whole (PEXWaitOver). qbt-b's peer view lists
	// live connections only, so the entry it shows for Weaver is evidence.
	var wp *qbtPeer
	var events []event
	err = waitFor(ctx, "qbt-b connects to Weaver from PEX", func() (bool, string, error) {
		// Read before the capture, so a capture that still fails was read
		// after qbt-b was whole.
		qt, err := s.qb.torrent(ctx, hash)
		if err != nil {
			return false, "", err
		}
		whole := qt != nil && complete(qt)
		if peers, err := s.qb.peers(ctx, hash); err == nil {
			for _, p := range peers {
				if p.IP == s.w.ip {
					p := p
					wp = &p
				}
			}
		}
		all, err := readEvents(s.qbCapturePath())
		if err != nil {
			return false, "", err
		}
		events = eventsSince(all, qbMark)
		done, verdict := PEXWaitOver(PEXLearned(events, s.qa.ip, s.qb.ip, peerAddr(s.w.ip, weaverPeer), hash), whole, s.qb.name, hash)
		switch {
		case done && verdict != nil:
			return false, "", settled(verdict)
		case done:
			return true, "", nil
		default:
			return false, verdict.Error(), nil
		}
	})
	e.json("qbt-b-weaver-peer.json", wp)
	e.json("qbt-b-ut_pex.json", filterKinds(events, "ut_pex"))
	return err
}

// plaintext sets Weaver and every qBittorrent to refuse encryption, and
// answers the function that restores the defaults (Weaver PREFER,
// qBittorrent "allow").
func (s *swarm) plaintext(ctx context.Context) (func(), error) {
	restore := func() {
		_ = s.w.settings(map[string]any{"encryption": "PREFER"})
		for _, q := range []*qbt{s.qa, s.qb, s.qc} {
			_ = q.encryption(ctx, 0)
		}
	}
	if err := s.w.settings(map[string]any{"encryption": "DISABLED"}); err != nil {
		return restore, err
	}
	for _, q := range []*qbt{s.qa, s.qb, s.qc} {
		if err := q.encryption(ctx, 2); err != nil {
			restore()
			return func() {}, err
		}
	}
	return restore, nil
}

func filterKinds(events []event, kinds ...string) []event {
	want := map[string]bool{}
	for _, k := range kinds {
		want[k] = true
	}
	var out []event
	for _, ev := range events {
		if want[ev.Kind] {
			out = append(out, ev)
		}
	}
	return out
}

// ---- 5. DHT ----

// checkDHT: qbt-a seeds a trackerless torrent and announces it on the DHT;
// Weaver must find qbt-a by get_peers, take it, and announce itself; qbt-a
// lets go; qbt-b, started later with the same trackerless torrent, must find
// Weaver on the DHT (its capture: a get_peers answer carrying Weaver, then a
// connection it opens to Weaver for the hash) and take it from Weaver. libtorrent sends
// get_peers for both lookups and table refresh and never find_node
// (kademlia/refresh.cpp, node.cpp node::send_single_refresh), and pings only
// a node of a full bucket, which a swarm this small never fills; so the gate
// asks Weaver ping, find_node and get_peers itself, from the tracker's
// container on the swarm network, and reads Weaver's answers to those
// queries in the capture. Then the Transmission legs (dhtTransmission), on
// a torrent of their own.
func checkDHT(ctx context.Context, s *swarm, e *evidence) error {
	endLeg := startLeg("dht: Weaver finds qbt-a, qbt-b finds Weaver, Weaver answers KRPC")
	defer endLeg()
	fix, err := s.fixture(Spec{Name: "dht", Format: V1, Piece: 64 << 10, Files: twoFiles(2<<20, 2<<20)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	qaMarks, err := s.captureMarks()
	if err != nil {
		return err
	}
	if err := s.qbtSeeds(ctx, s.qa, fix, fix.TorrentPath); err != nil {
		return err
	}
	// Weaver searches the DHT as it starts, then not until its turn in a
	// 15-minute interval (dht/state.rs announce_slot), as libtorrent does: a
	// search made before qbt-a's announce has reached any node finds nothing
	// and the check would wait out that turn. So Weaver is given the torrent
	// only once qbt-a has announced it.
	if err := waitFor(ctx, "qbt-a announces "+hash+" on the DHT", func() (bool, string, error) {
		ok, err := s.announcedSince(qaMarks, s.qa.ip, hash)
		return ok, "", err
	}); err != nil {
		return err
	}
	// Weaver's DHT closes with its last torrent, so nothing from an earlier
	// check is judged: only what the capture records from Weaver's add on.
	mark, err := s.eventMark()
	if err != nil {
		return err
	}
	t, err := s.weaverHolds(ctx, fix.TorrentPath, fix)
	id := 0
	if t != nil {
		id = t.ID
	}
	defer s.clear(ctx, e, hash, id)
	if err != nil {
		return err
	}
	seeder := peerAddr(s.qa.ip, peerPort)
	var events []event
	if err := waitFor(ctx, "Weaver announces "+hash+" on the DHT", func() (bool, string, error) {
		all, err := s.events()
		if err != nil {
			return false, "", err
		}
		events = eventsSince(all, mark)
		if err := DHTFromPort(events, s.w.ip, fmt.Sprint(weaverPeer)); err != nil {
			return false, "", settled(err)
		}
		return DHTFound(events, s.w.ip, hash, seeder) == nil, "", nil
	}); err != nil {
		return err
	}
	if err := s.qa.drop(ctx, hash); err != nil {
		return err
	}
	// qbt-b's peer view lists live connections only, and this transfer can
	// open and close between two readings of it; so qbt-b finding Weaver on
	// the DHT is judged from qbt-b's capture (DHTDialled), and the flags it
	// shows are kept as evidence only.
	qbAll, err := readEvents(s.qbCapturePath())
	if err != nil {
		return err
	}
	qbMark := len(qbAll)
	qbBefore := eventsSince(qbAll, qaMarks[1])
	if err := s.qb.addFile(ctx, fix.TorrentPath, false); err != nil {
		return err
	}
	var flags string
	var errs []error
	weaverAt := peerAddr(s.w.ip, weaverPeer)
	if _, err := s.qb.wait(ctx, hash, "takes the trackerless torrent from Weaver", func(*qbtTorrent) bool {
		peers, _ := s.qb.peers(ctx, hash)
		for _, p := range peers {
			if p.IP == s.w.ip && p.Flags != "" {
				flags = p.Flags
			}
		}
		qt, _ := s.qb.torrent(ctx, hash)
		return qt != nil && complete(qt)
	}); err != nil {
		errs = append(errs, err)
	} else {
		// Weaver alone holds the torrent, so qbt-b holding it whole means a
		// connection between the two carried it.
		var qbEvents []event
		werr := waitFor(ctx, "qbt-b's capture shows its connection with Weaver for "+hash, func() (bool, string, error) {
			all, err := readEvents(s.qbCapturePath())
			if err != nil {
				return false, "", err
			}
			qbEvents = eventsSince(all, qbMark)
			return ConnectedFor(qbEvents, s.qb.ip, s.w.ip, hash), "", nil
		})
		e.json("qbt-b-dht.json", map[string]any{
			"before_add": dhtWith(qbBefore, s.w.ip, hash),
			"dht":        dhtWith(qbEvents, s.w.ip, hash),
			"handshakes": filterKinds(qbEvents, "handshake"),
		})
		if werr != nil {
			errs = append(errs, werr)
		} else if err := DHTDialled(qbBefore, qbEvents, s.qb.ip, weaverAt, hash); err != nil {
			errs = append(errs, fmt.Errorf("qbt-b finding Weaver on the DHT: %w", err))
		}
	}
	e.json("qbt-b-weaver-flags.json", flags)
	if err := Transfer(TransferEvidence{Want: fix.FileSHA256, Got: hashesIn(fix, s.qb.dir)}); err != nil {
		errs = append(errs, err)
	}
	tracker, err := s.cfg.Host.ContainerID(svcTracker)
	if err != nil {
		return err
	}
	// Each probe has a transaction id of its own, and only Weaver's answer
	// to the tracker's container carrying it counts: another node's query
	// that Weaver answers says nothing of these.
	probes := []krpcProbe{{"ping", "7070"}, {"find_node", "666e"}, {"get_peers", "6770"}}
	for _, q := range probes {
		if err := s.askDHT(ctx, tracker, q); err != nil {
			errs = append(errs, err)
		}
	}
	err = waitFor(ctx, "Weaver answers the gate's ping, find_node and get_peers", func() (bool, string, error) {
		all, err := s.events()
		if err != nil {
			return false, "", err
		}
		events = eventsSince(all, mark)
		a := ProbesAnswered(events, s.w.ip, s.trackerIP, probes)
		return len(a) == len(probes), fmt.Sprint(a), nil
	})
	e.json("dht.json", filterKinds(events, "dht"))
	if err != nil {
		errs = append(errs, err)
	}
	if err := DHTFound(events, s.w.ip, hash, seeder); err != nil {
		errs = append(errs, err)
	}
	endLeg()
	if err := s.dhtTransmission(ctx, e); err != nil {
		errs = append(errs, fmt.Errorf("Transmission on the DHT: %w", err))
	}
	return errors.Join(errs...)
}

// dhtTransmissionWaits is written beside the Transmission legs' evidence:
// what each wait was tied to.
var dhtTransmissionWaits = []string{
	"Transmission reports no DHT state (no RPC field counts its nodes, and tr-dht.cc logs none), so no wait reads its readiness; each leg waits on its own outcome",
	"seeding leg: Transmission holds the torrent whole (torrent_get percent_done), then its capture shows it sending announce_peer for the hash, then Weaver holds the torrent whole, then Weaver's capture from its add on shows it sending announce_peer for the hash (the announce that ends the search it starts with)",
	"leeching leg: Transmission no longer lists the torrent, then Transmission holds the torrent whole, then its capture from the re-add on shows a connection between it and Weaver carrying a handshake for the hash; the Weaver announce it finds is the seeding leg's, which the DHT nodes (Transmission's own included) still hold",
	"leeching leg: Transmission dials in the clear (session encryption 0), so the connection it opens to Weaver names the hash in its capture; DHTDialled then asks that the DHT gave Transmission Weaver's address (a get_peers answer, or Weaver's announce_peer that Transmission's node answered, from the seeding leg on) before that connection",
	"each capture is read from the leg's first step on, and a get_peers answer counts only for the query it answers (same node, same transaction id): Weaver's DHT closes with its last torrent, so nothing from an earlier check is evidence",
	"qbt-b is added to the leeching leg's swarm once Transmission's capture shows its connection with Weaver for the hash, so Transmission did not learn Weaver from qbt-b's PEX",
	"Transmission's peer list, flags and peers_from count live connections only, so they are evidence; a short transfer can open and close between two readings",
}

// dhtTransmission is check 5's Transmission legs, on a trackerless torrent
// of their own. Seeding: Transmission alone holds it and announces it on
// the DHT; Weaver, given the torrent, must find Transmission by get_peers
// and take it whole from it. Leeching: Transmission drops it, so Weaver
// alone holds it; Transmission adds it again and must find Weaver on the
// DHT (its capture: the DHT gives it Weaver, then it dials Weaver) and complete,
// with qbt-b joining that swarm too. Nothing asks for an announce_peer
// passing directly between Weaver and Transmission: each announces to its
// eight closest nodes of a dozen, by random ids.
func (s *swarm) dhtTransmission(ctx context.Context, e *evidence) error {
	e.json("transmission-waits.json", dhtTransmissionWaits)
	fix, err := s.fixture(Spec{Name: "dht-transmission", Format: V1, Piece: 64 << 10, Files: twoFiles(2<<20, 2<<20)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	trPeer := peerAddr(s.tm.ip, transmissionPort)
	e.json("dht-nodes.json", s.dhtNodeIPs)

	// Seeding: Transmission alone holds the torrent. Each capture is judged
	// from the leg's first step on.
	endLeg := startLeg("dht: Transmission seeds on the DHT, Weaver finds it")
	defer endLeg()
	trAll, err := readEvents(s.trCapturePath())
	if err != nil {
		return err
	}
	trMark := len(trAll)
	if err := place(fix, s.tm.dir); err != nil {
		return err
	}
	trHash, err := s.tm.add(ctx, fix.TorrentPath, transmissionDownloads)
	if err != nil {
		return err
	}
	held := true
	defer func() {
		if held {
			_ = s.tm.remove(ctx, trHash)
		}
	}()
	if _, err := s.tm.wait(ctx, trHash, "seeds "+fix.Spec.Name); err != nil {
		return err
	}
	if err := waitFor(ctx, "Transmission announces "+hash+" on the DHT (its capture)", func() (bool, string, error) {
		events, err := readEvents(s.trCapturePath())
		if err != nil {
			return false, "", err
		}
		return AnnouncedOnDHT(eventsSince(events, trMark), s.tm.ip, hash), "", nil
	}); err != nil {
		return err
	}
	mark, err := s.eventMark()
	if err != nil {
		return err
	}
	t, err := s.weaverHolds(ctx, fix.TorrentPath, fix)
	id := 0
	if t != nil {
		id = t.ID
	}
	defer s.clear(ctx, e, hash, id)
	if err != nil {
		return err
	}
	// The leeching leg finds Weaver by this announce: the one Weaver makes at
	// the end of the search it starts with, judged from Weaver's add on.
	// Its next one is not due until its turn in a 15-minute interval
	// (dht/state.rs announce_slot), so the leg waits for this one here, and
	// the DHT nodes keep it past Transmission's re-add.
	var events []event
	if err := waitFor(ctx, "Weaver announces "+hash+" on the DHT as it starts", func() (bool, string, error) {
		all, err := s.events()
		if err != nil {
			return false, "", err
		}
		events = eventsSince(all, mark)
		return AnnouncedOnDHT(events, s.w.ip, hash), "", nil
	}); err != nil {
		return err
	}
	var errs []error
	if err := DHTPeerFound(events, s.w.ip, hash, trPeer); err != nil {
		errs = append(errs, fmt.Errorf("Weaver finding the Transmission seeder: %w", err))
	}
	wt, _ := s.w.torrent(t.ID)
	got, err := s.weaverFiles(ctx, wt, fix)
	if err != nil {
		return err
	}
	if err := Transfer(TransferEvidence{Want: fix.FileSHA256, Got: got}); err != nil {
		errs = append(errs, fmt.Errorf("Weaver from Transmission: %w", err))
	}
	seed := newTransmissionReading()
	if tt, err := s.tm.get(ctx, trHash); err == nil && tt != nil {
		seed.observe(tt)
	}
	e.json("transmission-seeder.json", seed)
	if err := TransmissionSent(seed); err != nil {
		errs = append(errs, err)
	}

	// Leeching: Weaver alone holds it; Transmission adds it again.
	endLeg()
	defer startLeg("dht: Weaver alone holds it, Transmission finds Weaver")()
	if err := s.tm.remove(ctx, trHash); err != nil {
		return err
	}
	held = false
	if err := waitFor(ctx, "Transmission lets go of "+fix.Spec.Name, func() (bool, string, error) {
		tt, err := s.tm.get(ctx, trHash)
		return err == nil && tt == nil, "", err
	}); err != nil {
		return errors.Join(append(errs, err)...)
	}
	// Transmission dials with the plaintext handshake for this leg, so its
	// capture names the hash on the connection it opens to Weaver; under
	// its default it opens with MSE, which hides the hash.
	if err := s.tm.encryption(ctx, trClearPreferred); err != nil {
		return errors.Join(append(errs, err)...)
	}
	defer func() { _ = s.tm.encryption(ctx, trEncryptionPreferred) }()
	trAll, err = readEvents(s.trCapturePath())
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	leechMark := len(trAll)
	trBefore := eventsSince(trAll, trMark)
	dir := transmissionDownloads + "/from-weaver"
	if trHash, err = s.tm.add(ctx, fix.TorrentPath, dir); err != nil {
		return errors.Join(append(errs, err)...)
	}
	held = true
	leech := newTransmissionReading()
	qbtAdded := false
	var trEvents []event
	werr := waitFor(ctx, "Transmission takes "+fix.Spec.Name+" from the DHT swarm", func() (bool, string, error) {
		tt, err := s.tm.get(ctx, trHash)
		if err != nil || tt == nil {
			return false, "not listed", err
		}
		leech.observe(tt)
		if !qbtAdded {
			all, err := readEvents(s.trCapturePath())
			if err != nil {
				return false, "", err
			}
			if ConnectedFor(eventsSince(all, leechMark), s.tm.ip, s.w.ip, hash) {
				if err := s.qb.addFile(ctx, fix.TorrentPath, false); err != nil {
					return false, "", err
				}
				qbtAdded = true
			}
		}
		return transmissionProgress(tt)
	})
	e.json("transmission-leecher.json", leech)
	if werr != nil {
		errs = append(errs, werr)
	} else {
		// Weaver held the torrent alone until Transmission was whole, so a
		// connection between the two carried it.
		werr = waitFor(ctx, "Transmission's capture shows its connection with Weaver for "+hash, func() (bool, string, error) {
			all, err := readEvents(s.trCapturePath())
			if err != nil {
				return false, "", err
			}
			trEvents = eventsSince(all, leechMark)
			return ConnectedFor(trEvents, s.tm.ip, s.w.ip, hash), "", nil
		})
		if werr != nil {
			errs = append(errs, werr)
		} else if err := DHTDialled(trBefore, trEvents, s.tm.ip, peerAddr(s.w.ip, weaverPeer), hash); err != nil {
			errs = append(errs, fmt.Errorf("Transmission finding Weaver on the DHT: %w", err))
		}
	}
	e.json("transmission-handshakes.json", filterKinds(trEvents, "handshake"))
	if err := TransmissionFoundOnDHT(leech); err != nil {
		errs = append(errs, err)
	}
	if err := Transfer(TransferEvidence{Want: fix.FileSHA256, Got: hashesIn(fix, filepath.Join(s.tm.dir, "from-weaver"))}); err != nil {
		errs = append(errs, fmt.Errorf("Transmission from the DHT swarm: %w", err))
	}
	if qt, err := s.qb.torrent(ctx, hash); err == nil {
		e.json("qbt-b-in-swarm.json", qt)
	}
	if events, err = s.events(); err == nil {
		e.json("weaver-dht-transmission.json", dhtWith(events, s.tm.ip, hash))
	}
	if trEvents, err := readEvents(s.trCapturePath()); err == nil {
		e.json("transmission-dht.json", dhtWith(trEvents, s.w.ip, hash))
	}
	return errors.Join(errs...)
}

// dhtWith is the DHT events that name hash or pass to or from ip.
func dhtWith(events []event, ip, hash string) []event {
	var out []event
	for _, ev := range events {
		if ev.Kind == "dht" && (ev.InfoHash == hash || hostOf(ev.Src) == ip || hostOf(ev.Dst) == ip) {
			out = append(out, ev)
		}
	}
	return out
}

type krpcProbe struct{ query, txn string }

// askDHT sends Weaver one KRPC query (BEP 5) as a datagram from inside a
// container on the swarm network.
func (s *swarm) askDHT(ctx context.Context, container string, p krpcProbe) error {
	id := strings.Repeat("\x42", 20)
	args := map[string]any{"id": id}
	switch p.query {
	case "find_node":
		args["target"] = strings.Repeat("\x17", 20)
	case "get_peers":
		args["info_hash"] = strings.Repeat("\x17", 20)
	}
	txn := make([]byte, len(p.txn)/2)
	for i := range txn {
		fmt.Sscanf(p.txn[2*i:2*i+2], "%02x", &txn[i])
	}
	msg := Encode(map[string]any{"t": txn, "y": "q", "q": p.query, "a": args})
	_, err := execIn(ctx, container, msg, "bash", "-c", fmt.Sprintf("cat > /dev/udp/%s/%d", s.w.ip, weaverPeer))
	if err != nil {
		return fmt.Errorf("asking Weaver %s: %w", p.query, err)
	}
	return nil
}

// ---- 6. magnet ----

func checkMagnet(ctx context.Context, s *swarm, e *evidence) error {
	restore, err := s.plaintext(ctx)
	if err != nil {
		return err
	}
	defer restore()
	fix, err := s.fixture(Spec{Name: "magnet", Format: V1, Piece: 64 << 10, Files: twoFiles(2<<20, 2<<20), Announce: announceURL(trackerHost)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	mark, err := s.tr.mark(ctx)
	if err != nil {
		return err
	}
	if err := s.qbtSeeds(ctx, s.qa, fix, fix.TorrentPath); err != nil {
		return err
	}
	if err := s.trackerKnows(ctx, mark, s.qa.name, s.qa.ip, fix); err != nil {
		return err
	}
	// Weaver from a magnet naming the tracker: metadata from qbt-a by
	// ut_metadata (BEP 9). The tracker names qbt-a in its answer to
	// Weaver's first announce; the case where Weaver announces first is
	// magnet-incoming.
	endLeg := startLeg("magnet: Weaver takes a magnet from qbt-a")
	defer endLeg()
	cmark, err := s.eventMark()
	if err != nil {
		return err
	}
	t, err := s.w.submitMagnet(fix.Magnet() + "&tr=" + url.QueryEscape(announceURL(trackerHost)))
	if err != nil {
		return err
	}
	defer s.clear(ctx, e, hash, t.ID)
	var errs []error
	if _, err := s.w.wait(ctx, t.ID, "takes the magnet", (*wTorrent).complete); err != nil {
		return err
	}
	events, err := s.since(cmark)
	if err != nil {
		return err
	}
	if err := MetadataServed(events, s.qa.ip, s.w.ip, hash); err != nil {
		errs = append(errs, fmt.Errorf("Weaver from qbt-a: %w", err))
	}
	wt, _ := s.w.torrent(t.ID)
	got, err := s.weaverFiles(ctx, wt, fix)
	if err != nil {
		return err
	}
	if err := Transfer(TransferEvidence{Want: fix.FileSHA256, Got: got}); err != nil {
		errs = append(errs, err)
	}
	if err := s.qa.drop(ctx, hash); err != nil {
		return err
	}
	// qbt-c from a magnet with no tracker, DHT, PEX or LSD, and Weaver as its
	// only peer: the metadata can come from Weaver alone.
	endLeg()
	defer startLeg("magnet: qbt-c takes a magnet from Weaver alone")()
	if cmark, err = s.eventMark(); err != nil {
		return err
	}
	if err := s.qc.addMagnet(ctx, fix.Magnet()); err != nil {
		return err
	}
	if _, err := s.qc.wait(ctx, hash, "lists the magnet", func(*qbtTorrent) bool { return true }); err != nil {
		return err
	}
	if err := s.qc.api.AddPeers(ctx, hash, peerAddr(s.w.ip, weaverPeer)); err != nil {
		return err
	}
	if _, err := s.qc.wait(ctx, hash, "takes the magnet from Weaver", complete); err != nil {
		return errors.Join(append(errs, err)...)
	}
	events, _ = s.since(cmark)
	e.json("ut_metadata.json", filterKinds(events, "ut_metadata"))
	if err := MetadataServed(events, s.w.ip, s.qc.ip, hash); err != nil {
		errs = append(errs, fmt.Errorf("qbt-c from Weaver: %w", err))
	}
	if err := Transfer(TransferEvidence{Want: fix.FileSHA256, Got: hashesIn(fix, s.qc.dir)}); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// checkMagnetIncoming: Weaver takes a magnet whose tracker answer and DHT
// hold no peer yet; qbt-a then seeds it, finds Weaver at the tracker and
// dials it. Weaver must take the torrent over that incoming connection, so
// its next announce is its `completed` (the fetch's tracker task carries on
// into the download with its started kept, and announces nothing when the
// metadata arrives: TrackerTask::take_over); finding qbt-a by announcing
// again fails. The wait ends at Weaver's next announce either way, at most
// its 300 s interval after the started.
func checkMagnetIncoming(ctx context.Context, s *swarm, e *evidence) error {
	restore, err := s.plaintext(ctx)
	if err != nil {
		return err
	}
	defer restore()
	defer startLeg("magnet-incoming: Weaver announces a magnet first, qbt-a dials it")()
	fix, err := s.fixture(Spec{Name: "magnet-incoming", Format: V1, Piece: 64 << 10, Files: twoFiles(2<<20, 2<<20), Announce: announceURL(trackerHost)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	mark, err := s.tr.mark(ctx)
	if err != nil {
		return err
	}
	cmark, err := s.eventMark()
	if err != nil {
		return err
	}
	t, err := s.w.submitMagnet(fix.Magnet() + "&tr=" + url.QueryEscape(announceURL(trackerHost)))
	if err != nil {
		return err
	}
	defer s.clear(ctx, e, hash, t.ID)
	if err := s.trackerKnows(ctx, mark, "Weaver", s.w.ip, fix); err != nil {
		return err
	}
	if err := s.qbtSeeds(ctx, s.qa, fix, fix.TorrentPath); err != nil {
		return err
	}
	var tevents []trackerEvent
	var verdict error
	err = waitFor(ctx, "Weaver announces "+hash+" again (completed, or a regular announce)", func() (bool, string, error) {
		var err error
		if tevents, _, err = s.tr.events(ctx, mark); err != nil {
			return false, "", err
		}
		final, v := CompletedBeforeReannounce(tevents, hash, s.w.ip)
		verdict = v
		if !final {
			return false, v.Error(), nil
		}
		return true, "", nil
	})
	e.json("tracker-events.json", tevents)
	if err != nil {
		return err
	}
	if verdict != nil {
		return verdict
	}
	// The completed alone could follow a find of Weaver's own (the DHT):
	// the metadata must have come over the connection qbt-a opened.
	events, err := s.since(cmark)
	if err != nil {
		return err
	}
	e.json("streams.json", filterKinds(pairEvents(events, s.w.ip, s.qa.ip), "flow", "handshake", "ut_metadata"))
	if err := IncomingTake(events, hash, s.qa.ip, s.w.ip); err != nil {
		return err
	}
	wt, err := s.w.torrent(t.ID)
	if err != nil {
		return err
	}
	got, err := s.weaverFiles(ctx, wt, fix)
	if err != nil {
		return err
	}
	return Transfer(TransferEvidence{Want: fix.FileSHA256, Got: got})
}

// ---- 7. encryption ----

// checkEncryption: Weaver at its default (PREFER) takes one torrent from
// qbt-b requiring encryption and one from qbt-c refusing it.
func checkEncryption(ctx context.Context, s *swarm, e *evidence) error {
	defer func() {
		_ = s.qb.encryption(ctx, 0)
		_ = s.qc.encryption(ctx, 0)
	}()
	if err := s.qb.encryption(ctx, 1); err != nil {
		return err
	}
	if err := s.qc.encryption(ctx, 2); err != nil {
		return err
	}
	var errs []error
	for _, c := range []struct {
		q       *qbt
		label   string
		verdict func([]event, string, string, string) error
	}{
		// The capture judges each leg (Encrypted, Plaintext). The
		// qBittorrent's peer view lists live connections only, and the
		// transfer can end between two readings of it, so its flags are
		// evidence only.
		{s.qb, "require", Encrypted},
		{s.qc, "disable", Plaintext},
	} {
		endLeg := startLeg("encryption: Weaver takes it from " + c.q.name + " (" + c.label + ")")
		fix, err := s.fixture(Spec{Name: "enc-" + c.label, Format: V1, Piece: 64 << 10, Files: twoFiles(2<<20, 2<<20), Announce: announceURL(trackerHost)})
		if err != nil {
			return err
		}
		hash := fix.V1Hash
		mark, err := s.tr.mark(ctx)
		if err != nil {
			return err
		}
		cmark, err := s.eventMark()
		if err != nil {
			return err
		}
		if err := s.qbtSeeds(ctx, c.q, fix, fix.TorrentPath); err != nil {
			return err
		}
		if err := s.trackerKnows(ctx, mark, c.q.name, c.q.ip, fix); err != nil {
			return err
		}
		t, err := s.w.submitAs(map[string]any{"metainfoBase64": b64File(fix.TorrentPath)}, true)
		if err != nil {
			return err
		}
		slow := int64(1 << 20)
		_ = s.w.rates(t.ID, nil, &slow)
		if err := s.w.resume(t.ID); err != nil {
			return err
		}
		var flags string
		_, err = s.w.wait(ctx, t.ID, "takes "+fix.Spec.Name, func(wt *wTorrent) bool {
			peers, _ := c.q.peers(ctx, hash)
			for _, p := range peers {
				if p.IP == s.w.ip && p.Flags != "" {
					flags = p.Flags
				}
			}
			return wt.complete()
		})
		events, _ := s.since(cmark)
		e.json(c.label+".json", map[string]any{"qbt_flags": flags, "streams": filterKinds(pairEvents(events, s.w.ip, c.q.ip), "handshake", "opaque")})
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", c.label, err))
		} else {
			wt, _ := s.w.torrent(t.ID)
			got, gerr := s.weaverFiles(ctx, wt, fix)
			errs = append(errs, wrap(c.label, gerr), wrap(c.label, Transfer(TransferEvidence{Want: fix.FileSHA256, Got: got})),
				wrap(c.label, c.verdict(events, s.w.ip, c.q.ip, hash)))
		}
		s.clear(ctx, e, hash, t.ID)
		endLeg()
	}
	return errors.Join(errs...)
}

func wrap(label string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", label, err)
}

// ---- 8. web seed ----

// checkWebSeed: a torrent whose data only the web seed holds (BEP 19);
// qbt-c joins empty with no tracker. Weaver must take it whole. Weaver's copy
// names the tracker, which knows no peer of it, only so its announces mark
// time it has spent: the wait ends when Weaver holds the torrent or
// announces it a second time (WebSeedWaitOver).
func checkWebSeed(ctx context.Context, s *swarm, e *evidence) error {
	defer startLeg("web-seed: Weaver takes it from the web seed")()
	fix, err := s.fixture(Spec{Name: "webseed", Format: V1, Piece: 64 << 10, Files: twoFiles(2<<20, 3<<20), WebSeeds: []string{"http://" + webSeedHost + "/"}})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	if err := place(fix, filepath.Join(s.cfg.RunDir, dirWebSeed)); err != nil {
		return err
	}
	tracked, err := variant(fix, "tracked", announceURL(trackerHost))
	if err != nil {
		return err
	}
	if err := s.qc.addFile(ctx, fix.TorrentPath, false); err != nil {
		return err
	}
	mark, err := s.tr.mark(ctx)
	if err != nil {
		return err
	}
	cmark, err := s.eventMark()
	if err != nil {
		return err
	}
	t, err := s.w.submitFile(tracked)
	if err != nil {
		return err
	}
	defer s.clear(ctx, e, hash, t.ID)
	var errs []error
	var wt *wTorrent
	var tevents []trackerEvent
	err = waitFor(ctx, "Weaver takes it from the web seed, or announces it a second time", func() (bool, string, error) {
		var err error
		if wt, err = s.w.torrent(t.ID); err != nil || wt == nil {
			return false, "not listed", err
		}
		if tevents, _, err = s.tr.events(ctx, mark); err != nil {
			return false, "", err
		}
		n := AnnouncesFrom(tevents, hash, s.w.ip)
		return WebSeedWaitOver(wt.complete(), n), fmt.Sprintf("%s; %d announces", wt.summary(), n), nil
	})
	e.json("tracker-events.json", tevents)
	events, _ := s.since(cmark)
	var asked []event
	for _, ev := range filterKinds(events, "http_request") {
		if hostOf(ev.Src) == s.w.ip && hostOf(ev.Dst) == s.webSeedIP {
			asked = append(asked, ev)
		}
	}
	e.json("web-seed-requests.json", asked)
	if err != nil {
		return err
	}
	if !wt.complete() {
		return fmt.Errorf("Weaver announced %s a second time holding %d of %d bytes; the capture holds %d requests from it to the web seed", hash, wt.HaveBytes, wt.TotalBytes, len(asked))
	}
	got, err := s.weaverFiles(ctx, wt, fix)
	if err != nil {
		return err
	}
	errs = append(errs, Transfer(TransferEvidence{Want: fix.FileSHA256, Got: got}))
	if len(asked) == 0 {
		errs = append(errs, errors.New("the capture holds no request from Weaver to the web seed"))
	}
	return errors.Join(errs...)
}

// ---- 9. fair serving and the upload cap ----

func checkFairServing(ctx context.Context, s *swarm, e *evidence) error {
	return errors.Join(s.fair(ctx, e), s.uploadCapped(ctx, e))
}

// fair: qbt-b and qbt-c take a torrent from Weaver alone, Weaver's upload of
// it held at 1 MiB/s so the readings are many; some reading must show both
// with bytes from Weaver while neither is whole.
func (s *swarm) fair(ctx context.Context, e *evidence) error {
	defer startLeg("fair-serving: qbt-b and qbt-c take it from Weaver")()
	fix, err := s.fixture(Spec{Name: "fair", Format: V1, Piece: 64 << 10, Files: twoFiles(6<<20, 6<<20), Announce: announceURL(trackerHost)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	t, err := s.toWeaver(ctx, e, "qbt-a-to-weaver", fix, s.qa)
	id := 0
	if t != nil {
		id = t.ID
	}
	defer s.clear(ctx, e, hash, id)
	if err != nil {
		return err
	}
	if err := s.qa.drop(ctx, hash); err != nil {
		return err
	}
	up := int64(1 << 20)
	if err := s.w.rates(t.ID, &up, nil); err != nil {
		return err
	}
	for _, q := range []*qbt{s.qb, s.qc} {
		if err := q.addFile(ctx, fix.TorrentPath, false); err != nil {
			return err
		}
	}
	var samples []Sample
	err = waitFor(ctx, "qbt-b and qbt-c take it from Weaver", func() (bool, string, error) {
		sm := Sample{FromWeaver: map[string]int64{}, Complete: map[string]bool{}}
		done := true
		for _, q := range []*qbt{s.qb, s.qc} {
			n, _, err := s.qbtFromWeaver(ctx, q, hash)
			if err != nil {
				return false, "", err
			}
			qt, err := q.torrent(ctx, hash)
			if err != nil || qt == nil {
				return false, "", err
			}
			sm.FromWeaver[q.name] = n
			sm.Complete[q.name] = complete(qt)
			done = done && complete(qt)
		}
		samples = append(samples, sm)
		return done, fmt.Sprint(sm.FromWeaver), nil
	})
	e.json("fair-samples.json", samples)
	if err != nil {
		return err
	}
	return FairServing(samples, []string{s.qb.name, s.qc.name})
}

// uploadCapped: Weaver's global upload limit at 1 MiB/s, qbt-a takes an 8 MiB
// torrent from Weaver alone; the bracket and bound are the upload-cap
// scenario's (torrent_scenarios.go scenarioUploadCap), read from qbt-a's
// completed bytes.
func (s *swarm) uploadCapped(ctx context.Context, e *evidence) error {
	defer startLeg("fair-serving: qbt-a takes it under the upload limit")()
	const capBps = 1 << 20
	fix, err := s.fixture(Spec{Name: "capped", Format: V1, Piece: 64 << 10, Files: twoFiles(4<<20, 4<<20), Announce: announceURL(trackerHost)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	t, err := s.toWeaver(ctx, e, "qbt-b-to-weaver", fix, s.qb)
	id := 0
	if t != nil {
		id = t.ID
	}
	defer s.clear(ctx, e, hash, id)
	if err != nil {
		return err
	}
	if err := s.qb.drop(ctx, hash); err != nil {
		return err
	}
	c := int64(capBps)
	if err := s.w.uploadCap(&c); err != nil {
		return err
	}
	defer func() { _ = s.w.uploadCap(nil) }()
	added := time.Now()
	r := CapReading{TotalBytes: fix.TotalBytes, CapBps: capBps}
	var fullSet bool
	var samples []string
	if err := s.qa.addFile(ctx, fix.TorrentPath, false); err != nil {
		return err
	}
	err = waitFor(ctx, "qbt-a takes it under the upload limit", func() (bool, string, error) {
		qt, err := s.qa.torrent(ctx, hash)
		if err != nil {
			return false, "", err
		}
		var have int64
		if qt != nil {
			have = qt.Completed
		}
		ms := since(added)
		if len(samples) < 400 {
			samples = append(samples, fmt.Sprintf("+%dms qbt-a=%d", ms, have))
		}
		if !fullSet && have >= fix.TotalBytes {
			fullSet, r.FullMs = true, ms
		} else if !fullSet && have <= fix.TotalBytes/4 {
			r.QuarterMs, r.QuarterByte = ms, have
		}
		return fullSet, fmt.Sprintf("%d/%d", have, fix.TotalBytes), nil
	})
	e.json("cap.json", map[string]any{"reading": r, "samples": samples})
	if err != nil {
		return err
	}
	return errors.Join(UploadCap(r), Transfer(TransferEvidence{Want: fix.FileSHA256, Got: hashesIn(fix, s.qa.dir)}))
}

// ---- 10. leaving cleanly ----

// checkLeaving: qbt-a is taking a torrent from Weaver (Weaver's upload held
// slow so it is still connected) when Weaver removes it; the tracker must
// log Weaver's stopped and qbt-a's peer list must lose Weaver.
func checkLeaving(ctx context.Context, s *swarm, e *evidence) error {
	defer startLeg("leaving: Weaver removes a torrent qbt-a is taking")()
	fix, err := s.fixture(Spec{Name: "leaving", Format: V1, Piece: 64 << 10, Files: twoFiles(4<<20, 4<<20), Announce: announceURL(trackerHost)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	t, err := s.toWeaver(ctx, e, "qbt-b-to-weaver", fix, s.qb)
	id := 0
	if t != nil {
		id = t.ID
	}
	defer s.clear(ctx, e, hash)
	if err != nil {
		s.clear(ctx, e, hash, id)
		return err
	}
	if err := s.qb.drop(ctx, hash); err != nil {
		return err
	}
	up := int64(128 << 10)
	if err := s.w.rates(t.ID, &up, nil); err != nil {
		return err
	}
	if err := s.qa.addFile(ctx, fix.TorrentPath, false); err != nil {
		return err
	}
	if err := waitFor(ctx, "qbt-a takes bytes from Weaver", func() (bool, string, error) {
		n, _, err := s.qbtFromWeaver(ctx, s.qa, hash)
		return n > 0, "", err
	}); err != nil {
		return err
	}
	mark, err := s.tr.mark(ctx)
	if err != nil {
		return err
	}
	if err := s.w.remove(t.ID); err != nil {
		return err
	}
	var tevents []trackerEvent
	var peers map[string]qbtPeer
	err = waitFor(ctx, "the tracker logs Weaver's stopped and qbt-a drops Weaver", func() (bool, string, error) {
		var err error
		if tevents, _, err = s.tr.events(ctx, mark); err != nil {
			return false, "", err
		}
		if peers, err = s.qa.peers(ctx, hash); err != nil {
			return false, "", err
		}
		v := LeftCleanly(tevents, hash, s.w.ip, peers)
		if v != nil {
			return false, v.Error(), nil
		}
		return true, "", nil
	})
	e.json("leaving.json", map[string]any{"tracker": tevents, "qbt_a_peers": peers})
	return err
}

// ---- 11. verified data only ----

// checkVerifiedOnly: after one piece of Weaver's copy is overwritten and
// Weaver rechecks, qbt-b takes the torrent from Weaver alone; it must
// complete every other piece, never the damaged one, and waste nothing.
func checkVerifiedOnly(ctx context.Context, s *swarm, e *evidence) error {
	defer startLeg("verified-only: qbt-b takes a damaged copy from Weaver")()
	fix, err := s.fixture(Spec{Name: "verified", Format: V1, Piece: 64 << 10, Files: twoFiles(2<<20, 2<<20), Announce: announceURL(trackerHost)})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	t, err := s.toWeaver(ctx, e, "qbt-a-to-weaver", fix, s.qa)
	id := 0
	if t != nil {
		id = t.ID
	}
	defer s.clear(ctx, e, hash, id)
	if err != nil {
		return err
	}
	if err := s.qa.drop(ctx, hash); err != nil {
		return err
	}
	path, err := s.weaverFilePath(ctx, t, fix, 1)
	if err != nil {
		return err
	}
	const off = 3*64<<10 + 100
	damaged := map[int]bool{fix.PieceOf(1, off): true}
	if _, err := execIn(ctx, s.w.ctr, []byte(strings.Repeat("\xff", 64)), "dd", "of="+path, "bs=1", fmt.Sprintf("seek=%d", off), "conv=notrunc", "status=none"); err != nil {
		return fmt.Errorf("damaging %s: %w", path, err)
	}
	if err := s.w.recheck(t.ID); err != nil {
		return err
	}
	if _, err := s.w.wait(ctx, t.ID, "finds the damage", func(t *wTorrent) bool {
		return t.State != "CHECKING_FILES" && t.HaveBytes < t.TotalBytes
	}); err != nil {
		return err
	}
	main, lpeers, err := s.qb.logMark(ctx)
	if err != nil {
		return err
	}
	if err := s.qb.addFile(ctx, fix.TorrentPath, false); err != nil {
		return err
	}
	var states []int
	if err := waitFor(ctx, "qbt-b holds every piece Weaver holds", func() (bool, string, error) {
		states, err = s.qb.pieceStates(ctx, hash)
		return AllButDamaged(states, damaged), "", err
	}); err != nil {
		return err
	}
	wasted, err := s.qb.wasted(ctx, hash)
	if err != nil {
		return err
	}
	bans, _, err := s.qbtLogs(ctx, s.qb, main, lpeers)
	if err != nil {
		return err
	}
	e.json("verified.json", map[string]any{"damaged": damaged, "piece_states": states, "wasted": wasted, "bans": bans})
	return VerifiedOnly(states, damaged, wasted, bans, s.w.ip)
}

// ---- 12. created torrents ----

func checkCreated(ctx context.Context, s *swarm, e *evidence) error {
	return errors.Join(s.weaverMakes(ctx, e), s.qbtMakes(ctx, e))
}

// weaverMakes: Weaver makes a hybrid torrent of a folder mounted into its
// container and seeds it with super-seeding on; qbt-b and qbt-c load
// Weaver's .torrent and take it whole.
func (s *swarm) weaverMakes(ctx context.Context, e *evidence) error {
	defer startLeg("created-torrents: Weaver makes and super-seeds a hybrid")()
	src, err := s.fixture(Spec{Name: "weaver-made", Format: V1, Piece: 64 << 10, Files: twoFiles(3<<20, 2<<20)})
	if err != nil {
		return err
	}
	if err := place(src, filepath.Join(s.cfg.RunDir, dirWeaver)); err != nil {
		return err
	}
	job, err := s.w.createTorrent(src.Spec.Name, weaverSrc+"/"+src.Spec.Name, "HYBRID", []string{announceURL(trackerHost)})
	if err != nil {
		return err
	}
	var j *uploadJob
	if err := waitFor(ctx, "Weaver makes the torrent", func() (bool, string, error) {
		j, err = s.w.uploadJob(job)
		if err != nil || j == nil {
			return false, "", err
		}
		if j.Status == "FAILED" || j.Status == "CANCELLED" {
			return false, j.Status, settled(fmt.Errorf("upload job %d %s: %v %v", job, j.Status, deref(j.ErrorCode), deref(j.ErrorText)))
		}
		return j.Torrent != nil && j.Torrent.SeedID != nil && j.Torrent.V1 != nil, j.Status, nil
	}); err != nil {
		return err
	}
	e.json("upload-job.json", j)
	// qBittorrent lists a hybrid under its v2 hash cut to 20 bytes
	// (infohash.cpp InfoHash::toTorrentID, get_best) and torrents/info
	// filters on that id (torrentfilter.cpp matchHash), not on v1.
	seedID, hash := *j.Torrent.SeedID, strings.ToLower(*j.Torrent.V1)
	if j.Torrent.V2 != nil && len(*j.Torrent.V2) >= 40 {
		hash = strings.ToLower(*j.Torrent.V2)[:40]
	}
	defer s.clear(ctx, e, hash, seedID)
	raw, err := s.w.madeTorrent(job)
	if err != nil {
		return err
	}
	made := filepath.Join(src.Dir, "weaver-made.torrent")
	if err := os.WriteFile(made, raw, 0o644); err != nil {
		return err
	}
	if _, err := s.w.wait(ctx, seedID, "seeds what it made", (*wTorrent).complete); err != nil {
		return err
	}
	if err := s.w.superSeed(seedID, true); err != nil {
		return err
	}
	var errs []error
	for _, q := range []*qbt{s.qb, s.qc} {
		if err := q.addFile(ctx, made, false); err != nil {
			return err
		}
	}
	for _, q := range []*qbt{s.qb, s.qc} {
		if _, err := q.wait(ctx, hash, "takes Weaver's torrent", complete); err != nil {
			errs = append(errs, err)
			continue
		}
		errs = append(errs, wrap(q.name, Transfer(TransferEvidence{Want: src.FileSHA256, Got: hashesIn(src, q.dir)})))
	}
	wt, _ := s.w.torrent(seedID)
	e.json("weaver-seed.json", wt)
	if wt == nil || !wt.SuperSeeding {
		errs = append(errs, errors.New("Weaver's seed does not report super-seeding on"))
	}
	return errors.Join(errs...)
}

// qbtMakes: qbt-a's torrent creator makes a v2 torrent of a folder it holds
// and seeds it; Weaver takes it from that .torrent.
func (s *swarm) qbtMakes(ctx context.Context, e *evidence) error {
	defer startLeg("created-torrents: qbt-a makes a v2 torrent, Weaver takes it")()
	src, err := s.fixture(Spec{Name: "qbt-made", Format: V1, Piece: 64 << 10, Files: twoFiles(3<<20, 2<<20)})
	if err != nil {
		return err
	}
	if err := place(src, s.qa.dir); err != nil {
		return err
	}
	task, err := s.qa.createTorrent(ctx, "/qbittorrent-downloads/"+src.Spec.Name, "v2", []string{announceURL(trackerHost)}, true)
	if err != nil {
		return err
	}
	if err := waitFor(ctx, "qbt-a makes the torrent", func() (bool, string, error) {
		st, msg, err := s.qa.creatorStatus(ctx, task)
		if err != nil {
			return false, "", err
		}
		if st == "Failed" {
			return false, st, settled(fmt.Errorf("torrentcreator: %s", msg))
		}
		return st == "Finished", st, nil
	}); err != nil {
		return err
	}
	raw, err := s.qa.creatorFile(ctx, task)
	if err != nil {
		return err
	}
	made := filepath.Join(src.Dir, "qbt-made.torrent")
	if err := os.WriteFile(made, raw, 0o644); err != nil {
		return err
	}
	t, err := s.w.submitFile(made)
	if err != nil {
		return err
	}
	hash := ""
	if t.V2 != nil {
		hash = strings.ToLower(*t.V2)[:40]
	}
	defer s.clear(ctx, e, hash, t.ID)
	wt, err := s.w.wait(ctx, t.ID, "takes qbt-a's torrent", (*wTorrent).complete)
	e.json("weaver.json", wt)
	if err != nil {
		return err
	}
	if wt.V2 == nil {
		return errors.New("Weaver reports no v2 infohash for qBittorrent's v2 torrent")
	}
	got, err := s.weaverFiles(ctx, wt, src)
	if err != nil {
		return err
	}
	return Transfer(TransferEvidence{Want: src.FileSHA256, Got: got})
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// ---- 13. SSL torrents ----

// checkSSL: a torrent carrying ssl-cert on tracker-ssl. Weaver's identity
// comes from a tracker rule for that host. Weaver takes it from qbt-a over
// TLS, qbt-b takes it from Weaver over TLS, and qbt-c with a certificate of
// another root is refused as leecher and as seeder.
func checkSSL(ctx context.Context, s *swarm, e *evidence) error {
	pkiDir := filepath.Join(s.cfg.RunDir, dirFixtures, "ssl-pki")
	const name = "ssl"
	pki, err := trackerrig.WritePKI(pkiDir, name)
	if err != nil {
		return err
	}
	ca, err := os.ReadFile(pki.CA)
	if err != nil {
		return err
	}
	dh, err := os.ReadFile(pki.DHParams)
	if err != nil {
		return err
	}
	read := func(role string) (string, string, error) {
		id, ok := pki.Peers[role]
		if !ok {
			return "", "", fmt.Errorf("no %s identity", role)
		}
		c, err := os.ReadFile(id.Cert)
		if err != nil {
			return "", "", err
		}
		k, err := os.ReadFile(id.Key)
		return string(c), string(k), err
	}
	cCert, cKey, err := read("client")
	if err != nil {
		return err
	}
	if err := s.w.saveRule(sslRule(cCert, cKey)); err != nil {
		return fmt.Errorf("Weaver's SSL tracker rule: %w", err)
	}
	for _, q := range []*qbt{s.qa, s.qb, s.qc} {
		if err := q.api.SetPreferences(ctx, map[string]any{"ssl_enabled": true, "ssl_listen_port": qbtSSLPort}); err != nil {
			return err
		}
	}
	defer func() {
		for _, q := range []*qbt{s.qa, s.qb, s.qc} {
			_ = q.api.SetPreferences(ctx, map[string]any{"ssl_enabled": false})
		}
	}()
	var errs []error

	// a) qbt-a seeds, Weaver takes it over TLS.
	endLeg := startLeg("ssl: qbt-a seeds, Weaver takes it over TLS")
	defer func() { endLeg() }()
	fix, err := s.fixture(Spec{Name: name, Format: V1, Piece: 64 << 10, Files: twoFiles(2<<20, 2<<20), Announce: announceURL(trackerSSLHost), SSLCert: ca})
	if err != nil {
		return err
	}
	hash := fix.V1Hash
	if err := place(fix, s.qa.dir); err != nil {
		return err
	}
	mark, err := s.tr.mark(ctx)
	if err != nil {
		return err
	}
	// Each leg judges only the connections it caused: earlier checks left
	// plaintext handshakes between these peers in the capture.
	cmark, err := s.eventMark()
	if err != nil {
		return err
	}
	if err := s.sslAdd(ctx, s.qa, fix.TorrentPath, hash, pki, "seeder", string(dh), true); err != nil {
		return err
	}
	if _, err := s.qa.wait(ctx, hash, "seeds the SSL torrent", complete); err != nil {
		return err
	}
	if err := s.trackerKnows(ctx, mark, s.qa.name, s.qa.ip, fix); err != nil {
		return err
	}
	t, err := s.weaverHolds(ctx, fix.TorrentPath, fix)
	id := 0
	if t != nil {
		id = t.ID
	}
	defer s.clear(ctx, e, hash, id)
	if err != nil {
		return err
	}
	events, _ := s.since(cmark)
	got, err := s.weaverFiles(ctx, t, fix)
	if err != nil {
		return err
	}
	errs = append(errs, wrap("qbt-a to Weaver", Transfer(TransferEvidence{Want: fix.FileSHA256, Got: got})),
		wrap("qbt-a to Weaver", TLSOnly(events, s.w.ip, s.qa.ip)))
	if err := s.qa.drop(ctx, hash); err != nil {
		return err
	}

	// b) qbt-b takes it from Weaver over TLS.
	endLeg()
	endLeg = startLeg("ssl: qbt-b takes it from Weaver over TLS")
	if cmark, err = s.eventMark(); err != nil {
		return err
	}
	if err := s.sslAdd(ctx, s.qb, fix.TorrentPath, hash, pki, "leecher", string(dh), false); err != nil {
		return err
	}
	if _, err := s.qb.wait(ctx, hash, "takes the SSL torrent from Weaver", complete); err != nil {
		errs = append(errs, err)
	} else {
		events, _ = s.since(cmark)
		errs = append(errs, wrap("Weaver to qbt-b", Transfer(TransferEvidence{Want: fix.FileSHA256, Got: hashesIn(fix, s.qb.dir)})),
			wrap("Weaver to qbt-b", TLSOnly(events, s.w.ip, s.qb.ip)))
	}
	if err := s.qb.drop(ctx, hash); err != nil {
		return err
	}

	// c) qbt-c, foreign root, as leecher of Weaver's seed: it dials Weaver,
	// and Weaver must refuse it.
	endLeg()
	endLeg = startLeg("ssl: Weaver refuses qbt-c's foreign certificate as leecher")
	if cmark, err = s.eventMark(); err != nil {
		return err
	}
	if err := s.sslAdd(ctx, s.qc, fix.TorrentPath, hash, pki, "leecher-foreign", string(dh), false); err != nil {
		return err
	}
	if err := s.qc.api.AddPeers(ctx, hash, peerAddr(s.w.ip, weaverSSL)); err != nil {
		return err
	}
	err = waitFor(ctx, "Weaver refuses qbt-c's foreign certificate", func() (bool, string, error) {
		events, err = s.since(cmark)
		if err != nil {
			return false, "", err
		}
		v := TLSRefused(events, s.qc.ip, s.w.ip)
		if v != nil {
			return false, v.Error(), nil
		}
		return true, "", nil
	})
	errs = append(errs, wrap("foreign leecher", err))
	if qt, _ := s.qc.torrent(ctx, hash); qt != nil && qt.Completed > 0 {
		errs = append(errs, fmt.Errorf("foreign leecher: qbt-c holds %d bytes", qt.Completed))
	}
	if err := s.qc.drop(ctx, hash); err != nil {
		return err
	}

	endLeg()
	endLeg = startLeg("ssl: Weaver refuses qbt-c's foreign certificate as seeder")
	// d) qbt-c, foreign root, seeds a second SSL torrent of the same root
	// and name (another payload, so another infohash; libtorrent matches a
	// peer certificate's names against the torrent's name) that only it
	// holds; Weaver dials it and must refuse it.
	fix2, err := s.fixture(Spec{Name: name, Seed: "swarm-ssl-foreign-seed", Format: V1, Piece: 64 << 10, Files: twoFiles(1<<20, 1<<20), Announce: announceURL(trackerSSLHost), SSLCert: ca})
	if err != nil {
		return err
	}
	hash2 := fix2.V1Hash
	if err := place(fix2, s.qc.dir); err != nil {
		return err
	}
	if mark, err = s.tr.mark(ctx); err != nil {
		return err
	}
	if cmark, err = s.eventMark(); err != nil {
		return err
	}
	if err := s.sslAdd(ctx, s.qc, fix2.TorrentPath, hash2, pki, "leecher-foreign", string(dh), true); err != nil {
		return err
	}
	if err := s.trackerKnows(ctx, mark, s.qc.name, s.qc.ip, fix2); err != nil {
		return err
	}
	t2, err := s.w.submitFile(fix2.TorrentPath)
	if err != nil {
		return err
	}
	defer s.clear(ctx, e, hash2, t2.ID)
	err = waitFor(ctx, "Weaver refuses qbt-c's foreign seeder certificate", func() (bool, string, error) {
		events, err = s.since(cmark)
		if err != nil {
			return false, "", err
		}
		v := TLSRefused(events, s.w.ip, s.qc.ip)
		if v != nil {
			return false, v.Error(), nil
		}
		return true, "", nil
	})
	errs = append(errs, wrap("foreign seeder", err))
	if qt, _ := s.qc.torrent(ctx, hash2); qt != nil && qt.Uploaded > 0 {
		errs = append(errs, fmt.Errorf("foreign seeder: qbt-c uploaded %d bytes", qt.Uploaded))
	}
	events, _ = s.events()
	e.json("tls.json", filterKinds(events, "tls", "tls_close", "handshake"))
	return errors.Join(errs...)
}

// sslAdd adds an SSL torrent to q stopped, sets its certificate for the
// role, and starts it (qBittorrent torrents/setSSLParameters).
func (s *swarm) sslAdd(ctx context.Context, q *qbt, path, hash string, pki *trackerrig.SSLPKI, role, dh string, seed bool) error {
	id, ok := pki.Peers[role]
	if !ok {
		return fmt.Errorf("no %s identity", role)
	}
	c, err := os.ReadFile(id.Cert)
	if err != nil {
		return err
	}
	k, err := os.ReadFile(id.Key)
	if err != nil {
		return err
	}
	if err := q.api.AddTorrentFile(ctx, path, seed, true); err != nil {
		return err
	}
	if _, err := q.wait(ctx, hash, "lists "+hash, func(*qbtTorrent) bool { return true }); err != nil {
		return err
	}
	if err := q.api.SetSSLParameters(ctx, hash, string(c), string(k), dh); err != nil {
		return err
	}
	return q.api.Start(ctx, hash)
}

// ---- the closed network ----

func checkNetwork(s *swarm, e *evidence) error {
	events, err := s.events()
	if err != nil {
		return err
	}
	leaks, contacts := ClosedNetwork(events, s.weaverIPs, s.nets, s.known)
	nets := make([]string, len(s.nets))
	for i, n := range s.nets {
		nets[i] = n.String()
	}
	// The peer Transmission's capture, read the same way: anything it sent
	// outside the swarm subnets, BitTorrent and DHT included, is listed for
	// review and does not fail the gate. An outside address the on-link
	// default route sends to is never answered by ARP, so such an attempt
	// shows here only if its packet reached the wire.
	trOutside := map[string]any{"ip": s.tm.ip}
	if trEvents, err := readEvents(s.trCapturePath()); err != nil {
		trOutside["error"] = err.Error()
	} else {
		trLeaks, trContacts := ClosedNetwork(trEvents, []string{s.tm.ip}, s.nets, s.known)
		trOutside["swarm_traffic"] = trLeaks
		trOutside["contacts"] = trContacts
	}
	e.json("outside_contacts.json", map[string]any{
		"note":         "destinations outside the swarm network Weaver opened a flow to; listed for review, not a failure",
		"weaver_ips":   s.weaverIPs,
		"swarm_subnet": nets,
		"contacts":     contacts,
		// The DHT-only nodes sit on the swarm subnet: in-swarm addresses.
		"swarm_dht_nodes": s.dhtNodeIPs,
		"transmission":    trOutside,
	})
	e.json("leaks.json", leaks)
	if len(leaks) > 0 {
		return fmt.Errorf("%d BitTorrent, DHT, tracker or web-seed packets left the swarm network: %s", len(leaks), strings.Join(leaks[:min(len(leaks), 5)], "; "))
	}
	return nil
}
