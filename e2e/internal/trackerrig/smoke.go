// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type smokeCheck struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
	At     string `json:"at"`
	// NotCompared marks a comparison the run could not make (its evidence
	// was not captured). Its OK stays true so it does not fail the run; it
	// is not a pass, and the log shows it as "n/c", not "ok".
	NotCompared bool `json:"not_compared,omitempty"`
}

type smokeResult struct {
	Profile   string         `json:"profile"`
	Started   string         `json:"started"`
	Finished  string         `json:"finished"`
	Passed    bool           `json:"passed"`
	PlainMode string         `json:"plain_announce_mode"`
	Checks    []smokeCheck   `json:"checks"`
	Announces []announceLine `json:"lifecycle_announces"`
	// TrackerAnswers are the true tracker's decoded answers to the leecher.
	TrackerAnswers []string `json:"tracker_answers,omitempty"`
	// Table is the tracker's own record of the announces it accepted
	// (UNIT3D-Announce's announces table), read after its final flush.
	Table []tableAnnounce `json:"announces_table,omitempty"`
	// Controls are the control announces and the tracker's answers.
	Controls []controlAnnounce `json:"control_announces,omitempty"`
	// SeederAccepted is the tracker's own record that it accepted the
	// seeder's started announce before the leecher was added.
	SeederAccepted string `json:"seeder_accepted,omitempty"`
	Error          string `json:"error,omitempty"`
}

func (res *smokeResult) check(name string, ok bool, format string, args ...any) {
	c := smokeCheck{Name: name, OK: ok, Detail: fmt.Sprintf(format, args...), At: mdt(time.Now())}
	res.Checks = append(res.Checks, c)
	status := "ok  "
	if !ok {
		status = "FAIL"
	}
	logf("%s %s: %s", status, name, c.Detail)
}

// smoke brings the profile up and proves: the leecher downloads the private
// torrent through the tracker, the tracker log shows started, completed, a
// plain announce (profiles with plainAnnounce) and stopped under the right
// key, the seeder's BEP 10 handshake offers no ut_pex, and the private
// torrent never goes out on LSD while a public control torrent in the same
// client does. A tracker with its own announce record (UNIT3D) is then held
// to that record, with control announces that the record's rule checks must
// catch. Evidence is collected whether it passes or not.
func (r *rig) smoke(out, plainMode string, keep bool) (err error) {
	res := &smokeResult{Profile: r.spec.name, Started: mdt(time.Now()), PlainMode: plainMode}
	defer func() {
		if err != nil {
			res.Error = err.Error()
		}
		res.Finished = mdt(time.Now())
		res.Passed = err == nil
		for _, c := range res.Checks {
			if !c.OK {
				res.Passed = false
			}
		}
		if evErr := r.collectEvidence(out, res); evErr != nil {
			logf("evidence: %v", evErr)
		}
		if err == nil && !res.Passed {
			err = fmt.Errorf("smoke failed; see %s", filepath.Join(out, "smoke.json"))
		}
		if !keep {
			err = r.teardown(err)
		}
	}()

	if err := r.up(); err != nil {
		return err
	}
	s := r.state

	res.SeederAccepted = s.SeederAccepted
	leecher, err := r.webUI(r.ctx, "leecher")
	if err != nil {
		return err
	}
	if err := r.within(leecher.login); err != nil {
		return fmt.Errorf("leecher login: %w", err)
	}
	// The public control torrent first: LSD announces it, which proves the
	// capture sees LSD from this client.
	if err := r.within(func(ctx context.Context) error { return leecher.addTorrent(ctx, s.ControlTorrent, false) }); err != nil {
		return fmt.Errorf("leecher add control torrent: %w", err)
	}
	if err := r.within(func(ctx context.Context) error { return leecher.addTorrent(ctx, s.Torrents["leecher"], false) }); err != nil {
		return fmt.Errorf("leecher add: %w", err)
	}
	logf("leecher added %s; waiting for the download", s.InfoHash)
	var done qbitTorrent
	if err := r.within(func(ctx context.Context) (err error) {
		done, err = leecher.waitTorrent(ctx, s.InfoHash, "complete", func(t qbitTorrent) bool { return t.Progress >= 1 })
		return err
	}); err != nil {
		return err
	}
	res.check("leecher downloaded", true, "state %s progress %.0f%% at %s", done.State, done.Progress*100, mdt(time.Now()))
	sum, err := fileSHA1(filepath.Join(r.runDir, "leecher", "downloads", s.Payload))
	res.check("payload intact", err == nil && sum == s.SHA1, "leecher sha1 %s, generated %s (err %v)", sum, s.SHA1, err)

	key := s.Keys["leecher"]
	leecherPort := strconv.Itoa(leecherBTPort)
	// Every later lifecycle line must come from the same client session
	// (peer_id) as its started announce, and the started announce must carry
	// the leecher's listen port, so stray requests under the same key cannot
	// satisfy a step.
	started, err := r.waitAnnounce(func(a announceLine) bool { return a.Key == key && a.Event == "started" && a.Port == leecherPort })
	if err != nil {
		return err
	}
	res.Announces = append(res.Announces, started)
	completed, completedAt, err := r.waitAnnounceFrom(0, func(a announceLine) bool { return a.Key == key && a.PeerID == started.PeerID && a.Event == "completed" })
	if err != nil {
		return err
	}
	res.Announces = append(res.Announces, completed)
	last := completed
	plainAt := "not required"
	if r.spec.plainAnnounce {
		if plainMode == "reannounce" {
			if err := r.within(func(ctx context.Context) error { return leecher.reannounce(ctx, s.InfoHash) }); err != nil {
				return err
			}
		} else {
			logf("waiting for the leecher's own plain re-announce (libtorrent waits max(interval, min_announce_interval))")
		}
		// After the completed line in the log, a plain one in the same
		// millisecond included.
		plain, _, err := r.waitAnnounceFrom(completedAt+1, func(a announceLine) bool {
			return a.Key == key && a.PeerID == started.PeerID && a.Event == ""
		})
		if err != nil {
			return err
		}
		res.Announces = append(res.Announces, plain)
		last, plainAt = plain, mdt(plain.Time)
	}
	if err := r.within(func(ctx context.Context) error { return leecher.stop(ctx, s.InfoHash) }); err != nil {
		return err
	}
	stopped, err := r.waitAnnounce(func(a announceLine) bool {
		return a.Key == key && a.PeerID == started.PeerID && a.Event == "stopped" && !a.Time.Before(last.Time)
	})
	if err != nil {
		return err
	}
	res.Announces = append(res.Announces, stopped)
	res.check("lifecycle under the leecher key", true, "started %s, completed %s, plain %s, stopped %s",
		mdt(started.Time), mdt(completed.Time), plainAt, mdt(stopped.Time))

	seederKey := s.Keys["seeder"]
	sameTorrent := func(a announceLine) bool { return a.InfoHash == "" || strings.EqualFold(a.InfoHash, s.InfoHash) }
	seederStarted, err := r.waitAnnounce(func(a announceLine) bool { return a.Key == seederKey && a.Event == "started" && sameTorrent(a) })
	if err != nil {
		return err
	}
	res.Announces = append(res.Announces, seederStarted)

	// Control announces while the seeder is still in the swarm.
	if prober, ok := r.tracker.(controlProber); ok {
		if err := r.within(func(ctx context.Context) (err error) {
			res.Controls, err = prober.controlAnnounces(ctx, s.Keys["client"], s.InfoHash)
			return err
		}); err != nil {
			return fmt.Errorf("control announces: %w", err)
		}
	}

	prefs := map[string]map[string]bool{}
	seeder, err := r.webUI(r.ctx, "seeder")
	if err != nil {
		return err
	}
	for role, client := range map[string]*qbit{"seeder": seeder, "leecher": leecher} {
		var got map[string]bool
		if err := r.within(func(ctx context.Context) (err error) {
			if role == "seeder" {
				if err = client.login(ctx); err != nil {
					return err
				}
			}
			got, err = client.boolPrefs(ctx)
			return err
		}); err != nil {
			logf("%s discovery preferences unreadable: %v", role, err)
			continue
		}
		prefs[role] = got
	}

	// The seeder leaves the swarm, and its stopped announce reaches the
	// tracker log, before the capture ends or the log is read.
	if err := r.within(func(ctx context.Context) error { return seeder.stop(ctx, s.InfoHash) }); err != nil {
		return fmt.Errorf("seeder stop: %w", err)
	}
	seederStopped, err := r.waitAnnounce(func(a announceLine) bool {
		return a.Key == seederKey && a.PeerID == seederStarted.PeerID && a.Event == "stopped" && sameTorrent(a)
	})
	if err != nil {
		return err
	}
	res.Announces = append(res.Announces, seederStopped)

	// The LSD positive control: wait for the leecher's LSD announce of the
	// public control torrent in the live capture.
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, "LSD announce of the control torrent in the capture", 2*time.Second, func() (bool, error) {
			lines, err := r.readCapture()
			if err != nil {
				return false, err
			}
			for _, ev := range lines {
				if ev.Kind == "lsd" && lsdNames(ev, s.ControlInfoHash) {
					logf("LSD announce of the control torrent seen at %s", mdtStamp(ev.Time))
					return true, nil
				}
			}
			return false, nil
		})
	}); err != nil {
		return err
	}

	// Every verdict below is computed after the capture has ended: stop
	// ptr-capture (SIGTERM), let it drain the kernel buffer and write its final
	// stats line, then read the capture and the tracker log once.
	pex := map[string]bool{}
	for role, p := range prefs {
		pex[role] = p["pex"]
	}
	if err := r.stopCapture(); err != nil {
		return err
	}
	capture, err := r.readCapture()
	if err != nil {
		return fmt.Errorf("capture unreadable after stop: %w", err)
	}
	var requests []announceLine
	if err := r.within(func(ctx context.Context) (err error) {
		requests, err = r.tracker.announces(ctx)
		return err
	}); err != nil {
		return fmt.Errorf("tracker log unreadable after the capture stopped: %w", err)
	}
	route := routeFor(r.spec.name)
	checks, answers := judge(verdictInput{
		Profile:       r.spec.name,
		InfoHash:      s.InfoHash,
		Keys:          s.Keys,
		LeecherPeerID: started.PeerID,
		Requests:      requests,
		Capture:       capture,
		Route:         route,
		PEX:           pex,
		Prefs:         prefs,
		ControlHash:   s.ControlInfoHash,
		RequirePlain:  r.spec.plainAnnounce,
	})
	res.TrackerAnswers = answers
	if oracle, ok := r.tracker.(tableOracle); ok {
		// Read after the capture and the request log: the service is stopped
		// to flush, so nothing announces after this point.
		var rows []tableAnnounce
		if err := r.within(func(ctx context.Context) (err error) {
			rows, err = oracle.finalTable(ctx)
			return err
		}); err != nil {
			return fmt.Errorf("tracker announces table: %w", err)
		}
		res.Table = rows
		checks = append(checks, judgeTable(tableInput{
			Rows:          rows,
			Requests:      requests,
			Exchanges:     exchanges(capture, route),
			Passkeys:      s.Keys,
			InfoHash:      s.InfoHash,
			LeecherPeerID: started.PeerID,
			Controls:      res.Controls,
		})...)
	}
	for _, c := range checks {
		res.check(c.Name, c.OK, "%s", c.Detail)
	}
	return nil
}

// tableOracle is a tracker that keeps its own record of every announce it
// accepted; finalTable ends the tracker's run and returns that record whole.
type tableOracle interface {
	finalTable(ctx context.Context) ([]tableAnnounce, error)
}

// evidenceExtra is a tracker with evidence of its own beyond its logs.
type evidenceExtra interface {
	extraEvidence(ctx context.Context, out string) error
}

// stopCapture sends the capture service SIGTERM and waits for it to exit;
// the sniffer drains the kernel buffer and writes its final stats line before
// it exits, and judge refuses a capture without that line.
func (r *rig) stopCapture() error {
	logf("stopping the capture (SIGTERM, drain, final stats)")
	return r.within(func(ctx context.Context) error {
		id, err := r.container(ctx, captureService)
		if err != nil {
			return err
		}
		return r.stopGracefully(ctx, captureService, id)
	})
}

// stopGracefully stops a container with SIGTERM and requires exit code 0.
// stop's --timeout is the grace before SIGKILL, not a wait: the call returns
// once the container exits.
func (r *rig) stopGracefully(ctx context.Context, label, container string) error {
	if _, err := r.dockerOutput(ctx, "stop", "--timeout", "600", container); err != nil {
		return fmt.Errorf("stop %s: %w", label, err)
	}
	out, err := r.dockerOutput(ctx, "inspect", "--format", "{{.State.ExitCode}}", container)
	if err != nil {
		return err
	}
	if code := strings.TrimSpace(string(out)); code != "0" {
		return fmt.Errorf("%s exited %s after SIGTERM, not 0", label, code)
	}
	return nil
}

// routeFor is the request router for the sniffer's decoded tracker HTTP.
func routeFor(profile string) func([]string) (string, string) {
	switch profile {
	case "private-tracker-unit3d":
		return unit3dRoute
	case "private-tracker-ocelot":
		return ocelotRoute
	}
	return nil
}

// waitAnnounce waits for the first announce in the whole tracker log that
// match accepts.
func (r *rig) waitAnnounce(match func(announceLine) bool) (announceLine, error) {
	found, _, err := r.waitAnnounceFrom(0, match)
	return found, err
}

// announceMark is how many lines the tracker log holds now. Taken before an
// action, it marks where the lines the action causes begin: the log's own
// order, not the harness clock, which is not the tracker's.
func (r *rig) announceMark() (int, error) {
	var n int
	err := r.within(func(ctx context.Context) error {
		list, err := r.tracker.announces(ctx)
		n = len(list)
		return err
	})
	return n, err
}

// waitAnnounceFrom polls the tracker log every 2 s (a proxy log read is a
// full container log read) for the first announce at or past line mark that
// match accepts, and returns it with its line. To wait for a line after an
// anchor line, pass the anchor's line plus one.
func (r *rig) waitAnnounceFrom(mark int, match func(announceLine) bool) (announceLine, int, error) {
	var found announceLine
	at := -1
	err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, "tracker log line", 2*time.Second, func() (bool, error) {
			list, err := r.tracker.announces(ctx)
			if err != nil {
				return false, err
			}
			var ok bool
			found, at, ok = announceFrom(list, mark, match)
			return ok, nil
		})
	})
	return found, at, err
}

// announceFrom is the first announce of list at or past line mark that
// match accepts, with its line.
func announceFrom(list []announceLine, mark int, match func(announceLine) bool) (announceLine, int, bool) {
	for i := max(mark, 0); i < len(list); i++ {
		if a := list[i]; a.Action == "announce" && match(a) {
			return a, i, true
		}
	}
	return announceLine{}, -1, false
}

type sniffLine struct {
	Time      string `json:"time"`
	Kind      string `json:"kind"`
	Conn      string `json:"conn"`
	Src       string `json:"src"`
	Dst       string `json:"dst"`
	Plaintext *bool  `json:"plaintext"`
	// Reserved is a handshake's reserved bytes in hex; DHTBit its BEP 5 bit.
	Reserved string `json:"reserved"`
	DHTBit   *bool  `json:"dht_bit"`
	InfoHash string `json:"info_hash"`
	// InfoHashes is every infohash an LSD datagram names.
	InfoHashes []string         `json:"info_hashes"`
	PeerID     string           `json:"peer_id"`
	M          map[string]int64 `json:"m"`
	Client     string           `json:"client"`
	UTPex      *bool            `json:"ut_pex_offered"`
	URI        string           `json:"uri"`
	// RequestLine and HeaderLines are an HTTP request's first line and
	// header lines exactly as sent (order and letter case kept).
	RequestLine string         `json:"request_line"`
	HeaderLines []string       `json:"header_lines"`
	Status      int            `json:"status"`
	Answer      map[string]any `json:"answer"`
	// TLS is client_hello or server_hello on a "tls" line; SNI the name a
	// ClientHello gives; Bytes what a "tls_close" direction carried.
	TLS        string  `json:"tls"`
	SNI        string  `json:"sni"`
	TLSVersion string  `json:"tls_version"`
	Bytes      int     `json:"bytes"`
	Packets    *uint64 `json:"packets"`
	Drops      *uint64 `json:"drops"`
	Note       string  `json:"note"`
}

func (r *rig) readCapture() ([]sniffLine, error) {
	file, err := os.Open(filepath.Join(r.runDir, "capture", "sniff.jsonl"))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var out []sniffLine
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1<<20), 16<<20)
	for scanner.Scan() {
		var ev sniffLine
		if json.Unmarshal(scanner.Bytes(), &ev) == nil {
			out = append(out, ev)
		}
	}
	return out, scanner.Err()
}

// lsdNames reports whether an LSD datagram names infoHash.
func lsdNames(ev sniffLine, infoHash string) bool {
	if strings.EqualFold(ev.InfoHash, infoHash) {
		return true
	}
	for _, h := range ev.InfoHashes {
		if strings.EqualFold(h, infoHash) {
			return true
		}
	}
	return false
}

func isRigPeer(src, dst string) bool {
	for _, p := range []int{portOf(src), portOf(dst)} {
		if p == seederBTPort || p == leecherBTPort {
			return true
		}
	}
	return false
}

func portOf(addr string) int {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(port)
	return n
}

func fileSHA1(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	h := sha1.New()
	if _, err := io.Copy(h, file); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
