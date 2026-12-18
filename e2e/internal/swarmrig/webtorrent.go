// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// webTorrentRoles is every container of the WebTorrent swarm in address
// order: role i is at webTorrentIP(i) in docker-compose.webtorrent.yml and in
// services/webtorrent/tracker.mjs.
var webTorrentRoles = []string{"weaver", "tracker", "js-seed", "qbt-fetch", "qbt-seed", "js-fetch"}

// The swarm's tracker and STUN responder, both in the tracker container.
const (
	webTorrentAnnounce = "ws://192.88.99.3:9367/announce"
	webTorrentSTUN     = "192.88.99.3:3478"
)

func webTorrentIP(i int) string { return fmt.Sprintf("192.88.99.%d", i+2) }

func webTorrentService(role string) string {
	if role == "weaver" {
		return svcWeaver
	}
	return "wt-" + role
}

// webTorrentSettings is Weaver's torrent settings for the swarm: WebRTC on
// with the swarm's STUN responder, and no discovery but the tracker.
func webTorrentSettings() map[string]any {
	return map[string]any{
		"enabled": true, "dht": false, "pex": false, "lsd": false, "upnp": false,
		"webrtc": true, "stunServer": webTorrentSTUN, "peerUtp": false, "peerTcp": true, "sslEnabled": false,
	}
}

// announceCounters is what one announce reported.
type announceCounters struct{ Left, Downloaded, Uploaded int64 }

// webTorrentPeer is what the tracker received from one container for one
// torrent. It counts wire messages only, not the stops the tracker library
// makes up when a socket closes. Started, Completed and Stopped are the
// counters of the last announce with that event.
type webTorrentPeer struct {
	Starts, Completions, Stops, Offers, Answers, Scrapes int
	Started, Completed, Stopped                          *announceCounters
	PeerID                                               string
	WrongIdentity, BadSequence, Closed                   bool
}

// reported is whether a held the counters given.
func reported(a *announceCounters, left, downloaded, uploaded int64) bool {
	return a != nil && *a == announceCounters{Left: left, Downloaded: downloaded, Uploaded: uploaded}
}

type webTorrentProof struct {
	Seed, Recipient, InfoHash               string
	Size, Received, Sent                    int64
	Expected, WeaverSHA256, RecipientSHA256 string
	Events                                  map[string]webTorrentPeer
}

func (p webTorrentProof) verify() error {
	seed, w, fetch := p.Events[p.Seed], p.Events["weaver"], p.Events[p.Recipient]
	switch {
	case len(p.Events) != 3 || seed.Starts == 0 || !seed.Closed || fetch.Starts == 0 || fetch.Completions == 0:
		return errors.New("missing seed departure or recipient completion")
	case seed.Answers == 0 || w.Offers == 0 || w.Answers == 0 || fetch.Offers == 0:
		return errors.New("missing WebRTC signalling on a transfer")
	case w.BadSequence || w.WrongIdentity || w.PeerID == "" || w.Scrapes != 0 ||
		w.Starts != 1 || w.Completions != 1 || w.Stops != 1:
		return fmt.Errorf("unexpected Weaver identity, scrape or event count: %+v", w)
	// Weaver starts empty, completes before the recipient joins, and
	// uploads one copy to the recipient before it is removed.
	case p.Size <= 0 || !reported(w.Started, p.Size, 0, 0) || !reported(w.Completed, 0, p.Size, 0) ||
		!reported(w.Stopped, 0, p.Size, p.Size):
		return fmt.Errorf("incorrect Weaver announce accounting for %d bytes: started %+v completed %+v stopped %+v",
			p.Size, w.Started, w.Completed, w.Stopped)
	case p.Received < p.Size || p.Sent < p.Size:
		return errors.New("WebRTC stream counters do not cover both transfers")
	case p.Expected == "" || p.WeaverSHA256 != p.Expected || p.RecipientSHA256 != p.Expected:
		return errors.New("SHA-256 mismatch on relay")
	}
	return nil
}

type webTorrentRig struct {
	*swarm
	ids         map[string]string
	streamBytes func() (received, sent int64, err error)
}

// RunWebTorrent swaps two independent implementations between transfers.
// Only the originating client gets payload bytes. The final downloader is
// started after that container exits, so it can only get pieces from Weaver.
func RunWebTorrent(ctx context.Context, cfg Config, streamBytes func() (received, sent int64, err error)) (err error) {
	r := &webTorrentRig{swarm: &swarm{cfg: cfg}, ids: map[string]string{}, streamBytes: streamBytes}
	if err := r.checkNetwork(ctx); err != nil {
		return err
	}
	if err := r.ready(ctx, "tracker", "-f", "/tmp/current"); err != nil {
		return err
	}
	out := filepath.Join(cfg.Out, "webtorrent")
	if err := os.MkdirAll(out, 0755); err != nil {
		return err
	}
	// Everything the tracker received, kept whatever the outcome.
	defer func() {
		raw, e := execIn(context.WithoutCancel(ctx), r.ids["tracker"], nil, "cat", "/tmp/current")
		if e == nil {
			e = os.WriteFile(filepath.Join(out, "tracker.json"), raw, 0644)
		}
		err = errors.Join(err, e)
	}()
	r.w = &weaver{api: cfg.Weaver, ctr: r.ids["weaver"]}
	if err := r.w.settings(webTorrentSettings()); err != nil {
		return err
	}
	if err := r.relay(ctx, "js-seed", "qbt-fetch"); err != nil {
		return fmt.Errorf("WebTorrent to qBittorrent: %w", err)
	}
	if err := r.relay(ctx, "qbt-seed", "js-fetch"); err != nil {
		return fmt.Errorf("qBittorrent to WebTorrent: %w", err)
	}
	return nil
}

func (r *webTorrentRig) checkNetwork(ctx context.Context) error {
	var bridge string
	for i, role := range webTorrentRoles {
		service := webTorrentService(role)
		id, err := r.cfg.Host.ContainerID(service)
		if err != nil {
			return err
		}
		nets, err := networks(ctx, id)
		if err != nil {
			return err
		}
		name, ip, ok := networkNamed(nets, "wt")
		if !ok || ip != webTorrentIP(i) || (i > 0 && (name != bridge || len(nets) != 1)) {
			return fmt.Errorf("%s is not on the expected isolated swarm network", service)
		}
		bridge = name
		r.ids[role] = id
	}
	internal, err := engineOut(ctx, "network", "inspect", "-f", "{{.Internal}}", bridge)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(internal)) != "true" {
		return errors.New("WebTorrent bridge must be internal")
	}
	return nil
}

func (r *webTorrentRig) running(ctx context.Context, role string) error {
	running, err := engineOut(ctx, "inspect", "-f", "{{.State.Running}}", r.ids[role])
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(running)) != "true" {
		return settled(fmt.Errorf("%s exited early", role))
	}
	return nil
}

func (r *webTorrentRig) ready(ctx context.Context, role, kind, path string) error {
	return waitFor(ctx, role+" ready", func() (bool, string, error) {
		_, err := execIn(ctx, r.ids[role], nil, "test", kind, path)
		if err != nil {
			if e := r.running(ctx, role); e != nil {
				return false, "", e
			}
		}
		return err == nil, "", err
	})
}

func (r *webTorrentRig) start(ctx context.Context, role string, f *Fixture) error {
	id := r.ids[role]
	if err := r.ready(ctx, role, "-p", "/tmp/begin"); err != nil {
		return err
	}
	copyFile := func(src, dst string) error {
		data, err := os.ReadFile(src)
		if err != nil {
			return err
		}
		_, err = execIn(ctx, id, data, "sh", "-ec", `cat > "$1"`, "sh", dst)
		return err
	}
	if err := copyFile(f.TorrentPath, "/tmp/fixture.torrent"); err != nil {
		return err
	}
	if strings.HasSuffix(role, "-seed") {
		if err := copyFile(filepath.Join(f.Dir, f.Spec.Name), "/tmp/data/"+f.Spec.Name); err != nil {
			return err
		}
	} else if _, err := execIn(ctx, id, nil, "sh", "-ec", `test -z "$(ls -A /tmp/data)"`); err != nil {
		return err
	}
	_, err := execIn(ctx, id, nil, "sh", "-ec", "echo start >/tmp/begin")
	return err
}

func (r *webTorrentRig) observe(ctx context.Context, p *webTorrentProof, role, event string, ready func(webTorrentPeer) bool) error {
	return waitFor(ctx, role+" "+event, func() (bool, string, error) {
		raw, err := execIn(ctx, r.ids["tracker"], nil, "cat", "/tmp/current")
		if err != nil {
			if e := r.running(ctx, "tracker"); e != nil {
				return false, "", e
			}
			return false, "", err
		}
		var all map[string]map[string]webTorrentPeer
		if err := json.Unmarshal(raw, &all); err != nil {
			return false, "", settled(err)
		}
		// tracker.mjs files a scrape that names no torrent under "*".
		if n := all["*"]["weaver"].Scrapes; n > 0 {
			return false, "", settled(fmt.Errorf("Weaver sent %d scrapes that name no torrent", n))
		}
		p.Events = all[p.InfoHash]
		peer := p.Events[role]
		if ready(peer) {
			return true, "", nil
		}
		if event != "disconnected" {
			return false, fmt.Sprint(p.Events), r.running(ctx, role)
		}
		return false, fmt.Sprint(p.Events), nil
	})
}

func (r *webTorrentRig) relay(ctx context.Context, seed, recipient string) (err error) {
	name := "from-" + seed + ".bin"
	f, err := Build(filepath.Join(r.cfg.RunDir, seed), Spec{Name: name, Seed: seed, Piece: 64 << 10, Format: V1,
		Files: []FileSpec{{Path: name, Size: 4<<20 + 119}}, Announce: webTorrentAnnounce})
	if err != nil {
		return err
	}
	p := webTorrentProof{Seed: seed, Recipient: recipient, Size: f.TotalBytes, InfoHash: f.V1Hash, Expected: f.FileSHA256[name]}
	defer func() {
		data, e := json.MarshalIndent(p, "", "  ")
		if e == nil {
			e = os.WriteFile(filepath.Join(r.cfg.Out, "webtorrent", seed+".json"), data, 0644)
		}
		err = errors.Join(err, e)
	}()
	received, sent, err := r.streamBytes()
	if err != nil {
		return err
	}
	if err := r.start(ctx, seed, f); err != nil {
		return err
	}
	if err := r.observe(ctx, &p, seed, "started", func(a webTorrentPeer) bool { return a.Starts > 0 }); err != nil {
		return err
	}
	t, err := r.weaverHolds(ctx, f.TorrentPath, f)
	if err != nil {
		return err
	}
	if t.V1 == nil || !strings.EqualFold(*t.V1, f.V1Hash) || t.TotalBytes != p.Size || t.StorageDir == nil {
		return errors.New("unexpected Weaver torrent")
	}
	path, err := r.weaverFilePath(ctx, t, f, 0)
	if err != nil {
		return err
	}
	p.WeaverSHA256, err = r.w.fileSHA256(ctx, path)
	if err != nil {
		return err
	}
	if p.WeaverSHA256 != p.Expected {
		return errors.New("Weaver file SHA-256 mismatch")
	}
	completed := func(a webTorrentPeer) bool { return a.Completions > 0 }
	if err := r.observe(ctx, &p, "weaver", "completed", completed); err != nil {
		return err
	}
	if _, err := engineOut(ctx, "stop", r.ids[seed]); err != nil {
		return err
	}
	if err := r.observe(ctx, &p, seed, "disconnected", func(a webTorrentPeer) bool { return a.Closed }); err != nil {
		return err
	}

	if err := r.start(ctx, recipient, f); err != nil {
		return err
	}
	if err := r.observe(ctx, &p, recipient, "completed", completed); err != nil {
		return err
	}
	raw, err := execIn(ctx, r.ids[recipient], nil, "sha256sum", "/tmp/data/"+name)
	if err != nil {
		return err
	}
	p.RecipientSHA256, _, _ = strings.Cut(string(raw), " ")
	if _, err := r.w.wait(ctx, t.ID, "uploaded "+name, func(t *wTorrent) bool { return t.Uploaded >= p.Size }); err != nil {
		return err
	}
	// A WS announce alone does not establish the transport of the payload.
	if err := waitFor(ctx, "WebRTC stream bytes for "+name, func() (bool, string, error) {
		in, out, err := r.streamBytes()
		if err != nil {
			return false, "", err
		}
		p.Received, p.Sent = in-received, out-sent
		return p.Received >= p.Size && p.Sent >= p.Size, fmt.Sprintf("received=%d sent=%d", p.Received, p.Sent), nil
	}); err != nil {
		return err
	}
	if err := r.w.remove(t.ID); err != nil {
		return err
	}
	if err := r.observe(ctx, &p, "weaver", "stopped", func(a webTorrentPeer) bool { return a.Stops > 0 }); err != nil {
		return err
	}
	return p.verify()
}
