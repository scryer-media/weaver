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

// The tracker records wire announces, not disconnects reported as stops.
type webTorrentPeer struct {
	Starts, Completions, Stops, Offers, Answers int
	Initial, Left, Downloaded, Uploaded         int64
	WrongIdentity, BadSequence, Closed          bool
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
	case w.BadSequence || w.WrongIdentity || w.Starts != 1 || w.Completions != 1 || w.Stops != 1:
		return fmt.Errorf("unexpected Weaver identity or event count: %+v", w)
	case p.Size <= 0 || w.Initial != p.Size || w.Left != 0 || w.Downloaded != p.Size || w.Uploaded != p.Size:
		return fmt.Errorf("incorrect Weaver announce accounting for %d bytes: %+v", p.Size, w)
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
func RunWebTorrent(ctx context.Context, cfg Config, streamBytes func() (received, sent int64, err error)) error {
	r := &webTorrentRig{swarm: &swarm{cfg: cfg}, ids: map[string]string{}, streamBytes: streamBytes}
	if err := r.checkNetwork(ctx); err != nil {
		return err
	}
	if err := r.ready(ctx, "tracker", "-f", "/tmp/current"); err != nil {
		return err
	}
	r.w = &weaver{api: cfg.Weaver, ctr: r.ids["weaver"]}
	if err := r.w.settings(map[string]any{
		"enabled": true, "dht": false, "pex": false, "lsd": false, "upnp": false,
		"webrtc": true, "stunServer": "192.88.99.3:3478", "peerUtp": false, "peerTcp": true, "sslEnabled": false,
	}); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(cfg.Out, "webtorrent"), 0755); err != nil {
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
	for i, role := range []string{"weaver", "tracker", "js-seed", "qbt-fetch", "qbt-seed", "js-fetch"} {
		service := "wt-" + role
		if role == "weaver" {
			service = svcWeaver
		}
		id, err := r.cfg.Host.ContainerID(service)
		if err != nil {
			return err
		}
		nets, err := networks(ctx, id)
		if err != nil {
			return err
		}
		name, ip, ok := networkNamed(nets, "wt")
		if !ok || ip != fmt.Sprintf("192.88.99.%d", i+2) || (i > 0 && (name != bridge || len(nets) != 1)) {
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
		Files: []FileSpec{{Path: name, Size: 4<<20 + 119}}, Announce: "ws://192.88.99.3:9367/announce"})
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
