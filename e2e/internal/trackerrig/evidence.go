// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type manifestFile struct {
	Path   string `json:"path"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

type manifestContainer struct {
	Name        string   `json:"name"`
	Image       string   `json:"image"`
	ImageID     string   `json:"image_id"`
	RepoDigests []string `json:"repo_digests"`
	State       string   `json:"state"`
}

type evidenceManifest struct {
	Profile     string              `json:"profile"`
	CollectedAt string              `json:"collected_at"`
	TimeZone    string              `json:"time_zone"`
	RunDir      string              `json:"run_dir"`
	State       rigState            `json:"rig_state"`
	Containers  []manifestContainer `json:"containers"`
	Smoke       *smokeResult        `json:"smoke,omitempty"`
	Errors      []string            `json:"errors,omitempty"`
	Files       []manifestFile      `json:"files"`
}

// collectEvidence writes, with every passkey redacted, the tracker log(s), both qBittorrent logs, their
// torrents/info and torrents/trackers snapshots, the peer-wire capture and a
// manifest.json listing every file with its size and sha256.
func (r *rig) collectEvidence(out string, smoke *smokeResult) error {
	// Every engine call carries its own 2-minute bound (dockerOutput,
	// containerLogs); qBittorrent logins get 30 s each. No shared deadline, so
	// one slow call cannot starve the rest.
	ctx := context.Background()
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	m := evidenceManifest{Profile: r.spec.name, CollectedAt: mdt(time.Now()), TimeZone: "America/Denver", RunDir: r.runDir, State: r.state, Smoke: smoke}
	note := func(err error) {
		if err != nil {
			m.Errors = append(m.Errors, err.Error())
		}
	}

	// Tracker.
	for _, name := range r.spec.trackerLogContainers {
		raw, err := r.containerLogs(ctx, name)
		note(err)
		note(writeRedacted(filepath.Join(mkdir(out, "tracker"), name+".log"), raw))
	}
	if _, err := os.Stat(filepath.Join(r.runDir, "tracker", "wire.jsonl")); err == nil {
		note(copyRedacted(filepath.Join(r.runDir, "tracker", "wire.jsonl"), filepath.Join(out, "tracker", "wire.jsonl")))
	}
	if list, err := r.tracker.announces(ctx); err == nil {
		note(writeJSON(filepath.Join(out, "tracker", "announces.json"), redactAnnounces(list)))
	} else {
		note(err)
	}
	if extra, ok := r.tracker.(evidenceExtra); ok {
		note(extra.extraEvidence(ctx, out))
	}

	// Clients.
	for _, c := range append([]rigClient{{"seeder", seederWebUI}, {"leecher", leecherWebUI}}, r.extraClients...) {
		dir := mkdir(out, c.role)
		raw, err := r.containerLogs(ctx, "ptr-"+c.role)
		note(err)
		note(writeRedacted(filepath.Join(dir, "container.log"), raw))
		// qBittorrent's own log file under its profile dir.
		_ = filepath.WalkDir(filepath.Join(r.runDir, c.role, "config"), func(path string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() && strings.HasSuffix(d.Name(), ".log") {
				note(copyRedacted(path, filepath.Join(dir, d.Name())))
			}
			return nil
		})
		q := newQbit(c.base)
		lctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = q.login(lctx)
		cancel()
		if err != nil {
			note(fmt.Errorf("%s login: %w", c.role, err))
			continue
		}
		snap := func(name, path string) {
			sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			body, err := q.get(sctx, path)
			if err != nil {
				note(err)
				return
			}
			note(writeRedacted(filepath.Join(dir, name), body))
		}
		snap("log-main.json", "/api/v2/log/main?normal=true&info=true&warning=true&critical=true&last_known_id=-1")
		snap("preferences.json", "/api/v2/app/preferences")
		snap("torrents-info.json", "/api/v2/torrents/info")
		if r.state.InfoHash != "" {
			snap("torrents-trackers.json", "/api/v2/torrents/trackers?hash="+r.state.InfoHash)
			snap("torrents-properties.json", "/api/v2/torrents/properties?hash="+r.state.InfoHash)
		}
	}

	// Peer wire.
	if _, err := os.Stat(filepath.Join(r.runDir, "capture", "sniff.jsonl")); err == nil {
		note(copyRedacted(filepath.Join(r.runDir, "capture", "sniff.jsonl"), filepath.Join(mkdir(out, "capture"), "sniff.jsonl")))
	}
	raw, err := r.containerLogs(ctx, "ptr-capture")
	note(err)
	note(writeRedacted(filepath.Join(mkdir(out, "capture"), "container.log"), raw))

	// Torrent and state.
	for _, name := range []string{"state.json", filepath.Join("torrent", "torrent.json")} {
		if _, err := os.Stat(filepath.Join(r.runDir, name)); err == nil {
			note(copyRedacted(filepath.Join(r.runDir, name), filepath.Join(mkdir(out, "rig"), filepath.Base(name))))
		}
	}
	for label, path := range r.state.Torrents {
		note(copyRedacted(path, filepath.Join(mkdir(out, "rig"), label+".torrent")))
	}
	if smoke != nil {
		note(writeJSON(filepath.Join(out, "smoke.json"), smoke))
	}

	var inspectErrs []error
	m.Containers, inspectErrs = r.inspectContainers(ctx)
	for _, err := range inspectErrs {
		note(err)
	}
	_ = filepath.WalkDir(out, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || d.Name() == "manifest.json" {
			return nil
		}
		rel, _ := filepath.Rel(out, path)
		info, _ := d.Info()
		sum, _ := fileSHA256(path)
		m.Files = append(m.Files, manifestFile{Path: rel, Bytes: info.Size(), SHA256: sum})
		return nil
	})
	sort.Slice(m.Files, func(i, j int) bool { return m.Files[i].Path < m.Files[j].Path })
	logf("evidence in %s", out)
	return writeJSON(filepath.Join(out, "manifest.json"), m)
}

// inspectContainers records each container's image, image id, repo digests
// and state. A failed inspect is recorded as an error, never as "absent".
func (r *rig) inspectContainers(ctx context.Context) ([]manifestContainer, []error) {
	var out []manifestContainer
	var errs []error
	names := append([]string{}, r.spec.containers...)
	for _, c := range r.extraClients {
		names = append(names, "ptr-"+c.role)
	}
	for _, name := range names {
		raw, err := r.dockerOutput(ctx, "inspect", "--format", "{{.Config.Image}}|{{.Image}}|{{.State.Status}}", name)
		if err != nil {
			out = append(out, manifestContainer{Name: name, State: "inspect failed"})
			errs = append(errs, err)
			continue
		}
		parts := strings.SplitN(strings.TrimSpace(string(raw)), "|", 3)
		for len(parts) < 3 {
			parts = append(parts, "")
		}
		c := manifestContainer{Name: name, Image: parts[0], ImageID: parts[1], State: parts[2]}
		digests, err := r.dockerOutput(ctx, "image", "inspect", "--format", "{{json .RepoDigests}}", parts[1])
		if err != nil {
			errs = append(errs, err)
		} else {
			_ = json.Unmarshal(bytes.TrimSpace(digests), &c.RepoDigests)
		}
		out = append(out, c)
	}
	return out, errs
}

func mkdir(parts ...string) string {
	dir := filepath.Join(parts...)
	_ = os.MkdirAll(dir, 0o755)
	return dir
}

// writeJSON writes an evidence file; every registered passkey and secret
// query value in it is redacted.
func writeJSON(path string, value any) error {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return writeRedacted(path, append(raw, '\n'))
}

func fileSHA256(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	h := sha256.New()
	if _, err := io.Copy(h, file); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
