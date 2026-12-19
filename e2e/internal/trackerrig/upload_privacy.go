// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/klauspost/compress/zstd"
)

// UploadPrivacy holds what Weaver shows of the upload stages' secrets: no
// passkey or announce URL in its log, its diagnostics bundle or any file
// under evidence (the upload stages' directory, this stage's included); a
// private torrent's magnet link names no tracker for any key; the .torrent
// download and the facade's task list as SECURITY.md scopes them. It needs
// no rig.
func (g *Rig) UploadPrivacy(out, evidence string, keys UploadKeys) error {
	return g.uploadStage("upload-privacy", out, keys, false, false, func(u *uploadRun) error {
		return u.privacyStage(evidence)
	})
}

// privacySecrets are the secrets no output may hold: every passkey the rig
// mints or the stages make up, and the announce URLs that carry them.
func privacySecrets() map[string]string {
	out := map[string]string{}
	for role, key := range unit3dPasskeys {
		out["passkey "+role] = key
		out["announce URL "+role] = "http://unit3d-proxy:6969/announce/" + key
	}
	for role, value := range uploadSecrets {
		out[role] = value
	}
	out["tracker URL with passkey"] = uploadTrackerA
	out["web seed with secrets"] = uploadWebSeed
	return out
}

func (u *uploadRun) privacyStage(evidence string) error {
	r := u.r
	hidden := privacySecrets()
	if err := r.within(func(ctx context.Context) error {
		_, err := r.dockerOutput(ctx, "exec", r.weaver.Container, "test", "-d", uploadRoot)
		return err
	}); err != nil {
		return fmt.Errorf("the privacy stage reads the sources upload-create placed: %w", err)
	}

	// A private and a public torrent, both seeding, with a passkey tracker
	// and a web seed with secrets.
	priv, err := u.privacyJob("privacy-private", "privacy-private.bin", true)
	if err != nil {
		return err
	}
	pub, err := u.privacyJob("privacy-public", "privacy-public.bin", false)
	if err != nil {
		return err
	}
	trackers := []string{uploadTrackerA}
	// What privacyJob made, and the secrets a CONTROL key may not read: all
	// but the job's own tracker URL and its passkey (SECURITY.md
	// "Credentials stay with their scope").
	madeTrackers := [][]string{{uploadTrackerA}}
	madeWebSeeds := []string{uploadWebSeed}
	controlHidden := map[string]string{}
	for label, secret := range hidden {
		if label != "e2e-tracker-passkey" && label != "tracker URL with passkey" {
			controlHidden[label] = secret
		}
	}

	for _, scope := range []struct {
		name string
		w    *weaverAPI
	}{{"ADMIN", u.admin}, {"CONTROL", u.control}, {"READ", u.read}} {
		privLink, err := u.magnet(scope.w, *priv.Torrent.SeedJobID)
		if err != nil {
			return err
		}
		u.rec(judgeMagnet(scope.name, privLink), judgeMagnetWebSeeds("private", scope.name, privLink))
		pubLink, err := u.magnet(scope.w, *pub.Torrent.SeedJobID)
		if err != nil {
			return err
		}
		u.rec(judgePublicMagnet(scope.name, pubLink, trackers, scope.name != "READ"), judgeMagnetWebSeeds("public", scope.name, pubLink))

		// The .torrent download.
		ans, err := u.torrentFile(scope.w, priv.ID)
		if err != nil {
			return err
		}
		made, err := u.torrentFile(u.admin, priv.ID)
		if err != nil {
			return err
		}
		u.rec(judgeTorrentRoute(scope.name, ans, made.Body, []string{webSeedWithoutSecrets(uploadWebSeed)}))

		// The job and the facade's task, as each scope reads them.
		var data struct {
			Job *gqlUploadJob `json:"uploadJob"`
		}
		reply, err := u.callRaw(scope.w, "uploadJob as "+scope.name, opUploadJob, map[string]any{"id": priv.ID}, &data)
		if err != nil {
			return err
		}
		var job *gqlUploadTorrent
		if data.Job != nil {
			job = data.Job.Torrent
		}
		u.rec(judgeJobScope(scope.name, reply, job, madeTrackers, madeWebSeeds, hidden, controlHidden)...)
		status, err := u.facadeCall(scope.w, "status", url.Values{"taskID": {strconv.Itoa(priv.ID)}})
		if err != nil {
			return err
		}
		u.rec(judgeFacadeScope(scope.name, status.Status, status.Body, madeTrackers, madeWebSeeds, hidden, controlHidden)...)
	}

	// Weaver's log.
	var logs []byte
	if err := r.within(func(ctx context.Context) (err error) {
		logs, err = r.containerLogs(ctx, r.weaver.Container)
		return err
	}); err != nil {
		return err
	}
	leaks := findLeaks(logs, hidden)
	u.res.check("Weaver's log holds no passkey or announce URL", len(leaks) == 0, "%d log bytes; found %v", len(logs), leaks)

	// The diagnostics bundle, section by section.
	var bundle httpAnswer
	if err := r.within(func(ctx context.Context) (err error) {
		bundle, err = u.admin.fetch(ctx, "GET", "/api/system/diagnostics", nil)
		return err
	}); err != nil {
		return err
	}
	if bundle.Status != 200 {
		return fmt.Errorf("diagnostics bundle: HTTP %d %s", bundle.Status, snippet(bundle.Body))
	}
	sections, err := bundleSections(bundle.Body)
	if err != nil {
		return fmt.Errorf("diagnostics bundle: %w", err)
	}
	var names []string
	for name := range sections {
		names = append(names, name)
	}
	sort.Strings(names)
	var bad []string
	for _, name := range names {
		if found := findLeaks(sections[name], hidden); len(found) > 0 {
			bad = append(bad, name+": "+strings.Join(found, ", "))
		}
	}
	u.res.check("the diagnostics bundle holds no passkey or announce URL", len(bad) == 0 && len(names) > 0, "%d sections %v; leaks %v", len(names), names, bad)

	// Every evidence file of the upload stages.
	files, found, err := scanEvidence(evidence, hidden)
	if err != nil {
		return err
	}
	u.res.check("no evidence file holds a passkey, an announce URL or an API key", len(found) == 0, "%d files read; %v", files, found)
	return nil
}

// privacyJob makes and seeds one torrent with the passkey tracker and the
// web seed with secrets.
func (u *uploadRun) privacyJob(label, rel string, private bool) (gqlUploadJob, error) {
	c := uploadCase{Label: label, Source: uploadRoot + "/" + rel, Name: rel, Single: true, Files: []placedFile{{Length: sourceSize(rel)}},
		Format: "HYBRID", Private: private, StartSeeding: true, Trackers: [][]string{{uploadTrackerA}}, WebSeeds: []string{uploadWebSeed}}
	job, err := u.create(label, c.input())
	if err != nil {
		return job, err
	}
	if job.Status != "CREATED" || job.Torrent == nil || job.Torrent.SeedJobID == nil {
		return job, fmt.Errorf("%s: job %d settled %s (%s) with no seed", label, job.ID, job.Status, deref(job.ErrorCode))
	}
	return job, nil
}

func (u *uploadRun) magnet(w *weaverAPI, id int) (string, error) {
	var data struct {
		T *gqlSeed `json:"torrent"`
	}
	err := u.r.within(func(ctx context.Context) error {
		return w.must(ctx, fmt.Sprintf("magnetLink %d", id), opUploadMagnet, map[string]any{"id": id}, &data)
	})
	if err == nil && data.T == nil {
		err = fmt.Errorf("torrent %d: none", id)
	}
	if err != nil {
		return "", err
	}
	return data.T.MagnetLink, nil
}

// callRaw runs a query that has to succeed and returns its raw answer.
func (u *uploadRun) callRaw(w *weaverAPI, label, query string, vars map[string]any, out any) ([]byte, error) {
	var body []byte
	err := u.r.within(func(ctx context.Context) error {
		reply, err := w.gql(ctx, label, query, vars)
		if err != nil {
			return err
		}
		body = reply.Body
		if len(reply.Errors) > 0 {
			return fmt.Errorf("%s: %s", label, strings.Join(reply.Errors, "; "))
		}
		return decodeData(label, reply, out)
	})
	return body, err
}

// bundleSections reads a zstd-compressed tar: each regular entry's bytes by
// name.
func bundleSections(raw []byte) (map[string][]byte, error) {
	dec, err := zstd.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer dec.Close()
	tr := tar.NewReader(dec)
	out := map[string][]byte{}
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		if h.Typeflag != tar.TypeReg {
			continue
		}
		body, err := io.ReadAll(io.LimitReader(tr, 512<<20))
		if err != nil {
			return nil, err
		}
		out[h.Name] = body
	}
}

// scanEvidence reads every file under dir for the secrets and for the API
// keys the run registered: the files it read and those that hold any.
func scanEvidence(dir string, wanted map[string]string) (int, []string, error) {
	all := map[string]string{}
	for k, v := range wanted {
		all[k] = v
	}
	secrets.RLock()
	for value, role := range secrets.role {
		all["registered "+role] = value
	}
	secrets.RUnlock()
	n := 0
	var found []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		n++
		if leaks := findLeaks(raw, all); len(leaks) > 0 {
			rel, _ := filepath.Rel(dir, path)
			found = append(found, rel+": "+strings.Join(leaks, ", "))
		}
		return nil
	})
	return n, found, err
}
