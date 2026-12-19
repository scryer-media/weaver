// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// UploadTracker: Weaver makes a private torrent for the rig's UNIT3D, the
// rig uploads it as the uploader, Weaver seeds UNIT3D's copy
// (addTrackerTorrent), and a qBittorrent leecher on another account
// completes from Weaver alone. Announces, counters and credit are read from
// UNIT3D's proxy log, its tables and qBittorrent.
func (g *Rig) UploadTracker(out string, keys UploadKeys) error {
	return g.uploadStage("upload-tracker", out, keys, true, true, func(u *uploadRun) error {
		return u.trackerStage(false, filepath.Join(g.cfg.RunDir, "upload-announce-shape.json"))
	})
}

// UploadSuperSeed is UploadTracker with super-seeding on and two
// leechers; its announces carry the same parameters as UploadTracker's.
func (g *Rig) UploadSuperSeed(out string, keys UploadKeys) error {
	return g.uploadStage("upload-super-seed", out, keys, true, true, func(u *uploadRun) error {
		return u.trackerStage(true, filepath.Join(g.cfg.RunDir, "upload-announce-shape.json"))
	})
}

// uploadRole is the UNIT3D account Weaver announces under: the uploader's.
const uploadRole = "seeder"

// minAnnounceGap is UNIT3D-Announce's enforced minimum interval in the
// seed-goal settings (services/ptr-unit3d/.env.seedgoals).
const minAnnounceGap = 290 * time.Second

// announceLog reads Weaver's announces for one torrent from the proxy log.
type announceLog struct {
	u    *uploadRun
	t    *unit3dTracker
	key  string
	hash string
}

func (a announceLog) list(ctx context.Context) ([]announceLine, error) {
	lines, err := a.t.announces(ctx)
	if err != nil {
		return nil, err
	}
	return uploadAnnounces(lines, a.key, a.hash), nil
}

// mark is the number of announces logged so far: the watermark a wait
// after an action starts from.
func (a announceLog) mark() (int, error) {
	var n int
	err := a.u.r.within(func(ctx context.Context) error {
		list, err := a.list(ctx)
		n = len(list)
		return err
	})
	return n, err
}

// wait waits for the first announce past the watermark with the event
// (empty: a regular announce). The proxy log is read every 2 s, as
// waitAnnounce reads it.
func (a announceLog) wait(from int, event, what string) (announceLine, error) {
	var found announceLine
	err := a.u.r.within(func(ctx context.Context) error {
		return pollEvery(ctx, what, 2*time.Second, func() (bool, error) {
			list, err := a.list(ctx)
			if err != nil {
				return false, err
			}
			for i := from; i < len(list); i++ {
				if list[i].Event == event {
					found = list[i]
					return true, nil
				}
			}
			return false, fmt.Errorf("%d announces, none past %d with event %q", len(list), from, event)
		})
	})
	return found, err
}

func (u *uploadRun) trackerStage(super bool, shapePath string) error {
	r := u.r
	if err := u.up(); err != nil {
		return err
	}
	t, err := u.unit3d()
	if err != nil {
		return err
	}
	if err := r.within(u.place); err != nil {
		return fmt.Errorf("place the upload sources: %w", err)
	}
	key := r.state.Keys[uploadRole]
	announce := t.announceURL(key)
	rel, leechers := "seed-plain.bin", []string{"leecher"}
	if super {
		rel, leechers = "seed-super.bin", []string{"leecher", "leecher2"}
	}
	size := sourceSize(rel)

	// Weaver makes the torrent: v1, one file, so no pad is counted.
	c := uploadCase{Label: "tracker-" + strings.TrimSuffix(rel, ".bin"), Source: uploadRoot + "/" + rel, Name: rel, Single: true,
		Files: []placedFile{{Length: size}}, Format: "V1", Private: true, TorrentSrc: "UNIT3D", StartSeeding: true, Trackers: [][]string{{announce}}}
	want, _ := c.want()
	job, err := u.create(c.Label, c.input())
	if err != nil {
		return err
	}
	if job.Status != "CREATED" || job.Torrent == nil || job.Torrent.SeedJobID == nil {
		return fmt.Errorf("%s: job %d settled %s (%s), seed %v", c.Label, job.ID, job.Status, deref(job.ErrorCode), job.Torrent)
	}
	madeSeed, madeHash := *job.Torrent.SeedJobID, deref(job.Torrent.InfoHashV1)
	want.HashV1 = madeHash
	ans, err := u.torrentFile(u.admin, job.ID)
	if err != nil || ans.Status != 200 {
		return fmt.Errorf("%s: GET the .torrent: %v HTTP %d", c.Label, err, ans.Status)
	}
	checks, facts := judgeMetainfo(c.Label, ans.Body, want)
	u.rec(checks...)
	path, err := u.keep(uploadRole, ans.Body, facts)
	if err != nil {
		return err
	}

	// The rig uploads it to UNIT3D as the uploader; UNIT3D rewrites info
	// (source, private, an entropy), so its copy has another hash.
	m := &torrentManifest{Name: rel, Size: size, Torrents: map[string]string{uploadRole: path}, Announce: map[string]string{}}
	for _, role := range append([]string{uploadRole}, leechers...) {
		m.Announce[role] = t.announceURL(r.state.Keys[role])
	}
	if err := r.within(func(ctx context.Context) error { return t.register(ctx, m) }); err != nil {
		return err
	}
	hash := strings.ToLower(m.InfoHash)
	log := announceLog{u: u, t: t, key: key, hash: hash}
	from, err := log.mark()
	if err != nil {
		return err
	}

	// addTrackerTorrent with UNIT3D's copy: the copy replaces the made seed.
	copyRaw, err := os.ReadFile(m.Torrents[uploadRole])
	if err != nil {
		return err
	}
	var added struct {
		Result struct {
			Outcome      string `json:"outcome"`
			TorrentJobID int    `json:"torrentJobId"`
		} `json:"addTrackerTorrent"`
	}
	if err := r.within(func(ctx context.Context) error {
		reply, err := u.admin.addTrackerCopy(ctx, c.Label+": addTrackerTorrent", job.ID, copyRaw, "unit3d.torrent")
		if err != nil {
			return err
		}
		if len(reply.Errors) > 0 {
			return fmt.Errorf("addTrackerTorrent: %s", strings.Join(reply.Errors, "; "))
		}
		return decodeData("addTrackerTorrent", reply, &added)
	}); err != nil {
		return err
	}
	seedID := added.Result.TorrentJobID
	u.res.check("addTrackerTorrent: UNIT3D's copy replaces the made seed", added.Result.Outcome == "REPLACED" && seedID != madeSeed,
		"outcome %s, torrent %d (made seed %d)", added.Result.Outcome, seedID, madeSeed)
	if err := r.within(func(ctx context.Context) error { return u.listedOnce(ctx, job.ID, seedID, madeSeed, hash, madeHash) }); err != nil {
		return err
	}
	if super {
		var on struct {
			T struct {
				SuperSeeding bool `json:"superSeeding"`
			} `json:"setTorrentSuperSeeding"`
		}
		if err := r.within(func(ctx context.Context) error {
			return u.admin.must(ctx, "setTorrentSuperSeeding", opUploadSuper, map[string]any{"id": seedID, "on": true}, &on)
		}); err != nil {
			return err
		}
		u.res.check("setTorrentSuperSeeding turns super-seeding on", on.T.SuperSeeding, "superSeeding %t", on.T.SuperSeeding)
	}

	// UNIT3D accepts Weaver's started: left 0, counters 0.
	var accepted string
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, "UNIT3D accepts Weaver's started", 2*time.Second, func() (bool, error) {
			var err error
			accepted, err = t.seederAccepted(ctx, key, hash)
			return accepted != "", err
		})
	}); err != nil {
		return err
	}
	u.res.check("UNIT3D accepts Weaver's started under the uploader's passkey", true, "%s", accepted)
	started, err := log.wait(from, "started", "Weaver's started")
	if err != nil {
		return err
	}
	u.rec(judgeAnnounce("the first announce of UNIT3D's copy: started, left 0, counters 0", started, true, announceWant{"started", 0, 0, 0}))

	// The leechers complete from Weaver alone: no other peer holds the copy.
	var leeched int64
	for _, role := range leechers {
		q, err := r.webUI(r.ctx, role)
		if err != nil {
			return err
		}
		if err := r.within(q.login); err != nil {
			return fmt.Errorf("qBittorrent login %s: %w", q.base, err)
		}
		if err := r.within(func(ctx context.Context) error { return q.addTorrent(ctx, m.Torrents[role], false) }); err != nil {
			return err
		}
		var done qbitTorrent
		if err := r.within(func(ctx context.Context) (err error) {
			done, err = q.waitTorrent(ctx, hash, "complete", func(t qbitTorrent) bool { return leecherDone(t, size) })
			return err
		}); err != nil {
			return fmt.Errorf("%s: %w", role, err)
		}
		sum, err := fileSHA1(filepath.Join(r.runDir, role, "downloads", done.Name))
		wantSum := uploadSHA1(rel, size)
		u.res.check(role+": completes with the payload's bytes", err == nil && sum == wantSum, "sha1 %s, payload %s (%v), downloaded %d", sum, wantSum, err, done.Downloaded)
		leeched += done.Downloaded
	}

	// Weaver's uploaded is what the leechers took: one leecher took it all
	// from Weaver; two took at least one copy from it and swapped the rest.
	floor := leeched
	if super {
		floor = size
	}
	var seed gqlSeed
	if err := r.within(func(ctx context.Context) error {
		return poll(ctx, "Weaver's uploaded reaches the leechers' bytes", func() (bool, error) {
			s, err := u.seed(ctx, u.admin, seedID)
			if err != nil || s == nil {
				return false, err
			}
			seed = *s
			return s.UploadedBytes >= floor, fmt.Errorf("uploaded %d of %d", s.UploadedBytes, floor)
		})
	}); err != nil {
		return err
	}
	if super {
		u.res.check("Weaver uploaded at least one copy and no more than the leechers took", seed.UploadedBytes >= size && seed.UploadedBytes <= leeched,
			"Weaver uploaded %d; payload %d; leechers took %d", seed.UploadedBytes, size, leeched)
		u.res.check("the seed is super-seeding", seed.SuperSeeding, "superSeeding %t", seed.SuperSeeding)
	} else {
		u.res.check("Weaver's uploaded equals the leecher's bytes", seed.UploadedBytes == leeched, "Weaver uploaded %d, the leecher took %d", seed.UploadedBytes, leeched)
		// One regular announce, at the tracker's interval.
		if _, err := log.wait(from, "", "Weaver's regular announce"); err != nil {
			return err
		}
	}

	// Pause: stopped carries what moved since the start.
	uploaded := seed.UploadedBytes
	mark, err := log.mark()
	if err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error {
		return u.admin.must(ctx, "pauseJob", opPause, map[string]any{"id": seedID}, nil)
	}); err != nil {
		return err
	}
	stopped, err := log.wait(mark, "stopped", "Weaver's stopped on pause")
	if err != nil {
		return err
	}
	u.rec(judgeAnnounce("pause sends stopped with the counters since the start", stopped, true, announceWant{"stopped", uploaded, 0, 0}))

	// UNIT3D credits the uploader's account with them.
	var credit trackerCredit
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, "UNIT3D credits Weaver's account", 2*time.Second, func() (bool, error) {
			var err error
			credit, err = t.credit(ctx, uploadRole, hash)
			return err == nil && credit.Record && credit.Reported >= uploaded, err
		})
	}); err != nil {
		return err
	}
	u.res.check("UNIT3D credits Weaver's account with the bytes it sent", credit.Reported == uploaded,
		"history client_uploaded %d, Weaver uploaded %d (%s)", credit.Reported, uploaded, credit.Source)

	// Resume: started again, counters from zero.
	mark, err = log.mark()
	if err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error {
		return u.admin.must(ctx, "resumeJob", opResume, map[string]any{"id": seedID}, nil)
	}); err != nil {
		return err
	}
	resumed, err := log.wait(mark, "started", "Weaver's started on resume")
	if err != nil {
		return err
	}
	u.rec(judgeAnnounce("resume sends started with counters from zero", resumed, true, announceWant{"started", 0, 0, 0}))

	if !super {
		if err := u.restartWeaver(log, job, seedID); err != nil {
			return err
		}
	}

	// Remove: stopped, nothing moved since the last start.
	mark, err = log.mark()
	if err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error {
		return u.admin.must(ctx, "removeTorrent", opUploadDrop, map[string]any{"id": seedID}, nil)
	}); err != nil {
		return err
	}
	removed, err := log.wait(mark, "stopped", "Weaver's stopped on remove")
	if err != nil {
		return err
	}
	u.rec(judgeAnnounce("remove sends stopped", removed, true, announceWant{"stopped", 0, 0, 0}))

	// Over the whole run: no completed, the interval kept, and the
	// parameters each event carries.
	var all []announceLine
	if err := r.within(func(ctx context.Context) (err error) {
		all, err = log.list(ctx)
		return err
	}); err != nil {
		return err
	}
	u.rec(judgeNeverCompleted("Weaver never sends completed for a torrent it made", all))
	u.rec(judgeIntervals("Weaver's regular announces keep UNIT3D's minimum interval", all, minAnnounceGap))
	if err := writeJSON(filepath.Join(u.out, "weaver-announces.json"), redactAnnounces(all)); err != nil {
		return err
	}
	shape := announceShape(all)
	if !super {
		raw, _ := json.Marshal(shape)
		return os.WriteFile(shapePath, raw, 0o644)
	}
	raw, err := os.ReadFile(shapePath)
	if err != nil {
		u.res.record(smokeCheck{Name: "super-seeding announces carry the plain seed's parameters", NotCompared: true, Detail: "no shape from upload-tracker: " + err.Error()})
		return nil
	}
	var plain map[string][]string
	if err := json.Unmarshal(raw, &plain); err != nil {
		return err
	}
	u.rec(judgeSameShape("super-seeding announces carry the plain seed's parameters", plain, shape))
	return nil
}

// listedOnce: the job is in Upload and its seed in Downloads, once: the
// made seed is gone and no torrent holds the made hash beside the copy's.
func (u *uploadRun) listedOnce(ctx context.Context, jobID, seedID, madeSeed int, hash, madeHash string) error {
	job, err := u.job(ctx, u.admin, jobID)
	if err != nil {
		return err
	}
	u.res.check("the upload job stays in Upload and names the copy's seed", job != nil && job.Status == "CREATED" && job.Torrent != nil &&
		job.Torrent.SeedJobID != nil && *job.Torrent.SeedJobID == seedID, "job %s", rawJSON(job))
	list, err := u.seeds(ctx)
	if err != nil {
		return err
	}
	copies, made, gone := 0, 0, true
	for _, s := range list {
		if strings.EqualFold(deref(s.InfohashV1), hash) {
			copies++
		}
		if strings.EqualFold(deref(s.InfohashV1), madeHash) {
			made++
		}
		if s.ID == madeSeed {
			gone = false
		}
	}
	u.res.check("Downloads holds the copy once and the made torrent no more", copies == 1 && made == 0 && gone,
		"%d torrents with UNIT3D's hash, %d with the made hash, made seed %d listed: %t", copies, made, madeSeed, !gone)
	return nil
}

// restartWeaver restarts the Weaver container while it seeds: started
// again with no completed, still seeding from the copy, and the job as
// before.
func (u *uploadRun) restartWeaver(log announceLog, job gqlUploadJob, seedID int) error {
	r := u.r
	mark, err := log.mark()
	if err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error {
		_, err := r.dockerOutput(ctx, "restart", r.weaver.Container)
		return err
	}); err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error {
		return poll(ctx, "Weaver answers after the restart", func() (bool, error) {
			err := u.admin.must(ctx, "settings: basePort", opBasePort, nil, nil)
			return err == nil, err
		})
	}); err != nil {
		return err
	}
	again, err := log.wait(mark, "started", "Weaver's started after the restart")
	if err != nil {
		return err
	}
	u.rec(judgeAnnounce("a restart sends started with counters from zero", again, true, announceWant{"started", 0, 0, 0}))
	return r.within(func(ctx context.Context) error {
		var s *gqlSeed
		if err := poll(ctx, "the copy seeds again after the restart", func() (bool, error) {
			var err error
			s, err = u.seed(ctx, u.admin, seedID)
			return err == nil && s != nil && s.State == "SEEDING", err
		}); err != nil {
			return err
		}
		u.res.check("after the restart the copy seeds whole", s.Progress >= 1, "torrent %d state %s progress %.3f", seedID, s.State, s.Progress)
		after, err := u.job(ctx, u.admin, job.ID)
		if err != nil {
			return err
		}
		same := after != nil && after.Status == job.Status && after.Torrent != nil && after.Torrent.SeedJobID != nil && *after.Torrent.SeedJobID == seedID &&
			deref(after.Torrent.InfoHashV1) == deref(job.Torrent.InfoHashV1)
		u.res.check("after the restart the upload job is listed as before", same, "before %s; after %s", rawJSON(job.Status), rawJSON(after))
		return nil
	})
}

// leecherDone is a leecher that started empty holding the whole payload and
// counting it: progress 1 and downloaded (all_time_download) at least the
// payload. libtorrent adds a second's payload to all_time_download only on
// its next tick (torrent::second_tick), so a transfer that ends inside one
// tick shows progress 1 with downloaded short, or 0, until then; the
// seed-goal and leecher stages wait on the same pair.
func leecherDone(t qbitTorrent, size int64) bool {
	return t.Progress >= 1 && t.Downloaded >= size
}
