// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// UploadCreate holds createTorrentJob and the facade's torrentcreator to
// the source: each case's preview, job and .torrent, byte by byte, the
// hashes qBittorrent loads it under, every refusal by its code, and the
// facade's task list.
func (g *Rig) UploadCreate(out string, keys UploadKeys) error {
	return g.uploadStage("upload-create", out, keys, true, false, func(u *uploadRun) error {
		return u.createStage()
	})
}

// uploadCase is one creation case: its input, and the layout and options
// the made .torrent must hold.
type uploadCase struct {
	Label  string
	Source string
	Name   string
	Single bool
	Files  []placedFile
	Format string
	// Asked is the piece size asked for, 0 for the automatic one.
	Asked        int64
	Private      bool
	Dotfiles     bool // ignoreDotfiles
	StartSeeding bool
	Trackers     [][]string
	WebSeeds     []string
	Comment      string
	TorrentSrc   string
	// Defaults sends only the source: every other option is Weaver's
	// default (hybrid, automatic piece size, public, dot files kept,
	// seeding).
	Defaults bool
}

// folderFiles are the files of the folder case, dot files kept or not.
func folderFiles(ignoreDotfiles bool) []placedFile {
	var out []placedFile
	for _, s := range uploadSources {
		rel, ok := strings.CutPrefix(s.Rel, "folder/")
		if !ok {
			continue
		}
		path := strings.Split(rel, "/")
		if ignoreDotfiles && slices.ContainsFunc(path, func(c string) bool { return strings.HasPrefix(c, ".") }) {
			continue
		}
		out = append(out, placedFile{Path: path, Length: s.Size})
	}
	return out
}

func sourceSize(rel string) int64 {
	for _, s := range uploadSources {
		if s.Rel == rel {
			return s.Size
		}
	}
	return 0
}

// uploadCases are the creation cases: v1, v2 and hybrid; a single file
// and a folder; private and public; asked and automatic piece sizes; with
// source, trackers, web seeds and a comment; Weaver's defaults.
func uploadCases() []uploadCase {
	single := []placedFile{{Length: sourceSize("single.bin"), Executable: true}}
	return []uploadCase{
		{Label: "v1-single-private", Source: uploadRoot + "/single.bin", Name: "single.bin", Single: true, Files: single, Format: "V1",
			Private: true, TorrentSrc: "E2E", Trackers: [][]string{{uploadTrackerA}, {uploadTrackerB}}, WebSeeds: []string{uploadWebSeed},
			Comment: "weaver e2e upload"},
		{Label: "v2-folder-public", Source: uploadRoot + "/folder", Name: "folder", Files: folderFiles(false), Format: "V2", Asked: 32768},
		{Label: "hybrid-folder-private", Source: uploadRoot + "/folder", Name: "folder", Files: folderFiles(true), Format: "HYBRID",
			Private: true, Dotfiles: true, Trackers: [][]string{{uploadTrackerA}}, WebSeeds: []string{uploadWebSeedA, uploadWebSeedB}},
		{Label: "hybrid-single-defaults", Source: uploadRoot + "/hybrid-single.bin", Name: "hybrid-single.bin", Single: true,
			Files: []placedFile{{Length: sourceSize("hybrid-single.bin")}}, Format: "HYBRID", StartSeeding: true, Defaults: true},
		{Label: "v1-folder-dotfiles", Source: uploadRoot + "/folder", Name: "folder", Files: folderFiles(true), Format: "V1", Asked: 49152,
			Dotfiles: true},
	}
}

// input is the case's TorrentJobInput.
func (c uploadCase) input() map[string]any {
	in := map[string]any{"sourcePath": c.Source}
	if c.Defaults {
		return in
	}
	in["format"] = c.Format
	if c.Asked > 0 {
		in["pieceLength"] = c.Asked
	}
	in["private"] = c.Private
	in["ignoreDotfiles"] = c.Dotfiles
	in["startSeeding"] = c.StartSeeding
	trackers := c.Trackers
	if trackers == nil {
		trackers = [][]string{}
	}
	in["trackers"] = trackers
	in["webSeeds"] = nonNil(c.WebSeeds)
	if c.Comment != "" {
		in["comment"] = c.Comment
	}
	if c.TorrentSrc != "" {
		in["source"] = c.TorrentSrc
	}
	return in
}

// form is the case's torrentcreator/addTask form: tiers split by an empty
// entry, web seeds flattened, never seeding (the GraphQL case may already
// seed the same torrent).
func (c uploadCase) form() url.Values {
	f := url.Values{"sourcePath": {c.Source}, "format": {strings.ToLower(c.Format)},
		"private": {strconv.FormatBool(c.Private)}, "ignoreDotfiles": {strconv.FormatBool(c.Dotfiles)}, "startSeeding": {"false"}}
	if c.Asked > 0 {
		f.Set("pieceSize", strconv.FormatInt(c.Asked, 10))
	}
	var tiers []string
	for _, t := range c.Trackers {
		tiers = append(tiers, strings.Join(t, "|"))
	}
	if len(tiers) > 0 {
		f.Set("trackers", strings.Join(tiers, "||"))
	}
	if len(c.WebSeeds) > 0 {
		f.Set("urlSeeds", strings.Join(c.WebSeeds, "|"))
	}
	if c.Comment != "" {
		f.Set("comment", c.Comment)
	}
	if c.TorrentSrc != "" {
		f.Set("source", c.TorrentSrc)
	}
	return f
}

func (c uploadCase) want() (metainfoWant, bool) {
	l, ok := layoutOf(c.Name, c.Single, c.Files, c.Format, c.Asked)
	return metainfoWant{Layout: l, Private: c.Private, Source: c.TorrentSrc, Comment: c.Comment,
		Trackers: nonEmptyTiers(c.Trackers), WebSeeds: c.WebSeeds}, ok
}

// made is one case's made job and file.
type made struct {
	Case uploadCase
	Job  gqlUploadJob
	File []byte
	Path string
}

func (u *uploadRun) createStage() error {
	r := u.r
	if err := u.up(); err != nil {
		return err
	}
	if err := r.within(u.place); err != nil {
		return fmt.Errorf("place the upload sources: %w", err)
	}
	seeder, err := r.webUI(r.ctx, "seeder")
	if err != nil {
		return err
	}
	if err := r.within(seeder.login); err != nil {
		return fmt.Errorf("qBittorrent login %s: %w", seeder.base, err)
	}

	var jobs []made
	for _, c := range uploadCases() {
		m, err := u.makeCase(c, seeder)
		if err != nil {
			return err
		}
		jobs = append(jobs, m)
	}
	if err := u.refusals(jobs); err != nil {
		return err
	}
	if err := u.controls(jobs); err != nil {
		return err
	}
	return u.facade(jobs)
}

// makeCase previews, makes and checks one case, and loads its .torrent
// into qBittorrent.
func (u *uploadRun) makeCase(c uploadCase, seeder *qbit) (made, error) {
	want, ok := c.want()
	if !ok {
		return made{}, fmt.Errorf("%s: the case asks for a piece size Weaver refuses", c.Label)
	}
	plan, err := u.plan(c.Label, c.input())
	if err != nil {
		return made{}, err
	}
	u.rec(judgePlan(c.Label, plan, want.Layout)...)
	job, err := u.create(c.Label, c.input())
	if err != nil {
		return made{}, err
	}
	u.rec(judgeJob(c.Label, job, plan, want)...)
	if job.Status != "CREATED" || job.Torrent == nil {
		return made{}, fmt.Errorf("%s: job %d settled %s (%s)", c.Label, job.ID, job.Status, deref(job.ErrorCode))
	}
	want.HashV1, want.HashV2 = deref(job.Torrent.InfoHashV1), deref(job.Torrent.InfoHashV2)
	ans, err := u.torrentFile(u.admin, job.ID)
	if err != nil {
		return made{}, err
	}
	if ans.Status != 200 {
		return made{}, fmt.Errorf("%s: GET the .torrent: HTTP %d %s", c.Label, ans.Status, snippet(ans.Body))
	}
	checks, facts := judgeMetainfo(c.Label, ans.Body, want)
	u.rec(checks...)
	length := int64(-1)
	if job.Torrent.TorrentLength != nil {
		length = *job.Torrent.TorrentLength
	}
	u.res.check(c.Label+": the job's torrentLength is the file's", length == int64(len(ans.Body)), "torrentLength %d, file %d bytes", length, len(ans.Body))
	path, err := u.keep(c.Label, ans.Body, facts)
	if err != nil {
		return made{}, err
	}

	// qBittorrent loads it under Weaver's hashes (its id is libtorrent's
	// info_hash_t::get_best: torrent_info::info_hashes, the v2 hash cut to
	// 20 bytes when there is one).
	id := qbitTorrentID(want.HashV1, want.HashV2)
	if err := u.r.within(func(ctx context.Context) error {
		if err := seeder.addTorrentAs(ctx, path, false, true); err != nil {
			return err
		}
		got, err := seeder.waitHashes(ctx, id)
		if err != nil {
			return err
		}
		u.rec(judgeQbitLoad(c.Label, got, want.HashV1, want.HashV2))
		if err := seeder.deleteTorrent(ctx, id); err != nil {
			return err
		}
		return seeder.waitGone(ctx, id)
	}); err != nil {
		return made{}, fmt.Errorf("%s: qBittorrent load: %w", c.Label, err)
	}

	// Seeding: only the case that asks for it seeds, under the same hashes.
	seedID := job.Torrent.SeedJobID
	u.res.check(c.Label+": a seed exists only when asked", (seedID != nil) == c.StartSeeding, "startSeeding %t, seedJobId %v", c.StartSeeding, seedID)
	if seedID != nil {
		var s *gqlSeed
		if err := u.r.within(func(ctx context.Context) (err error) {
			s, err = u.seed(ctx, u.admin, *seedID)
			return err
		}); err != nil {
			return made{}, err
		}
		u.res.check(c.Label+": the seed carries the made hashes", s != nil && strings.EqualFold(deref(s.InfohashV1), want.HashV1) && strings.EqualFold(deref(s.InfohashV2), want.HashV2),
			"seed %s", rawJSON(s))
	}
	return made{Case: c, Job: job, File: ans.Body, Path: path}, nil
}

// refusal is one request the source refuses, and its code.
type refusal struct {
	Label string
	Key   string // admin, control or read
	Input map[string]any
	Code  string
}

// createRefusals are createTorrentJob's refusals, with the code each
// carries (weaver-server-api posting::placed_torrent_source and
// guards; weaver-server-torrent-create codes::of and check_request).
func createRefusals() []refusal {
	src := func(path string, more map[string]any) map[string]any {
		in := map[string]any{"sourcePath": path}
		for k, v := range more {
			in[k] = v
		}
		return in
	}
	return []refusal{
		{"a relative path", "admin", src("upload-e2e/single.bin", nil), "INVALID_INPUT"},
		{"a path with ..", "admin", src(uploadRoot+"/../upload-e2e/single.bin", nil), "INVALID_INPUT"},
		{"a missing source", "admin", src(uploadRoot+"/nothing-here.bin", nil), "INVALID_INPUT"},
		{"a FIFO in the folder", "admin", src(uploadRoot+"/bad/fifo", nil), "TORRENT_SOURCE_NOT_A_FILE"},
		{"a link out of the folder", "admin", src(uploadRoot+"/bad/linkout", nil), "TORRENT_LINK_OUTSIDE_SOURCE"},
		{"a link loop", "admin", src(uploadRoot+"/bad/loop", nil), "TORRENT_LINK_LOOP"},
		{"a name that is not UTF-8", "admin", src(uploadRoot+"/bad/name", nil), "TORRENT_NAME_NOT_UTF8"},
		{"an empty folder", "admin", src(uploadRoot+"/bad/empty", map[string]any{"ignoreDotfiles": false}), "TORRENT_NO_FILES"},
		{"only dot files, dot files ignored", "admin", src(uploadRoot+"/bad/dots", map[string]any{"ignoreDotfiles": true}), "TORRENT_ALL_FILES_FILTERED"},
		{"zero bytes", "admin", src(uploadRoot+"/bad/zero", nil), "TORRENT_ZERO_SIZE"},
		{"a piece size that is no power of two", "admin", src(uploadRoot+"/single.bin", map[string]any{"format": "HYBRID", "pieceLength": 49152}), "TORRENT_INVALID_PIECE_SIZE"},
		{"a v1 piece size off the block", "admin", src(uploadRoot+"/single.bin", map[string]any{"format": "V1", "pieceLength": 12345}), "TORRENT_INVALID_PIECE_SIZE"},
		{"too many pieces", "admin", src(uploadRoot+"/bad/many.bin", map[string]any{"format": "V1", "pieceLength": 16384}), "TORRENT_TOO_MANY_PIECES"},
		{"a .torrent too large", "admin", src(uploadRoot+"/bad/large.bin", map[string]any{"format": "HYBRID", "pieceLength": 16384}), "TORRENT_TOO_LARGE"},
		{"a tracker that is no URL", "admin", src(uploadRoot+"/single.bin", map[string]any{"trackers": [][]string{{"not a url"}}}), "TORRENT_OPTIONS_INVALID"},
		{"a web seed that is no URL", "admin", src(uploadRoot+"/single.bin", map[string]any{"webSeeds": []string{"::"}}), "TORRENT_OPTIONS_INVALID"},
		{"a CONTROL key outside the download folders", "control", src("/etc/hostname", nil), "FORBIDDEN"},
		// A missing path outside the folders is refused as missing, not as
		// outside (posting::placed_torrent_source): pinned as it is today.
		{"a CONTROL key, a missing path outside the download folders", "control", src("/etc/weaver-e2e-missing", nil), "INVALID_INPUT"},
		{"a CONTROL key naming the complete folder itself", "control", src("/data/complete", nil), "FORBIDDEN"},
		{"a READ key", "read", src(uploadRoot+"/single.bin", nil), "FORBIDDEN"},
	}
}

func (u *uploadRun) as(key string) *weaverAPI {
	switch key {
	case "control":
		return u.control
	case "read":
		return u.read
	}
	return u.admin
}

// refuse sends one operation and judges its refusal.
func (u *uploadRun) refuse(label, key, query string, vars map[string]any, code string) error {
	return u.r.within(func(ctx context.Context) error {
		reply, err := u.as(key).gql(ctx, "refusal: "+label, query, vars)
		if err != nil {
			return err
		}
		u.rec(judgeRefusal(label+" ("+key+" key)", code, reply.Body))
		return nil
	})
}

func (u *uploadRun) refusals(jobs []made) error {
	for _, rf := range createRefusals() {
		if err := u.refuse("createTorrentJob, "+rf.Label, rf.Key, opUploadCreate, map[string]any{"input": rf.Input}, rf.Code); err != nil {
			return err
		}
	}
	// The preview refuses as createTorrentJob does.
	for _, rf := range createRefusals() {
		if rf.Key == "read" {
			continue
		}
		if err := u.refuse("torrentCreatePlan, "+rf.Label, rf.Key, opUploadPlan, map[string]any{"input": rf.Input}, rf.Code); err != nil {
			return err
		}
	}
	// A tracker's copy: not a torrent, another job's torrent, no such job.
	first, other := jobs[0], jobs[len(jobs)-1]
	for _, c := range []struct {
		label string
		id    int
		file  []byte
		code  string
	}{
		{"addTrackerTorrent, not a torrent", first.Job.ID, []byte("not a torrent"), "TORRENT_COPY_INVALID"},
		{"addTrackerTorrent, another job's torrent", first.Job.ID, other.File, "TORRENT_COPY_DIFFERENT"},
		{"addTrackerTorrent, no such job", 2_000_000_000, first.File, "TORRENT_JOB_NOT_FOUND"},
	} {
		if err := u.r.within(func(ctx context.Context) error {
			reply, err := u.admin.addTrackerCopy(ctx, "refusal: "+c.label, c.id, c.file, "copy.torrent")
			if err != nil {
				return err
			}
			u.rec(judgeRefusal(c.label, c.code, reply.Body))
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// controls holds pause, resume, cancel and remove to a made job. A job in
// flight is not held: nothing lets the flow catch one mid-phase, since a
// job starts as soon as it is queued and a small one is made at once.
func (u *uploadRun) controls(jobs []made) error {
	target := jobs[1].Job.ID
	for _, c := range []struct{ label, query string }{
		{"pause a made job", opUploadPause}, {"resume a made job", opUploadResume}, {"cancel a made job", opUploadCancel},
	} {
		if err := u.refuse(c.label, "admin", c.query, map[string]any{"id": target}, "TORRENT_JOB_STATE"); err != nil {
			return err
		}
	}
	if err := u.refuse("remove a job with a READ key", "read", opUploadRemove, map[string]any{"id": target}, "FORBIDDEN"); err != nil {
		return err
	}
	// Remove: the job goes; a seed it made stays in Downloads.
	for _, m := range jobs {
		if m.Case.Label != "v2-folder-public" && m.Case.Label != "hybrid-single-defaults" {
			continue
		}
		if err := u.r.within(func(ctx context.Context) error {
			if err := u.admin.must(ctx, "removeUploadJob "+m.Case.Label, opUploadRemove, map[string]any{"id": m.Job.ID}, nil); err != nil {
				return err
			}
			gone, err := u.job(ctx, u.admin, m.Job.ID)
			if err != nil {
				return err
			}
			u.res.check(m.Case.Label+": removeUploadJob removes the job", gone == nil, "uploadJob(%d) after the remove: %s", m.Job.ID, rawJSON(gone))
			if m.Job.Torrent.SeedJobID != nil {
				s, err := u.seed(ctx, u.admin, *m.Job.Torrent.SeedJobID)
				if err != nil {
					return err
				}
				u.res.check(m.Case.Label+": removing the job leaves its seed", s != nil, "torrent %d after the remove: %s", *m.Job.Torrent.SeedJobID, rawJSON(s))
			}
			ans, err := u.admin.fetch(ctx, "GET", fmt.Sprintf("/api/uploads/%d/torrent", m.Job.ID), nil)
			if err != nil {
				return err
			}
			u.res.check(m.Case.Label+": the removed job's .torrent is gone", ans.Status == 404, "HTTP %d", ans.Status)
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// ---- the facade ------------------------------------------------------------------

const facadeCreator = "/api/v2/torrentcreator/"

// facadeCall posts one torrentcreator action.
func (u *uploadRun) facadeCall(w *weaverAPI, action string, form url.Values) (httpAnswer, error) {
	var ans httpAnswer
	err := u.r.within(func(ctx context.Context) (err error) {
		ans, err = w.fetch(ctx, "POST", facadeCreator+action, form)
		return err
	})
	if err == nil {
		u.recordHTTP(action, form, ans)
	}
	return ans, err
}

// recordHTTP adds one facade exchange to the transcript (redacted); a
// .torrent body is kept as its length.
func (u *uploadRun) recordHTTP(action string, form url.Values, ans httpAnswer) {
	body := any(string(ans.Body))
	if action == "torrentFile" && ans.Status == 200 {
		body = fmt.Sprintf("<%d bytes>", len(ans.Body))
	}
	vars := map[string]any{}
	for k, v := range form {
		vars[k] = strings.Join(v, ",")
	}
	raw, _ := json.Marshal(map[string]any{"status": ans.Status, "body": body})
	u.admin.record("facade "+action, vars, gqlReply{Body: raw})
}

func taskIDOf(ans httpAnswer) (int, error) {
	var got struct {
		TaskID string `json:"taskID"`
	}
	if ans.Status != 200 || json.Unmarshal(ans.Body, &got) != nil {
		return 0, fmt.Errorf("addTask: HTTP %d %s", ans.Status, snippet(ans.Body))
	}
	return strconv.Atoi(got.TaskID)
}

func (u *uploadRun) facadeTasks(w *weaverAPI, id int) ([]facadeTask, error) {
	form := url.Values{}
	if id > 0 {
		form.Set("taskID", strconv.Itoa(id))
	}
	ans, err := u.facadeCall(w, "status", form)
	if err != nil {
		return nil, err
	}
	if ans.Status != 200 {
		return nil, fmt.Errorf("status: HTTP %d %s", ans.Status, snippet(ans.Body))
	}
	var tasks []facadeTask
	return tasks, json.Unmarshal(ans.Body, &tasks)
}

// facadeFailure is an addTask whose job fails as qBittorrent's task would
// when it runs (creator.rs found_by_the_run and the missing source).
type facadeFailure struct {
	Label string
	Form  url.Values
	Code  string
	Asked int64
}

func facadeFailures() []facadeFailure {
	form := func(path string, more ...string) url.Values {
		f := url.Values{"sourcePath": {path}, "startSeeding": {"false"}}
		for i := 0; i+1 < len(more); i += 2 {
			f.Set(more[i], more[i+1])
		}
		return f
	}
	return []facadeFailure{
		{"a piece size off the block", form(uploadRoot+"/single.bin", "format", "v1", "pieceSize", "12345"), "TORRENT_INVALID_PIECE_SIZE", 12345},
		{"too many pieces", form(uploadRoot+"/bad/many.bin", "format", "v1", "pieceSize", "16384"), "TORRENT_TOO_MANY_PIECES", 16384},
		{"an empty folder", form(uploadRoot+"/bad/empty", "ignoreDotfiles", "false"), "TORRENT_NO_FILES", 0},
		{"only dot files (the default ignores them)", form(uploadRoot + "/bad/dots"), "TORRENT_ALL_FILES_FILTERED", 0},
		{"zero bytes", form(uploadRoot + "/bad/zero"), "TORRENT_ZERO_SIZE", 0},
		{"a missing source", form(uploadRoot + "/nothing-here.bin"), "TORRENT_SOURCE_UNREADABLE", 0},
	}
}

func (u *uploadRun) facade(jobs []made) error {
	var all []int
	// The same cases through addTask: each job and its file as the GraphQL
	// case's, its task as its job.
	for _, m := range jobs {
		c := m.Case
		ans, err := u.facadeCall(u.admin, "addTask", c.form())
		if err != nil {
			return err
		}
		id, err := taskIDOf(ans)
		if err != nil {
			return fmt.Errorf("facade %s: %w", c.Label, err)
		}
		all = append(all, id)
		job, err := u.waitSettled(id)
		if err != nil {
			return err
		}
		label := "facade " + c.Label
		// The form names every option, so the job is the GraphQL case's.
		want, _ := c.want()
		u.rec(judgeJob(label, job, gqlPlan{Name: want.Layout.Name, SingleFile: want.Layout.SingleFile, Format: want.Layout.Format,
			FileCount: want.Layout.FileCount, TotalBytes: want.Layout.TotalBytes, PieceLength: want.Layout.PieceLength, PieceCount: want.Layout.Pieces}, want)...)
		if job.Status != "CREATED" || job.Torrent == nil {
			continue
		}
		want.HashV1, want.HashV2 = deref(job.Torrent.InfoHashV1), deref(job.Torrent.InfoHashV2)
		tasks, err := u.facadeTasks(u.admin, id)
		if err != nil {
			return err
		}
		if len(tasks) != 1 {
			u.res.check(label+": status lists the task", false, "%d tasks for taskID %d", len(tasks), id)
			continue
		}
		u.rec(judgeFacadeTask(label+": status task", tasks[0], job, c.Asked))
		file, err := u.facadeCall(u.admin, "torrentFile", url.Values{"taskID": {strconv.Itoa(id)}})
		if err != nil {
			return err
		}
		route, err := u.torrentFile(u.admin, id)
		if err != nil {
			return err
		}
		u.res.check(label+": torrentFile is the .torrent the upload route serves", file.Status == 200 && string(file.Body) == string(route.Body),
			"torrentFile HTTP %d %d bytes, route HTTP %d %d bytes", file.Status, len(file.Body), route.Status, len(route.Body))
		checks, _ := judgeMetainfo(label, file.Body, want)
		u.rec(checks...)
		u.res.check(label+": the same info as the GraphQL job's", strings.EqualFold(want.HashV1, deref(m.Job.Torrent.InfoHashV1)) && strings.EqualFold(want.HashV2, deref(m.Job.Torrent.InfoHashV2)),
			"facade v1 %s v2 %s; GraphQL v1 %s v2 %s", want.HashV1, want.HashV2, deref(m.Job.Torrent.InfoHashV1), deref(m.Job.Torrent.InfoHashV2))
	}

	// What qBittorrent's task finds only when it runs is a failed task.
	for _, f := range facadeFailures() {
		ans, err := u.facadeCall(u.admin, "addTask", f.Form)
		if err != nil {
			return err
		}
		id, err := taskIDOf(ans)
		if err != nil {
			u.res.check("facade addTask, "+f.Label+": a task", false, "%v", err)
			continue
		}
		all = append(all, id)
		job, err := u.waitSettled(id)
		if err != nil {
			return err
		}
		u.res.check("facade addTask, "+f.Label+": the job fails with "+f.Code, job.Status == "FAILED" && deref(job.ErrorCode) == f.Code,
			"job %d %s %s", id, job.Status, deref(job.ErrorCode))
		tasks, err := u.facadeTasks(u.admin, id)
		if err != nil {
			return err
		}
		if len(tasks) == 1 {
			u.rec(judgeFacadeTask("facade addTask, "+f.Label+": status task", tasks[0], job, f.Asked))
		} else {
			u.res.check("facade addTask, "+f.Label+": status lists the task", false, "%d tasks", len(tasks))
		}
		file, err := u.facadeCall(u.admin, "torrentFile", url.Values{"taskID": {strconv.Itoa(id)}})
		if err != nil {
			return err
		}
		u.res.check("facade torrentFile of a failed task: 409", file.Status == 409, "HTTP %d %q", file.Status, snippet(file.Body))
	}

	// Refusals by HTTP status (creator.rs add_task, refused, status).
	for _, c := range []struct {
		label  string
		key    string
		action string
		form   url.Values
		status int
	}{
		{"addTask with torrentFilePath", "admin", "addTask", url.Values{"sourcePath": {uploadRoot + "/single.bin"}, "torrentFilePath": {"/data/x.torrent"}}, 400},
		{"addTask with a relative path", "admin", "addTask", url.Values{"sourcePath": {"upload-e2e/single.bin"}}, 400},
		{"addTask with no sourcePath", "admin", "addTask", url.Values{}, 400},
		{"addTask outside the download folders, CONTROL key", "control", "addTask", url.Values{"sourcePath": {"/etc/hostname"}}, 403},
		{"addTask a missing path outside the download folders, CONTROL key", "control", "addTask", url.Values{"sourcePath": {"/etc/weaver-e2e-missing"}}, 400},
		{"addTask too large a .torrent", "admin", "addTask", url.Values{"sourcePath": {uploadRoot + "/bad/large.bin"}, "format": {"hybrid"}, "pieceSize": {"16384"}, "startSeeding": {"false"}}, 409},
		{"addTask a link out of the folder", "admin", "addTask", url.Values{"sourcePath": {uploadRoot + "/bad/linkout"}, "startSeeding": {"false"}}, 409},
		{"torrentFile of no task", "admin", "torrentFile", url.Values{"taskID": {"2000000000"}}, 404},
		{"deleteTask of no task", "admin", "deleteTask", url.Values{"taskID": {"2000000000"}}, 404},
		{"status of a task id that is no number", "admin", "status", url.Values{"taskID": {"x"}}, 404},
	} {
		ans, err := u.facadeCall(u.as(c.key), c.action, c.form)
		if err != nil {
			return err
		}
		u.res.check("facade refusal: "+c.label, ans.Status == c.status, "HTTP %d (want %d) %q", ans.Status, c.status, snippet(ans.Body))
	}

	// The list's order and cap: 257 more tasks, all settled, then the
	// newest 256 in order (expectedTaskOrder).
	tiny := url.Values{"sourcePath": {uploadRoot + "/tiny.bin"}, "format": {"v1"}, "startSeeding": {"false"}}
	for i := 0; i <= maxFacadeTasks; i++ {
		ans, err := u.facadeCall(u.admin, "addTask", tiny)
		if err != nil {
			return err
		}
		id, err := taskIDOf(ans)
		if err != nil {
			return err
		}
		all = append(all, id)
	}
	refs, err := u.torrentJobsSettled()
	if err != nil {
		return err
	}
	tasks, err := u.facadeTasks(u.admin, 0)
	if err != nil {
		return err
	}
	u.rec(judgeTaskList("facade status: tasks in order, at most 256", tasks, refs, maxFacadeTasks))
	if err := writeJSON(filepath.Join(u.out, "facade-status.json"), tasks); err != nil {
		return err
	}

	// deleteTask removes each.
	for _, id := range all {
		ans, err := u.facadeCall(u.admin, "deleteTask", url.Values{"taskID": {strconv.Itoa(id)}})
		if err != nil {
			return err
		}
		if ans.Status != 200 {
			u.res.check(fmt.Sprintf("facade deleteTask %d", id), false, "HTTP %d %q", ans.Status, snippet(ans.Body))
		}
	}
	after, err := u.facadeTasks(u.admin, 0)
	if err != nil {
		return err
	}
	left := 0
	for _, t := range after {
		id, _ := strconv.Atoi(t.TaskID)
		if slices.Contains(all, id) {
			left++
		}
	}
	u.res.check("facade deleteTask: no deleted task listed", left == 0, "%d of %d deleted tasks still listed", left, len(all))
	return os.WriteFile(filepath.Join(u.out, "facade-tasks.txt"), []byte(fmt.Sprint(all)+"\n"), 0o644)
}

// maxFacadeTasks is MAX_TORRENT_TASKS (weaver-server-posting-store),
// qBittorrent's TorrentCreator/Manager/MaxTasks default.
const maxFacadeTasks = 256

// torrentJobsSettled waits for every torrent job to settle and lists them.
func (u *uploadRun) torrentJobsSettled() ([]taskRef, error) {
	var refs []taskRef
	err := u.r.within(func(ctx context.Context) error {
		return poll(ctx, "every torrent job settled", func() (bool, error) {
			list, err := u.allUploadJobs(ctx)
			if err != nil {
				return false, err
			}
			refs = refs[:0]
			open := 0
			for _, j := range list {
				if j.Kind != "TORRENT" {
					continue
				}
				refs = append(refs, taskRef{ID: j.ID, Settled: uploadSettled[j.Status]})
				if !uploadSettled[j.Status] {
					open++
				}
			}
			return open == 0, fmt.Errorf("%d torrent jobs not settled", open)
		})
	})
	return refs, err
}

// allUploadJobs pages through uploadJobs.
func (u *uploadRun) allUploadJobs(ctx context.Context) ([]gqlUploadJob, error) {
	var out []gqlUploadJob
	var after any
	for {
		var data struct {
			Page struct {
				Items     []gqlUploadJob `json:"items"`
				NextAfter *int           `json:"nextAfter"`
			} `json:"uploadJobs"`
		}
		if err := u.admin.must(ctx, "uploadJobs", opUploadJobs, map[string]any{"first": 100, "after": after}, &data); err != nil {
			return nil, err
		}
		out = append(out, data.Page.Items...)
		if data.Page.NextAfter == nil || len(data.Page.Items) == 0 {
			return out, nil
		}
		after = *data.Page.NextAfter
	}
}
