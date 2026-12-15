// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// The upload stages hold Weaver's torrent creation (createTorrentJob, the
// facade's torrentcreator, addTrackerTorrent) to what the source defines,
// to what qBittorrent loads, and to what the rig's UNIT3D records. Each
// stage writes upload.json (its checks) and graphql.jsonl (every exchange,
// redacted) under the directory it is given.

// UploadKeys are the API keys below ADMIN the upload stages call Weaver
// with, beside the rig's ADMIN key: the scopes' refusals and redaction are
// read through them. The flow mints them; they are never written.
type UploadKeys struct {
	Control string
	Read    string
}

// uploadRoot is the folder in the Weaver container the stages create
// torrents from: inside the complete folder, where a CONTROL key may place
// a source too.
const uploadRoot = "/data/complete/upload-e2e"

// uploadSource is one payload file the stages place under uploadRoot.
type uploadSource struct {
	Rel  string
	Size int64
	Exec bool
}

// uploadSources are every payload the stages place. Their bytes follow
// from the path alone (uploadPayload), so a later stage finds the same
// files.
var uploadSources = []uploadSource{
	{"single.bin", 3_000_000, true},
	{"hybrid-single.bin", 1_500_000, false},
	{"folder/a.bin", 100_000, false},
	{"folder/sub/b.bin", 70_000, false},
	{"folder/sub/c.txt", 1_234, false},
	{"folder/.hidden", 500, false},
	{"tiny.bin", 20_000, false},
	{"seed-plain.bin", 5_000_000, false},
	{"seed-super.bin", 6_000_000, false},
	{"privacy-private.bin", 40_000, false},
	{"privacy-public.bin", 40_000, false},
}

// uploadSpecials are the refusal fixtures, made in the container where a
// FIFO, links and a name that is not UTF-8 can be made as they are. The
// two large files are sparse: only their plan is read.
const uploadSpecials = `set -e
cd ` + uploadRoot + `
mkdir -p bad/fifo bad/linkout bad/loop bad/name bad/empty bad/dots bad/zero
mkfifo bad/fifo/pipe
printf x > bad/fifo/a.txt
ln -s /etc/hostname bad/linkout/out
printf x > bad/linkout/a.txt
printf x > bad/loop/a.txt
ln -s . bad/loop/self
printf x > "bad/name/$(printf '\377').bin"
printf x > bad/dots/.only
: > bad/zero/z
truncate -s 34359754752 bad/many.bin
truncate -s 34359738368 bad/large.bin
chmod 755 single.bin
chown -R 1000:1000 ` + uploadRoot

// uploadPayload writes size bytes of the payload of rel to w: SHA-256 of
// rel and a block counter, block after block.
func uploadPayload(w io.Writer, rel string, size int64) error {
	var counter [8]byte
	for n, block := int64(0), uint64(0); n < size; block++ {
		binary.BigEndian.PutUint64(counter[:], block)
		sum := sha256.Sum256(append([]byte(rel), counter[:]...))
		chunk := sum[:]
		if left := size - n; left < int64(len(chunk)) {
			chunk = chunk[:left]
		}
		if _, err := w.Write(chunk); err != nil {
			return err
		}
		n += int64(len(chunk))
	}
	return nil
}

// uploadSHA1 is the SHA-1 of rel's payload.
func uploadSHA1(rel string, size int64) string {
	h := sha1.New()
	_ = uploadPayload(h, rel, size)
	return hex.EncodeToString(h.Sum(nil))
}

// uploadRun is one upload stage: its rig, its Weaver clients by scope and
// its result.
type uploadRun struct {
	r       *rig
	out     string
	res     *weaverResult
	admin   *weaverAPI
	control *weaverAPI
	read    *weaverAPI
	// upped: the stage brought the rig up, so it collects the rig's
	// evidence and tears it down.
	upped bool
}

// uploadStage runs body as the stage name, writing its evidence under out.
// needRig names a stage that brings the UNIT3D rig up; seedGoals adds the
// seed-goal stage's second leecher and its 300 s announce interval.
func (g *Rig) uploadStage(name, out string, keys UploadKeys, needRig, seedGoals bool, body func(u *uploadRun) error) (err error) {
	r, err := g.stage(name)
	if err != nil {
		return err
	}
	if err := g.needWeaver(); err != nil {
		return err
	}
	if needRig && r.spec.name != "private-tracker-unit3d" {
		return fmt.Errorf("the upload stages run on the UNIT3D profile, not %s", r.spec.name)
	}
	if strings.TrimSpace(keys.Control) == "" || strings.TrimSpace(keys.Read) == "" {
		return fmt.Errorf("the upload stages need a CONTROL and a READ key")
	}
	registerSecret("weaver-admin-key", r.weaver.APIKey)
	registerSecret("weaver-control-key", keys.Control)
	registerSecret("weaver-read-key", keys.Read)
	registerUploadSecrets()
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	transcript, err := os.Create(filepath.Join(out, "graphql.jsonl"))
	if err != nil {
		return err
	}
	defer transcript.Close()
	admin := &weaverAPI{base: strings.TrimRight(r.weaver.Base, "/"), key: strings.TrimSpace(r.weaver.APIKey), log: redactingWriter{transcript}}
	u := &uploadRun{r: r, out: out, admin: admin,
		control: admin.withKey(strings.TrimSpace(keys.Control)), read: admin.withKey(strings.TrimSpace(keys.Read)),
		res: &weaverResult{Profile: r.spec.name, Started: mdt(time.Now()), Weaver: admin.base, Windows: map[string]weaverWindow{}}}
	if seedGoals {
		r.useSeedGoalServices()
	}
	defer func() {
		if err != nil {
			u.res.Error = err.Error()
		}
		u.res.Finished = mdt(time.Now())
		u.res.Passed = err == nil
		for _, c := range u.res.Checks {
			if !c.OK && !c.NotCompared {
				u.res.Passed = false
			}
		}
		if wErr := writeJSON(filepath.Join(out, "upload.json"), u.res); wErr != nil {
			logf("upload.json: %v", wErr)
		}
		if err == nil && !u.res.Passed {
			err = fmt.Errorf("%s failed; see %s", name, filepath.Join(out, "upload.json"))
		}
		if u.upped {
			if evErr := r.collectEvidence(out, nil); evErr != nil {
				logf("evidence: %v", evErr)
			}
			err = r.teardown(err)
		}
	}()
	return body(u)
}

// up brings the rig up: its tracker, its clients and the synthetic
// torrent the qBittorrent seeder seeds, which the upload checks leave
// alone.
func (u *uploadRun) up() error {
	u.upped = true
	return u.r.up()
}

func (u *uploadRun) rec(cs ...smokeCheck) {
	for _, c := range cs {
		u.res.record(c)
	}
}

// unit3d is the rig's UNIT3D.
func (u *uploadRun) unit3d() (*unit3dTracker, error) {
	t, ok := u.r.tracker.(*unit3dTracker)
	if !ok {
		return nil, fmt.Errorf("the upload stages need the UNIT3D tracker")
	}
	return t, nil
}

// place puts the payloads and the refusal fixtures under uploadRoot in the
// Weaver container, once: a later stage finds them there and leaves them,
// since a seed may be reading them.
func (u *uploadRun) place(ctx context.Context) error {
	r := u.r
	container := r.weaver.Container
	if _, err := r.dockerOutput(ctx, "exec", container, "test", "-d", uploadRoot); err == nil {
		return nil
	}
	host := filepath.Join(r.runDir, "upload-src", filepath.Base(uploadRoot))
	for _, s := range uploadSources {
		path := filepath.Join(host, filepath.FromSlash(s.Rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		mode := os.FileMode(0o644)
		if s.Exec {
			mode = 0o755
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
		if err != nil {
			return err
		}
		werr := uploadPayload(f, s.Rel, s.Size)
		if cerr := f.Close(); werr == nil {
			werr = cerr
		}
		if werr != nil {
			return werr
		}
	}
	if _, err := r.dockerOutput(ctx, "cp", host, container+":"+filepath.Dir(uploadRoot)+"/"); err != nil {
		return err
	}
	_, err := r.dockerOutput(ctx, "exec", "-u", "0", container, "sh", "-c", uploadSpecials)
	return err
}

// uploadSecrets are the made-up secrets the stages put in tracker and web
// seed URLs: registered so no evidence holds them, and scanned for by the
// privacy stage.
var uploadSecrets = map[string]string{
	"e2e-tracker-passkey": "e2eprivatepasskey000000000000001",
	"e2e-seed-password":   "e2eseedpassword0001",
	"e2e-seed-token":      "e2eseedtoken0000000001",
}

func registerUploadSecrets() {
	for role, value := range uploadSecrets {
		registerSecret(role, value)
	}
}

// Made-up URLs of the creation cases: none resolves (.invalid), and no job
// that names them is seeded.
var (
	uploadTrackerA = "http://tracker-a.invalid:6969/announce/" + uploadSecrets["e2e-tracker-passkey"]
	uploadTrackerB = "udp://tracker-b.invalid:6969/announce"
	uploadWebSeed  = "https://seeduser:" + uploadSecrets["e2e-seed-password"] + "@webseed.invalid/files/?token=" + uploadSecrets["e2e-seed-token"] + "#part"
	uploadWebSeedA = "https://webseed-a.invalid/folder/"
	uploadWebSeedB = "https://webseed-b.invalid/folder/"
)

// ---- Weaver ---------------------------------------------------------------------

var uploadSettled = map[string]bool{"CREATED": true, "FAILED": true, "CANCELLED": true}

// job reads one upload job; nil when Weaver holds none under id.
func (u *uploadRun) job(ctx context.Context, w *weaverAPI, id int) (*gqlUploadJob, error) {
	var data struct {
		Job *gqlUploadJob `json:"uploadJob"`
	}
	err := w.must(ctx, fmt.Sprintf("uploadJob %d", id), opUploadJob, map[string]any{"id": id}, &data)
	return data.Job, err
}

// waitSettled waits for job id to be created, failed or cancelled.
func (u *uploadRun) waitSettled(id int) (gqlUploadJob, error) {
	var job gqlUploadJob
	err := u.r.within(func(ctx context.Context) error {
		return poll(ctx, fmt.Sprintf("upload job %d settled", id), func() (bool, error) {
			got, err := u.job(ctx, u.admin, id)
			if err != nil || got == nil {
				return false, err
			}
			job = *got
			return uploadSettled[got.Status], fmt.Errorf("status %s", got.Status)
		})
	})
	return job, err
}

// create sends createTorrentJob and waits for the job to settle.
func (u *uploadRun) create(label string, input map[string]any) (gqlUploadJob, error) {
	var data struct {
		Job gqlUploadJob `json:"createTorrentJob"`
	}
	if err := u.r.within(func(ctx context.Context) error {
		return u.admin.must(ctx, label+": createTorrentJob", opUploadCreate, map[string]any{"input": input}, &data)
	}); err != nil {
		return gqlUploadJob{}, err
	}
	return u.waitSettled(data.Job.ID)
}

// plan sends torrentCreatePlan.
func (u *uploadRun) plan(label string, input map[string]any) (gqlPlan, error) {
	var data struct {
		Plan gqlPlan `json:"torrentCreatePlan"`
	}
	err := u.r.within(func(ctx context.Context) error {
		return u.admin.must(ctx, label+": torrentCreatePlan", opUploadPlan, map[string]any{"input": input}, &data)
	})
	return data.Plan, err
}

// torrentFile reads a job's .torrent from GET /api/uploads/{id}/torrent.
func (u *uploadRun) torrentFile(w *weaverAPI, id int) (httpAnswer, error) {
	var ans httpAnswer
	err := u.r.within(func(ctx context.Context) (err error) {
		ans, err = w.fetch(ctx, "GET", fmt.Sprintf("/api/uploads/%d/torrent", id), nil)
		return err
	})
	return ans, err
}

// seed reads one torrent of Downloads; nil when Weaver holds none.
func (u *uploadRun) seed(ctx context.Context, w *weaverAPI, id int) (*gqlSeed, error) {
	var data struct {
		Torrent *gqlSeed `json:"torrent"`
	}
	err := w.must(ctx, fmt.Sprintf("torrent %d", id), opUploadSeed, map[string]any{"id": id}, &data)
	return data.Torrent, err
}

// seeds lists Downloads' torrents with their hashes.
func (u *uploadRun) seeds(ctx context.Context) ([]gqlSeed, error) {
	var data struct {
		Torrents struct {
			Items []gqlSeed `json:"items"`
		} `json:"torrents"`
	}
	err := u.admin.must(ctx, "torrents", opUploadSeeds, nil, &data)
	return data.Torrents.Items, err
}

// keep writes a made .torrent where qBittorrent and the tracker's upload
// read it (the run directory, never evidence), and its redacted copy and
// facts under the stage's evidence.
func (u *uploadRun) keep(label string, raw []byte, facts any) (string, error) {
	dir := filepath.Join(u.r.runDir, "torrent", "upload")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(dir, label+".torrent")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		return "", err
	}
	if err := writeRedacted(filepath.Join(mkdir(u.out, "torrents"), label+".torrent"), raw); err != nil {
		return "", err
	}
	if facts != nil {
		if err := writeJSON(filepath.Join(u.out, "torrents", label+".json"), facts); err != nil {
			return "", err
		}
	}
	return path, nil
}

// rawJSON is a value's JSON, for a check's detail.
func rawJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
