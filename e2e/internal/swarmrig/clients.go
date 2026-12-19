// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"

	"github.com/scryer-media/weaver/e2e/internal/trackerrig"
)

// ---- qBittorrent (Web API v2, through the private-tracker rig's client) ----

// qbt is one qBittorrent peer: its WebUI client, its service, its address on
// the swarm network and the run directory bind-mounted at its downloads.
type qbt struct {
	name    string
	service string
	api     *trackerrig.QBit
	ip      string
	dir     string
}

// qbtTorrent is torrents/info's view of one torrent.
type qbtTorrent struct {
	Hash       string  `json:"hash"`
	State      string  `json:"state"`
	Progress   float64 `json:"progress"`
	Size       int64   `json:"size"`
	Downloaded int64   `json:"downloaded"`
	Uploaded   int64   `json:"uploaded"`
	Completed  int64   `json:"completed"`
}

// qbtPeer is one entry of sync/torrentPeers (synccontroller.cpp KEY_PEER_*).
// Flags are peerinfo.cpp's letters: X from PEX, H from DHT, E encrypted
// traffic, e encrypted handshake, I incoming.
type qbtPeer struct {
	IP         string  `json:"ip"`
	Port       int     `json:"port"`
	Client     string  `json:"client"`
	Flags      string  `json:"flags"`
	Connection string  `json:"connection"`
	Progress   float64 `json:"progress"`
	Downloaded int64   `json:"downloaded"`
	Uploaded   int64   `json:"uploaded"`
}

// qbtLogPeer is one log/peers entry (logcontroller.cpp): a peer blocked
// (peer_blocked_alert) or banned (peer_ban_alert).
type qbtLogPeer struct {
	ID      int64  `json:"id"`
	IP      string `json:"ip"`
	Blocked bool   `json:"blocked"`
	Reason  string `json:"reason"`
}

// qbtLogLine is one log/main entry.
type qbtLogLine struct {
	ID      int64  `json:"id"`
	Message string `json:"message"`
	Type    int    `json:"type"`
}

func (q *qbt) getJSON(ctx context.Context, path string, out any) error {
	raw, err := q.api.Do(ctx, http.MethodGet, path, nil, "")
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

func (q *qbt) post(ctx context.Context, path string, form url.Values) ([]byte, error) {
	return q.api.Do(ctx, http.MethodPost, path, strings.NewReader(form.Encode()), "application/x-www-form-urlencoded")
}

func (q *qbt) torrent(ctx context.Context, hash string) (*qbtTorrent, error) {
	var list []qbtTorrent
	if err := q.getJSON(ctx, "/api/v2/torrents/info?hashes="+url.QueryEscape(hash), &list); err != nil {
		return nil, err
	}
	for i := range list {
		if strings.EqualFold(list[i].Hash, hash) {
			return &list[i], nil
		}
	}
	return nil, nil
}

func (q *qbt) peers(ctx context.Context, hash string) (map[string]qbtPeer, error) {
	var out struct {
		Peers map[string]qbtPeer `json:"peers"`
	}
	err := q.getJSON(ctx, "/api/v2/sync/torrentPeers?rid=0&hash="+url.QueryEscape(hash), &out)
	return out.Peers, err
}

// wasted is torrents/properties total_wasted: libtorrent's failed plus
// redundant bytes (TorrentImpl::wastedSize).
func (q *qbt) wasted(ctx context.Context, hash string) (int64, error) {
	var out struct {
		Wasted int64 `json:"total_wasted"`
	}
	err := q.getJSON(ctx, "/api/v2/torrents/properties?hash="+url.QueryEscape(hash), &out)
	return out.Wasted, err
}

func (q *qbt) pieceStates(ctx context.Context, hash string) ([]int, error) {
	var out []int
	err := q.getJSON(ctx, "/api/v2/torrents/pieceStates?hash="+url.QueryEscape(hash), &out)
	return out, err
}

func (q *qbt) logPeers(ctx context.Context, after int64) ([]qbtLogPeer, error) {
	var out []qbtLogPeer
	err := q.getJSON(ctx, fmt.Sprintf("/api/v2/log/peers?last_known_id=%d", after), &out)
	return out, err
}

func (q *qbt) logMain(ctx context.Context, after int64) ([]qbtLogLine, error) {
	var out []qbtLogLine
	err := q.getJSON(ctx, fmt.Sprintf("/api/v2/log/main?last_known_id=%d", after), &out)
	return out, err
}

// logMark is the newest log/main and log/peers ids: a check reads only what
// comes after.
func (q *qbt) logMark(ctx context.Context) (main, peers int64, err error) {
	lines, err := q.logMain(ctx, -1)
	if err != nil {
		return 0, 0, err
	}
	for _, l := range lines {
		main = max(main, l.ID)
	}
	ps, err := q.logPeers(ctx, -1)
	for _, p := range ps {
		peers = max(peers, p.ID)
	}
	return main, peers, err
}

func (q *qbt) addFile(ctx context.Context, path string, complete bool) error {
	return q.api.AddTorrentFile(ctx, path, complete, false)
}

func (q *qbt) addMagnet(ctx context.Context, magnet string) error {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	_ = w.WriteField("urls", magnet)
	_ = w.WriteField("savepath", "/qbittorrent-downloads")
	_ = w.Close()
	_, err := q.api.Do(ctx, http.MethodPost, "/api/v2/torrents/add", &body, w.FormDataContentType())
	return err
}

// filePrio sets the priority of file indexes (0 skips a file).
func (q *qbt) filePrio(ctx context.Context, hash string, ids []int, prio int) error {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = fmt.Sprint(id)
	}
	_, err := q.post(ctx, "/api/v2/torrents/filePrio", url.Values{"hash": {hash}, "id": {strings.Join(parts, "|")}, "priority": {fmt.Sprint(prio)}})
	return err
}

func (q *qbt) superSeed(ctx context.Context, hash string, on bool) error {
	_, err := q.post(ctx, "/api/v2/torrents/setSuperSeeding", url.Values{"hashes": {hash}, "value": {fmt.Sprint(on)}})
	return err
}

// createTorrent asks torrentcreator/addTask for a torrent of sourcePath
// (torrentcreatorcontroller.cpp addTaskAction) and answers the task id.
func (q *qbt) createTorrent(ctx context.Context, sourcePath, format string, trackers []string, startSeeding bool) (string, error) {
	raw, err := q.post(ctx, "/api/v2/torrentcreator/addTask", url.Values{
		"sourcePath": {sourcePath}, "format": {format}, "trackers": {strings.Join(trackers, "\n")},
		"startSeeding": {fmt.Sprint(startSeeding)}, "private": {"false"},
	})
	if err != nil {
		return "", err
	}
	var out struct {
		TaskID string `json:"taskID"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || out.TaskID == "" {
		return "", fmt.Errorf("torrentcreator/addTask answered %q", raw)
	}
	return out.TaskID, nil
}

func (q *qbt) creatorStatus(ctx context.Context, task string) (status, errMsg string, err error) {
	var out []struct {
		Status string `json:"status"`
		Error  string `json:"errorMessage"`
	}
	if err := q.getJSON(ctx, "/api/v2/torrentcreator/status?taskID="+url.QueryEscape(task), &out); err != nil {
		return "", "", err
	}
	if len(out) == 0 {
		return "", "", fmt.Errorf("torrentcreator task %s unknown", task)
	}
	return out[0].Status, out[0].Error, nil
}

func (q *qbt) creatorFile(ctx context.Context, task string) ([]byte, error) {
	return q.api.Do(ctx, http.MethodGet, "/api/v2/torrentcreator/torrentFile?taskID="+url.QueryEscape(task), nil, "")
}

// waitProgress waits until the torrent is listed and want holds for it.
func (q *qbt) wait(ctx context.Context, hash, what string, want func(*qbtTorrent) bool) (*qbtTorrent, error) {
	var seen *qbtTorrent
	err := waitFor(ctx, q.name+" "+what, func() (bool, string, error) {
		t, err := q.torrent(ctx, hash)
		if err != nil || t == nil {
			return false, "not listed", err
		}
		seen = t
		if want(t) {
			return true, "", nil
		}
		// serialize_torrent.cpp: "error" (a storage error) and
		// "missingFiles" stay until someone acts on the torrent.
		if t.State == "error" || t.State == "missingFiles" {
			return false, t.State, settled(fmt.Errorf("%s reports the torrent %s", q.name, t.State))
		}
		return false, fmt.Sprintf("%s %.3f", t.State, t.Progress), nil
	})
	return seen, err
}

func complete(t *qbtTorrent) bool { return t.Progress >= 1 }

// gone waits until q no longer lists the torrent.
func (q *qbt) gone(ctx context.Context, hash string) error {
	return waitFor(ctx, q.name+" lets go of "+hash, func() (bool, string, error) {
		t, err := q.torrent(ctx, hash)
		return err == nil && t == nil, "listed", err
	})
}

// drop deletes the torrent with its files and waits until it is gone.
func (q *qbt) drop(ctx context.Context, hash string) error {
	if err := q.api.Delete(ctx, hash); err != nil {
		return err
	}
	return q.gone(ctx, hash)
}

// encryption sets the session's encryption mode (app/preferences
// "encryption": 0 prefer, 1 require, 2 disable; libtorrent applies it to
// new connections).
func (q *qbt) encryption(ctx context.Context, mode int) error {
	return q.api.SetPreferences(ctx, map[string]any{"encryption": mode})
}

// downloadLimit sets one torrent's download limit in bytes per second (0 is
// none).
func (q *qbt) downloadLimit(ctx context.Context, hash string, bps int64) error {
	_, err := q.post(ctx, "/api/v2/torrents/setDownloadLimit", url.Values{"hashes": {hash}, "limit": {fmt.Sprint(bps)}})
	return err
}

// addStopped adds a .torrent stopped and waits until it is listed.
func (q *qbt) addStopped(ctx context.Context, path, hash string) error {
	if err := q.api.AddTorrentFile(ctx, path, false, true); err != nil {
		return err
	}
	_, err := q.wait(ctx, hash, "lists "+hash, func(*qbtTorrent) bool { return true })
	return err
}

// ---- rqbit (its HTTP API, as the torrent lane drives it) ----

type rqbit struct {
	base string
	ip   string
	dir  string
	http *http.Client
}

type rqbitStats struct {
	State         string `json:"state"`
	Error         string `json:"error"`
	ProgressBytes int64  `json:"progress_bytes"`
	UploadedBytes int64  `json:"uploaded_bytes"`
	TotalBytes    int64  `json:"total_bytes"`
	Finished      bool   `json:"finished"`
}

// add hands rqbit a fixture's .torrent to save under folder (a path in its
// container), as place and hashesIn lay it out there, and peers it dials
// first.
func (r *rqbit) add(ctx context.Context, fix *Fixture, folder string, peers []string) error {
	data, err := os.ReadFile(fix.TorrentPath)
	if err != nil {
		return err
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, r.base+"/torrents?"+rqbitAddQuery(fix, folder, peers).Encode(), bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/x-bittorrent")
	resp, err := r.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("rqbit add: %d %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// rqbitAddQuery is POST /torrents' query for fix saved under folder.
// overwrite lets rqbit open files already there (storage/filesystem/fs.rs
// opens them read-write; without it each must be new). An output_folder
// given is used as is: rqbit writes each file at output_folder/<path in the
// torrent>, with no folder of the torrent's name (session.rs add_torrent,
// "(Some(o), None) => PathBuf::from(o)"). place and hashesIn keep a
// multi-file torrent under a folder of its name, so that folder is added
// here; a single-file torrent's one file already bears the name.
// initial_peers is comma-separated (http_api_types.rs InitialPeers).
func rqbitAddQuery(fix *Fixture, folder string, peers []string) url.Values {
	if len(fix.Spec.Files) > 1 {
		folder = path.Join(folder, fix.Spec.Name)
	}
	q := url.Values{"overwrite": {"true"}, "output_folder": {folder}}
	if len(peers) > 0 {
		q.Set("initial_peers", strings.Join(peers, ","))
	}
	return q
}

func (r *rqbit) stats(ctx context.Context, hash string) (*rqbitStats, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, r.base+"/torrents/"+hash+"/stats/v1", nil)
	resp, err := r.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("rqbit stats: %d %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var s rqbitStats
	return &s, json.Unmarshal(body, &s)
}

// wait waits until rqbit holds every byte of the torrent: stats/v1
// "finished" (torrent_state/stats.rs TorrentStats), which a torrent added
// over a complete payload reaches once its initial check has read it
// (torrent_state/initializing.rs resume_or_check). An "error" ends the wait:
// the torrent stays in it until it is started again.
func (r *rqbit) wait(ctx context.Context, hash, what string) error {
	return waitFor(ctx, "rqbit "+what, func() (bool, string, error) {
		st, err := r.stats(ctx, hash)
		if err != nil || st == nil {
			return false, "not listed", err
		}
		if st.Error != "" {
			return false, st.Error, settled(fmt.Errorf("rqbit: %s", st.Error))
		}
		return st.Finished, fmt.Sprintf("%s %d/%d", st.State, st.ProgressBytes, st.TotalBytes), nil
	})
}

func (r *rqbit) forget(ctx context.Context, hash string) error {
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, r.base+"/torrents/"+hash+"/forget", nil)
	resp, err := r.http.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// ---- the fixture tracker's event log ----

type trackerEvent struct {
	Sequence int64  `json:"sequence"`
	Infohash string `json:"infohash"`
	PeerID   string `json:"peerId"`
	IP       string `json:"ip"`
	// Named is the address the I2P tracker read in the announce's `ip=`.
	Named      string `json:"named"`
	Port       int    `json:"port"`
	Event      string `json:"event"`
	Left       int64  `json:"left"`
	Uploaded   int64  `json:"uploaded"`
	Downloaded int64  `json:"downloaded"`
}

type tracker struct {
	base string
	http *http.Client
}

func (t *tracker) events(ctx context.Context, after int64) ([]trackerEvent, int64, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/events?after=%d", t.base, after), nil)
	resp, err := t.http.Do(req)
	if err != nil {
		return nil, after, err
	}
	defer resp.Body.Close()
	var out struct {
		Sequence int64          `json:"sequence"`
		Events   []trackerEvent `json:"events"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, after, err
	}
	return out.Events, out.Sequence, nil
}

func (t *tracker) mark(ctx context.Context) (int64, error) {
	_, seq, err := t.events(ctx, 1<<62)
	return seq, err
}
