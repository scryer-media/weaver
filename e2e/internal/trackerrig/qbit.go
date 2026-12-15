// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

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
	"path/filepath"
	"strings"
)

// qbit is a minimal qBittorrent Web API v2 client for the rig's two clients.
type qbit struct {
	base   string
	client *http.Client
	cookie string
}

type qbitTorrent struct {
	Hash     string  `json:"hash"`
	Name     string  `json:"name"`
	State    string  `json:"state"`
	Progress float64 `json:"progress"`
	Size     int64   `json:"size"`
	Private  *bool   `json:"private"`
	Tracker  string  `json:"tracker"`
	// Downloaded is the payload bytes the torrent took, all sessions.
	Downloaded int64 `json:"downloaded"`
	// The seed-goal stage's fields: all-time and session upload and
	// download, the ratio qBittorrent computes from them, seconds seeded,
	// when it completed (Unix seconds, -1 or 0 before), and the share limits
	// it applies (-2 = the global limit, -1 = none).
	Uploaded          int64   `json:"uploaded"`
	UploadedSession   int64   `json:"uploaded_session"`
	DownloadedSession int64   `json:"downloaded_session"`
	Ratio             float64 `json:"ratio"`
	SeedingTime       int64   `json:"seeding_time"`
	CompletionOn      int64   `json:"completion_on"`
	RatioLimit        float64 `json:"ratio_limit"`
	MaxRatio          float64 `json:"max_ratio"`
	SeedingTimeLimit  int64   `json:"seeding_time_limit"`
	MaxSeedingTime    int64   `json:"max_seeding_time"`
}

// qbitStopped reports a torrent state qBittorrent shows for a torrent it
// stopped (5.x) or paused (4.x).
func qbitStopped(state string) bool {
	switch state {
	case "stoppedUP", "stoppedDL", "pausedUP", "pausedDL":
		return true
	}
	return false
}

func newQbit(base string) *qbit {
	// No client timeout: every call carries the step's context and its bound.
	return &qbit{base: base, client: &http.Client{}}
}

// headers mirror internal/scryer: qBittorrent checks Host/Origin/Referer
// against its own WebUI port (8080 in the container), not the published one.
func (q *qbit) headers(req *http.Request) {
	req.Host = "127.0.0.1:8080"
	req.Header.Set("Referer", "http://127.0.0.1:8080")
	req.Header.Set("Origin", "http://127.0.0.1:8080")
	if q.cookie != "" {
		req.Header.Set("Cookie", q.cookie)
	}
}

// login polls until the WebUI hands out a session.
func (q *qbit) login(ctx context.Context) error {
	return poll(ctx, "qBittorrent login at "+q.base, func() (bool, error) {
		err := q.loginOnce(ctx)
		return err == nil, err
	})
}

// loginOnce asks the WebUI for a session once.
func (q *qbit) loginOnce(ctx context.Context) error {
	form := url.Values{"username": {"scryer"}, "password": {"scryer-pass"}}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, q.base+"/api/v2/auth/login", strings.NewReader(form.Encode()))
	q.headers(req)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := q.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	for _, c := range resp.Cookies() {
		if c.Name == "SID" || strings.HasPrefix(c.Name, "QBT_SID") {
			q.cookie = c.Name + "=" + c.Value
			return nil
		}
	}
	return fmt.Errorf("login HTTP %d without a session cookie", resp.StatusCode)
}

func (q *qbit) do(ctx context.Context, method, path string, body io.Reader, contentType string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, q.base+path, body)
	if err != nil {
		return nil, err
	}
	q.headers(req)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := q.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return raw, fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return raw, nil
}

func (q *qbit) get(ctx context.Context, path string) ([]byte, error) {
	return q.do(ctx, http.MethodGet, path, nil, "")
}

func (q *qbit) postForm(ctx context.Context, path string, form url.Values) ([]byte, error) {
	return q.do(ctx, http.MethodPost, path, strings.NewReader(form.Encode()), "application/x-www-form-urlencoded")
}

// addTorrent adds a .torrent saved to /qbittorrent-downloads. complete=true
// skips the hash check (the payload is already in place).
func (q *qbit) addTorrent(ctx context.Context, torrentPath string, complete bool) error {
	return q.addTorrentAs(ctx, torrentPath, complete, false)
}

// addTorrentAs is addTorrent, the torrent added stopped when stopped is set:
// an SSL torrent's certificate is set before it connects to anyone.
func (q *qbit) addTorrentAs(ctx context.Context, torrentPath string, complete, stopped bool) error {
	raw, err := os.ReadFile(torrentPath)
	if err != nil {
		return err
	}
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	_ = w.WriteField("savepath", "/qbittorrent-downloads")
	// qBittorrent 5.3 reads seedMode and stopped; it no longer reads
	// skip_checking or paused.
	_ = w.WriteField("seedMode", fmt.Sprint(complete))
	_ = w.WriteField("stopped", fmt.Sprint(stopped))
	part, _ := w.CreateFormFile("torrents", filepath.Base(torrentPath))
	_, _ = part.Write(raw)
	_ = w.Close()
	out, err := q.do(ctx, http.MethodPost, "/api/v2/torrents/add", &body, w.FormDataContentType())
	if err != nil {
		return err
	}
	if text := strings.TrimSpace(string(out)); text == "Fails." {
		return fmt.Errorf("torrents/add answered Fails.")
	}
	return nil
}

// waitListed waits until a torrent just added is in the session: torrents/add
// answers before qBittorrent has added it, and per-torrent actions on a hash
// it does not hold yet answer 404.
func (q *qbit) waitListed(ctx context.Context, hash string) error {
	_, err := q.waitTorrent(ctx, hash, "listed", func(qbitTorrent) bool { return true })
	return err
}

func (q *qbit) torrents(ctx context.Context) ([]qbitTorrent, error) {
	raw, err := q.get(ctx, "/api/v2/torrents/info")
	if err != nil {
		return nil, err
	}
	var list []qbitTorrent
	err = json.Unmarshal(raw, &list)
	return list, err
}

func (q *qbit) waitTorrent(ctx context.Context, hash, what string, cond func(qbitTorrent) bool) (qbitTorrent, error) {
	var found qbitTorrent
	err := poll(ctx, fmt.Sprintf("%s: torrent %s %s", q.base, hash, what), func() (bool, error) {
		list, err := q.torrents(ctx)
		if err != nil {
			return false, err
		}
		for _, t := range list {
			if strings.EqualFold(t.Hash, hash) {
				found = t
				if cond(t) {
					return true, nil
				}
				return false, fmt.Errorf("state %s progress %.3f", t.State, t.Progress)
			}
		}
		return false, fmt.Errorf("not listed yet")
	})
	return found, err
}

func (q *qbit) stop(ctx context.Context, hash string) error {
	// 5.x renamed pause -> stop; try the new name, fall back to the old.
	if _, err := q.postForm(ctx, "/api/v2/torrents/stop", url.Values{"hashes": {hash}}); err == nil {
		return nil
	}
	_, err := q.postForm(ctx, "/api/v2/torrents/pause", url.Values{"hashes": {hash}})
	return err
}

// deleteTorrent removes the torrent and its files.
func (q *qbit) deleteTorrent(ctx context.Context, hash string) error {
	_, err := q.postForm(ctx, "/api/v2/torrents/delete", url.Values{"hashes": {hash}, "deleteFiles": {"true"}})
	return err
}

func (q *qbit) start(ctx context.Context, hash string) error {
	// 5.x renamed resume -> start; try the new name, fall back to the old.
	if _, err := q.postForm(ctx, "/api/v2/torrents/start", url.Values{"hashes": {hash}}); err == nil {
		return nil
	}
	_, err := q.postForm(ctx, "/api/v2/torrents/resume", url.Values{"hashes": {hash}})
	return err
}

// sslParameters is a torrent's SSL certificate, private key and DH
// parameters, all PEM, as torrents/SSLParameters and
// torrents/setSSLParameters carry them.
type sslParameters struct {
	Certificate string `json:"ssl_certificate"`
	PrivateKey  string `json:"ssl_private_key"`
	DHParams    string `json:"ssl_dh_params"`
}

// setSSLParameters hands an SSL torrent its peer identity; qBittorrent passes
// it to libtorrent (set_ssl_certificate_buffer) at once, running or not.
func (q *qbit) setSSLParameters(ctx context.Context, hash string, p sslParameters) error {
	_, err := q.postForm(ctx, "/api/v2/torrents/setSSLParameters", url.Values{
		"hash":            {hash},
		"ssl_certificate": {p.Certificate},
		"ssl_private_key": {p.PrivateKey},
		"ssl_dh_params":   {p.DHParams},
	})
	return err
}

func (q *qbit) sslParameters(ctx context.Context, hash string) (sslParameters, error) {
	var p sslParameters
	raw, err := q.get(ctx, "/api/v2/torrents/SSLParameters?hash="+url.QueryEscape(hash))
	if err != nil {
		return p, err
	}
	return p, json.Unmarshal(raw, &p)
}

// addPeers hands the client peers for a torrent, which it dials itself.
func (q *qbit) addPeers(ctx context.Context, hash string, peers ...string) error {
	_, err := q.postForm(ctx, "/api/v2/torrents/addPeers", url.Values{"hashes": {hash}, "peers": {strings.Join(peers, "|")}})
	return err
}

// build is the running client's version and the libraries it was built
// with (app/version, app/buildInfo).
func (q *qbit) build(ctx context.Context) (string, map[string]any, error) {
	version, err := q.get(ctx, "/api/v2/app/version")
	if err != nil {
		return "", nil, err
	}
	raw, err := q.get(ctx, "/api/v2/app/buildInfo")
	if err != nil {
		return "", nil, err
	}
	var info map[string]any
	return strings.TrimSpace(string(version)), info, json.Unmarshal(raw, &info)
}

// setPreferences sets app/preferences fields on the running client.
func (q *qbit) setPreferences(ctx context.Context, prefs map[string]any) error {
	raw, err := json.Marshal(prefs)
	if err != nil {
		return err
	}
	_, err = q.postForm(ctx, "/api/v2/app/setPreferences", url.Values{"json": {string(raw)}})
	return err
}

// preferences reads the running client's app/preferences whole.
func (q *qbit) preferences(ctx context.Context) (map[string]any, error) {
	raw, err := q.get(ctx, "/api/v2/app/preferences")
	if err != nil {
		return nil, err
	}
	var prefs map[string]any
	return prefs, json.Unmarshal(raw, &prefs)
}

func (q *qbit) reannounce(ctx context.Context, hash string) error {
	_, err := q.postForm(ctx, "/api/v2/torrents/reannounce", url.Values{"hashes": {hash}})
	return err
}

// boolPrefs reads the running client's discovery preferences
// (app/preferences "pex", "dht", "lsd"), which is what the session uses, not
// what a config file says. A missing field is an error.
func (q *qbit) boolPrefs(ctx context.Context) (map[string]bool, error) {
	raw, err := q.get(ctx, "/api/v2/app/preferences")
	if err != nil {
		return nil, err
	}
	var prefs map[string]any
	if err := json.Unmarshal(raw, &prefs); err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, name := range []string{"pex", "dht", "lsd"} {
		v, ok := prefs[name].(bool)
		if !ok {
			return nil, fmt.Errorf("preferences carry no boolean %s field", name)
		}
		out[name] = v
	}
	return out, nil
}
