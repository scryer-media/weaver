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
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// ---- Gazelle + Ocelot ------------------------------------------------------
//
// Everything goes through Gazelle's own flows, so Ocelot learns users and the
// torrent the way it does on a real site:
//   - the first account registered on a new install becomes Sysop and is
//     enabled at once;
//   - each client account (seeder, leecher, client) registers the same way,
//     then confirms with the token Gazelle e-mails (read from Postgres
//     user_token), which enables it and makes Gazelle call Ocelot
//     /<TRACKER_SECRET>/update?action=add_user;
//   - the Sysop uploads the synthetic torrent (category Applications), and
//     Gazelle calls update?action=add_torrent;
//   - a client's passkey is its users_main.torrent_pass (Gazelle's
//     announceKey), which Ocelot routes as /<passkey>/announce.

const (
	// ocelotSiteSecret is TRACKER_SECRET / TRACKER_REPORTKEY: Gazelle's
	// default, matched by services/ptr-ocelot/ocelot.conf.
	ocelotSiteSecret = "00000000000000000000000000000000"
	ocelotPassword   = "Ptr-rig-Pass-2026"
	ocelotSysop      = "ptrsysop"
)

type ocelotTracker struct {
	rig *rig
	// web is Gazelle's published address, proxy the Ocelot proxy's.
	web   string
	proxy string
}

// bind reads the published addresses of Gazelle and the Ocelot proxy.
func (t *ocelotTracker) bind(ctx context.Context) (err error) {
	if t.web, err = t.rig.hostURL(ctx, "gazelle-web", 80); err != nil {
		return err
	}
	t.proxy, err = t.rig.hostURL(ctx, "ocelot-proxy", 34000)
	return err
}

// session returns a client with its own cookie jar that never follows a
// redirect (Gazelle redirects to SITE_URL, and a 302 is itself the answer).
func newSession() *http.Client {
	jar, _ := cookiejar.New(nil)
	return &http.Client{
		Jar: jar,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func (t *ocelotTracker) do(ctx context.Context, c *http.Client, method, path string, body io.Reader, contentType string) (int, http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, t.web+path, body)
	if err != nil {
		return 0, nil, nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, raw, nil
}

func (t *ocelotTracker) postForm(ctx context.Context, c *http.Client, path string, form url.Values) (int, http.Header, []byte, error) {
	return t.do(ctx, c, http.MethodPost, path, strings.NewReader(form.Encode()), "application/x-www-form-urlencoded")
}

// waitReady waits for Gazelle (its nginx starts only after the migrations),
// for Ocelot behind its proxy, and registers the Sysop.
func (t *ocelotTracker) waitReady(ctx context.Context) error {
	c := newSession()
	if err := poll(ctx, "gazelle login page", func() (bool, error) {
		code, _, _, err := t.do(ctx, c, http.MethodGet, "/login.php", nil, "")
		if err != nil {
			return false, err
		}
		return code == 200, fmt.Errorf("login.php HTTP %d", code)
	}); err != nil {
		return err
	}
	if err := poll(ctx, "ocelot via ocelot-proxy", func() (bool, error) {
		code, err := getStatus(ctx, t.proxy+"/"+ocelotSiteSecret+"/report?get=stats")
		if err != nil {
			return false, err
		}
		// nginx answers 502 until Ocelot listens; Ocelot answers its stats
		// report (report_password in ocelot.conf) with 200.
		return code == http.StatusOK, fmt.Errorf("HTTP %d", code)
	}); err != nil {
		return err
	}
	id, _, err := t.userRow(ctx, ocelotSysop)
	if err != nil {
		return err
	}
	if id == "" {
		if err := t.registerUser(ctx, ocelotSysop); err != nil {
			return fmt.Errorf("register sysop: %w", err)
		}
	}
	id, _, err = t.userRow(ctx, ocelotSysop)
	if err != nil || id == "" {
		return fmt.Errorf("sysop %s not in users_main after registration (err %v)", ocelotSysop, err)
	}
	perm, err := t.mysql(ctx, "SELECT p.Name FROM users_main u JOIN permissions p ON p.ID = u.PermissionID WHERE u.Username = '"+ocelotSysop+"'")
	if err != nil {
		return err
	}
	logf("gazelle: %s is user %s, class %s", ocelotSysop, id, strings.TrimSpace(perm))
	return nil
}

// register submits register.php for username.
func (t *ocelotTracker) registerUser(ctx context.Context, username string) error {
	c := newSession()
	form := url.Values{
		"username": {username}, "email": {username + "@ptr.test"},
		"password": {ocelotPassword}, "confirm_password": {ocelotPassword},
		"readrules": {"1"}, "readwiki": {"1"}, "agereq": {"1"}, "vpn": {"1"},
		"submit": {"Submit"},
	}
	code, header, body, err := t.postForm(ctx, c, "/register.php", form)
	if err != nil {
		return err
	}
	if code == http.StatusFound || code == http.StatusSeeOther {
		logf("gazelle: register %s -> HTTP %d Location %s", username, code, header.Get("Location"))
		return nil
	}
	if code != 200 {
		return fmt.Errorf("register.php HTTP %d: %s", code, snippet(body))
	}
	if m := regexp.MustCompile(`(?s)class="[^"]*error[^"]*"[^>]*>(.*?)<`).FindSubmatch(body); m != nil && len(bytes.TrimSpace(m[1])) > 0 {
		return fmt.Errorf("register.php: %s", strings.TrimSpace(string(m[1])))
	}
	logf("gazelle: register %s -> HTTP 200 (confirmation e-mail pending)", username)
	return nil
}

// mintKey registers and confirms one client account and returns its passkey.
func (t *ocelotTracker) mintKey(ctx context.Context, role string) (string, error) {
	username := "ptr" + role
	id, _, err := t.userRow(ctx, username)
	if err != nil {
		return "", err
	}
	if id == "" {
		if err := t.registerUser(ctx, username); err != nil {
			return "", err
		}
		if id, _, err = t.userRow(ctx, username); err != nil || id == "" {
			return "", fmt.Errorf("%s not in users_main after registration (err %v)", username, err)
		}
	}
	token, err := t.pg(ctx, "SELECT token FROM user_token WHERE id_user = "+id+" ORDER BY id_user_token DESC LIMIT 1")
	if err != nil {
		return "", err
	}
	if token = strings.TrimSpace(token); token == "" {
		return "", fmt.Errorf("no confirmation token for %s (user %s)", username, id)
	}
	code, _, body, err := t.do(ctx, newSession(), http.MethodGet, "/register.php?confirm="+url.QueryEscape(token), nil, "")
	if err != nil {
		return "", err
	}
	if code != 200 {
		return "", fmt.Errorf("confirm %s: HTTP %d: %s", username, code, snippet(body))
	}
	enabled, err := t.mysql(ctx, "SELECT Enabled FROM users_main WHERE ID = "+id)
	if err != nil {
		return "", err
	}
	_, passkey, err := t.userRow(ctx, username)
	if err != nil {
		return "", err
	}
	logf("gazelle: %s (user %s) confirmed, Enabled=%s, passkey minted (%d chars)", username, id, strings.TrimSpace(enabled), len(passkey))
	if strings.TrimSpace(enabled) != "1" {
		return "", fmt.Errorf("%s still not enabled after confirmation", username)
	}
	return passkey, nil
}

// register uploads the torrent as the Sysop and checks Gazelle stored
// the same infohash.
func (t *ocelotTracker) register(ctx context.Context, m *torrentManifest) error {
	c, err := t.sysopSession(ctx)
	if err != nil {
		return err
	}
	if err := t.whitelistClient(ctx, c); err != nil {
		return err
	}
	code, _, page, err := t.do(ctx, c, http.MethodGet, "/upload.php", nil, "")
	if err != nil {
		return err
	}
	auth := regexp.MustCompile(`name="auth" value="([0-9A-Za-z]+)"`).FindSubmatch(page)
	if code != 200 || auth == nil {
		return fmt.Errorf("upload.php HTTP %d, auth field found %t: %s", code, auth != nil, snippet(page))
	}
	torrentPath := m.Torrents["seeder"]
	raw, err := os.ReadFile(torrentPath)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	fields := [][2]string{
		{"submit", "true"}, {"auth", string(auth[1])},
		{"type", strconv.Itoa(1)}, // CATEGORY[1] = Applications
		{"title", "ptr rig synthetic payload"},
		{"tags", "ptr.rig"},
		{"desc", "Synthetic deterministic payload for the private-tracker rig."},
	}
	for _, f := range fields {
		_ = w.WriteField(f[0], f[1])
	}
	part, _ := w.CreateFormFile("file_input", filepath.Base(torrentPath))
	_, _ = part.Write(raw)
	_ = w.Close()
	code, header, body, err := t.do(ctx, c, http.MethodPost, "/upload.php", &buf, w.FormDataContentType())
	if err != nil {
		return err
	}
	logf("gazelle: upload -> HTTP %d Location %q", code, header.Get("Location"))
	stored, err := t.mysql(ctx, "SELECT ID, LOWER(HEX(info_hash)) FROM torrents ORDER BY ID DESC LIMIT 1")
	if err != nil {
		return err
	}
	fields2 := strings.Fields(stored)
	if len(fields2) != 2 || fields2[1] != strings.ToLower(m.InfoHash) {
		return fmt.Errorf("upload HTTP %d stored %q, want infohash %s: %s", code, strings.TrimSpace(stored), m.InfoHash, snippet(body))
	}
	logf("gazelle: torrent %s stored as ID %s", m.InfoHash, fields2[0])
	return nil
}

// sysopSession logs the Sysop in through login.php.
func (t *ocelotTracker) sysopSession(ctx context.Context) (*http.Client, error) {
	c := newSession()
	code, _, body, err := t.postForm(ctx, c, "/login.php", url.Values{
		"username": {ocelotSysop}, "password": {ocelotPassword}, "login": {"Log in"},
	})
	if err != nil {
		return nil, err
	}
	if code != http.StatusFound && code != http.StatusSeeOther {
		return nil, fmt.Errorf("sysop login HTTP %d: %s", code, snippet(body))
	}
	return c, nil
}

// ocelotClientPrefix is the peer_id prefix of the rig's qBittorrent 5.3.x
// (the image the compose file pins). Gazelle's seeded client whitelist ends
// at -qB50, and Ocelot refuses any other client as not on the whitelist.
const ocelotClientPrefix = "-qB53"

// whitelistClient adds the rig's client through Gazelle's own whitelist tool,
// which stores the row and calls Ocelot update?action=add_whitelist, the way
// a site's staff would.
func (t *ocelotTracker) whitelistClient(ctx context.Context, c *http.Client) error {
	have, err := t.mysql(ctx, "SELECT COUNT(*) FROM xbt_client_whitelist WHERE peer_id = '"+ocelotClientPrefix+"'")
	if err != nil {
		return err
	}
	if strings.TrimSpace(have) != "0" {
		return nil
	}
	code, _, page, err := t.do(ctx, c, http.MethodGet, "/tools.php?action=whitelist", nil, "")
	if err != nil {
		return err
	}
	auth := regexp.MustCompile(`name="auth" value="([0-9A-Za-z]+)"`).FindSubmatch(page)
	if code != 200 || auth == nil {
		return fmt.Errorf("tools.php?action=whitelist HTTP %d, auth field found %t: %s", code, auth != nil, snippet(page))
	}
	code, header, body, err := t.postForm(ctx, c, "/tools.php", url.Values{
		"action": {"whitelist_alter"}, "auth": {string(auth[1])},
		"client": {"qBittorrent 5.3.x"}, "peer_id": {ocelotClientPrefix}, "submit": {"Create"},
	})
	if err != nil {
		return err
	}
	have, err = t.mysql(ctx, "SELECT COUNT(*) FROM xbt_client_whitelist WHERE peer_id = '"+ocelotClientPrefix+"'")
	if err != nil {
		return err
	}
	if strings.TrimSpace(have) == "0" {
		return fmt.Errorf("whitelist_alter HTTP %d did not store %s: %s", code, ocelotClientPrefix, snippet(body))
	}
	logf("gazelle: whitelisted %s -> HTTP %d Location %q", ocelotClientPrefix, code, header.Get("Location"))
	return nil
}

// userRow returns users_main ID and torrent_pass for username ("" when absent).
func (t *ocelotTracker) userRow(ctx context.Context, username string) (string, string, error) {
	out, err := t.mysql(ctx, "SELECT ID, torrent_pass FROM users_main WHERE Username = '"+username+"'")
	if err != nil {
		return "", "", err
	}
	f := strings.Fields(out)
	if len(f) < 2 {
		return "", "", nil
	}
	return f[0], f[1], nil
}

func (t *ocelotTracker) mysql(ctx context.Context, query string) (string, error) {
	db, err := t.rig.container(ctx, "gazelle-mysql")
	if err != nil {
		return "", err
	}
	out, err := t.rig.dockerOutput(ctx, "exec", db, "mysql", "-ugazelle", "-ppassword", "gazelle", "-N", "-B", "-e", query)
	return string(out), err
}

func (t *ocelotTracker) pg(ctx context.Context, query string) (string, error) {
	db, err := t.rig.container(ctx, "gazelle-pg")
	if err != nil {
		return "", err
	}
	out, err := t.rig.dockerOutput(ctx, "exec", db, "psql", "-U", "nyala", "-d", "gz", "-At", "-c", query)
	return string(out), err
}

func snippet(body []byte) string {
	s := strings.Join(strings.Fields(string(body)), " ")
	if len(s) > 400 {
		s = s[:400] + "..."
	}
	return s
}

// Ocelot routes /<32-char passkey>/announce.
func (t *ocelotTracker) announceURL(key string) string {
	return "http://ocelot-proxy:34000/" + key + "/announce"
}

func (t *ocelotTracker) macAnnounceURL(key string) string {
	return t.proxy + "/" + key + "/announce"
}

func (t *ocelotTracker) describe() []string {
	return []string{
		"tracker        ocelot via ocelot-proxy  " + t.proxy + " (containers: http://ocelot-proxy:34000)",
		"site           Gazelle " + t.web + ", Sysop " + ocelotSysop + " / " + ocelotPassword + "; clients ptrseeder, ptrleecher, ptrclient (same password)",
		"tracker log    ocelot-proxy's container log (one JSON line per request, msec times) and ocelot's",
	}
}

// announces reads the proxy's access log: Ocelot's own log has no event
// field. Times are the proxy's $msec (request end, millisecond resolution).
func (t *ocelotTracker) announces(ctx context.Context) ([]announceLine, error) {
	raw, err := t.rig.serviceLogs(ctx, "ocelot-proxy")
	if err != nil {
		return nil, err
	}
	return parseProxyLog(string(raw), ocelotRoute), nil
}

// seederAccepted is the proxy's view: Ocelot answered the started announce
// with HTTP 200. Ocelot answers failures with 200 too, so this is weaker than
// the Go wire log or the UNIT3D announces table.
func (t *ocelotTracker) seederAccepted(ctx context.Context, key, infoHash string) (string, error) {
	lines, err := t.announces(ctx)
	if err != nil {
		return "", err
	}
	for _, l := range lines {
		if l.Action == "announce" && l.Key == key && l.Event == "started" &&
			strings.EqualFold(l.InfoHash, infoHash) && l.Status == 200 {
			return "proxy log: started announce answered HTTP 200 (status only, body unseen)", nil
		}
	}
	return "", nil
}

// parseProxyLog reads every access-log line of a ptr-tracker-proxy.
func parseProxyLog(raw string, route func([]string) (string, string)) []announceLine {
	var out []announceLine
	for _, line := range strings.Split(raw, "\n") {
		idx := strings.IndexByte(line, '{')
		if idx < 0 {
			continue
		}
		var rec struct {
			Msec string `json:"msec"`
			URI  string `json:"uri"`
			// nginx logs status as a JSON number.
			Status json.Number `json:"status"`
		}
		if json.Unmarshal([]byte(line[idx:]), &rec) != nil || rec.URI == "" {
			continue
		}
		item := requestFromURI(rec.URI, route)
		item.Time = msecTime(rec.Msec)
		if code, err := strconv.Atoi(rec.Status.String()); err == nil {
			// The proxy sees the status, never the bencoded body.
			item.Status = code
		}
		item.Raw = line[idx:]
		out = append(out, item)
	}
	return out
}

// msecTime parses nginx $msec ("1761598800.123").
func msecTime(raw string) time.Time {
	secs, frac, _ := strings.Cut(raw, ".")
	s, err := strconv.ParseInt(secs, 10, 64)
	if err != nil {
		return time.Time{}
	}
	ms, _ := strconv.ParseInt((frac + "000")[:3], 10, 64)
	return time.Unix(s, ms*int64(time.Millisecond))
}
