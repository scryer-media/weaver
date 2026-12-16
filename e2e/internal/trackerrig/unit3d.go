// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ---- UNIT3D + UNIT3D-Announce ----------------------------------------------
//
// UNIT3D-Announce loads users, passkeys, groups and torrents from UNIT3D's
// MySQL schema at start and answers announces from memory. The rig prepares
// that database the way a site does:
//   - unit3d-web runs UNIT3D's migrations and seeders, then ptr:seed,
//     which creates one user per rig role (ptr-seeder, ptr-leecher,
//     ptr-client, and ptr-leecher2 for the seed-goal stage) through the registration steps (validating, passkey and
//     rsskey history, default upload and download, email verified, then the
//     "user" group) with a fixed synthetic passkey, and moves ptr-seeder to
//     the seeded "uploader" group, whose uploads skip moderation;
//   - register runs ptr:register-torrent, which follows UNIT3D's upload path
//     for a trusted uploader (normalise, store, Torrent::create, TorrentFile
//     rows, the site API PUT to UNIT3D-Announce, then the approval the
//     upload controller gives a trusted group) and writes each role's
//     .torrent the way a download is served (announce URL with the role's
//     passkey);
//   - announces go to /announce/<passkey> through unit3d-proxy, which
//     logs every request and sets X-Real-IP.
// With IS_ANNOUNCE_LOGGING_ENABLED the service writes every announce it
// accepted to the `announces` table: the smoke's oracle.

const (
	// unit3dAPIKey is APIKEY in services/ptr-unit3d/.env.rig and TRACKER_KEY
	// in web.env.rig (synthetic).
	unit3dAPIKey = "ptrrigunit3dannounceapikey00000000000000"
	unit3dDBUser = "ptr_unit3d"
	unit3dDBPass = "ptr-unit3d-pass"
	unit3dDBName = "unit3d"
	// The announce settings in .env.rig the oracle holds the tracker and the
	// clients to.
	unit3dNumwantMax       = 15
	unit3dAnnounceMin      = 1800
	unit3dAnnounceMax      = 3600
	unit3dAnnounceEnforced = 1740
)

// unit3dPasskeys mirror PTR_PASSKEY_* in services/ptr-unit3d/web.env.rig
// (TestUnit3DPasskeysMatchEnv keeps them equal).
var unit3dPasskeys = map[string]string{
	"seeder":  "ptrseeder00000000000000000000001",
	"leecher": "ptrleecher0000000000000000000002",
	"client":  "ptrclient00000000000000000000003",
	// leecher2 is the seed-goal stage's second, fresh downloader.
	"leecher2": "ptrleechertwo0000000000000000004",
}

type unit3dTracker struct {
	rig *rig
	// api is UNIT3D-Announce's own port (its site API); proxy is the port
	// announces go through.
	api   string
	proxy string
}

// unit3dRegistration is what ptr:register-torrent writes to registered.json.
type unit3dRegistration struct {
	ID       int               `json:"id"`
	InfoHash string            `json:"info_hash"`
	Status   int               `json:"status"`
	FileName string            `json:"file_name"`
	Torrents map[string]string `json:"torrents"`
	// StatusBeforeApproval is the row's status after Torrent::create and
	// before the trusted-uploader approval (0, pending).
	StatusBeforeApproval *int   `json:"status_before_approval"`
	UploaderGroup        string `json:"uploader_group"`
}

func (t *unit3dTracker) registrationDir() string {
	return filepath.Join(t.rig.runDir, "torrent", "unit3d")
}

func (t *unit3dTracker) registration() (unit3dRegistration, error) {
	var reg unit3dRegistration
	raw, err := os.ReadFile(filepath.Join(t.registrationDir(), "registered.json"))
	if err != nil {
		return reg, err
	}
	return reg, json.Unmarshal(raw, &reg)
}

// bind reads the published addresses of the site API and the proxy.
func (t *unit3dTracker) bind(ctx context.Context) (err error) {
	if t.api, err = t.rig.hostURL(ctx, "unit3d-announce", 6970); err != nil {
		return err
	}
	t.proxy, err = t.rig.hostURL(ctx, "unit3d-proxy", 6969)
	return err
}

// waitReady waits for the health route through the proxy. The service binds
// its listener only after loading the database, and compose starts
// it only after unit3d-web exited 0.
func (t *unit3dTracker) waitReady(ctx context.Context) error {
	return poll(ctx, "UNIT3D-Announce /announce/health/ping via unit3d-proxy", func() (bool, error) {
		code, err := getStatus(ctx, t.proxy+"/announce/health/ping")
		if err != nil {
			return false, err
		}
		return code == 200, fmt.Errorf("HTTP %d", code)
	})
}

// mintKey returns the role's seeded passkey after checking the site's users
// table holds it.
func (t *unit3dTracker) mintKey(ctx context.Context, role string) (string, error) {
	key, ok := unit3dPasskeys[role]
	if !ok {
		return "", fmt.Errorf("no seeded UNIT3D user for role %q", role)
	}
	group := "user"
	if role == "seeder" {
		group = "uploader"
	}
	out, err := t.mysql(ctx, "SELECT u.passkey, u.can_download, g.slug, (SELECT COUNT(*) FROM passkeys p WHERE p.user_id = u.id AND p.content = u.passkey) "+
		"FROM users u JOIN `groups` g ON g.id = u.group_id WHERE u.username = 'ptr-"+role+"' AND u.deleted_at IS NULL")
	if err != nil {
		return "", err
	}
	fields := strings.Fields(out)
	if len(fields) != 4 || fields[0] != key || fields[1] != "1" || fields[2] != group || fields[3] != "1" {
		got := append([]string{}, fields...)
		if len(got) > 0 {
			got[0] = keyText(got[0])
		}
		return "", fmt.Errorf("users row for ptr-%s is %q, want the seeded passkey (%d chars), can_download 1, group %s and one passkeys history row", role, strings.Join(got, " "), len(key), group)
	}
	return key, nil
}

// register uploads the generated torrent through UNIT3D's upload path. The
// site rewrites info (source, private, a random entropy), so the infohash
// and every role's .torrent change to the ones the site serves.
func (t *unit3dTracker) register(ctx context.Context, m *torrentManifest) error {
	torrentDir := filepath.Join(t.rig.runDir, "torrent")
	rel, err := filepath.Rel(torrentDir, m.Torrents["seeder"])
	if err != nil || strings.HasPrefix(rel, "..") {
		return fmt.Errorf("seeder torrent %s is not under %s", m.Torrents["seeder"], torrentDir)
	}
	_ = os.RemoveAll(t.registrationDir())
	args := []string{"run", "--rm", "--no-deps", "-T", "unit3d-web",
		"php", "artisan", "ptr:register-torrent", "/ptr/torrent/" + filepath.ToSlash(rel),
		"--uploader=ptr-seeder", "--out=/ptr/torrent/unit3d"}
	roles := make([]string, 0, len(m.Announce))
	for role := range m.Announce {
		roles = append(roles, role)
	}
	sort.Strings(roles)
	for _, role := range roles {
		args = append(args, "--announce="+role+"="+m.Announce[role])
	}
	if err := t.rig.compose(ctx, args...); err != nil {
		return fmt.Errorf("ptr:register-torrent: %w", err)
	}
	reg, err := t.registration()
	if err != nil {
		return fmt.Errorf("registered.json: %w", err)
	}
	if reg.ID <= 0 || len(reg.InfoHash) != 40 || reg.Status != 1 {
		return fmt.Errorf("registration %+v: want an id, a 40-hex infohash and status 1 (approved)", reg)
	}
	if reg.StatusBeforeApproval == nil || *reg.StatusBeforeApproval != 0 || reg.UploaderGroup != "uploader" {
		return fmt.Errorf("registration %+v: want status 0 (pending) before the approval and the uploader group", reg)
	}
	// The site's own row.
	row, err := t.mysql(ctx, "SELECT LOWER(HEX(info_hash)), status, deleted_at IS NULL FROM torrents WHERE id = "+strconv.Itoa(reg.ID))
	if err != nil {
		return err
	}
	if got := strings.Fields(row); len(got) != 3 || got[0] != reg.InfoHash || got[1] != "1" || got[2] != "1" {
		return fmt.Errorf("torrents row %d is %q, want %s approved and not deleted", reg.ID, strings.TrimSpace(row), reg.InfoHash)
	}
	// The announce service's in-memory torrent, through its site API.
	var shown struct {
		ID        int    `json:"id"`
		Status    string `json:"status"`
		IsDeleted bool   `json:"is_deleted"`
	}
	if err := httpJSON(ctx, http.MethodGet, t.api+"/announce/"+unit3dAPIKey+"/torrents/"+strconv.Itoa(reg.ID), nil, &shown); err != nil {
		return fmt.Errorf("UNIT3D-Announce torrent %d: %w", reg.ID, err)
	}
	if shown.ID != reg.ID || shown.Status != "Approved" || shown.IsDeleted {
		return fmt.Errorf("UNIT3D-Announce holds torrent %d as %+v, want Approved and not deleted", reg.ID, shown)
	}
	logf("unit3d: torrent id %d infohash %s approved (generated %s)", reg.ID, reg.InfoHash, m.InfoHash)
	m.InfoHash = reg.InfoHash
	for _, role := range roles {
		name, ok := reg.Torrents[role]
		if !ok {
			return fmt.Errorf("registration wrote no .torrent for role %s", role)
		}
		m.Torrents[role] = filepath.Join(t.registrationDir(), name)
	}
	return nil
}

// seederAccepted reads the tracker's own record: a row in the announces
// table (the service logs only announces it answered without error) for the
// started announce under key and infoHash, and the proxy's 200 for it. The
// service flushes the table every few seconds, so the caller polls.
func (t *unit3dTracker) seederAccepted(ctx context.Context, key, infoHash string) (string, error) {
	if !isHex(infoHash, 40) || !isAlnum(key) {
		return "", fmt.Errorf("refusing to query for key %q infohash %q", key, infoHash)
	}
	out, err := t.mysql(ctx, "SET time_zone = '+00:00'; SELECT a.id, UNIX_TIMESTAMP(a.created_at) FROM announces a "+
		"JOIN users u ON u.id = a.user_id JOIN torrents t ON t.id = a.torrent_id "+
		"WHERE u.passkey = '"+key+"' AND LOWER(HEX(t.info_hash)) = '"+strings.ToLower(infoHash)+"' AND a.event = 'started' ORDER BY a.id LIMIT 1")
	if err != nil {
		return "", err
	}
	row := strings.Fields(out)
	if len(row) != 2 {
		return "", nil
	}
	lines, err := t.announces(ctx)
	if err != nil {
		return "", err
	}
	for _, l := range lines {
		if l.Action == "announce" && l.Key == key && l.Event == "started" && strings.EqualFold(l.InfoHash, infoHash) && l.Status == 200 {
			at, _ := strconv.ParseInt(row[1], 10, 64)
			return fmt.Sprintf("announces table row %s (created_at %s) and the proxy's HTTP 200 for the started announce", row[0], mdt(time.Unix(at, 0))), nil
		}
	}
	return "", nil
}

func isHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func isAlnum(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
			return false
		}
	}
	return true
}

func (t *unit3dTracker) announceURL(key string) string {
	return "http://unit3d-proxy:6969/announce/" + key
}

func (t *unit3dTracker) macAnnounceURL(key string) string {
	return t.proxy + "/announce/" + key
}

func (t *unit3dTracker) describe() []string {
	return []string{
		"tracker        UNIT3D-Announce via unit3d-proxy  " + t.proxy + "/announce/<passkey> (containers: http://unit3d-proxy:6969)",
		"site API       " + t.api + "/announce/" + unit3dAPIKey + "/{torrents/<id>,stats,...} (announces sent here directly are refused: no X-Real-IP)",
		"site           UNIT3D v9.2.0 schema in unit3d-db (" + unit3dDBName + ", " + unit3dDBUser + " / " + unit3dDBPass + "); users ptr-seeder, ptr-leecher, ptr-client",
		"tracker log    unit3d-proxy's container log (one JSON line per request) and the `announces` table (every accepted announce)",
	}
}

// announces reads the proxy's access log, every request with its URI.
func (t *unit3dTracker) announces(ctx context.Context) ([]announceLine, error) {
	raw, err := t.rig.serviceLogs(ctx, "unit3d-proxy")
	if err != nil {
		return nil, err
	}
	return parseProxyLog(string(raw), unit3dRoute), nil
}

// unit3dRoute: /announce/<passkey>, /announce/health/ping, and the site API
// under /announce/<APIKEY>/....
func unit3dRoute(seg []string) (string, string) {
	if len(seg) < 2 || seg[0] != "announce" {
		return "other", ""
	}
	switch {
	case len(seg) == 3 && seg[1] == "health" && seg[2] == "ping":
		return "health", ""
	case seg[1] == unit3dAPIKey:
		return "site", ""
	case len(seg) == 2:
		return "announce", seg[1]
	}
	return "other", seg[1]
}

func (t *unit3dTracker) mysql(ctx context.Context, query string) (string, error) {
	db, err := t.rig.container(ctx, "unit3d-db")
	if err != nil {
		return "", err
	}
	out, err := t.rig.dockerOutput(ctx, "exec", "-e", "MYSQL_PWD="+unit3dDBPass, db,
		"mysql", "-u"+unit3dDBUser, unit3dDBName, "-N", "-B", "-e", query)
	return string(out), err
}

// tableAnnounce is one row of UNIT3D-Announce's `announces` table.
type tableAnnounce struct {
	ID      int64  `json:"id"`
	Passkey string `json:"passkey"`
	// Role is set only in written evidence, where Passkey is redacted.
	Role       string    `json:"role,omitempty"`
	Username   string    `json:"username"`
	InfoHash   string    `json:"info_hash"`
	PeerID     string    `json:"peer_id_hex"`
	Event      string    `json:"event"`
	Uploaded   uint64    `json:"uploaded"`
	Downloaded uint64    `json:"downloaded"`
	Left       uint64    `json:"left"`
	Numwant    int       `json:"numwant"`
	Port       int       `json:"port"`
	At         time.Time `json:"at"`
}

const unit3dTableQuery = "SET time_zone = '+00:00'; " +
	"SELECT a.id, u.passkey, u.username, LOWER(HEX(t.info_hash)), LOWER(HEX(a.peer_id)), a.event, " +
	"a.uploaded, a.downloaded, a.`left`, a.numwant, a.port, UNIX_TIMESTAMP(a.created_at) " +
	"FROM announces a JOIN users u ON u.id = a.user_id JOIN torrents t ON t.id = a.torrent_id ORDER BY a.id"

// tableAnnounces reads the whole `announces` table.
func (t *unit3dTracker) tableAnnounces(ctx context.Context) ([]tableAnnounce, error) {
	out, err := t.mysql(ctx, unit3dTableQuery)
	if err != nil {
		return nil, err
	}
	return parseAnnounceRows(out)
}

// parseAnnounceRows reads `mysql -N -B` output of unit3dTableQuery: one row
// per line, tab-separated (an empty event is an empty field).
func parseAnnounceRows(out string) ([]tableAnnounce, error) {
	var rows []tableAnnounce
	for _, line := range strings.Split(out, "\n") {
		if line == "" {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 12 {
			return rows, fmt.Errorf("announces row has %d fields, want 12: %q", len(f), line)
		}
		var row tableAnnounce
		var errs []error
		num := func(s string) uint64 {
			n, err := strconv.ParseUint(s, 10, 64)
			if err != nil {
				errs = append(errs, err)
			}
			return n
		}
		row.ID = int64(num(f[0]))
		row.Passkey, row.Username, row.InfoHash, row.PeerID, row.Event = f[1], f[2], f[3], f[4], f[5]
		row.Uploaded, row.Downloaded, row.Left = num(f[6]), num(f[7]), num(f[8])
		row.Numwant, row.Port = int(num(f[9])), int(num(f[10]))
		row.At = time.Unix(int64(num(f[11])), 0)
		if len(errs) > 0 {
			return rows, fmt.Errorf("announces row %q: %v", line, errs[0])
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// finalTable stops UNIT3D-Announce (SIGTERM), which flushes every queued
// update, announces included, before it exits, then reads the
// table once. The service must exit 0 and print its success line, so a read
// never misses a queued row.
func (t *unit3dTracker) finalTable(ctx context.Context) ([]tableAnnounce, error) {
	logf("stopping unit3d-announce (SIGTERM, final flush)")
	announce, err := t.rig.container(ctx, "unit3d-announce")
	if err != nil {
		return nil, err
	}
	// --timeout is the grace before SIGKILL, not a wait: the stop returns
	// when the service exits.
	if _, err := t.rig.dockerOutput(ctx, "stop", "--timeout", "600", announce); err != nil {
		return nil, fmt.Errorf("stop unit3d-announce: %w", err)
	}
	code, err := t.rig.dockerOutput(ctx, "inspect", "--format", "{{.State.ExitCode}}", announce)
	if err != nil {
		return nil, err
	}
	if c := strings.TrimSpace(string(code)); c != "0" {
		return nil, fmt.Errorf("unit3d-announce exited %s after SIGTERM, not 0", c)
	}
	logs, err := t.rig.containerLogs(ctx, announce)
	if err != nil {
		return nil, err
	}
	if !strings.Contains(string(logs), "Graceful shutdown succeeded") {
		return nil, fmt.Errorf("unit3d-announce exited without its \"Graceful shutdown succeeded\" line")
	}
	return t.tableAnnounces(ctx)
}

// extraEvidence dumps the announces table and the registration record.
func (t *unit3dTracker) extraEvidence(ctx context.Context, out string) error {
	dir := mkdir(out, "tracker")
	if _, err := os.Stat(filepath.Join(t.registrationDir(), "registered.json")); err == nil {
		if err := copyRedacted(filepath.Join(t.registrationDir(), "registered.json"), filepath.Join(dir, "unit3d-registered.json")); err != nil {
			return err
		}
	}
	rows, err := t.tableAnnounces(ctx)
	if err != nil {
		return fmt.Errorf("announces table: %w", err)
	}
	for i := range rows {
		rows[i].Role, _ = secretRole(rows[i].Passkey)
		rows[i].Passkey = redactedMarker
	}
	return writeJSON(filepath.Join(dir, "unit3d-announces-table.json"), rows)
}

// ---- the table oracle -------------------------------------------------------

// tableInput is what judgeTable reads: the tracker's `announces` table after
// the final flush, the proxy's request log, the leecher's decoded tracker
// exchanges from the capture, and the control announces with the tracker's
// answers to them.
type tableInput struct {
	Rows      []tableAnnounce
	Requests  []announceLine
	Exchanges []exchange
	// Passkeys are the seeded passkeys by role.
	Passkeys map[string]string
	InfoHash string
	// LeecherPeerID is the raw peer_id of the leecher's session.
	LeecherPeerID string
	// Controls are C1 started, C2 plain at once, C3 stopped, sent under the
	// client passkey with controlPeerID.
	Controls []controlAnnounce
}

// rateLimit is the service's interval rule for one row against the peer's
// previous row: rate-limited when the peer is known and
// previous.updated_at + ANNOUNCE_MIN_ENFORCED > now, unless this is the
// peer's first completed; a stopped announce removes the peer, so the next
// announce is a new peer. created_at has one-second resolution, so a
// recorded gap of g seconds is a true gap in (g-1, g+1): g <= 1739 is
// limited, g >= 1741 is not, g == 1740 cannot be told apart.
type rateVerdict int

const (
	rateFirst rateVerdict = iota // new peer: the rule does not apply
	rateExempt
	rateLimited
	rateAllowed
	rateAmbiguous
)

func (v rateVerdict) String() string {
	return [...]string{"new peer", "exempt (first completed or stopped)", "rate-limited", "allowed", "ambiguous (gap 1740 s at 1 s resolution)"}[v]
}

// rateModel returns the verdict for every row of one peer, rows in id order.
func rateModel(rows []tableAnnounce) []rateVerdict {
	out := make([]rateVerdict, len(rows))
	known, sentCompleted := false, false
	var prev tableAnnounce
	for i, row := range rows {
		switch {
		case row.Event == "stopped":
			out[i] = rateExempt
			if !known {
				out[i] = rateFirst
			}
			known, sentCompleted = false, false
			prev = row
			continue
		case !known:
			out[i] = rateFirst
		case row.Event == "completed" && !sentCompleted:
			out[i] = rateExempt
		default:
			gap := row.At.Unix() - prev.At.Unix()
			switch {
			case gap <= unit3dAnnounceEnforced-1:
				out[i] = rateLimited
			case gap >= unit3dAnnounceEnforced+1:
				out[i] = rateAllowed
			default:
				out[i] = rateAmbiguous
			}
		}
		known = true
		if row.Event == "completed" {
			sentCompleted = true
		}
		prev = row
	}
	return out
}

// judgeTable holds UNIT3D-Announce's own record of what it accepted against
// the wire, and proves each rule check can fail with the control announces.
// It is pure.
func judgeTable(in tableInput) []smokeCheck {
	var checks []smokeCheck
	add := func(name string, ok bool, format string, args ...any) {
		checks = append(checks, smokeCheck{Name: name, OK: ok, Detail: fmt.Sprintf(format, args...)})
	}
	seeded := map[string]string{}
	for role, key := range in.Passkeys {
		seeded[key] = role
	}
	type fp struct {
		key, infoHash, peer, event string
		up, down, left             uint64
	}
	rowFP := func(r tableAnnounce) fp {
		return fp{r.Passkey, r.InfoHash, r.PeerID, r.Event, r.Uploaded, r.Downloaded, r.Left}
	}
	var requests []announceLine
	for _, r := range in.Requests {
		if r.Action == "announce" {
			requests = append(requests, r)
		}
	}
	controlPeer := hex.EncodeToString([]byte(controlPeerID))
	leecherPeer := hex.EncodeToString([]byte(in.LeecherPeerID))
	clientKey := in.Passkeys["client"]

	// ---- every announce on the wire is in the table, and only those --------
	unmatched := map[fp][]tableAnnounce{}
	for _, row := range in.Rows {
		unmatched[rowFP(row)] = append(unmatched[rowFP(row)], row)
	}
	type pair struct {
		req announceLine
		row tableAnnounce
	}
	var pairs []pair
	var missing []string
	for _, r := range requests {
		up, err1 := strconv.ParseUint(r.Uploaded, 10, 64)
		down, err2 := strconv.ParseUint(r.Downloaded, 10, 64)
		left, err3 := strconv.ParseUint(r.Left, 10, 64)
		if err1 != nil || err2 != nil || err3 != nil {
			missing = append(missing, fmt.Sprintf("%s event %q: unparsed uploaded/downloaded/left %q/%q/%q", seededRole(seeded, r.Key), r.Event, r.Uploaded, r.Downloaded, r.Left))
			continue
		}
		k := fp{r.Key, strings.ToLower(r.InfoHash), hex.EncodeToString([]byte(r.PeerID)), r.Event, up, down, left}
		if rows := unmatched[k]; len(rows) > 0 {
			pairs = append(pairs, pair{r, rows[0]})
			unmatched[k] = rows[1:]
			continue
		}
		missing = append(missing, fmt.Sprintf("%s event %q uploaded %d downloaded %d left %d", seededRole(seeded, r.Key), r.Event, up, down, left))
	}
	var extra []string
	for k, rows := range unmatched {
		for range rows {
			extra = append(extra, fmt.Sprintf("%s event %q uploaded %d downloaded %d left %d", seededRole(seeded, k.key), k.event, k.up, k.down, k.left))
		}
	}
	sort.Strings(extra)
	add("every announce is in the tracker's announces table", len(in.Rows) > 0 && len(requests) > 0 && len(missing) == 0 && len(extra) == 0,
		"%d announces in the proxy log, %d table rows; %d requests with no matching row (refused or lost) %v; %d rows with no request %v",
		len(requests), len(in.Rows), len(missing), missing, len(extra), extra)

	// ---- lifecycle events once per torrent per peer --------------------------
	type peerKey struct{ infoHash, key, peer string }
	events := map[peerKey]map[string]int{}
	byPeer := map[peerKey][]tableAnnounce{}
	for _, row := range in.Rows {
		k := peerKey{row.InfoHash, row.Passkey, row.PeerID}
		if events[k] == nil {
			events[k] = map[string]int{}
		}
		events[k][row.Event]++
		byPeer[k] = append(byPeer[k], row)
	}
	var repeated []string
	for k, counts := range events {
		for _, ev := range []string{"started", "completed", "stopped"} {
			if counts[ev] > 1 {
				repeated = append(repeated, fmt.Sprintf("%s peer %s: %s %d times", seededRole(seeded, k.key), shortKey(k.peer), ev, counts[ev]))
			}
		}
	}
	sort.Strings(repeated)
	leecher := events[peerKey{in.InfoHash, in.Passkeys["leecher"], leecherPeer}]
	control := events[peerKey{in.InfoHash, clientKey, controlPeer}]
	seederStarted, seederStopped := 0, 0
	for k, counts := range events {
		if k.key == in.Passkeys["seeder"] && k.infoHash == in.InfoHash {
			seederStarted += counts["started"]
			seederStopped += counts["stopped"]
		}
	}
	add("started, completed, stopped once per torrent per peer (table)",
		len(repeated) == 0 && leecher["started"] == 1 && leecher["completed"] == 1 && leecher["stopped"] == 1 &&
			seederStarted == 1 && seederStopped == 1 && control["started"] == 1 && control[""] == 1 && control["stopped"] == 1,
		"leecher session: started %d, completed %d, stopped %d, plain %d; seeder started %d, stopped %d; control started %d, plain %d, stopped %d; repeated %v",
		leecher["started"], leecher["completed"], leecher["stopped"], leecher[""], seederStarted, seederStopped,
		control["started"], control[""], control["stopped"], repeated)

	// ---- the seeder was in the swarm when the leecher started ----------------
	var leecherAnswers []exchange
	for _, x := range in.Exchanges {
		if x.Request.Action == "announce" && x.Request.Key == in.Passkeys["leecher"] && x.Request.PeerID == in.LeecherPeerID {
			leecherAnswers = append(leecherAnswers, x)
		}
	}
	visible := "no decoded answer to the leecher's started announce"
	visibleOK := false
	for _, x := range leecherAnswers {
		if x.Request.Event != "started" || !x.Answered {
			continue
		}
		complete, _ := answerNumber(x.Answer, "complete")
		peers := answerPeers(x.Answer)
		visibleOK = complete >= 1 && peers >= 1 && x.Failure == ""
		visible = fmt.Sprintf("leecher started answer: complete %v, %d peers, failure %q", complete, peers, x.Failure)
		break
	}
	add("seeder visible to the leecher", visibleOK, "%s", visible)

	// ---- numwant -------------------------------------------------------------
	// The service stores min(requested or NUMWANT_DEFAULT, NUMWANT_MAX), and 0
	// on stopped; the control asks for 50, so its started row
	// must read 15: a check that never saw a request above 15 proves nothing.
	var wrongNumwant []string
	overLimit, controlCapped := 0, false
	for _, p := range pairs {
		want := unit3dNumwantMax
		if p.req.Numwant != "" {
			n, err := strconv.Atoi(p.req.Numwant)
			if err != nil {
				wrongNumwant = append(wrongNumwant, fmt.Sprintf("row %d: requested numwant %q unparsed", p.row.ID, p.req.Numwant))
				continue
			}
			want = min(n, unit3dNumwantMax)
			if n > unit3dNumwantMax {
				overLimit++
			}
		}
		if p.req.Event == "stopped" {
			want = 0
		}
		if p.row.Numwant != want {
			wrongNumwant = append(wrongNumwant, fmt.Sprintf("row %d %s event %q: requested %q, stored %d, want %d", p.row.ID, seededRole(seeded, p.req.Key), p.req.Event, p.req.Numwant, p.row.Numwant, want))
		}
		if p.row.PeerID == controlPeer && p.req.Event == "started" && p.req.Numwant == strconv.Itoa(controlNumwant) && p.row.Numwant == unit3dNumwantMax {
			controlCapped = true
		}
	}
	var tooMany []string
	for _, x := range leecherAnswers {
		if !x.Answered {
			continue
		}
		limit := unit3dNumwantMax
		if n, err := strconv.Atoi(x.Request.Numwant); err == nil {
			limit = min(n, unit3dNumwantMax)
		}
		if n := answerPeers(x.Answer); n > limit {
			tooMany = append(tooMany, fmt.Sprintf("event %q: %d peers for numwant %q", x.Request.Event, n, x.Request.Numwant))
		}
	}
	add("numwant never above 15", len(pairs) > 0 && len(wrongNumwant) == 0 && len(tooMany) == 0 && controlCapped && overLimit > 0,
		"%d request/row pairs; stored numwant differs from min(requested, %d) (0 on stopped) in %d %v; positive control (a request for %d stored as %d) %t, %d requests above %d; leecher answers with more peers than asked %d %v",
		len(pairs), unit3dNumwantMax, len(wrongNumwant), wrongNumwant, controlNumwant, unit3dNumwantMax, controlCapped, overLimit, unit3dNumwantMax, len(tooMany), tooMany)

	// ---- the interval rule ---------------------------------------------------
	// Read from the tracker's own evidence: the table rows (the service logs
	// rate-limited announces too) under the service's rule, and its answers.
	// A rate-limited answer carries no warning message (the warning is
	// silent) but complete 0 and incomplete 0 while the seeder is in the
	// swarm. The control's C2 must be the one limited row.
	var rigLimited, ambiguous, controlLimited []string
	subject := 0
	for k, rows := range byPeer {
		sort.Slice(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })
		for i, v := range rateModel(rows) {
			desc := fmt.Sprintf("%s peer %s row %d event %q", seededRole(seeded, k.key), shortKey(k.peer), rows[i].ID, rows[i].Event)
			switch v {
			case rateLimited:
				if k.peer == controlPeer && k.key == clientKey {
					controlLimited = append(controlLimited, fmt.Sprintf("row %d event %q", rows[i].ID, rows[i].Event))
				} else {
					rigLimited = append(rigLimited, desc)
				}
			case rateAmbiguous:
				ambiguous = append(ambiguous, desc)
			}
			if (v == rateLimited || v == rateAllowed || v == rateAmbiguous) && k.peer != controlPeer {
				subject++
			}
		}
	}
	sort.Strings(rigLimited)
	controlRowOK := len(controlLimited) == 1 && strings.HasSuffix(controlLimited[0], `event ""`)
	var wire []string
	var c1, c2 *controlAnnounce
	for i := range in.Controls {
		switch in.Controls[i].Event {
		case "started":
			c1 = &in.Controls[i]
		case "":
			c2 = &in.Controls[i]
		}
	}
	controlWire := "control answers missing"
	controlWireOK := false
	if c1 != nil && c2 != nil {
		c1Complete, _ := answerNumber(c1.Answer, "complete")
		c2Complete, okC := answerNumber(c2.Answer, "complete")
		c2Incomplete, okI := answerNumber(c2.Answer, "incomplete")
		controlWireOK = c1.Status == 200 && c1.Failure == "" && c1Complete >= 1 &&
			c2.Status == 200 && c2.Failure == "" && c2.Warning == "" && okC && okI && c2Complete == 0 && c2Incomplete == 0
		controlWire = fmt.Sprintf("C1 HTTP %d complete %v failure %q; C2 HTTP %d complete %v incomplete %v warning %q failure %q",
			c1.Status, c1Complete, c1.Failure, c2.Status, c2Complete, c2Incomplete, c2.Warning, c2.Failure)
	}
	answered := 0
	for _, x := range leecherAnswers {
		if !x.Answered {
			continue
		}
		answered++
		if w, ok := x.Answer["warning message"]; ok {
			wire = append(wire, fmt.Sprintf("event %q warning %q", x.Request.Event, fmt.Sprint(w)))
		}
		if x.Failure != "" || x.Request.Event == "stopped" {
			continue
		}
		interval, okI := answerNumber(x.Answer, "interval")
		minInterval, okM := answerNumber(x.Answer, "min interval")
		if !okI || interval < unit3dAnnounceMin || interval > unit3dAnnounceMax || !okM || minInterval != unit3dAnnounceMin {
			wire = append(wire, fmt.Sprintf("event %q interval %v (present %t) min interval %v (present %t), want %d-%d and %d",
				x.Request.Event, interval, okI, minInterval, okM, unit3dAnnounceMin, unit3dAnnounceMax, unit3dAnnounceMin))
		}
	}
	add("no announce before the interval",
		len(rigLimited) == 0 && len(ambiguous) == 0 && controlRowOK && controlWireOK && len(wire) == 0 && answered > 0,
		"rig peers: %d table rows rate-limited under the service's rule %v, %d ambiguous %v, %d rows subject to the rule; positive control: rows the rule limits %v (want exactly C2, the plain announce), %s; %d leecher answers with a warning or an interval outside %d-%d s %v (%d decoded)",
		len(rigLimited), rigLimited, len(ambiguous), ambiguous, subject, controlLimited, controlWire, len(wire), unit3dAnnounceMin, unit3dAnnounceMax, wire, answered)

	// ---- every announce carries a seeded passkey ------------------------------
	var foreign []string
	for _, row := range in.Rows {
		if _, ok := seeded[row.Passkey]; !ok || row.InfoHash != in.InfoHash {
			foreign = append(foreign, fmt.Sprintf("row %d passkey %s infohash %s", row.ID, keyText(row.Passkey), row.InfoHash))
		}
	}
	for _, r := range requests {
		if _, ok := seeded[r.Key]; !ok {
			foreign = append(foreign, fmt.Sprintf("request event %q key %q", r.Event, r.Key))
		}
	}
	add("every announce carries a seeded passkey", len(in.Rows) > 0 && len(foreign) == 0,
		"%d table rows and %d proxied announces; %d with an unseeded passkey or another torrent %v", len(in.Rows), len(requests), len(foreign), foreign)
	return checks
}

func seededRole(seeded map[string]string, key string) string {
	if role, ok := seeded[key]; ok {
		return role
	}
	return "key " + keyText(key)
}

// answerPeers counts the peers in a decoded answer (ptr-tools summariseAnswer).
func answerPeers(answer map[string]any) int {
	total := 0
	for _, k := range []string{"peers_compact_count", "peers_dict_count", "peers6_count"} {
		if n, ok := answerNumber(answer, k); ok {
			total += int(n)
		}
	}
	return total
}

func answerNumber(answer map[string]any, key string) (float64, bool) {
	switch v := answer[key].(type) {
	case float64:
		return v, true
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil
	}
	return 0, false
}
