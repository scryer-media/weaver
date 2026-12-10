// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// ---- the weaver leg -----------------------------------------------------------
//
// `ptr-rig weaver` brings a profile up and holds a running Weaver (a
// container on the rig network) to a tracker file for the profile's tracker:
//
//   - import: previewTrackerFile then applyTrackerFile, the preview's locked
//     fields, its archive passwords by count only, a stale fingerprint
//     refused, the rule's binding;
//   - refusals: a file naming client, upload_limit, [required] seeding or
//     an encryption value Weaver does not know ("strict"; it takes "prefer",
//     "require" and "disabled") is refused at preview, naming the key;
//   - locks: saveTrackerRule may not change a locked field or the host
//     pattern of a bound rule, may change client; after unbindTrackerRule the
//     same change saves; the file is imported again;
//   - transfer, once per variant (A: discovery off; B: A plus encryption
//     required, a seeding recommendation and two archive passwords): Weaver
//     downloads from the seeder, the seeder leaves, the leecher downloads
//     from Weaver alone under sniffers in its own namespace, the tracker
//     proxy's and Weaver's; the tracker's own records hold Weaver's
//     lifecycle;
//   - seeding (B): the torrent's resolved seeding terms come from the rule,
//     a per-torrent "off" replaces one term, a pause resets the consecutive
//     seeding counter and leaves the all-time one.
//
// Weaver announces to the tracker proxy by its service name on the rig
// network (the Weaver under test runs with WEAVER_E2E_LOCAL_TRACKERS=1, so a
// local tracker is announced to); the rule's host pattern is that name.

// weaverConfig is what the leg needs of the Weaver under test.
type weaverConfig struct {
	// base is its HTTP origin; key an admin API key, empty where the Weaver
	// trusts the caller's network.
	base string
	key  string
	// container is its container on the rig network: the probe dials it,
	// a sniffer shares its network namespace, and seedgoals' sleep cases
	// pause it.
	container string
}

type weaverAPI struct {
	base string
	key  string
	// log receives every GraphQL exchange, one JSON line each.
	mu  sync.Mutex
	log io.Writer
}

// gqlReply is one GraphQL answer: Body is the raw response.
type gqlReply struct {
	Body   []byte
	Data   json.RawMessage
	Errors []string
}

func (w *weaverAPI) gql(ctx context.Context, label, query string, vars map[string]any) (gqlReply, error) {
	var reply gqlReply
	payload, _ := json.Marshal(map[string]any{"query": query, "variables": vars})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.base+"/graphql", bytes.NewReader(payload))
	if err != nil {
		return reply, err
	}
	req.Header.Set("Content-Type", "application/json")
	if w.key != "" {
		req.Header.Set("Authorization", "Bearer "+w.key)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return reply, err
	}
	defer resp.Body.Close()
	reply.Body, err = io.ReadAll(resp.Body)
	if err != nil {
		return reply, err
	}
	err = decodeReply(label, resp.StatusCode, &reply)
	w.record(label, vars, reply)
	return reply, err
}

// decodeReply fills reply's Data and Errors from its Body. An answer that is
// not GraphQL (a non-2xx status, or neither data nor errors, such as
// Weaver's authentication refusal) is an error naming the label, the status
// and Weaver's code.
func decodeReply(label string, status int, reply *gqlReply) error {
	var decoded struct {
		Data   json.RawMessage `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
		Code string `json:"code"`
	}
	if err := json.Unmarshal(reply.Body, &decoded); err != nil {
		return fmt.Errorf("%s: HTTP %d, undecodable answer %q", label, status, snippet(reply.Body))
	}
	if string(decoded.Data) == "null" {
		decoded.Data = nil
	}
	reply.Data = decoded.Data
	for _, e := range decoded.Errors {
		reply.Errors = append(reply.Errors, e.Message)
	}
	if status/100 != 2 || (reply.Data == nil && len(reply.Errors) == 0) {
		code := decoded.Code
		if code == "" {
			code = "no code"
		}
		return fmt.Errorf("%s: HTTP %d %s: not a GraphQL answer", label, status, code)
	}
	return nil
}

// record appends one exchange to the transcript; a tracker file's bytes are
// kept as their length, never as content.
func (w *weaverAPI) record(label string, vars map[string]any, reply gqlReply) {
	if w.log == nil {
		return
	}
	shown := map[string]any{}
	for k, v := range vars {
		if s, ok := v.(string); ok && k == "file" {
			shown[k] = fmt.Sprintf("<%d base64 chars>", len(s))
			continue
		}
		shown[k] = v
	}
	line, _ := json.Marshal(map[string]any{"at": mdt(time.Now()), "label": label, "variables": shown, "answer": json.RawMessage(reply.Body)})
	w.mu.Lock()
	defer w.mu.Unlock()
	_, _ = w.log.Write(append(line, '\n'))
}

// must runs a query that has to succeed and decodes its data into out.
func (w *weaverAPI) must(ctx context.Context, label, query string, vars map[string]any, out any) error {
	reply, err := w.gql(ctx, label, query, vars)
	if err != nil {
		return err
	}
	if len(reply.Errors) > 0 {
		return fmt.Errorf("%s: %s", label, strings.Join(reply.Errors, "; "))
	}
	return decodeData(label, reply, out)
}

// decodeData decodes reply's data into out (none when out is nil). A reply
// without data is an error naming the label.
func decodeData(label string, reply gqlReply, out any) error {
	if out == nil {
		return nil
	}
	if reply.Data == nil {
		return fmt.Errorf("%s: the answer holds no data", label)
	}
	return json.Unmarshal(reply.Data, out)
}

// ---- the tracker file -----------------------------------------------------------

// trackerFileSpec is one tracker file the leg writes.
type trackerFileSpec struct {
	Name, Revision string
	// Host is the file's one host_patterns entry.
	Host string
	// Encryption "require" is written to [required] when set.
	Encryption string
	// Seeding is the [recommended] seeding table, inline, when set.
	Seeding string
	// Passwords fill [archive_passwords].values when set.
	Passwords []string
	// ExtraTop and ExtraRequired are raw lines for the refusal files.
	ExtraTop, ExtraRequired []string
}

// toml writes the file: the top-level keys, then [required],
// [recommended] and [archive_passwords].
func (s trackerFileSpec) toml() string {
	var b strings.Builder
	q := func(v string) string { raw, _ := json.Marshal(v); return string(raw) }
	fmt.Fprintf(&b, "version = 1\nname = %s\nrevision = %s\nhost_patterns = [%s]\n", q(s.Name), q(s.Revision), q(s.Host))
	for _, line := range s.ExtraTop {
		b.WriteString(line + "\n")
	}
	b.WriteString("\n[required]\ndht = false\npex = false\nlsd = false\n")
	if s.Encryption != "" {
		fmt.Fprintf(&b, "encryption = %s\n", q(s.Encryption))
	}
	for _, line := range s.ExtraRequired {
		b.WriteString(line + "\n")
	}
	if s.Seeding != "" {
		fmt.Fprintf(&b, "\n[recommended]\nseeding = %s\n", s.Seeding)
	}
	if len(s.Passwords) > 0 {
		quoted := make([]string, len(s.Passwords))
		for i, p := range s.Passwords {
			quoted[i] = q(p)
		}
		fmt.Fprintf(&b, "\n[archive_passwords]\nvalues = [%s]\n", strings.Join(quoted, ", "))
	}
	return b.String()
}

const (
	tfName           = "PTR Rig Tracker"
	tfSeeding        = `{ ratio_goal = 1, seed_time_goal_minutes = 60, mode = "all", action = "stop", seed_time_counting = "consecutive" }`
	tfPasswordAlpha  = "ptr-archive-pass-alpha-7Q2x"
	tfPasswordBravo  = "ptr-archive-pass-bravo-9K4z"
	weaverProbePeer  = "-PT0001-ptrprobe0001"
	weaverClientRole = "client"
)

// variantA is discovery off only; variantB adds encryption, seeding and
// archive passwords.
func variantA(host string) trackerFileSpec {
	return trackerFileSpec{Name: tfName, Revision: "2026.10.30-a", Host: host}
}

func variantB(host string) trackerFileSpec {
	s := variantA(host)
	s.Revision = "2026.10.30-b"
	s.Encryption = "require"
	s.Seeding = tfSeeding
	s.Passwords = []string{tfPasswordAlpha, tfPasswordBravo}
	return s
}

// refusalCase is one file preview must refuse, and the key its sentence
// must name.
type refusalCase struct {
	Label string
	Spec  trackerFileSpec
	// Names are substrings the refusal must carry.
	Names []string
}

func refusalCases(host string) []refusalCase {
	base := variantA(host)
	withTop := func(lines ...string) trackerFileSpec { s := base; s.ExtraTop = lines; return s }
	withRequired := func(lines ...string) trackerFileSpec { s := base; s.ExtraRequired = lines; return s }
	strict := base
	strict.Encryption = "strict"
	return []refusalCase{
		{Label: "client", Spec: withTop(`client = "QBITTORRENT"`), Names: []string{"client"}},
		{Label: "upload_limit", Spec: withTop(`upload_limit = 1048576`), Names: []string{"upload_limit"}},
		{Label: "required.seeding", Spec: withRequired(`seeding = { ratio_goal = 1 }`), Names: []string{"required.seeding"}},
		{Label: "required.encryption strict", Spec: strict, Names: []string{"required.encryption", "strict"}},
	}
}

// ---- the GraphQL shapes ----------------------------------------------------------

type gqlLeaf struct {
	State string `json:"state"`
	Value any    `json:"value"`
}

type gqlSeedingPolicy struct {
	RatioGoal           gqlLeaf `json:"ratioGoal"`
	SeedTimeGoalMinutes gqlLeaf `json:"seedTimeGoalMinutes"`
	InactiveGoalMinutes gqlLeaf `json:"inactiveGoalMinutes"`
	Mode                gqlLeaf `json:"mode"`
	Action              gqlLeaf `json:"action"`
	SeedTimeCounting    gqlLeaf `json:"seedTimeCounting"`
}

type gqlBinding struct {
	Name       string   `json:"name"`
	Revision   string   `json:"revision"`
	ImportedAt int64    `json:"importedAt"`
	Locked     []string `json:"locked"`
}

type gqlRule struct {
	ID                   int               `json:"id"`
	Name                 string            `json:"name"`
	HostPatterns         []string          `json:"hostPatterns"`
	Seeding              *gqlSeedingPolicy `json:"seeding"`
	NeverPause           bool              `json:"neverPause"`
	Unpack               *bool             `json:"unpack"`
	Client               *string           `json:"client"`
	TorrentRoute         bool              `json:"torrentRoute"`
	DHT                  *bool             `json:"dht"`
	PEX                  *bool             `json:"pex"`
	LSD                  *bool             `json:"lsd"`
	Encryption           *string           `json:"encryption"`
	UploadCap            gqlLeaf           `json:"uploadCap"`
	Forced               bool              `json:"forced"`
	HasSSL               bool              `json:"hasSsl"`
	Bound                *gqlBinding       `json:"bound"`
	ArchivePasswordCount int               `json:"archivePasswordCount"`
}

const leafFields = "{ state value }"

var ruleFields = "id name hostPatterns neverPause unpack client torrentRoute dht pex lsd encryption forced hasSsl archivePasswordCount " +
	"uploadCap " + leafFields + " " +
	"seeding { ratioGoal " + leafFields + " seedTimeGoalMinutes " + leafFields + " inactiveGoalMinutes " + leafFields +
	" mode " + leafFields + " action " + leafFields + " seedTimeCounting " + leafFields + " } " +
	"bound { name revision importedAt locked hostPatterns }"

type gqlChange struct {
	Field  string  `json:"field"`
	Locked bool    `json:"locked"`
	Old    *string `json:"old"`
	New    *string `json:"new"`
}

type gqlPreview struct {
	Name                 string      `json:"name"`
	Revision             string      `json:"revision"`
	HostPatterns         []string    `json:"hostPatterns"`
	RuleName             *string     `json:"ruleName"`
	RuleID               *int        `json:"ruleId"`
	Changes              []gqlChange `json:"changes"`
	HasSSL               bool        `json:"hasSsl"`
	ArchivePasswordCount *int        `json:"archivePasswordCount"`
	Fingerprint          string      `json:"fingerprint"`
}

const previewQuery = `mutation($file: String!) { previewTrackerFile(file: $file) { name revision hostPatterns ruleName ruleId hasSsl archivePasswordCount fingerprint changes { field locked old new } } }`

type gqlSeedingTerms struct {
	RatioGoal           *float64          `json:"ratioGoal"`
	SeedTimeGoalMinutes *int              `json:"seedTimeGoalMinutes"`
	InactiveGoalMinutes *int              `json:"inactiveGoalMinutes"`
	Mode                string            `json:"mode"`
	Action              string            `json:"action"`
	SeedTimeCounting    string            `json:"seedTimeCounting"`
	Levels              map[string]string `json:"levels"`
}

type gqlTorrent struct {
	ID                        int             `json:"id"`
	Name                      string          `json:"name"`
	Infohash                  *string         `json:"infohashV1"`
	State                     string          `json:"state"`
	Private                   bool            `json:"private"`
	Progress                  float64         `json:"progress"`
	UploadedBytes             int64           `json:"uploadedBytes"`
	SeedingSeconds            int64           `json:"seedingSeconds"`
	ConsecutiveSeedingSeconds int64           `json:"consecutiveSeedingSeconds"`
	TrackerRule               *gqlRuleRef     `json:"trackerRule"`
	SeedingPolicy             gqlSeedingTerms `json:"seedingPolicy"`
	Trackers                  []struct {
		URL     string  `json:"url"`
		Status  string  `json:"status"`
		Message *string `json:"message"`
	} `json:"trackers"`
}

// gqlRuleRef is the tracker rule a torrent is under.
type gqlRuleRef struct {
	ID           int      `json:"id"`
	Name         string   `json:"name"`
	HostPatterns []string `json:"hostPatterns"`
}

// covers is whether the rule exists and covers host.
func (r *gqlRuleRef) covers(host string) bool {
	return r != nil && slices.Contains(r.HostPatterns, host)
}

func (r *gqlRuleRef) String() string {
	if r == nil {
		return "none"
	}
	return fmt.Sprintf("%d %q (%s)", r.ID, r.Name, strings.Join(r.HostPatterns, ","))
}

type gqlTorrentPage struct {
	Items []gqlTorrent `json:"items"`
}

type submitReply struct {
	Accepted bool       `json:"accepted"`
	Status   string     `json:"status"`
	Torrent  gqlTorrent `json:"torrent"`
}

const torrentFields = "id name infohashV1 state private progress uploadedBytes seedingSeconds consecutiveSeedingSeconds trackerRule { id name hostPatterns } " +
	"seedingPolicy { ratioGoal seedTimeGoalMinutes inactiveGoalMinutes mode action seedTimeCounting " +
	"levels { ratioGoal seedTimeGoalMinutes inactiveGoalMinutes mode action seedTimeCounting uploadCap } } " +
	"trackers { url status message }"

// The operations the Weaver leg sends; weaverOperations lists each one for
// the schema test.
const (
	opBasePort   = `{ settings { torrent { basePort } } }`
	opSubmit     = `mutation($b: String!) { submitTorrent(input: { source: { metainfoBase64: $b } }) { accepted status torrent { id name state } } }`
	opRemove     = `mutation($id: Int!) { removeTorrent(id: $id, deleteFiles: true) }`
	opResetList  = `{ torrents(first: 500) { items { id } } trackerRules { id } }`
	opTorrentIDs = `{ torrents(first: 1) { items { id } } }`
	opDeleteRule = `mutation($id: Int!) { deleteTrackerRule(id: $id) { id } }`
	opUnbindRule = `mutation($id: Int!) { unbindTrackerRule(id: $id) { id } }`
	opRatioOff   = `mutation($id: Int!) { setTorrentSeeding(id: $id, seeding: { ratioGoal: { state: OFF } }) { id } }`
	opPause      = `mutation($id: Int!) { pauseJob(id: $id) }`
	opResume     = `mutation($id: Int!) { resumeJob(id: $id) }`
)

var (
	opRules    = "{ trackerRules { " + ruleFields + " } }"
	opApply    = `mutation($file: String!, $fp: String!) { applyTrackerFile(file: $file, fingerprint: $fp) { ` + ruleFields + ` } }`
	opSaveRule = `mutation($id: Int, $input: TrackerRuleInput!) { saveTrackerRule(id: $id, input: $input) { ` + ruleFields + ` } }`
	opTorrent  = "query($id: Int!) { torrent(id: $id) { " + torrentFields + " } }"
)

// weaverOperations is every operation the Weaver leg and the seed-goal
// Weaver client send, by name.
func weaverOperations() map[string]string {
	return map[string]string{
		"basePort": opBasePort, "submit": opSubmit, "remove": opRemove, "resetList": opResetList,
		"torrentIDs": opTorrentIDs, "deleteRule": opDeleteRule, "unbindRule": opUnbindRule,
		"ratioOff": opRatioOff, "pause": opPause, "resume": opResume, "rules": opRules,
		"preview": previewQuery, "apply": opApply, "saveRule": opSaveRule, "torrent": opTorrent,
		"goalTorrent": opGoalTorrent,
	}
}

// ruleInput is the TrackerRuleInput that saves rule unchanged; edit then
// changes the fields under test. ssl is left out, which keeps the rule's.
func ruleInput(rule gqlRule, edit func(map[string]any)) map[string]any {
	in := map[string]any{
		"name":         rule.Name,
		"hostPatterns": rule.HostPatterns,
		"neverPause":   rule.NeverPause,
		"torrentRoute": rule.TorrentRoute,
		"forced":       rule.Forced,
		"unpack":       rule.Unpack,
		"client":       rule.Client,
		"dht":          rule.DHT,
		"pex":          rule.PEX,
		"lsd":          rule.LSD,
		"encryption":   rule.Encryption,
		"uploadCap":    leafInput(rule.UploadCap),
	}
	if rule.Seeding != nil {
		s := rule.Seeding
		in["seeding"] = map[string]any{
			"ratioGoal":           leafInput(s.RatioGoal),
			"seedTimeGoalMinutes": leafInput(s.SeedTimeGoalMinutes),
			"inactiveGoalMinutes": leafInput(s.InactiveGoalMinutes),
			"mode":                leafInput(s.Mode),
			"action":              leafInput(s.Action),
			"seedTimeCounting":    leafInput(s.SeedTimeCounting),
		}
	}
	if edit != nil {
		edit(in)
	}
	return in
}

func leafInput(l gqlLeaf) map[string]any {
	in := map[string]any{"state": l.State}
	if l.State == "SET" {
		in["value"] = l.Value
	}
	return in
}

// ---- the leg ------------------------------------------------------------------

// weaverResult is weaver.json.
type weaverResult struct {
	Profile  string       `json:"profile"`
	Started  string       `json:"started"`
	Finished string       `json:"finished"`
	Passed   bool         `json:"passed"`
	Weaver   string       `json:"weaver"`
	Network  weaverNet    `json:"network"`
	Checks   []smokeCheck `json:"checks"`
	// Windows are the tracker-log windows of each variant's Weaver session.
	Windows map[string]weaverWindow `json:"windows"`
	Error   string                  `json:"error,omitempty"`
}

type weaverNet struct {
	// WeaverIP is the Weaver under test's address on the rig network, and
	// WeaverBasePort its first route's listen port.
	WeaverIP       string `json:"weaver_ip"`
	WeaverBasePort int    `json:"weaver_base_port"`
	ProxyIP        string `json:"proxy_ip"`
	ProxyName      string `json:"proxy_service"`
	ProxyContainer string `json:"proxy_container"`
	ProxyPort      int    `json:"proxy_port"`
	AnnounceURL    string `json:"weaver_announce_url_redacted"`
}

type weaverWindow struct {
	// From and To are the times of the session's started and stopped
	// lines in the tracker log; FromLine is the log's length when the
	// session began and ToLine its stopped line.
	From     string `json:"from"`
	To       string `json:"to"`
	FromLine int    `json:"from_line"`
	ToLine   int    `json:"to_line"`
	// TableAfter and TableThrough bound the UNIT3D announces-table rows of
	// the window by id.
	TableAfter   int64 `json:"table_after,omitempty"`
	TableThrough int64 `json:"table_through,omitempty"`
}

func (res *weaverResult) check(name string, ok bool, format string, args ...any) {
	c := smokeCheck{Name: name, OK: ok, Detail: fmt.Sprintf(format, args...), At: mdt(time.Now())}
	res.Checks = append(res.Checks, c)
	status := "ok  "
	if !ok {
		status = "FAIL"
	}
	logf("%s %s: %s", status, name, c.Detail)
}

// record keeps a judged check as it is, a not-compared one included.
func (res *weaverResult) record(c smokeCheck) {
	if !c.NotCompared {
		res.check(c.Name, c.OK, "%s", c.Detail)
		return
	}
	c.At = mdt(time.Now())
	res.Checks = append(res.Checks, c)
	logf("n/c  %s: %s", c.Name, c.Detail)
}

type weaverLeg struct {
	r    *rig
	w    *weaverAPI
	cfg  weaverConfig
	res  *weaverResult
	out  string
	host string
	// announce is Weaver's announce URL; torrentPath its .torrent.
	announce    string
	torrentPath string
	clientKey   string
	seeder      *qbit
	leecher     *qbit
	// rule is the bound rule's id once imported.
	ruleID int
	// extra are the sniffer containers the leg started itself.
	extra []string
	// pausedBefore is the torrent as it stood just before the pause.
	pausedBefore gqlTorrent
}

func (r *rig) weaverLeg(out string, cfg weaverConfig, keep bool) (err error) {
	res := &weaverResult{Profile: r.spec.name, Started: mdt(time.Now()), Weaver: cfg.base, Windows: map[string]weaverWindow{}}
	if err := os.MkdirAll(filepath.Join(out, "weaver"), 0o755); err != nil {
		return err
	}
	transcript, err := os.Create(filepath.Join(out, "weaver", "graphql.jsonl"))
	if err != nil {
		return err
	}
	defer transcript.Close()
	leg := &weaverLeg{r: r, cfg: cfg, res: res, out: out,
		w: &weaverAPI{base: strings.TrimRight(cfg.base, "/"), key: strings.TrimSpace(cfg.key), log: redactingWriter{transcript}}}
	defer func() {
		if err != nil {
			res.Error = err.Error()
		}
		leg.collect()
		res.Finished = mdt(time.Now())
		res.Passed = err == nil
		for _, c := range res.Checks {
			if !c.OK {
				res.Passed = false
			}
		}
		if wErr := writeJSON(filepath.Join(out, "weaver.json"), res); wErr != nil {
			logf("weaver.json: %v", wErr)
		}
		if evErr := r.collectEvidence(out, nil); evErr != nil {
			logf("evidence: %v", evErr)
		}
		leg.removeSidecars()
		if err == nil && !res.Passed {
			err = fmt.Errorf("weaver leg failed; see %s", filepath.Join(out, "weaver.json"))
		}
		if !keep {
			err = r.teardown(err)
		}
	}()
	return leg.run()
}

func (l *weaverLeg) run() error {
	r := l.r
	if err := r.up(); err != nil {
		return err
	}
	if err := l.network(); err != nil {
		return err
	}
	if err := l.reset(); err != nil {
		return err
	}
	if err := l.writeTorrent(); err != nil {
		return err
	}
	var err error
	if l.seeder, err = r.webUI(r.ctx, "seeder"); err != nil {
		return err
	}
	if l.leecher, err = r.webUI(r.ctx, "leecher"); err != nil {
		return err
	}
	for _, q := range []*qbit{l.seeder, l.leecher} {
		if err := r.within(q.login); err != nil {
			return fmt.Errorf("qBittorrent login %s: %w", q.base, err)
		}
	}

	// Steps 1-4: import, refusals, locks, import again.
	if err := l.importChecks(); err != nil {
		return err
	}
	// Step 5, variant A, with the compose capture in the leecher's namespace.
	capture, err := r.container(r.ctx, captureService)
	if err != nil {
		return err
	}
	if err := l.transfer("a", capture, filepath.Join(r.runDir, "capture", "sniff.jsonl"), false); err != nil {
		return err
	}
	// Variant B: import it (with a stale-preview refusal on a changed rule),
	// then the transfer again under fresh sniffers, then the seeding checks.
	if err := l.importB(); err != nil {
		return err
	}
	leecherB := filepath.Join(r.runDir, "capture", "sniff-leecher-b.jsonl")
	leecher, err := r.container(r.ctx, rigClient{role: "leecher"}.service())
	if err != nil {
		return err
	}
	if err := l.startSniffer(r.sidecar("capture-leecher-b"), "container:"+leecher, leecherB, "-http-ports", "6969,34000"); err != nil {
		return err
	}
	if err := l.transfer("b", r.sidecar("capture-leecher-b"), leecherB, true); err != nil {
		return err
	}
	if oracle, ok := r.tracker.(tableOracle); ok {
		var rows []tableAnnounce
		if err := r.within(func(ctx context.Context) (err error) {
			rows, err = oracle.finalTable(ctx)
			return err
		}); err != nil {
			return fmt.Errorf("tracker announces table: %w", err)
		}
		for _, variant := range []string{"a", "b"} {
			win := l.res.Windows[variant]
			for _, c := range judgeWeaverTable(rows, l.clientKey, r.state.InfoHash, win.TableAfter, win.TableThrough, variant) {
				l.res.check(c.Name, c.OK, "%s", c.Detail)
			}
		}
	}
	if r.spec.name == "private-tracker-ocelot" {
		return l.ocelotClientUnset()
	}
	return nil
}

// ocelotClientUnset is the negative of the whitelist check: with the rule's
// client unset Weaver announces as itself, Ocelot's whitelist refuses that
// peer id, and Weaver shows the tracker's refusal on the torrent.
func (l *weaverLeg) ocelotClientUnset() error {
	r, res := l.r, l.res
	return r.within(func(ctx context.Context) error {
		rule, _, err := l.rule(ctx)
		if err != nil {
			return err
		}
		unset, err := l.saveRule(ctx, "C: client unset", rule, func(in map[string]any) { in["client"] = nil })
		if err != nil {
			return err
		}
		if len(unset.Errors) > 0 {
			return fmt.Errorf("client unset refused: %v", unset.Errors)
		}
		rule, _, err = l.rule(ctx)
		if err != nil {
			return err
		}
		raw, err := os.ReadFile(l.torrentPath)
		if err != nil {
			return err
		}
		mark, err := r.announceMark()
		if err != nil {
			return err
		}
		var added struct {
			Added submitReply `json:"submitTorrent"`
		}
		if err := l.w.must(ctx, "C: submit", opSubmit,
			map[string]any{"b": base64.StdEncoding.EncodeToString(raw)}, &added); err != nil {
			return err
		}
		id := added.Added.Torrent.ID
		var t gqlTorrent
		if err := pollEvery(ctx, "Weaver shows a tracker error", time.Second, func() (bool, error) {
			var err error
			t, err = l.torrent(ctx, id)
			if err != nil {
				return false, err
			}
			for _, tr := range t.Trackers {
				if tr.Status != "WORKING" && tr.Status != "NOT_CONTACTED" && tr.Message != nil {
					return true, nil
				}
			}
			return false, fmt.Errorf("trackers %s", trackerText(t))
		}); err != nil {
			return err
		}
		line, _, err := r.waitAnnounceFrom(mark, func(a announceLine) bool {
			return a.Key == l.clientKey
		})
		if err != nil {
			return fmt.Errorf("Weaver's announce with the client unset: %w", err)
		}
		refused := false
		for _, tr := range t.Trackers {
			refused = refused || (tr.Status == "TRACKER_ERROR" && tr.Message != nil && strings.Contains(strings.ToLower(*tr.Message), "whitelist"))
		}
		res.check("C: client unset: Ocelot's whitelist refuses Weaver's own peer id, Weaver shows the tracker error",
			rule.Client == nil && refused && strings.HasPrefix(line.PeerID, "-WV"),
			"rule client %s; announce peer id %q event %q in the tracker log; torrent %d trackers %s", strText(rule.Client), line.PeerID, line.Event, t.ID, trackerText(t))
		return l.w.must(ctx, "C: remove", opRemove, map[string]any{"id": id}, nil)
	})
}

// network reads the tracker proxy's address on the rig network and, for a
// run with Weaver, Weaver's address there and its first listen port.
func (l *weaverLeg) network() error {
	r := l.r
	name, port := r.proxyService(), r.proxyPort()
	return r.within(func(ctx context.Context) error {
		proxy, err := r.container(ctx, name)
		if err != nil {
			return err
		}
		ip, err := r.containerIP(ctx, proxy)
		if err != nil {
			return err
		}
		l.res.Network = weaverNet{ProxyIP: ip, ProxyName: name, ProxyContainer: proxy, ProxyPort: port}
		if l.w != nil {
			if l.cfg.container == "" {
				return fmt.Errorf("the weaver leg needs the Weaver under test's container")
			}
			if l.res.Network.WeaverIP, err = r.containerIP(ctx, l.cfg.container); err != nil {
				return err
			}
			var data struct {
				Settings struct {
					Torrent struct {
						BasePort int `json:"basePort"`
					} `json:"torrent"`
				} `json:"settings"`
			}
			if err := l.w.must(ctx, "settings: basePort", opBasePort, nil, &data); err != nil {
				return err
			}
			if data.Settings.Torrent.BasePort <= 0 {
				return fmt.Errorf("Weaver's torrent basePort is %d", data.Settings.Torrent.BasePort)
			}
			l.res.Network.WeaverBasePort = data.Settings.Torrent.BasePort
		}
		l.host = name
		l.clientKey = r.state.Keys[weaverClientRole]
		if r.spec.name == "private-tracker-ocelot" {
			l.announce = fmt.Sprintf("http://%s:%d/%s/announce", l.host, port, l.clientKey)
		} else {
			l.announce = fmt.Sprintf("http://%s:%d/announce/%s", l.host, port, l.clientKey)
		}
		l.res.Network.AnnounceURL = redactURL(l.announce)
		logf("weaver: Weaver at %s (base port %d), %s at %s; Weaver announces to %s", l.res.Network.WeaverIP, l.res.Network.WeaverBasePort, name, ip, l.res.Network.AnnounceURL)
		return nil
	})
}

// reset removes every torrent and tracker rule the Weaver holds, so a run
// starts from none.
func (l *weaverLeg) reset() error {
	return l.r.within(func(ctx context.Context) error {
		var data struct {
			Torrents gqlTorrentPage `json:"torrents"`
			Rules    []gqlRule      `json:"trackerRules"`
		}
		if err := l.w.must(ctx, "reset: list", opResetList, nil, &data); err != nil {
			return err
		}
		for _, t := range data.Torrents.Items {
			if err := l.w.must(ctx, "reset: remove torrent", opRemove, map[string]any{"id": t.ID}, nil); err != nil {
				return err
			}
		}
		for _, rule := range data.Rules {
			if err := l.w.must(ctx, "reset: delete rule", opDeleteRule, map[string]any{"id": rule.ID}, nil); err != nil {
				return err
			}
		}
		return poll(ctx, "Weaver holds no torrent", func() (bool, error) {
			var left struct {
				Torrents gqlTorrentPage `json:"torrents"`
			}
			err := l.w.must(ctx, "reset: wait", opTorrentIDs, nil, &left)
			return err == nil && len(left.Torrents.Items) == 0, err
		})
	})
}

// writeTorrent writes Weaver's .torrent: the client role's, announcing to
// the proxy's rig address.
func (l *weaverLeg) writeTorrent() error {
	raw, err := os.ReadFile(l.r.state.Torrents[weaverClientRole])
	if err != nil {
		return err
	}
	rewritten, hash, err := rewriteAnnounce(raw, l.announce)
	if err != nil {
		return fmt.Errorf("weaver .torrent: %w", err)
	}
	if !strings.EqualFold(hash, l.r.state.InfoHash) {
		return fmt.Errorf("weaver .torrent infohash %s, the rig's is %s", hash, l.r.state.InfoHash)
	}
	l.torrentPath = filepath.Join(l.r.runDir, "torrent", "weaver.torrent")
	return os.WriteFile(l.torrentPath, rewritten, 0o644)
}

func (l *weaverLeg) rules(ctx context.Context) ([]gqlRule, error) {
	var data struct {
		Rules []gqlRule `json:"trackerRules"`
	}
	err := l.w.must(ctx, "trackerRules", opRules, nil, &data)
	return data.Rules, err
}

func (l *weaverLeg) rule(ctx context.Context) (gqlRule, gqlReply, error) {
	reply, err := l.w.gql(ctx, "trackerRules", opRules, nil)
	if err != nil {
		return gqlRule{}, reply, err
	}
	var data struct {
		Rules []gqlRule `json:"trackerRules"`
	}
	if err := json.Unmarshal(reply.Data, &data); err != nil {
		return gqlRule{}, reply, err
	}
	for _, rule := range data.Rules {
		if slices.Contains(rule.HostPatterns, l.host) {
			return rule, reply, nil
		}
	}
	return gqlRule{}, reply, fmt.Errorf("no tracker rule for %s among %d", l.host, len(data.Rules))
}

func encode(spec trackerFileSpec) string {
	return base64.StdEncoding.EncodeToString([]byte(spec.toml()))
}

func (l *weaverLeg) preview(ctx context.Context, label string, spec trackerFileSpec) (gqlPreview, gqlReply, error) {
	var data struct {
		Preview gqlPreview `json:"previewTrackerFile"`
	}
	reply, err := l.w.gql(ctx, label, previewQuery, map[string]any{"file": encode(spec)})
	if err != nil {
		return data.Preview, reply, err
	}
	if len(reply.Errors) > 0 {
		return data.Preview, reply, nil
	}
	return data.Preview, reply, json.Unmarshal(reply.Data, &data)
}

func (l *weaverLeg) apply(ctx context.Context, label string, spec trackerFileSpec, fingerprint string) (gqlReply, error) {
	return l.w.gql(ctx, label, opApply,
		map[string]any{"file": encode(spec), "fp": fingerprint})
}

func (l *weaverLeg) saveRule(ctx context.Context, label string, rule gqlRule, edit func(map[string]any)) (gqlReply, error) {
	return l.w.gql(ctx, label, opSaveRule,
		map[string]any{"id": rule.ID, "input": ruleInput(rule, edit)})
}

// importChecks runs steps 1 to 4 under variant A.
func (l *weaverLeg) importChecks() error {
	return l.r.within(func(ctx context.Context) error {
		res, a := l.res, variantA(l.host)

		// Step 2: preview, a stale fingerprint, apply.
		pv, reply, err := l.preview(ctx, "A: preview", a)
		if err != nil {
			return err
		}
		if len(reply.Errors) > 0 {
			return fmt.Errorf("variant A preview refused: %v", reply.Errors)
		}
		locked := lockedChanges(pv.Changes)
		res.check("A: preview lists the locked fields", sameSet(locked, []string{"dht", "pex", "lsd"}) && pv.RuleID == nil && pv.Fingerprint != "",
			"locked changes %v (want dht, pex, lsd), rule %v (want a new rule), host %s, name %q revision %q", locked, intText(pv.RuleID), strings.Join(pv.HostPatterns, ","), pv.Name, pv.Revision)
		other := a
		other.Revision = "2026.10.30-a-other"
		pvOther, _, err := l.preview(ctx, "A: preview of another file", other)
		if err != nil {
			return err
		}
		stale, err := l.apply(ctx, "A: apply with another file's fingerprint", a, pvOther.Fingerprint)
		if err != nil {
			return err
		}
		res.check("A: apply with a stale fingerprint is refused", len(stale.Errors) == 1 && strings.Contains(stale.Errors[0], "stale preview"),
			"apply of file A with the fingerprint of a preview of another file answered errors %q", stale.Errors)
		applied, err := l.apply(ctx, "A: apply", a, pv.Fingerprint)
		if err != nil {
			return err
		}
		if len(applied.Errors) > 0 {
			return fmt.Errorf("variant A apply refused: %v", applied.Errors)
		}
		rule, _, err := l.rule(ctx)
		if err != nil {
			return err
		}
		l.ruleID = rule.ID
		res.check("A: rule reports the binding", boundAs(rule, tfName, a.Revision, []string{"dht", "pex", "lsd"}) && isFalse(rule.DHT) && isFalse(rule.PEX) && isFalse(rule.LSD),
			"rule %d hosts %s: bound %s; dht %s pex %s lsd %s", rule.ID, strings.Join(rule.HostPatterns, ","), describeBinding(rule.Bound), boolText(rule.DHT), boolText(rule.PEX), boolText(rule.LSD))

		// Step 3: refusals at preview, one per key.
		for _, c := range refusalCases(l.host) {
			_, reply, err := l.preview(ctx, "refusal: "+c.Label, c.Spec)
			if err != nil {
				return err
			}
			ok := len(reply.Errors) == 1
			for _, name := range c.Names {
				ok = ok && strings.Contains(reply.Errors[0], name)
			}
			res.check("refused at preview: "+c.Label, ok, "errors %q (must name %v)", reply.Errors, c.Names)
		}

		// Step 4: locks on the bound rule.
		refused, err := l.saveRule(ctx, "lock: dht true on the bound rule", rule, func(in map[string]any) { in["dht"] = true })
		if err != nil {
			return err
		}
		want := "dht is locked by " + tfName + "'s tracker file; unbind the rule to change it."
		res.check("lock: dht change refused on the bound rule", len(refused.Errors) == 1 && refused.Errors[0] == want,
			"errors %q, want %q", refused.Errors, want)
		moved, err := l.saveRule(ctx, "lock: host_patterns change on the bound rule", rule, func(in map[string]any) { in["hostPatterns"] = []string{"ptr-moved.invalid"} })
		if err != nil {
			return err
		}
		wantHost := l.host + " is locked by " + tfName + "'s tracker file; unbind the rule to remove it."
		res.check("lock: host_patterns change refused on the bound rule", len(moved.Errors) == 1 && moved.Errors[0] == wantHost,
			"errors %q, want %q", moved.Errors, wantHost)
		saved, err := l.saveRule(ctx, "lock: client on the bound rule", rule, func(in map[string]any) { in["client"] = "QBITTORRENT" })
		if err != nil {
			return err
		}
		rule, _, err = l.rule(ctx)
		if err != nil {
			return err
		}
		res.check("lock: client saves on the bound rule", len(saved.Errors) == 0 && rule.Client != nil && *rule.Client == "QBITTORRENT" && rule.Bound != nil,
			"errors %q; rule client %s, still bound %t", saved.Errors, strText(rule.Client), rule.Bound != nil)
		unbound, err := l.w.gql(ctx, "unbind", opUnbindRule, map[string]any{"id": rule.ID})
		if err != nil {
			return err
		}
		rule, _, err = l.rule(ctx)
		if err != nil {
			return err
		}
		res.check("unbind: binding gone", len(unbound.Errors) == 0 && rule.Bound == nil && isFalse(rule.DHT),
			"errors %q; bound %s, dht %s (values kept)", unbound.Errors, describeBinding(rule.Bound), boolText(rule.DHT))
		freed, err := l.saveRule(ctx, "unbind: dht true on the unbound rule", rule, func(in map[string]any) { in["dht"] = true })
		if err != nil {
			return err
		}
		rule, _, err = l.rule(ctx)
		if err != nil {
			return err
		}
		res.check("unbind: the dht change saves", len(freed.Errors) == 0 && isTrue(rule.DHT) && rule.Bound == nil,
			"errors %q; dht %s, bound %s", freed.Errors, boolText(rule.DHT), describeBinding(rule.Bound))

		// Import again so the legs run bound.
		pv, reply, err = l.preview(ctx, "A: preview again", a)
		if err != nil {
			return err
		}
		if len(reply.Errors) > 0 {
			return fmt.Errorf("variant A preview again refused: %v", reply.Errors)
		}
		again, err := l.apply(ctx, "A: apply again", a, pv.Fingerprint)
		if err != nil {
			return err
		}
		rule, _, err = l.rule(ctx)
		if err != nil {
			return err
		}
		res.check("A: imported again over the unbound rule", len(again.Errors) == 0 && pv.RuleID != nil && *pv.RuleID == rule.ID &&
			boundAs(rule, tfName, a.Revision, []string{"dht", "pex", "lsd"}) && isFalse(rule.DHT),
			"errors %q; preview named rule %v; bound %s; dht %s (the file's required value over the user's true)", again.Errors, intText(pv.RuleID), describeBinding(rule.Bound), boolText(rule.DHT))
		// UNIT3D has no client whitelist: the leg runs as Weaver there.
		// Ocelot whitelists qBittorrent's peer-id prefix, so the rule keeps
		// the client it was given.
		if l.r.spec.name != "private-tracker-ocelot" && rule.Client != nil {
			back, err := l.saveRule(ctx, "client back to Weaver", rule, func(in map[string]any) { in["client"] = nil })
			if err != nil {
				return err
			}
			if len(back.Errors) > 0 {
				return fmt.Errorf("client back to Weaver refused: %v", back.Errors)
			}
		}
		return nil
	})
}

// importB imports variant B over the bound rule, with a stale-preview
// refusal after the rule changed between preview and apply.
func (l *weaverLeg) importB() error {
	return l.r.within(func(ctx context.Context) error {
		res, b := l.res, variantB(l.host)
		pv, reply, err := l.preview(ctx, "B: preview", b)
		if err != nil {
			return err
		}
		if len(reply.Errors) > 0 {
			return fmt.Errorf("variant B preview refused: %v", reply.Errors)
		}
		locked := lockedChanges(pv.Changes)
		var recommended []string
		for _, c := range pv.Changes {
			if !c.Locked {
				recommended = append(recommended, c.Field)
			}
		}
		count := -1
		if pv.ArchivePasswordCount != nil {
			count = *pv.ArchivePasswordCount
		}
		leaked := passwordsIn(reply.Body)
		res.check("B: preview lists the locked fields and the passwords by count only",
			sameSet(locked, []string{"dht", "pex", "lsd", "encryption"}) && count == 2 && len(leaked) == 0 &&
				sameSet(recommended, []string{"seeding.ratio_goal", "seeding.seed_time_goal_minutes", "seeding.mode", "seeding.action", "seeding.seed_time_counting"}),
			"locked %v; recommended %v; archivePasswordCount %d; password values in the response body %v", locked, recommended, count, leaked)
		rule, _, err := l.rule(ctx)
		if err != nil {
			return err
		}
		// The rule changes between preview and apply: the preview is stale.
		changed, err := l.saveRule(ctx, "B: change the rule after the preview", rule, func(in map[string]any) { in["unpack"] = true })
		if err != nil {
			return err
		}
		if len(changed.Errors) > 0 {
			return fmt.Errorf("rule change refused: %v", changed.Errors)
		}
		stale, err := l.apply(ctx, "B: apply after the rule changed", b, pv.Fingerprint)
		if err != nil {
			return err
		}
		res.check("B: apply after the rule changed is refused as stale", len(stale.Errors) == 1 && strings.Contains(stale.Errors[0], "stale preview"),
			"errors %q", stale.Errors)
		pv, reply, err = l.preview(ctx, "B: preview again", b)
		if err != nil {
			return err
		}
		if len(reply.Errors) > 0 {
			return fmt.Errorf("variant B preview again refused: %v", reply.Errors)
		}
		applied, err := l.apply(ctx, "B: apply", b, pv.Fingerprint)
		if err != nil {
			return err
		}
		if len(applied.Errors) > 0 {
			return fmt.Errorf("variant B apply refused: %v", applied.Errors)
		}
		rule, list, err := l.rule(ctx)
		if err != nil {
			return err
		}
		leaked = append(passwordsIn(applied.Body), passwordsIn(list.Body)...)
		res.check("B: rule reports the binding, encryption and passwords by count",
			boundAs(rule, tfName, b.Revision, []string{"dht", "pex", "lsd", "encryption"}) && strText(rule.Encryption) == "REQUIRE" &&
				rule.ArchivePasswordCount == 2 && len(leaked) == 0,
			"bound %s; encryption %s; archivePasswordCount %d; password values in the apply and trackerRules bodies %v",
			describeBinding(rule.Bound), strText(rule.Encryption), rule.ArchivePasswordCount, leaked)
		return nil
	})
}

// transfer is step 5 for one variant: Weaver downloads from the seeder, the
// seeder leaves, the leecher downloads from Weaver alone. leecherCapture is
// the sniffer in the leecher's namespace, already running.
func (l *weaverLeg) transfer(variant, leecherCapture, leecherFile string, seeding bool) error {
	r, res, s := l.r, l.res, l.r.state
	tag := strings.ToUpper(variant)
	proxyFile := filepath.Join(r.runDir, "capture", "sniff-proxy-"+variant+".jsonl")
	hostFile := filepath.Join(r.runDir, "capture", "sniff-weaver-"+variant+".jsonl")
	proxySniffer, weaverSniffer := r.sidecar("capture-proxy-"+variant), r.sidecar("capture-weaver-"+variant)
	if err := l.startSniffer(proxySniffer, "container:"+l.res.Network.ProxyContainer, proxyFile, "-http-ports", fmt.Sprint(l.res.Network.ProxyPort)); err != nil {
		return err
	}
	// Weaver's namespace: its own UDP (LSD, DHT); TCP only on the ports its
	// sessions may take (a route's session takes the next free one from the
	// base port).
	if err := l.startSniffer(weaverSniffer, "container:"+l.cfg.container, hostFile, "-ports", sessionPorts(l.res.Network.WeaverBasePort)); err != nil {
		return err
	}
	// Weaver's session in this variant is the tracker log from here on.
	from, err := r.announceMark()
	if err != nil {
		return err
	}

	// The seeder is in the swarm (up waited for it in A; B starts it again).
	if variant != "a" {
		if err := r.within(func(ctx context.Context) error { return l.seeder.start(ctx, s.InfoHash) }); err != nil {
			return err
		}
		if _, _, err := r.waitAnnounceFrom(from, func(a announceLine) bool {
			return a.Key == s.Keys["seeder"] && a.Event == "started" && a.Status == 200
		}); err != nil {
			return fmt.Errorf("seeder back in the swarm: %w", err)
		}
	}
	if variant == "b" {
		// The leecher requires MSE too, so its own dial to Weaver is not
		// refused; the probe below holds Weaver's side.
		if err := r.within(func(ctx context.Context) error { return l.leecher.setPreferences(ctx, map[string]any{"encryption": 1}) }); err != nil {
			return err
		}
	}

	// Weaver joins and downloads from the seeder.
	raw, err := os.ReadFile(l.torrentPath)
	if err != nil {
		return err
	}
	var added struct {
		Added submitReply `json:"submitTorrent"`
	}
	if err := r.within(func(ctx context.Context) error {
		return l.w.must(ctx, tag+": submit", opSubmit,
			map[string]any{"b": base64.StdEncoding.EncodeToString(raw)}, &added)
	}); err != nil {
		return err
	}
	id := added.Added.Torrent.ID
	var t gqlTorrent
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, "Weaver seeding the torrent", time.Second, func() (bool, error) {
			var err error
			t, err = l.torrent(ctx, id)
			if err != nil {
				return false, err
			}
			return t.State == "SEEDING" && t.Progress >= 1, fmt.Errorf("state %s progress %.3f", t.State, t.Progress)
		})
	}); err != nil {
		return err
	}
	res.check(tag+": Weaver downloaded from the seeder under the rule", t.Private && t.TrackerRule.covers(l.host) && strings.EqualFold(strText(t.Infohash), s.InfoHash),
		"torrent %d %s state %s private %t rule %s trackers %s", t.ID, strText(t.Infohash), t.State, t.Private, t.TrackerRule, trackerText(t))
	weaverStarted, startedAt, err := r.waitAnnounceFrom(from, func(a announceLine) bool {
		return a.Key == l.clientKey && a.Event == "started"
	})
	if err != nil {
		return fmt.Errorf("Weaver's started announce: %w", err)
	}
	if _, err := r.waitAnnounce(func(a announceLine) bool {
		return a.Key == l.clientKey && a.PeerID == weaverStarted.PeerID && a.Event == "completed" && !a.Time.Before(weaverStarted.Time)
	}); err != nil {
		return fmt.Errorf("Weaver's completed announce: %w", err)
	}

	// The plaintext probe, at the port Weaver announced: Weaver answers a
	// plaintext handshake under A and refuses one under B.
	peerAddr := net.JoinHostPort(l.res.Network.WeaverIP, weaverStarted.Port)
	var probe probeResult
	if err := r.within(func(ctx context.Context) (err error) {
		probe, err = l.plaintextProbe(ctx, "probe-"+variant, peerAddr, s.InfoHash)
		return err
	}); err != nil {
		return err
	}
	if variant == "a" {
		res.check("A: Weaver answers a plaintext handshake, DHT bit clear", probe.Answered && !probe.DHTBit && strings.EqualFold(probe.InfoHash, s.InfoHash),
			"probe to %s: %s", peerAddr, probe.Detail)
	} else {
		res.check("B: Weaver refuses a plaintext handshake (encryption required)", !probe.Answered && probe.Closed && probe.Bytes == 0,
			"probe to %s: %s", peerAddr, probe.Detail)
	}

	// The seeder leaves; the leecher downloads from Weaver alone.
	stopAt, err := r.announceMark()
	if err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error { return l.seeder.stop(ctx, s.InfoHash) }); err != nil {
		return err
	}
	if _, _, err := r.waitAnnounceFrom(stopAt, func(a announceLine) bool {
		return a.Key == s.Keys["seeder"] && a.Event == "stopped"
	}); err != nil {
		return fmt.Errorf("seeder's stopped announce: %w", err)
	}
	if variant == "a" {
		if err := r.within(func(ctx context.Context) error { return l.leecher.addTorrent(ctx, s.ControlTorrent, false) }); err != nil {
			return fmt.Errorf("leecher add control torrent: %w", err)
		}
	} else {
		if err := r.within(func(ctx context.Context) error {
			if err := l.leecher.deleteTorrent(ctx, s.InfoHash); err != nil {
				return err
			}
			return poll(ctx, "leecher dropped the torrent and its files", func() (bool, error) {
				list, err := l.leecher.torrents(ctx)
				if err != nil {
					return false, err
				}
				for _, t := range list {
					if strings.EqualFold(t.Hash, s.InfoHash) {
						return false, nil
					}
				}
				_, statErr := os.Stat(filepath.Join(r.runDir, "leecher", "downloads", s.Payload))
				return os.IsNotExist(statErr), nil
			})
		}); err != nil {
			return err
		}
	}
	leechFrom, err := r.announceMark()
	if err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error { return l.leecher.addTorrent(ctx, s.Torrents["leecher"], false) }); err != nil {
		return fmt.Errorf("leecher add: %w", err)
	}
	var leeched qbitTorrent
	if err := r.within(func(ctx context.Context) (err error) {
		leeched, err = l.leecher.waitTorrent(ctx, s.InfoHash, "complete", func(q qbitTorrent) bool { return q.Progress >= 1 && q.Downloaded >= s.Size })
		return err
	}); err != nil {
		return err
	}
	sum, err := fileSHA1(filepath.Join(r.runDir, "leecher", "downloads", s.Payload))
	res.check(tag+": leecher downloaded from Weaver alone, payload intact", err == nil && sum == s.SHA1,
		"seeder stopped (its stopped announce in the tracker log) before the leecher joined; leecher sha1 %s, generated %s (err %v)", sum, s.SHA1, err)
	// Weaver's uploaded count: the leecher's only peer was Weaver, so what
	// Weaver counts as uploaded is what the leecher counts as downloaded.
	var up gqlTorrent
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, "Weaver counts the upload to the leecher", time.Second, func() (bool, error) {
			var err error
			up, err = l.torrent(ctx, id)
			return err == nil && up.UploadedBytes >= leeched.Downloaded, err
		})
	}); err != nil {
		return err
	}
	res.check(tag+": Weaver's uploaded count matches what the leecher took from it", up.UploadedBytes == leeched.Downloaded && up.UploadedBytes >= s.Size,
		"Weaver uploadedBytes %d; leecher downloaded %d; payload %d bytes", up.UploadedBytes, leeched.Downloaded, s.Size)
	leecherKey := s.Keys["leecher"]
	leecherStarted, _, err := r.waitAnnounceFrom(leechFrom, func(a announceLine) bool {
		return a.Key == leecherKey && a.Event == "started"
	})
	if err != nil {
		return err
	}
	stopLeech, err := r.announceMark()
	if err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error { return l.leecher.stop(ctx, s.InfoHash) }); err != nil {
		return err
	}
	if _, _, err := r.waitAnnounceFrom(stopLeech, func(a announceLine) bool {
		return a.Key == leecherKey && a.PeerID == leecherStarted.PeerID && a.Event == "stopped"
	}); err != nil {
		return fmt.Errorf("leecher's stopped announce: %w", err)
	}

	// LSD positive controls: the leecher's announce of the public control
	// torrent, in its own namespace and Weaver's.
	for _, file := range []string{leecherFile, hostFile} {
		if err := l.waitLSDControl(file); err != nil {
			return err
		}
	}

	// Seeding (B) runs before Weaver's session ends: its pause is the
	// session's stopped announce.
	if seeding {
		if err := l.seedingChecks(id); err != nil {
			return err
		}
	}
	// End Weaver's session for this variant: B paused it already; A
	// removes the torrent with its data, which B downloads again.
	endAt := time.Now()
	if !seeding {
		if err := r.within(func(ctx context.Context) error {
			return l.w.must(ctx, tag+": remove", opRemove, map[string]any{"id": id}, nil)
		}); err != nil {
			return err
		}
	}
	weaverStopped, stoppedAt, err := r.waitAnnounceFrom(startedAt+1, func(a announceLine) bool {
		return a.Key == l.clientKey && a.PeerID == weaverStarted.PeerID && a.Event == "stopped"
	})
	if err != nil {
		return fmt.Errorf("Weaver's stopped announce: %w", err)
	}
	_ = endAt
	win := weaverWindow{From: mdt(weaverStarted.Time), To: mdt(weaverStopped.Time), FromLine: from, ToLine: stoppedAt}
	if prev, ok := l.res.Windows["a"]; ok && variant != "a" {
		win.TableAfter = prev.TableThrough
	}
	if t, ok := r.tracker.(*unit3dTracker); ok {
		id, err := l.waitTableStopped(t, win.TableAfter)
		if err != nil {
			return err
		}
		win.TableThrough = id
	}
	l.res.Windows[variant] = win
	if seeding {
		if err := l.finishSeeding(id); err != nil {
			return err
		}
	}

	// The captures end; the verdicts read them once.
	for _, name := range []string{leecherCapture, proxySniffer, weaverSniffer} {
		if err := l.stopSniffer(name); err != nil {
			return err
		}
	}
	leecherCap, err := readCaptureFile(leecherFile)
	if err != nil {
		return err
	}
	proxyCap, err := readCaptureFile(proxyFile)
	if err != nil {
		return err
	}
	hostCap, err := readCaptureFile(hostFile)
	if err != nil {
		return err
	}
	var lines []announceLine
	if err := r.within(func(ctx context.Context) (err error) {
		lines, err = r.tracker.announces(ctx)
		return err
	}); err != nil {
		return err
	}
	in := weaverWireInput{
		Variant: variant, InfoHash: s.InfoHash, ControlHash: s.ControlInfoHash, WeaverIP: l.res.Network.WeaverIP,
		WeaverPort: portOf(peerAddr), ClientKey: l.clientKey, WeaverPeerID: weaverStarted.PeerID,
		RequireEncryption: variant == "b", Ocelot: r.spec.name == "private-tracker-ocelot",
		Leecher: leecherCap, Proxy: proxyCap, Host: hostCap, Lines: lines, Route: routeFor(r.spec.name),
		From: from, Through: stoppedAt,
	}
	for _, c := range judgeWeaverWire(in) {
		res.check(c.Name, c.OK, "%s", c.Detail)
	}
	// Weaver as qBittorrent against the real qBittorrent peers' announces to
	// the same tracker, as the proxy's namespace saw them arrive.
	shape := qbitShapeInput{
		Variant: variant, InfoHash: s.InfoHash, WeaverKey: l.clientKey, WeaverPeerID: weaverStarted.PeerID,
		QbitKeys: []string{s.Keys["seeder"], s.Keys["leecher"]}, ProxyIP: l.res.Network.ProxyIP,
		OwnQuery: append(queryNames(l.announce), queryNames(r.tracker.announceURL(s.Keys["leecher"]))...),
		Capture:  proxyCap, Route: routeFor(r.spec.name),
	}
	for _, c := range judgeQbitShape(shape) {
		res.record(c)
	}
	return nil
}

func (l *weaverLeg) torrent(ctx context.Context, id int) (gqlTorrent, error) {
	var data struct {
		Torrent *gqlTorrent `json:"torrent"`
	}
	if err := l.w.must(ctx, "torrent", opTorrent, map[string]any{"id": id}, &data); err != nil {
		return gqlTorrent{}, err
	}
	if data.Torrent == nil {
		return gqlTorrent{}, fmt.Errorf("no torrent %d", id)
	}
	return *data.Torrent, nil
}

// seedingChecks is step 6, before the pause that ends the session.
func (l *weaverLeg) seedingChecks(id int) error {
	r, res := l.r, l.res
	return r.within(func(ctx context.Context) error {
		t, err := l.torrent(ctx, id)
		if err != nil {
			return err
		}
		p := t.SeedingPolicy
		rule := "TRACKER_RULE"
		lv := p.Levels
		res.check("B: seeding recommendation reached the torrent",
			p.RatioGoal != nil && *p.RatioGoal == 1 && p.SeedTimeGoalMinutes != nil && *p.SeedTimeGoalMinutes == 60 &&
				p.Mode == "ALL" && p.Action == "STOP" && p.SeedTimeCounting == "CONSECUTIVE" &&
				lv["ratioGoal"] == rule && lv["seedTimeGoalMinutes"] == rule && lv["mode"] == rule && lv["action"] == rule && lv["seedTimeCounting"] == rule,
			"ratio %s / %s min / %s / %s / %s; levels %v", floatText(p.RatioGoal), intText(p.SeedTimeGoalMinutes), p.Mode, p.Action, p.SeedTimeCounting, lv)
		if err := l.w.must(ctx, "B: ratio off on the torrent", opRatioOff, map[string]any{"id": id}, nil); err != nil {
			return err
		}
		t, err = l.torrent(ctx, id)
		if err != nil {
			return err
		}
		p, lv = t.SeedingPolicy, t.SeedingPolicy.Levels
		res.check("B: per-torrent ratio off; the time goal still from the rule",
			p.RatioGoal == nil && lv["ratioGoal"] == "TORRENT" && p.SeedTimeGoalMinutes != nil && *p.SeedTimeGoalMinutes == 60 && lv["seedTimeGoalMinutes"] == rule,
			"ratio %s (level %s), time %s min (level %s)", floatText(p.RatioGoal), lv["ratioGoal"], intText(p.SeedTimeGoalMinutes), lv["seedTimeGoalMinutes"])
		// The consecutive counter must have counted before the pause.
		var before gqlTorrent
		if err := pollEvery(ctx, "consecutive seeding seconds above zero", time.Second, func() (bool, error) {
			var err error
			before, err = l.torrent(ctx, id)
			return err == nil && before.State == "SEEDING" && before.ConsecutiveSeedingSeconds >= 2, err
		}); err != nil {
			return err
		}
		l.pausedBefore = before
		return l.w.must(ctx, "B: pause", opPause, map[string]any{"id": id}, nil)
	})
}

// finishSeeding resumes the paused torrent, checks the counters, and
// removes the torrent.
func (l *weaverLeg) finishSeeding(id int) error {
	r, res := l.r, l.res
	return r.within(func(ctx context.Context) error {
		before := l.pausedBefore
		if err := l.w.must(ctx, "B: resume", opResume, map[string]any{"id": id}, nil); err != nil {
			return err
		}
		var after gqlTorrent
		if err := pollEvery(ctx, "Weaver seeding again after the resume", time.Second, func() (bool, error) {
			var err error
			after, err = l.torrent(ctx, id)
			return err == nil && after.State == "SEEDING", err
		}); err != nil {
			return err
		}
		res.check("B: pause and resume reset the consecutive counter, not the all-time one",
			after.ConsecutiveSeedingSeconds < before.ConsecutiveSeedingSeconds && after.SeedingSeconds >= before.SeedingSeconds,
			"before the pause: consecutive %d s, all-time %d s; after the resume: consecutive %d s, all-time %d s",
			before.ConsecutiveSeedingSeconds, before.SeedingSeconds, after.ConsecutiveSeedingSeconds, after.SeedingSeconds)
		return l.w.must(ctx, "B: remove", opRemove, map[string]any{"id": id}, nil)
	})
}

// waitTableStopped waits for UNIT3D-Announce's flush of Weaver's stopped
// announce and returns the highest row id of the client passkey after it.
func (l *weaverLeg) waitTableStopped(t *unit3dTracker, after int64) (int64, error) {
	var through int64
	err := l.r.within(func(ctx context.Context) error {
		return pollEvery(ctx, "UNIT3D-Announce flushes Weaver's stopped announce", 2*time.Second, func() (bool, error) {
			rows, err := t.tableAnnounces(ctx)
			if err != nil {
				return false, err
			}
			stopped := false
			through = 0
			for _, row := range rows {
				if row.Passkey != l.clientKey || row.ID <= after {
					continue
				}
				if row.ID > through {
					through = row.ID
				}
				if row.Event == "stopped" {
					stopped = true
				}
			}
			return stopped, nil
		})
	})
	return through, err
}

func (l *weaverLeg) waitLSDControl(file string) error {
	return l.r.within(func(ctx context.Context) error {
		return pollEvery(ctx, "LSD announce of the control torrent in "+filepath.Base(file), 2*time.Second, func() (bool, error) {
			lines, err := readCaptureFile(file)
			if err != nil {
				return false, err
			}
			for _, ev := range lines {
				if ev.Kind == "lsd" && lsdNames(ev, l.r.state.ControlInfoHash) {
					return true, nil
				}
			}
			return false, nil
		})
	})
}

// startSniffer runs ptr-tools sniff as the container name in network
// (container:<id>, a namespace of the rig), writing to file under the run's
// capture directory, and waits for its start line.
func (l *weaverLeg) startSniffer(name, network, file string, args ...string) error {
	r := l.r
	_, _ = r.dockerOutput(r.ctx, "rm", "-f", name)
	_ = os.Remove(file)
	run := append([]string{"run", "-d", "--name", name}, r.sidecarLabels()...)
	run = append(run, "--network", network, "--cap-add", "NET_RAW", "--cap-add", "NET_ADMIN",
		"-v", filepath.Join(r.runDir, "capture")+":/ptr/capture", "ptr-tools:local", "sniff", "-out", "/ptr/capture/"+filepath.Base(file))
	if err := r.within(func(ctx context.Context) error {
		_, err := r.dockerOutput(ctx, append(run, args...)...)
		return err
	}); err != nil {
		return fmt.Errorf("start %s: %w", name, err)
	}
	l.extra = append(l.extra, name)
	return r.within(func(ctx context.Context) error {
		return poll(ctx, name+" start line", func() (bool, error) {
			lines, err := readCaptureFile(file)
			if err != nil {
				return false, err
			}
			for _, ev := range lines {
				if ev.Kind == "start" {
					return true, nil
				}
			}
			return false, nil
		})
	})
}

// stopSniffer ends a sniffer the way stopCapture ends the capture service.
func (l *weaverLeg) stopSniffer(name string) error {
	return l.r.within(func(ctx context.Context) error { return l.r.stopGracefully(ctx, name, name) })
}

// removeSidecars removes the containers the leg started itself, by name,
// before its evidence is collected. It runs at teardown, after the run's
// context may have ended; the rig's down sweeps the rest by label.
func (l *weaverLeg) removeSidecars() {
	ctx := context.WithoutCancel(l.r.ctx)
	for _, name := range l.extra {
		_, _ = l.r.dockerOutput(ctx, "rm", "-f", name)
	}
}

// collect copies the leg's own captures, sniffer logs and Weaver's torrent
// list into the evidence.
func (l *weaverLeg) collect() {
	dir := mkdir(l.out, "capture")
	matches, _ := filepath.Glob(filepath.Join(l.r.runDir, "capture", "sniff-*.jsonl"))
	for _, path := range matches {
		_ = copyRedacted(path, filepath.Join(dir, filepath.Base(path)))
	}
	for _, name := range l.extra {
		raw, _ := l.r.containerLogs(l.r.ctx, name)
		_ = writeRedacted(filepath.Join(dir, strings.TrimPrefix(name, l.r.project+"-")+".log"), raw)
	}
	if l.torrentPath != "" {
		_ = copyRedacted(l.torrentPath, filepath.Join(mkdir(l.out, "rig"), "weaver.torrent"))
	}
	if l.w == nil {
		return
	}
	if rules, err := l.rules(l.r.ctx); err == nil {
		_ = writeJSON(filepath.Join(l.out, "weaver", "tracker-rules.json"), rules)
	}
}

// ---- the plaintext probe -----------------------------------------------------

type probeResult struct {
	Answered bool `json:"answered"`
	// Closed is set when the peer ended the connection.
	Closed   bool   `json:"closed"`
	Bytes    int    `json:"bytes"`
	InfoHash string `json:"info_hash"`
	Reserved string `json:"reserved"`
	DHTBit   bool   `json:"dht_bit"`
	Detail   string `json:"detail"`
}

// plaintextProbe sends a plaintext BitTorrent handshake for infoHash to
// addr from inside the rig network (ptr-tools probe, as the sidecar name)
// and reads until a whole handshake came back or the peer closed. Weaver
// does one or the other: a torrent that keeps the plaintext connection
// answers with its handshake, and an incoming check that refuses one (the
// torrent requires encryption, or the session refuses plaintext) returns an
// error, and dropping the halves closes the connection without a byte sent.
// Every step of that check is bounded by the handshake timeout.
func (l *weaverLeg) plaintextProbe(ctx context.Context, name, addr, infoHash string) (probeResult, error) {
	r := l.r
	network, err := r.rigNetwork(ctx)
	if err != nil {
		return probeResult{}, err
	}
	name = r.sidecar(name)
	_, _ = r.dockerOutput(ctx, "rm", "-f", name)
	l.extra = append(l.extra, name)
	run := append([]string{"run", "--name", name}, r.sidecarLabels()...)
	out, err := r.dockerOutput(ctx, append(run, "--network", network, "ptr-tools:local",
		"probe", "-addr", addr, "-infohash", infoHash)...)
	if err != nil {
		return probeResult{}, err
	}
	return parseProbeReport(out)
}

// parseProbeReport reads ptr-tools probe's line back into what readProbe
// judges.
func parseProbeReport(out []byte) (probeResult, error) {
	var report struct {
		Bytes string `json:"bytes"`
		End   string `json:"end"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(out), &report); err != nil {
		return probeResult{}, fmt.Errorf("probe report %q: %w", snippet(out), err)
	}
	buf, err := hex.DecodeString(report.Bytes)
	if err != nil {
		return probeResult{}, fmt.Errorf("probe bytes %q: %w", report.Bytes, err)
	}
	var readErr error
	switch report.End {
	case "":
	case "eof":
		readErr = io.EOF
	default:
		readErr = errors.New(report.End)
	}
	return readProbe(buf, readErr)
}

const btProtocolHeader = "\x13BitTorrent protocol"

// readProbe judges what the peer sent back to the probe.
func readProbe(buf []byte, readErr error) (probeResult, error) {
	res := probeResult{Bytes: len(buf)}
	// A close is the peer's FIN or its reset: a reset comes when the peer
	// drops the connection with bytes of the handshake still unread.
	res.Closed = readErr != nil
	if len(buf) >= 68 && string(buf[:20]) == btProtocolHeader {
		res.Answered = true
		res.Reserved = hex.EncodeToString(buf[20:28])
		res.DHTBit = buf[27]&0x01 != 0
		res.InfoHash = hex.EncodeToString(buf[28:48])
		res.Detail = fmt.Sprintf("plaintext handshake back: reserved %s (DHT bit %t), infohash %s, peer id %q", res.Reserved, res.DHTBit, res.InfoHash, buf[48:68])
		return res, nil
	}
	how := "closed"
	if readErr != nil && readErr != io.EOF {
		how = readErr.Error()
	}
	res.Detail = fmt.Sprintf("no handshake: %d bytes back, then %s", len(buf), how)
	return res, nil
}

// ---- the verdicts -------------------------------------------------------------

// weaverWireInput is what one variant's wire verdicts read, after every
// capture of the variant has stopped.
// sessionLines is lines from line from through line through, both clamped
// to the log.
func sessionLines(lines []announceLine, from, through int) []announceLine {
	from, through = max(from, 0), min(through+1, len(lines))
	if from >= through {
		return nil
	}
	return lines[from:through]
}

type weaverWireInput struct {
	Variant     string
	InfoHash    string
	ControlHash string
	// WeaverIP is Weaver's address on the rig network, as the leecher sees
	// it.
	WeaverIP   string
	WeaverPort int
	ClientKey  string
	// WeaverPeerID is the peer_id of Weaver's session in this variant.
	WeaverPeerID      string
	RequireEncryption bool
	Ocelot            bool
	// Leecher, Proxy and Host are the sniffers in the leecher's, the tracker
	// proxy's and Weaver's namespaces.
	Leecher, Proxy, Host []sniffLine
	// Lines are the tracker proxy's request log.
	Lines []announceLine
	Route func([]string) (string, string)
	// From and Through bound Weaver's session in the log, by line: from
	// line From (the log's length before the session) through line Through
	// (its stopped announce).
	From, Through int
}

// sessionPorts lists the base port and the seven after it.
func sessionPorts(base int) string {
	ports := make([]string, 8)
	for i := range ports {
		ports[i] = fmt.Sprint(base + i)
	}
	return strings.Join(ports, ",")
}

func ipOf(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	return host
}

func judgeWeaverWire(in weaverWireInput) []smokeCheck {
	var checks []smokeCheck
	tag := strings.ToUpper(in.Variant)
	add := func(name string, ok bool, format string, args ...any) {
		checks = append(checks, smokeCheck{Name: tag + ": " + name, OK: ok, Detail: fmt.Sprintf(format, args...)})
	}
	fromWeaver := func(ev sniffLine) bool { return ipOf(ev.Src) == in.WeaverIP }
	weaverStream := func(ev sniffLine) bool { return ipOf(ev.Src) == in.WeaverIP || ipOf(ev.Dst) == in.WeaverIP }

	// ---- the leecher's namespace: Weaver's peer wire -----------------------
	captureOK, integrity := captureIntegrity(in.Leecher)
	streams := map[string]bool{}
	var plain, opaque, weaverHandshakes, dhtSet, extFromWeaver, pexOffered, pexMessages int
	var handshakeDetail []string
	for _, ev := range in.Leecher {
		if !weaverStream(ev) {
			continue
		}
		switch ev.Kind {
		case "handshake":
			plain++
			streams[ev.Conn] = true
			if fromWeaver(ev) {
				weaverHandshakes++
				if ev.DHTBit != nil && *ev.DHTBit {
					dhtSet++
				}
				handshakeDetail = append(handshakeDetail, fmt.Sprintf("%s reserved %s", ev.Src, ev.Reserved))
			}
		case "opaque":
			opaque++
			streams[ev.Conn] = true
		case "ext_handshake":
			if fromWeaver(ev) {
				extFromWeaver++
				if (ev.UTPex != nil && *ev.UTPex) || ev.M["ut_pex"] != 0 {
					pexOffered++
				}
			}
		case "ut_pex":
			pexMessages++
		}
	}
	add("leecher capture complete", captureOK, "%s", integrity)
	if in.RequireEncryption {
		add("Weaver's peer streams are MSE from the first bytes", captureOK && opaque > 0 && plain == 0,
			"streams with Weaver (%s): %d directions opaque from the first bytes, %d plaintext handshakes", in.WeaverIP, opaque, plain)
	} else {
		add("Weaver's handshake: DHT bit clear", captureOK && weaverHandshakes > 0 && dhtSet == 0,
			"%d plaintext handshakes from Weaver (%s) %v, %d with the DHT bit set; %d opaque directions (plaintext is acceptable without required encryption)",
			weaverHandshakes, in.WeaverIP, firstN(handshakeDetail, 3), dhtSet, opaque)
		add("Weaver's extension handshake offers no ut_pex", captureOK && extFromWeaver > 0 && pexOffered == 0 && pexMessages == 0,
			"%d BEP 10 handshakes from Weaver, %d offering ut_pex, %d ut_pex messages on Weaver's streams", extFromWeaver, pexOffered, pexMessages)
	}

	// ---- Weaver's namespace: its LSD and DHT ---------------------------------
	hostOK, hostIntegrity := captureIntegrity(in.Host)
	var lsdControl, lsdPrivate, dht []string
	for _, ev := range in.Host {
		switch ev.Kind {
		case "lsd":
			desc := fmt.Sprintf("%s %s>%s %v", mdtStamp(ev.Time), ev.Src, ev.Dst, lsdHashes(ev))
			if lsdNames(ev, in.ControlHash) {
				lsdControl = append(lsdControl, desc)
			}
			if lsdNames(ev, in.InfoHash) {
				lsdPrivate = append(lsdPrivate, desc)
			}
		case "dht":
			if portOf(ev.Src) == in.WeaverPort || portOf(ev.Dst) == in.WeaverPort {
				dht = append(dht, fmt.Sprintf("%s %s>%s", mdtStamp(ev.Time), ev.Src, ev.Dst))
			}
		}
	}
	add("no LSD or DHT from Weaver for the private torrent", hostOK && len(lsdControl) > 0 && len(lsdPrivate) == 0 && len(dht) == 0,
		"capture in Weaver's namespace: %s; LSD naming the public control torrent (positive control, the leecher's): %d %v; LSD naming the private torrent: %d %v; DHT datagrams on Weaver's port %d: %d %v",
		hostIntegrity, len(lsdControl), firstN(lsdControl, 2), len(lsdPrivate), lsdPrivate, in.WeaverPort, len(dht), firstN(dht, 3))

	// ---- the tracker's log: Weaver's lifecycle -------------------------------
	counts := map[string]int{}
	var numwants, crypto, others []string
	var cryptoMissing int
	asQbit := strings.HasPrefix(in.WeaverPeerID, "-qB")
	for _, a := range sessionLines(in.Lines, in.From, in.Through) {
		if a.Action != "announce" || a.Key != in.ClientKey {
			continue
		}
		if a.PeerID != in.WeaverPeerID {
			others = append(others, fmt.Sprintf("%s %q", a.Event, a.PeerID))
			continue
		}
		counts[a.Event]++
		numwants = append(numwants, fmt.Sprintf("%s:%s", eventName(a.Event), a.Numwant))
		q := rawQuery(a.Raw)
		crypto = append(crypto, fmt.Sprintf("%s:requirecrypto=%s,supportcrypto=%s", eventName(a.Event), q.Get("requirecrypto"), q.Get("supportcrypto")))
		// Announcing as qBittorrent, Weaver says what qBittorrent says:
		// libtorrent only ever says encryption is supported.
		if asQbit {
			if q.Get("supportcrypto") != "1" || q.Has("requirecrypto") {
				cryptoMissing++
			}
		} else if q.Get("requirecrypto") != "1" {
			cryptoMissing++
		}
	}
	add("Weaver's lifecycle in the tracker log, each once", counts["started"] == 1 && counts["completed"] == 1 && counts["stopped"] == 1 && len(others) == 0,
		"session %q: started %d, completed %d, stopped %d, plain %d; other sessions under the key %v", in.WeaverPeerID, counts["started"], counts["completed"], counts["stopped"], counts[""], others)
	add("numwant as the tracker log records it", len(numwants) > 0, "per announce %v", numwants)
	if in.RequireEncryption {
		if asQbit {
			add("supportcrypto=1 and no requirecrypto on every announce, as qBittorrent sends", len(crypto) > 0 && cryptoMissing == 0, "%v", crypto)
		} else {
			add("requirecrypto=1 on every announce", len(crypto) > 0 && cryptoMissing == 0, "%v", crypto)
		}
	} else {
		add("crypto parameters (informational)", true, "%v", crypto)
	}

	// ---- the tracker's answers to Weaver, in the proxy's namespace ------------
	proxyOK, proxyIntegrity := captureIntegrity(in.Proxy)
	var answered, failed, unanswered int
	var failures, prefixes []string
	if in.Route != nil {
		for _, x := range exchanges(in.Proxy, in.Route) {
			if x.Request.Action != "announce" || x.Request.Key != in.ClientKey {
				continue
			}
			prefixes = append(prefixes, peerPrefix(x.Request.PeerID))
			switch {
			case !x.Answered:
				unanswered++
			case x.Failure != "" || x.Status != 200:
				failed++
				failures = append(failures, fmt.Sprintf("%s HTTP %d %q", eventName(x.Request.Event), x.Status, x.Failure))
			default:
				answered++
			}
		}
	}
	add("tracker accepted every Weaver announce on the wire", proxyOK && answered > 0 && failed == 0 && unanswered == 0,
		"proxy capture: %s; %d answered without failure, %d failures %v, %d undecoded; peer-id prefixes %v", proxyIntegrity, answered, failed, failures, unanswered, uniq(prefixes))
	if in.Ocelot {
		qb := answered > 0 && failed == 0
		for _, p := range prefixes {
			qb = qb && p == "-qB53"
		}
		add("Ocelot whitelist accepts -qB53 from Weaver under client = QBITTORRENT", qb,
			"peer-id prefixes %v; failures %v", uniq(prefixes), failures)
	}
	return checks
}

// judgeWeaverTable holds Weaver's session to UNIT3D-Announce's announces
// table: started, completed and stopped exactly once in the variant's rows.
func judgeWeaverTable(rows []tableAnnounce, key, infoHash string, after, through int64, variant string) []smokeCheck {
	counts := map[string]int{}
	var numwants []string
	for _, row := range rows {
		if row.Passkey != key || row.ID <= after || (through > 0 && row.ID > through) {
			continue
		}
		if !strings.EqualFold(row.InfoHash, infoHash) {
			counts["other torrent"]++
			continue
		}
		counts[row.Event]++
		numwants = append(numwants, fmt.Sprintf("%s:%d", eventName(row.Event), row.Numwant))
	}
	tag := strings.ToUpper(variant)
	ok := counts["started"] == 1 && counts["completed"] == 1 && counts["stopped"] == 1 && counts["other torrent"] == 0
	return []smokeCheck{
		{Name: tag + ": Weaver's lifecycle in the announces table, each once", OK: ok,
			Detail: fmt.Sprintf("rows %d < id <= %d under the client passkey: started %d, completed %d, stopped %d, plain %d, other torrents %d",
				after, through, counts["started"], counts["completed"], counts["stopped"], counts[""], counts["other torrent"])},
		{Name: tag + ": numwant as the announces table records it", OK: len(numwants) > 0, Detail: fmt.Sprintf("%v (the service caps answers at %d)", numwants, unit3dNumwantMax)},
	}
}

// captureIntegrity reports a capture's start line, final stats, drops and
// errors.
func captureIntegrity(lines []sniffLine) (bool, string) {
	var start, final string
	var drops uint64
	finalSeen := false
	var errs []string
	for _, ev := range lines {
		switch ev.Kind {
		case "start":
			start = ev.Note
		case "capture_stats":
			if strings.HasPrefix(ev.Note, "final") {
				finalSeen, final = true, ev.Note
				if ev.Drops != nil {
					drops = *ev.Drops
				}
			}
		case "capture_error":
			errs = append(errs, ev.Note)
		}
	}
	ok := start != "" && finalSeen && drops == 0 && len(errs) == 0
	return ok, fmt.Sprintf("start seen %t, final stats seen %t (%s), drops %d, errors %d %v", start != "", finalSeen, final, drops, len(errs), firstN(errs, 2))
}

// rawQuery reads the request query from a proxy log line's uri.
func rawQuery(raw string) url.Values {
	var rec struct {
		URI string `json:"uri"`
	}
	if json.Unmarshal([]byte(raw), &rec) != nil {
		return url.Values{}
	}
	u, err := url.Parse(rec.URI)
	if err != nil {
		return url.Values{}
	}
	q, _ := url.ParseQuery(u.RawQuery)
	return q
}

func eventName(e string) string {
	if e == "" {
		return "plain"
	}
	return e
}

func peerPrefix(peerID string) string {
	if len(peerID) >= 5 {
		return peerID[:5]
	}
	return peerID
}

func uniq(list []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range list {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func lockedChanges(changes []gqlChange) []string {
	var out []string
	for _, c := range changes {
		if c.Locked {
			out = append(out, c.Field)
		}
	}
	return out
}

func sameSet(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	a, b := append([]string(nil), got...), append([]string(nil), want...)
	sort.Strings(a)
	sort.Strings(b)
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func boundAs(rule gqlRule, name, revision string, locked []string) bool {
	return rule.Bound != nil && rule.Bound.Name == name && rule.Bound.Revision == revision && sameSet(rule.Bound.Locked, locked) && rule.Bound.ImportedAt > 0
}

func describeBinding(b *gqlBinding) string {
	if b == nil {
		return "none"
	}
	return fmt.Sprintf("%q revision %q locked %v imported %s", b.Name, b.Revision, b.Locked, mdt(time.UnixMilli(b.ImportedAt)))
}

// passwordsIn names each archive password whose value appears in body.
func passwordsIn(body []byte) []string {
	var out []string
	for _, p := range []string{tfPasswordAlpha, tfPasswordBravo} {
		if bytes.Contains(body, []byte(p)) {
			out = append(out, p)
		}
	}
	return out
}

func isTrue(b *bool) bool  { return b != nil && *b }
func isFalse(b *bool) bool { return b != nil && !*b }

func boolText(b *bool) string {
	if b == nil {
		return "unset"
	}
	return fmt.Sprint(*b)
}

func strText(s *string) string {
	if s == nil {
		return "unset"
	}
	return *s
}

func floatText(f *float64) string {
	if f == nil {
		return "none"
	}
	return fmt.Sprint(*f)
}

func intText(i *int) string {
	if i == nil {
		return "none"
	}
	return fmt.Sprint(*i)
}

func trackerText(t gqlTorrent) string {
	var parts []string
	for _, tr := range t.Trackers {
		u := tr.URL
		if parsed, err := url.Parse(tr.URL); err == nil {
			u = parsed.Scheme + "://" + parsed.Host
		}
		parts = append(parts, fmt.Sprintf("%s %s %s", u, tr.Status, strText(tr.Message)))
	}
	return strings.Join(parts, "; ")
}

// ---- the .torrent -------------------------------------------------------------

// rewriteAnnounce returns the metainfo with its announce set to announce and
// any announce-list dropped; the info dictionary's bytes are kept exactly, so
// the infohash (returned) is unchanged.
func rewriteAnnounce(raw []byte, announce string) ([]byte, string, error) {
	if len(raw) == 0 || raw[0] != 'd' {
		return nil, "", fmt.Errorf("metainfo is not a dictionary")
	}
	type entry struct {
		key   string
		value []byte
	}
	var entries []entry
	rest := raw[1:]
	for len(rest) > 0 && rest[0] != 'e' {
		k, r, err := bdecode(rest)
		if err != nil {
			return nil, "", err
		}
		key, ok := k.(string)
		if !ok {
			return nil, "", fmt.Errorf("metainfo key is not a string")
		}
		_, after, err := bdecode(r)
		if err != nil {
			return nil, "", fmt.Errorf("metainfo %q: %w", key, err)
		}
		entries = append(entries, entry{key, r[:len(r)-len(after)]})
		rest = after
	}
	if len(rest) != 1 {
		return nil, "", fmt.Errorf("metainfo has %d bytes after its dictionary", len(rest)-1)
	}
	var info []byte
	var out bytes.Buffer
	out.WriteByte('d')
	wrote := false
	writeAnnounce := func() {
		fmt.Fprintf(&out, "8:announce%d:%s", len(announce), announce)
		wrote = true
	}
	for _, e := range entries {
		switch {
		case e.key == "announce":
			writeAnnounce()
			continue
		case e.key == "announce-list":
			continue
		case e.key > "announce" && !wrote:
			writeAnnounce()
		}
		if e.key == "info" {
			info = e.value
		}
		fmt.Fprintf(&out, "%d:%s", len(e.key), e.key)
		out.Write(e.value)
	}
	if !wrote {
		writeAnnounce()
	}
	out.WriteByte('e')
	if info == nil {
		return nil, "", fmt.Errorf("metainfo has no info dictionary")
	}
	sum := sha1.Sum(info)
	return out.Bytes(), hex.EncodeToString(sum[:]), nil
}

// captureMark is how many lines readCaptureFile reads from path now, none
// before the sniffer has written any. Taken before an action, it marks where
// the capture's lines for the action begin.
func captureMark(path string) (int, error) {
	lines, err := readCaptureFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	return len(lines), err
}

func readCaptureFile(path string) ([]sniffLine, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []sniffLine
	for _, line := range bytes.Split(raw, []byte("\n")) {
		var ev sniffLine
		if len(line) > 0 && json.Unmarshal(line, &ev) == nil {
			out = append(out, ev)
		}
	}
	return out, nil
}
