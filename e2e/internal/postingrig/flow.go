// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Assertion names. Every case lists the ones it evaluates; the runner
// fails a case that evaluates one it did not list, or lists one it did not
// evaluate.
const (
	aStatus      = "status"
	aFailure     = "failure-detail"
	aHolds       = "holds-seen"
	aExact       = "exact-store"
	aNoDup       = "no-duplicate"
	aNoLoss      = "no-loss"
	aNZB         = "nzb-check"
	aPrivacy     = "privacy-scan"
	aRTWeaver    = "roundtrip-weaver"
	aRTSABnzbd   = "roundtrip-sabnzbd"
	aRTNZBGet    = "roundtrip-nzbget"
	aRenames     = "renamed-files"
	aRenamesLive = "renamed-files-live"
	aLeftOut     = "left-out"
	aBound       = "post-bound"
	aTaker       = "checks-to-taker"
	aSilentA     = "server-a-silent"
	aReposts     = "reposts"
	aRecovery    = "recovery-damage"
	aProgress    = "progress-kept"
	aUncharged   = "uncharged-while-sticky"
	aPacing      = "backoff-pacing"
	aOnce        = "stored-once"
	aBothHold    = "both-servers-hold"
	aOracle      = "oracle-bytes"
	aHeaders     = "headers-listed"
	aConnCap     = "connection-cap"
	aDLWaits     = "download-waits-for-post"
	aDLDone      = "download-complete"
	aQueued      = "queued-in-order"
	aRefused     = "posting-off-refused"
	aNothing     = "nothing-posted"
	aNoNZB       = "no-nzb"
	aFailClosed  = "fail-closed"
	aWeb         = "web-ui"
	aRedial      = "new-connection-decides"
)

var roundtripAssert = map[string]string{dlWeaver: aRTWeaver, dlSABnzbd: aRTSABnzbd, dlNZBGet: aRTNZBGet}

// arm is one control command sent to a server before the job is made.
type arm struct {
	Server  string
	Command string
}

// spec is a standard case: post one job and judge it.
type spec struct {
	inputs     func() inputSet
	settings   map[string]any
	jobServers []int
	conns      int
	bOff       bool
	routeA     bool
	arms       []arm
	// prepare runs after the arms, before the job is made.
	prepare func(ctx context.Context, r *caseRun) error
	// during runs after the job is made, before the final wait.
	during func(ctx context.Context, r *caseRun) error
	// final are the statuses the job may end in; POSTED when empty.
	final       []string
	errorCode   string
	errorReason string
	failStage   string
	failReply   int
	// orLost: the job may fail for its lost sends instead, with no reply.
	orLost  bool
	refusal bool
	holds   []string
	// notHeld is a hold the job must never show: with redialDecides, the
	// set-aside a refusal the redial overturns must not bring.
	notHeld       string
	redialDecides bool
	extra         int
	reposts       int
	checkReposts  bool
	// store, per server ("a", "b"), is "all" (holds exactly the NZB's
	// articles), "none" (holds nothing) or "posted" (holds exactly what was
	// posted to it).
	store       map[string]string
	nzbCheck    bool
	privacy     bool
	downloaders []string
	renames     []string
	leftOut     int
	damage      string
	beyond      string
	bound       bool
	// exhausts: the fault meets every send until a part's budget is spent.
	exhausts  bool
	taker     bool
	silentA   bool
	once      bool
	bothHold  bool
	progress  bool
	uncharged bool
	pacing    bool
	// custom replaces the standard flow.
	custom  func(ctx context.Context, r *caseRun) error
	asserts []string
}

func (s spec) run(ctx context.Context, r *caseRun) error {
	if s.custom != nil {
		return s.custom(ctx, r)
	}
	return standardRun(ctx, r, s)
}

// serverSetups are Weaver's two servers as the case saves them: 1 is
// server A, 2 is server B.
func (s spec) serverSetups(g *group) []serverSetup {
	conns := s.conns
	if conns == 0 {
		conns = 4
	}
	a := serverSetup{ID: 1, Host: "nntp", Port: 119, Connections: conns, Active: true, Posting: true}
	if s.routeA && g != nil && g.proxyID > 0 {
		a.ProxyIDs = []int{g.proxyID}
	}
	b := serverSetup{ID: 2, Host: "nntp-b", Port: 1190, Connections: conns, Active: true, Posting: !s.bOff}
	return []serverSetup{a, b}
}

// declared is the assertions the spec evaluates.
func (s spec) declared() []string {
	if s.asserts != nil {
		return s.asserts
	}
	out := []string{aStatus}
	add := func(ok bool, name string) {
		if ok {
			out = append(out, name)
		}
	}
	add(s.errorCode != "" || s.errorReason != "" || s.failStage != "", aFailure)
	add(len(s.holds) > 0, aHolds)
	add(len(s.store) > 0, aExact)
	out = append(out, aNoDup)
	add(len(s.store) > 0 || s.once, aNoLoss)
	add(s.nzbCheck, aNZB)
	add(s.privacy, aPrivacy)
	add(len(s.renames) > 0, aRenames)
	add(len(s.renames) > 0, aRenamesLive)
	add(s.leftOut > 0, aLeftOut)
	add(s.bound, aBound)
	add(s.taker, aTaker)
	add(s.silentA, aSilentA)
	add(s.checkReposts, aReposts)
	add(s.damage != "", aRecovery)
	add(s.progress, aProgress)
	add(s.uncharged, aUncharged)
	add(s.pacing, aPacing)
	add(s.once, aOnce)
	add(s.bothHold, aBothHold)
	add(s.redialDecides, aRedial)
	if s.damage != "beyond" {
		for _, d := range s.downloaders {
			out = append(out, roundtripAssert[d])
		}
	}
	return out
}

// baseSettings are the job overrides every case starts from: small
// articles so small inputs make several, checks on with short delays.
func baseSettings() map[string]any {
	return map[string]any{
		"groups":         []string{"alt.binaries.test"},
		"from":           "poster <poster@example.invalid>",
		"articleBytes":   131072,
		"lineLength":     128,
		"check":          true,
		"checkDelayMs":   1000,
		"recheckDelayMs": 2000,
		"obfuscation":    "NONE",
		"recovery":       "NONE",
		"packaging":      "DIRECT",
	}
}

func (s spec) overrides() map[string]any {
	out := baseSettings()
	maps.Copy(out, s.settings)
	return out
}

func (s spec) servers() []int {
	if s.jobServers == nil {
		return []int{1}
	}
	return s.jobServers
}

// ---- the standard flow ----

// posted is what a posted job left behind, read once the job settled and
// before anything reads an article.
type posted struct {
	job      uploadJob
	nzb      []byte
	doc      *nzbDoc
	log      storeLog
	metrics  map[string]postingMetrics
	arts     map[string]article
	perSrv   map[string]map[string]article
	rebuilt  []rebuiltFile
	nzbError error
}

func standardRun(ctx context.Context, r *caseRun, s spec) error {
	input, err := r.placeInputs(ctx, s.inputs())
	if err != nil {
		return err
	}
	input["overrides"] = s.overrides()
	input["servers"] = s.servers()
	plan, rawPlan, err := r.weaver.plan(ctx, input)
	if err != nil {
		return fmt.Errorf("plan: %w", err)
	}
	r.plan = plan
	r.evidenceFile("plan.json", rawPlan)
	if len(s.renames) > 0 {
		r.check(aRenames, judgeRenames(plan.RenamedFiles, s.renames))
	}
	if s.leftOut > 0 {
		r.check(aLeftOut, judgeLeftOut(plan, s.leftOut))
	}
	for _, a := range s.arms {
		if _, err := r.server(a.Server).mustControl(ctx, a.Command); err != nil {
			return fmt.Errorf("arm: %w", err)
		}
	}
	if s.prepare != nil {
		if err := s.prepare(ctx, r); err != nil {
			return fmt.Errorf("prepare: %w", err)
		}
	}
	if len(s.renames) > 0 {
		// A job lists its renamed files only while it is live: server A
		// refuses to post, so the job holds, and is read then.
		if _, err := r.a.mustControl(ctx, "POSTING posting=off"); err != nil {
			return fmt.Errorf("arm: %w", err)
		}
	}
	if r.jobID, err = r.weaver.createJob(ctx, input); err != nil {
		return fmt.Errorf("create: %w", err)
	}
	if len(s.renames) > 0 {
		if err := r.renamesWhileLive(ctx, s.renames); err != nil {
			return err
		}
	}
	if s.during != nil {
		if err := s.during(ctx, r); err != nil {
			return err
		}
	}
	final := s.final
	if len(final) == 0 {
		final = []string{"POSTED"}
	}
	if err := r.waitJob(ctx, final...); err != nil {
		r.check(aStatus, err)
		return nil
	}
	p, err := r.collect(ctx)
	if err != nil {
		return err
	}
	r.judgePosted(ctx, s, p)
	if s.damage != "" {
		r.damageAndDownload(ctx, s, p)
	} else {
		r.roundTrips(ctx, s.downloaders, p)
	}
	return nil
}

// collect snapshots both servers' logs and counters, then reads the NZB
// and every article it names or a server stored.
func (r *caseRun) collect(ctx context.Context) (*posted, error) {
	p := &posted{job: r.job, metrics: map[string]postingMetrics{}, perSrv: map[string]map[string]article{}}
	_, rawJob, err := r.weaver.uploadJob(ctx, r.jobID)
	if err == nil {
		r.evidenceFile("job.json", rawJob)
	}
	perServer := map[string][]postingEvent{}
	for _, s := range []nntpServer{r.a, r.b} {
		events, lines, err := s.events(ctx)
		if err != nil {
			return nil, err
		}
		perServer[s.Name] = events
		r.evidenceFile("events-"+s.Name+".txt", []byte(strings.Join(lines, "\n")+"\n"))
		m, raw, err := s.postingMetrics(ctx)
		if err != nil {
			return nil, err
		}
		p.metrics[s.Name] = m
		r.evidenceFile("metrics-"+s.Name+".json", []byte(raw))
		if conns, err := s.connectionMetrics(ctx); err == nil {
			r.evidenceJSON("connections-"+s.Name+".json", conns)
		}
	}
	p.log = newStoreLog(perServer)
	if p.job.NzbLength != nil {
		p.nzb, p.nzbError = r.weaver.nzb(ctx, r.jobID)
		if p.nzbError == nil {
			r.evidenceFile("job.nzb", p.nzb)
			p.doc, p.nzbError = parseNZB(p.nzb)
		}
	}
	want := map[string]bool{}
	if p.doc != nil {
		for _, id := range p.doc.ids() {
			want[id] = true
		}
	}
	for id := range p.log.storedIDs() {
		want[id] = true
	}
	ids := sortedKeys(want)
	p.arts = map[string]article{}
	for _, s := range []nntpServer{r.a, r.b} {
		arts, err := s.fetchArticles(ctx, ids)
		if err != nil {
			return nil, err
		}
		p.perSrv[s.Name] = arts
		for id, a := range arts {
			if _, ok := p.arts[id]; !ok {
				p.arts[id] = a
			}
		}
	}
	if p.doc != nil {
		p.rebuilt, _ = rebuild(p.doc, p.arts)
	}
	r.evidenceJSON("which-server.json", whichServer(p.log))
	return p, nil
}

func (r *caseRun) nzbIDs(p *posted) []string {
	if p.doc == nil {
		return nil
	}
	return p.doc.ids()
}

func (r *caseRun) judgePosted(ctx context.Context, s spec, p *posted) {
	job := p.job
	final := s.final
	if len(final) == 0 {
		final = []string{"POSTED"}
	}
	statusErr := error(nil)
	if !contains(final, job.Status) {
		statusErr = fmt.Errorf("status %s, want %v", job.Status, final)
	} else if s.errorCode != "" && deref(job.ErrorCode) != s.errorCode {
		statusErr = fmt.Errorf("errorCode %q, want %q", deref(job.ErrorCode), s.errorCode)
	} else if p.nzbError != nil && (job.Status == "POSTED" || s.nzbCheck) {
		statusErr = fmt.Errorf("NZB: %w", p.nzbError)
	}
	r.check(aStatus, statusErr)
	if s.errorCode != "" || s.errorReason != "" || s.failStage != "" {
		r.check(aFailure, judgeFailure(job, s))
	}
	if len(s.holds) > 0 {
		var missing []string
		for _, h := range s.holds {
			if !r.holds[h] {
				missing = append(missing, h)
			}
		}
		r.checkf(aHolds, len(missing) == 0, "never saw %v (saw %v)", missing, sortedKeys(r.holds))
	}
	ids := r.nzbIDs(p)
	claim := storeClaim{NZB: ids, JobServers: serverNames(s.servers()), Want: map[string][]string{}, Extra: s.extra}
	if job.Status != "POSTED" {
		// A job that did not post may leave stored articles its NZB, if
		// any, does not list; only a second copy on one server counts.
		claim.Extra = -1
	}
	for server, mode := range s.store {
		switch mode {
		case "all":
			claim.Want[server] = ids
		case "none":
			claim.Want[server] = []string{}
		case "posted":
			var posted []string
			for id, servers := range p.log.PostedTo {
				if contains(servers, server) {
					posted = append(posted, id)
				}
			}
			claim.Want[server] = posted
		}
	}
	if len(s.store) > 0 {
		r.check(aExact, judgeExactStore(p.log, claim))
		r.check(aNoLoss, judgeNoLoss(p.log, claim))
	} else if s.once {
		r.check(aNoLoss, judgeNoLoss(p.log, claim))
	}
	r.check(aNoDup, judgeNoDuplicate(p.log, claim))
	if s.nzbCheck {
		if p.nzbError != nil {
			r.check(aNZB, p.nzbError)
		} else {
			r.check(aNZB, judgeNZB(p.nzb, p.arts, nzbClaim{
				Groups:       []string{"alt.binaries.test"},
				ArticleBytes: int64(toInt(s.overrides()["articleBytes"])),
				Incomplete:   job.NzbIncomplete,
			}))
		}
	}
	if s.privacy {
		leaks := privacyScan(r.privacyBlobs(p), r.needles(ctx))
		r.evidenceJSON("privacy.json", leaks)
		r.checkf(aPrivacy, len(leaks) == 0, "%d leaks, first %+v", len(leaks), firstLeak(leaks))
	}
	if s.bound {
		b := boundFor(job.TotalArticles, int64(toInt(s.overrides()["articleBytes"])), s.exhausts)
		var errs []string
		for _, server := range sortedKeys(p.metrics) {
			if err := judgeBound(p.metrics[server], b); err != nil {
				errs = append(errs, "nntp-"+server+": "+err.Error())
			}
		}
		r.checkf(aBound, len(errs) == 0, "%s", strings.Join(errs, "; "))
	}
	if s.taker {
		r.check(aTaker, judgeChecksToTaker(p.log))
	}
	if s.silentA {
		r.check(aSilentA, judgeSilent(p.log, "a"))
	}
	if s.checkReposts {
		r.checkf(aReposts, job.Reposts == int64(s.reposts), "reposts %d, want %d", job.Reposts, s.reposts)
	}
	if s.once {
		r.check(aOnce, judgeStoredOnce(p.log, ids))
	}
	if s.redialDecides {
		err := judgeRedialDecides(p.log.Events["a"])
		if err == nil && r.holds[s.notHeld] {
			err = fmt.Errorf("the job showed %s", s.notHeld)
		}
		r.check(aRedial, err)
	}
}

// judgeRedialDecides: the first POST a fault refused is followed by a POST
// stored on another connection, with no refusal between them. One new
// connection decided, and took the article.
func judgeRedialDecides(events []postingEvent) error {
	refused := -1
	for i, e := range events {
		if e.Cmd == "POST" && e.Fault > 0 {
			refused = i
			break
		}
	}
	if refused < 0 {
		return fmt.Errorf("no POST was refused")
	}
	for _, e := range events[refused+1:] {
		if e.Cmd != "POST" {
			continue
		}
		if e.Fault > 0 {
			return fmt.Errorf("POST refused again (seq %d) after the first refusal (seq %d)", e.Seq, events[refused].Seq)
		}
		if e.Stage != "reply" {
			continue
		}
		if !e.Stored || e.Conn == events[refused].Conn {
			return fmt.Errorf("next POST after the refusal (seq %d) stored=%t on conn %d, refused conn %d", e.Seq, e.Stored, e.Conn, events[refused].Conn)
		}
		return nil
	}
	return fmt.Errorf("no POST after the refusal (seq %d)", events[refused].Seq)
}

// judgeStoredOnce: every NZB article is stored on exactly one server.
func judgeStoredOnce(log storeLog, ids []string) error {
	var problems []string
	for _, id := range ids {
		n := 0
		for _, server := range sortedKeys(log.Stored) {
			n += log.Stored[server][id]
		}
		if n != 1 {
			problems = append(problems, fmt.Sprintf("%s stored %d times across servers", id, n))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("%s", strings.Join(firstN(problems, 5), "; "))
	}
	return nil
}

func judgeFailure(job uploadJob, s spec) error {
	var problems []string
	if s.orLost && deref(job.ErrorReason) == lostSends {
		s.errorReason, s.failReply = lostSends, 0
		if ft := job.FailedTry; ft != nil && ft.ReplyCode != nil {
			problems = append(problems, fmt.Sprintf("failedTry.replyCode %d for a send that read no reply", *ft.ReplyCode))
		}
	}
	if s.errorCode != "" && deref(job.ErrorCode) != s.errorCode {
		problems = append(problems, fmt.Sprintf("errorCode %q, want %q", deref(job.ErrorCode), s.errorCode))
	}
	if s.errorReason != "" && deref(job.ErrorReason) != s.errorReason {
		problems = append(problems, fmt.Sprintf("errorReason %q, want %q", deref(job.ErrorReason), s.errorReason))
	}
	// The part that failed had every send its budget allows, and no more.
	if ft := job.FailedTry; s.exhausts && ft != nil &&
		(deref(ft.Sends) != retryBudget || deref(ft.MessageIDs) != 1+newMessageIDs) {
		problems = append(problems, fmt.Sprintf("failedTry after %d sends under %d Message-IDs, want %d under %d",
			deref(ft.Sends), deref(ft.MessageIDs), retryBudget, 1+newMessageIDs))
	}
	if s.failStage != "" || s.failReply != 0 || s.refusal {
		ft := job.FailedTry
		switch {
		case ft == nil:
			problems = append(problems, "no failedTry")
		default:
			if s.failStage != "" && !slices.Contains(strings.Split(s.failStage, "|"), ft.Stage) {
				problems = append(problems, fmt.Sprintf("failedTry.stage %q, want %q", ft.Stage, s.failStage))
			}
			if s.failReply != 0 && deref(ft.ReplyCode) != s.failReply {
				problems = append(problems, fmt.Sprintf("failedTry.replyCode %d, want %d", deref(ft.ReplyCode), s.failReply))
			}
			// A refusal at the dial or the login is a try of no article; a
			// refused POST names the article it was offered.
			if named := ft.Stage == "AT_POST"; s.refusal &&
				((ft.MessageID != nil) != named || (ft.Sends != nil) != named || (ft.MessageIDs != nil) != named) {
				problems = append(problems, fmt.Sprintf("failedTry at %s has messageId %q, sends %v, messageIds %v; want an article named: %t",
					ft.Stage, deref(ft.MessageID), deref(ft.Sends), deref(ft.MessageIDs), named))
			}
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("%s", strings.Join(problems, "; "))
	}
	return nil
}

// renamesWhileLive reads the held job's renamed files, judges them against
// the plan's, then lets server A post and resumes the job.
func (r *caseRun) renamesWhileLive(ctx context.Context, reasons []string) error {
	if err := r.waitJob(ctx, "HELD"); err != nil {
		return err
	}
	live, raw, err := r.weaver.liveRenames(ctx, r.jobID)
	if err != nil {
		return fmt.Errorf("renamed files: %w", err)
	}
	r.evidenceFile("renamed-files-live.json", raw)
	switch {
	case live == nil:
		r.check(aRenamesLive, fmt.Errorf("the held job lists no renamedFiles"))
	case live.Count != r.plan.RenamedFiles.Count:
		r.check(aRenamesLive, fmt.Errorf("the held job lists %d renamed files, the plan %d", live.Count, r.plan.RenamedFiles.Count))
	default:
		r.check(aRenamesLive, judgeRenames(*live, reasons))
	}
	if _, err := r.a.mustControl(ctx, "POSTING posting=on"); err != nil {
		return err
	}
	return r.weaver.jobAction(ctx, opResumeUpload, r.jobID)
}

func judgeRenames(list renameList, reasons []string) error {
	seen := map[string]bool{}
	for _, rn := range list.Listed {
		for _, why := range rn.Reasons {
			seen[why] = true
		}
	}
	var missing []string
	for _, want := range reasons {
		if !seen[want] {
			missing = append(missing, want)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("renamedFiles lacks %v (count %d, saw %v)", missing, list.Count, sortedKeys(seen))
	}
	return nil
}

func judgeLeftOut(plan postingPlan, want int) error {
	if plan.LeftOutFiles.Count != want {
		return fmt.Errorf("leftOutFiles.count %d, want %d", plan.LeftOutFiles.Count, want)
	}
	for _, e := range plan.LeftOutFiles.Listed {
		if e.Reason != "OS_METADATA" {
			return fmt.Errorf("%s left out for %s", e.Path, e.Reason)
		}
	}
	return nil
}

// privacyBlobs is every posted byte: each stored article's headers and
// body as stored, the NZB, and each file rebuilt from the NZB (its PAR2,
// PAR3 and 7z files among them).
func (r *caseRun) privacyBlobs(p *posted) map[string][]byte {
	blobs := map[string][]byte{"nzb": p.nzb}
	for server, arts := range p.perSrv {
		for id, a := range arts {
			blobs["nntp-"+server+"/"+id+"/header"] = a.Header
			blobs["nntp-"+server+"/"+id+"/body"] = a.Body
		}
	}
	for i, f := range p.rebuilt {
		blobs[fmt.Sprintf("file-%d/%s", i+1, f.Name)] = f.Data
	}
	return blobs
}

func firstLeak(leaks []leak) leak {
	if len(leaks) == 0 {
		return leak{}
	}
	return leaks[0]
}

// ---- downloads ----

func (r *caseRun) roundTrips(ctx context.Context, downloaders []string, p *posted) {
	if len(downloaders) == 0 {
		return
	}
	want := r.inputs.payloadHashes(r.cfg.Seed + "/" + r.c.ID)
	for _, which := range downloaders {
		name := roundtripAssert[which]
		if p.nzb == nil {
			r.check(name, fmt.Errorf("no NZB to download"))
			continue
		}
		d, err := r.download(ctx, which, "pg-"+r.c.ID+"-"+which, p.nzb)
		r.evidenceJSON("delivery-"+which+".json", d)
		if err != nil {
			r.check(name, err)
			continue
		}
		if !settledWhole(d) {
			r.check(name, fmt.Errorf("%s settled %q", which, d.Settled))
			continue
		}
		r.check(name, judgeRoundTrip(want, d.Files))
	}
}

// damageAndDownload deletes articles from every server, then downloads.
// Within the recovery amount every downloader rebuilds the inputs; beyond
// it, Weaver's outcome follows the Partial and Failed rule.
func (r *caseRun) damageAndDownload(ctx context.Context, s spec, p *posted) {
	if p.doc == nil {
		r.check(aRecovery, fmt.Errorf("no NZB"))
		return
	}
	target := -1
	var targetSize int64 = -1
	for i, f := range p.doc.Files {
		name, _ := subjectFileName(f.Subject)
		lower := strings.ToLower(name)
		if strings.HasSuffix(lower, ".par2") || strings.HasSuffix(lower, ".par3") || strings.Contains(lower, ".vol") {
			continue
		}
		size := int64(0)
		if i < len(p.rebuilt) {
			size = p.rebuilt[i].Size
		}
		if s.damage == "within" && target < 0 {
			target, targetSize = i, size
		}
		if s.damage == "beyond" && size > targetSize {
			target, targetSize = i, size
		}
	}
	if target < 0 {
		r.check(aRecovery, fmt.Errorf("no payload file in the NZB"))
		return
	}
	articleBytes := int64(toInt(s.overrides()["articleBytes"]))
	var victims []string
	segs := p.doc.Files[target].Segments
	if s.damage == "within" {
		if r.plan.RecoveryBytes < articleBytes {
			r.check(aRecovery, fmt.Errorf("precondition: recoveryBytes %d under one article (%d)", r.plan.RecoveryBytes, articleBytes))
			return
		}
		victims = []string{segs[0].ID}
	} else {
		if r.plan.RecoveryBytes >= targetSize {
			r.check(aRecovery, fmt.Errorf("precondition: recoveryBytes %d covers the %d-byte file", r.plan.RecoveryBytes, targetSize))
			return
		}
		for _, seg := range segs {
			victims = append(victims, seg.ID)
		}
	}
	for _, id := range victims {
		for _, server := range []nntpServer{r.a, r.b} {
			if _, err := server.mustControl(ctx, "DELETEID "+bracket(id)); err != nil {
				r.check(aRecovery, err)
				return
			}
		}
	}
	r.evidenceJSON("deleted.json", victims)
	if s.damage == "within" {
		r.check(aRecovery, nil)
		r.roundTrips(ctx, s.downloaders, p)
		return
	}
	d, err := r.download(ctx, dlWeaver, "pg-"+r.c.ID+"-beyond", p.nzb)
	r.evidenceJSON("delivery-weaver.json", d)
	if err != nil {
		r.check(aRecovery, err)
		return
	}
	r.checkf(aRecovery, d.Settled == s.beyond, "Weaver outcome %q after deleting every article of NZB file %d, want %q", d.Settled, target+1, s.beyond)
}

// ---- helpers ----

func contains[T comparable](items []T, v T) bool {
	for _, item := range items {
		if item == v {
			return true
		}
	}
	return false
}

func serverNames(ids []int) []string {
	var out []string
	for _, id := range ids {
		switch id {
		case 1:
			out = append(out, "a")
		case 2:
			out = append(out, "b")
		}
	}
	if len(out) == 0 {
		return []string{"a", "b"}
	}
	return out
}

func toInt(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	case json.Number:
		i, _ := n.Int64()
		return int(i)
	}
	return 0
}

var faultID = regexp.MustCompile(`Fault (\d+) armed`)

// armFault arms a fault and returns its id.
func armFault(ctx context.Context, s nntpServer, command string) (int, error) {
	reply, err := s.mustControl(ctx, command)
	if err != nil {
		return 0, err
	}
	m := faultID.FindStringSubmatch(reply.Text)
	if m == nil {
		return 0, fmt.Errorf("no fault id in %q", reply.Text)
	}
	return strconv.Atoi(m[1])
}
