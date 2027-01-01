// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Case is one row of the gate's table.
type Case struct {
	ID      string
	Group   string
	Claim   string
	Asserts []string
	// Blocked names what the product or the rig lacks for the case. A
	// blocked case is reported and counts as not passed.
	Blocked string
	Spec    spec
}

// Groups are the gate's groups, in report order. Each runs on its own
// stack.
var Groups = []string{
	"roundtrip", "oracle", "refusals", "faults", "checks", "two-servers",
	"lifecycle", "route", "with-downloads", "web",
}

// GroupServices are the services a group's stack starts.
func GroupServices(group string) []string {
	base := []string{"nntp", "nntp-b", "weaver"}
	switch group {
	case "roundtrip":
		return append(base, "sabnzbd", "nzbget")
	case "oracle":
		return append(base, "nyuu")
	case "route":
		return append(base, "proxy-fixture", "posting-capture")
	}
	return base
}

// Table is every case of the gate.
func Table() []Case {
	var out []Case
	out = append(out, roundtripCases()...)
	out = append(out, oracleCases()...)
	out = append(out, refusalCases()...)
	out = append(out, faultCases()...)
	out = append(out, checkCases()...)
	out = append(out, twoServerCases()...)
	out = append(out, lifecycleCases()...)
	out = append(out, routeCases()...)
	out = append(out, withDownloadCases()...)
	out = append(out, webCases()...)
	for i := range out {
		if out[i].Asserts == nil && out[i].Blocked == "" {
			out[i].Asserts = out[i].Spec.declared()
		}
	}
	return out
}

// Select is a group's cases, or the named ones of it.
func Select(group string, only []string) ([]Case, error) {
	var out []Case
	want := map[string]bool{}
	for _, id := range only {
		want[id] = true
	}
	for _, c := range Table() {
		if c.Group != group {
			continue
		}
		if len(only) > 0 && !want[c.ID] {
			continue
		}
		delete(want, c.ID)
		out = append(out, c)
	}
	if len(want) > 0 {
		return nil, fmt.Errorf("no case %v in group %s", sortedKeys(want), group)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no group %q", group)
	}
	return out, nil
}

// Resolve reads the gate's argument: all, a group, or a case id. It gives
// the groups to run and, for a case, the one case.
func Resolve(arg string) (map[string][]string, error) {
	arg = strings.TrimSpace(arg)
	out := map[string][]string{}
	if arg == "" || arg == "all" {
		for _, g := range Groups {
			out[g] = nil
		}
		return out, nil
	}
	for _, g := range Groups {
		if g == arg {
			out[g] = nil
			return out, nil
		}
	}
	for _, c := range Table() {
		if c.ID == arg {
			out[c.Group] = []string{c.ID}
			return out, nil
		}
	}
	return nil, fmt.Errorf("%q is neither all, a group (%s) nor a case id", arg, strings.Join(Groups, ", "))
}

// ---- roundtrip ----

func rtSpec(inputs func() inputSet, settings map[string]any) spec {
	return spec{
		inputs: inputs, settings: settings,
		store:       map[string]string{"a": "all", "b": "none"},
		nzbCheck:    true,
		privacy:     true,
		downloaders: allDownloaders,
	}
}

func roundtripCases() []Case {
	c := func(id, claim string, s spec) Case { return Case{ID: id, Group: "roundtrip", Claim: claim, Spec: s} }
	withRenames := func(s spec, reasons ...string) spec { s.renames = reasons; return s }
	recovery := func(recovery string, damage, beyond string, downloaders []string) spec {
		s := rtSpec(recoverySet, map[string]any{"recovery": recovery})
		s.damage, s.beyond, s.downloaders = damage, beyond, downloaders
		return s
	}
	sevenZ := map[string]any{"packaging": "SEVEN_Z"}
	weaverOnly := []string{dlWeaver}
	meta := rtSpec(metadataSet, nil)
	meta.leftOut = 4
	empty := rtSpec(emptySet, sevenZ)
	parents := withRenames(rtSpec(twoParentsSet, map[string]any{"recovery": "PAR_2"}), "SAME_NAME_IN_ANOTHER_FOLDER")
	beyond7z := recovery("PAR_2", "beyond", "FAILED", nil)
	beyond7z.settings["packaging"] = "SEVEN_Z"
	return []Case{
		c("rt-raw-file", "One picked file posts, stores exactly once on A, and every downloader rebuilds it byte for byte.", rtSpec(rawFileSet, nil)),
		c("rt-folder-tree", "A folder of nested files posts under bare names and rebuilds byte for byte.", rtSpec(treeSet, nil)),
		c("rt-7z", "A 7z job posts one archive that every downloader unpacks to the inputs.", rtSpec(treeSet, sevenZ)),
		c("rt-par2", "A PAR2 job posts its set beside the files and rebuilds byte for byte.", rtSpec(treeSet, map[string]any{"recovery": "PAR_2"})),
		c("rt-par2-par3", "A PAR2 and PAR3 job posts both sets and rebuilds byte for byte.", rtSpec(treeSet, map[string]any{"recovery": "PAR_2_AND_PAR_3"})),
		c("rt-obfuscation-none", "Obfuscation NONE posts real names and rebuilds byte for byte.", rtSpec(treeSet, map[string]any{"obfuscation": "NONE", "recovery": "PAR_2"})),
		c("rt-obfuscation-names", "Obfuscation NAMES hides file names, leaks nothing private, and rebuilds byte for byte.", rtSpec(treeSet, map[string]any{"obfuscation": "NAMES", "recovery": "PAR_2"})),
		c("rt-obfuscation-full", "Obfuscation FULL hides names and headers, leaks nothing private, and rebuilds byte for byte.", rtSpec(treeSet, map[string]any{"obfuscation": "FULL", "recovery": "PAR_2"})),
		c("rt-name-control-char", "A name with a control character is posted cleaned, listed as CONTROL_CHARACTER, and rebuilds.", withRenames(rtSpec(controlCharSet, nil), "CONTROL_CHARACTER")),
		c("rt-name-not-utf8", "A name whose bytes are not UTF-8 is posted cleaned, listed as NOT_UTF8, and rebuilds.", withRenames(rtSpec(notUTF8Set, nil), "NOT_UTF8")),
		c("rt-name-collision", "Two names that clean to one are told apart with ' (2)', listed as DUPLICATE_AFTER_CLEANING, and rebuild.", withRenames(rtSpec(collisionSet, nil), "CONTROL_CHARACTER", "DUPLICATE_AFTER_CLEANING")),
		c("rt-os-metadata", "An operating system's own files are left out as OS_METADATA and the payload rebuilds.", meta),
		c("rt-empty-file", "An empty file and folder are packed in the 7z archive and come back from it.", empty),
		c("rt-two-parents-par2", "The same bare name in two folders posts as two files, listed as SAME_NAME_IN_ANOTHER_FOLDER, and rebuilds with PAR2.", parents),
		c("rt-par2-within", "Articles deleted within the PAR2 amount still give hash-equal output from every downloader.", recovery("PAR_2", "within", "", allDownloaders)),
		c("rt-par2-par3-within", "Articles deleted within the recovery amount of a PAR2 and PAR3 job still give hash-equal output from Weaver.", recovery("PAR_2_AND_PAR_3", "within", "", weaverOnly)),
		c("rt-par2-beyond", "A whole file deleted beyond the PAR2 amount leaves Weaver's download Partial: the other files are usable.", recovery("PAR_2", "beyond", "PARTIAL", nil)),
		c("rt-7z-beyond", "A 7z job damaged beyond its PAR2 amount leaves Weaver's download Failed: nothing usable.", beyond7z),
	}
}

// ---- oracle ----

func oracleCases() []Case {
	return []Case{{
		ID: "oracle-yenc-bytes", Group: "oracle",
		Claim:   "Nyuu and Weaver post the same input at the same article size and line length with byte-identical yEnc per article; both header lists are recorded.",
		Asserts: []string{aStatus, aOracle, aHeaders},
		Spec:    spec{custom: oracleRun},
	}}
}

// ---- refusals ----

type refusal struct {
	id, claimCode, stage, command, hold, heldCode, failStage string
	reply                                                    int
	backoff                                                  bool
	// unreachable: the sticky fault is a failed dial, shown as backing
	// off and then unreachable before it is cleared.
	unreachable bool
}

func refusalCases() []Case {
	refusals := []refusal{
		{id: "greeting-502", claimCode: "502 at the greeting", stage: "greeting", command: "FAULT ADD greeting reply=502", hold: "POSTING_HELD_SERVER_BACKING_OFF", failStage: "DIAL", reply: 502, backoff: true, unreachable: true},
		{id: "greeting-400", claimCode: "400 at the greeting", stage: "greeting", command: "FAULT ADD greeting reply=400", hold: "POSTING_HELD_SERVER_BACKING_OFF", failStage: "DIAL", reply: 400, backoff: true},
		{id: "auth-481", claimCode: "481 to AUTHINFO", stage: "auth", command: "FAULT ADD auth reply=481", hold: "POSTING_HELD_SERVER_REFUSED", heldCode: "POSTING_SERVER_REFUSED", failStage: "LOGIN", reply: 481},
		{id: "auth-482", claimCode: "482 to AUTHINFO", stage: "auth", command: "FAULT ADD auth reply=482", hold: "POSTING_HELD_SERVER_REFUSED", heldCode: "POSTING_SERVER_REFUSED", failStage: "LOGIN", reply: 482},
		{id: "auth-502", claimCode: "502 to AUTHINFO", stage: "auth", command: "FAULT ADD auth reply=502", hold: "POSTING_HELD_SERVER_REFUSED", heldCode: "POSTING_SERVER_REFUSED", failStage: "LOGIN", reply: 502},
		{id: "post-440", claimCode: "440 to POST", stage: "command", command: "FAULT ADD command reply=440 cmd=POST", hold: "POSTING_HELD_NOT_PERMITTED", heldCode: "POSTING_NOT_PERMITTED", failStage: "AT_POST", reply: 440},
		{id: "post-483", claimCode: "483 to POST", stage: "command", command: "FAULT ADD command reply=483 cmd=POST", hold: "POSTING_HELD_NOT_PERMITTED", heldCode: "POSTING_NOT_PERMITTED", failStage: "AT_POST", reply: 483},
		{id: "post-500", claimCode: "500 to POST", stage: "command", command: "FAULT ADD command reply=500 cmd=POST", hold: "POSTING_HELD_NOT_PERMITTED", heldCode: "POSTING_NOT_PERMITTED", failStage: "AT_POST", reply: 500},
	}
	var out []Case
	for _, rf := range refusals {
		rf := rf
		// One lane, so the one refused connection is every connection the
		// job has and the server is set aside.
		oneShot := spec{
			inputs: smallSet, settings: map[string]any{"laneCount": 1},
			arms:  []arm{{"a", rf.command + " count=1"}},
			store: map[string]string{"a": "all"}, nzbCheck: true, bound: true,
		}
		onceClaim := fmt.Sprintf("A one-shot %s sets the server aside; after the quiet time the job completes with an exact store and no duplicate.", rf.claimCode)
		switch {
		case rf.backoff:
			onceClaim = fmt.Sprintf("A one-shot %s is a failed dial: the job completes with no quiet time, an exact store and no duplicate.", rf.claimCode)
		case rf.stage == "command":
			// A refused POST leaves the job no connection on the server;
			// one new connection decides, and it posts.
			oneShot.redialDecides, oneShot.notHeld = true, rf.hold
			onceClaim = fmt.Sprintf("A one-shot %s on the job's only connection is decided by one new connection, which posts: the server is not set aside, and the job completes with an exact store and no duplicate.", rf.claimCode)
		default:
			// A backing-off hold lasts about a second, too short to see
			// for certain; a set-aside lasts the quiet time.
			oneShot.holds = []string{rf.hold}
		}
		out = append(out, Case{
			ID: "refusal-" + rf.id + "-once", Group: "refusals",
			Claim: onceClaim,
			Spec:  oneShot,
		})
		sticky := spec{
			inputs: smallSet, settings: map[string]any{"laneCount": 1},
			holds: []string{rf.hold},
			store: map[string]string{"a": "all"}, nzbCheck: true, bound: true,
		}
		if rf.backoff {
			sticky.arms = []arm{{"a", rf.command + " sticky"}}
			sticky.uncharged = true
			sticky.during = func(ctx context.Context, r *caseRun) error {
				return stickyUncharged(ctx, r, rf.hold)
			}
			claim := fmt.Sprintf("A sticky %s backs off and charges no article; once cleared the job completes with no duplicate.", rf.claimCode)
			if rf.unreachable {
				sticky.holds = []string{"POSTING_HELD_SERVER_BACKING_OFF", "POSTING_HELD_SERVER_UNREACHABLE"}
				sticky.during = func(ctx context.Context, r *caseRun) error {
					if err := r.waitHold(ctx, "POSTING_HELD_SERVER_BACKING_OFF"); err != nil {
						return err
					}
					return stickyUncharged(ctx, r, "POSTING_HELD_SERVER_UNREACHABLE")
				}
				claim = fmt.Sprintf("A sticky %s is redialled with backoff: the job shows SERVER_BACKING_OFF, then SERVER_UNREACHABLE, is never set aside or held, charges no article, and completes with no duplicate once cleared.", rf.claimCode)
			}
			out = append(out, Case{
				ID: "refusal-" + rf.id + "-sticky", Group: "refusals",
				Claim: claim,
				Spec:  sticky,
			})
			continue
		}
		sticky.asserts = []string{aStatus, aFailure, aHolds, aExact, aNoDup, aNoLoss, aNZB, aBound}
		if rf.stage == "command" {
			// The third article is held mid-send, so two are stored when
			// the refusal is armed; it is let go once the refusal is.
			sticky.prepare = func(ctx context.Context, r *caseRun) error {
				id, err := armFault(ctx, r.a, "FAULT ADD article action=stall delay=1h bytes=0 kth=3 count=1")
				r.faults["stall"] = id
				return err
			}
			sticky.asserts = append(sticky.asserts, aProgress)
		} else {
			sticky.arms = []arm{{"a", rf.command + " sticky"}}
		}
		sticky.during = func(ctx context.Context, r *caseRun) error {
			return stickyRefusal(ctx, r, rf)
		}
		out = append(out, Case{
			ID: "refusal-" + rf.id + "-sticky", Group: "refusals",
			Claim: fmt.Sprintf("A sticky %s holds the job as %s with progress kept and a failedTry naming the stage, the reply and, for a refused POST only, the article; it completes after the fault is cleared and the job resumed.", rf.claimCode, rf.heldCode),
			Spec:  sticky,
		})
	}
	notPermitted := spec{
		inputs: smallSet, arms: []arm{{"a", "POSTING posting=off"}},
		holds: []string{"POSTING_HELD_NOT_PERMITTED"},
		store: map[string]string{"a": "all"}, nzbCheck: true,
		during: func(ctx context.Context, r *caseRun) error {
			if err := r.waitJob(ctx, "HELD"); err != nil {
				return err
			}
			r.check(aFailure, judgeFailure(r.job, spec{errorCode: "POSTING_NOT_PERMITTED", failStage: "AT_POST", failReply: 440, refusal: true}))
			if _, err := r.a.mustControl(ctx, "POSTING posting=on"); err != nil {
				return err
			}
			return r.weaver.jobAction(ctx, opResumeUpload, r.jobID)
		},
	}
	notPermitted.asserts = []string{aStatus, aFailure, aHolds, aExact, aNoDup, aNoLoss, aNZB}
	out = append(out, Case{
		ID: "refusal-greeting-201", Group: "refusals",
		Claim: "A server that greets 201 and answers POST with 440 holds the job as POSTING_NOT_PERMITTED; it completes after posting is allowed and the job resumed.",
		Spec:  notPermitted,
	})
	return out
}

// stickyRefusal holds the job with a sticky refusal, checks what the held
// job says, then clears the fault and resumes it.
func stickyRefusal(ctx context.Context, r *caseRun, rf refusal) error {
	if rf.stage == "command" {
		if err := r.waitFor(ctx, "the third POST to reach server A", func() (bool, string, error) {
			m, _, err := r.a.postingMetrics(ctx)
			if err != nil {
				return false, "", err
			}
			return m.PostCommands >= 3, fmt.Sprintf("%d POSTs", m.PostCommands), nil
		}); err != nil {
			return err
		}
		if _, err := r.a.mustControl(ctx, rf.command+" sticky"); err != nil {
			return err
		}
		if _, err := r.a.mustControl(ctx, fmt.Sprintf("FAULT CLEAR %d", r.faults["stall"])); err != nil {
			return err
		}
	}
	if err := r.waitJob(ctx, "HELD"); err != nil {
		return err
	}
	before := r.job.PostedArticles
	r.check(aFailure, judgeFailure(r.job, spec{errorCode: rf.heldCode, failStage: rf.failStage, failReply: rf.reply, refusal: true}))
	if _, err := r.a.mustControl(ctx, "FAULT CLEAR ALL"); err != nil {
		return err
	}
	if err := r.weaver.jobAction(ctx, opResumeUpload, r.jobID); err != nil {
		return err
	}
	if rf.stage == "command" {
		if err := r.waitJob(ctx, "POSTED"); err != nil {
			return err
		}
		r.checkf(aProgress, before >= 2 && r.job.PostedArticles >= before, "held at %d posted (want at least 2), ended at %d", before, r.job.PostedArticles)
	}
	return nil
}

// stickyUncharged: a sticky fault that charges no article. The job shows
// the hold and posts nothing more, never failing, until the fault is
// cleared.
func stickyUncharged(ctx context.Context, r *caseRun, hold string) error {
	if err := r.waitHold(ctx, hold); err != nil {
		return err
	}
	failed := r.job.FailedTries
	r.checkf(aUncharged, r.job.Status != "FAILED" && r.job.Status != "HELD", "status %s while the fault is sticky (failedTries %d)", r.job.Status, failed)
	_, err := r.a.mustControl(ctx, "FAULT CLEAR ALL")
	return err
}

// ---- faults ----

type fault struct {
	id, claim, command string
	// sticky outcome: "fail" ends FAILED with reason and reply, "uncharged"
	// backs off until cleared, "posted" completes anyway.
	sticky string
	reason string
	stage  string
	reply  int
	hold   string
	// The once case's reposts, judged when checkOnce is set.
	onceReposts int
	checkOnce   bool
	onceExtra   int
	stickyExtra int
	// waitsOut: each send is lost only once Weaver's reply wait runs out, so
	// the sticky case posts one article.
	waitsOut bool
	// orCutOff: the server hangs up behind its reply while the article is
	// still coming, so a send went out whole and was refused, or was cut
	// off and is one more lost. Whichever budget a part spends first is its
	// failure; the reply is reported either way.
	orCutOff bool
}

// midArticle is where a send broken inside the article stood. The server
// breaks it while it reads; Weaver may have handed the system the whole
// article by then, and be waiting for the reply.
const midArticle = "SENDING|AWAITING_REPLY"

// backingOffOrUnreachable is a server backing off its redials, shown as
// either hold.
const backingOffOrUnreachable = "POSTING_HELD_SERVER_BACKING_OFF|POSTING_HELD_SERVER_UNREACHABLE"

// serverErrors is the reason of a job whose article spent its lost sends on a
// server that answered.
const serverErrors = "SERVER_ERRORS_EXHAUSTED"

func faultCases() []Case {
	faults := []fault{
		{id: "post-400", claim: "400 to POST", command: "FAULT ADD command reply=400 cmd=POST", sticky: "uncharged", hold: "POSTING_HELD_SERVER_BACKING_OFF"},
		{id: "post-480", claim: "480 to POST", command: "FAULT ADD command reply=480 cmd=POST", sticky: "uncharged", hold: "POSTING_HELD_SERVER_BACKING_OFF"},
		{id: "post-499", claim: "499 to POST", command: "FAULT ADD command reply=499 cmd=POST", sticky: "uncharged", hold: "POSTING_HELD_SERVER_BACKING_OFF"},
		{id: "post-501", claim: "501 to POST", command: "FAULT ADD command reply=501 cmd=POST", sticky: "fail", reason: "SERVER_ERRORS_EXHAUSTED", stage: "AT_POST", reply: 501},
		{id: "post-502", claim: "502 to POST", command: "FAULT ADD command reply=502 cmd=POST", sticky: "uncharged", hold: "POSTING_HELD_SERVER_BACKING_OFF"},
		{id: "post-503", claim: "503 to POST", command: "FAULT ADD command reply=503 cmd=POST", sticky: "uncharged", hold: "POSTING_HELD_SERVER_BACKING_OFF"},
		{id: "post-599", claim: "599 to POST", command: "FAULT ADD command reply=599 cmd=POST", sticky: "fail", reason: "SERVER_ERRORS_EXHAUSTED", stage: "AT_POST", reply: 599},
		{id: "reply-436", claim: "436 after the article", command: "FAULT ADD reply reply=436 store=no", sticky: "fail", reason: "SERVER_ERRORS_EXHAUSTED", stage: "AWAITING_REPLY", reply: 436},
		{id: "reply-400", claim: "400 after the article", command: "FAULT ADD reply reply=400 store=no", sticky: "fail", reason: "SERVER_ERRORS_EXHAUSTED", stage: "AWAITING_REPLY", reply: 400},
		{id: "reply-500", claim: "500 after the article", command: "FAULT ADD reply reply=500 store=no", sticky: "fail", reason: "SERVER_ERRORS_EXHAUSTED", stage: "AWAITING_REPLY", reply: 500},
		{id: "reply-503", claim: "503 after the article", command: "FAULT ADD reply reply=503 store=no", sticky: "fail", reason: "SERVER_ERRORS_EXHAUSTED", stage: "AWAITING_REPLY", reply: 503},
		{id: "reply-441", claim: "a plain 441", command: "FAULT ADD reply family=rejected store=no", sticky: "fail", reason: "REJECTED", stage: "AWAITING_REPLY", reply: 441, checkOnce: true},
		{id: "reply-441-stored", claim: "a 441 duplicate after storing", command: "FAULT ADD reply family=duplicate store=yes", sticky: "posted"},
		{id: "reply-441-toomany", claim: "a 441 too-many", command: "FAULT ADD reply family=toomany store=no", sticky: "fail", reason: "REJECTED", stage: "AWAITING_REPLY", reply: 441, checkOnce: true},
		{id: "reply-437", claim: "437 after the article", command: "FAULT ADD reply reply=437 store=no", sticky: "fail", reason: "REJECTED", stage: "AWAITING_REPLY", reply: 437, checkOnce: true},
		{id: "drop-post", claim: "a drop at POST", command: "FAULT ADD command action=drop cmd=POST", sticky: "uncharged", hold: "POSTING_HELD_SERVER_BACKING_OFF"},
		{id: "drop-mid-article", claim: "a drop mid-article", command: "FAULT ADD article action=drop bytes=4096", sticky: "fail", reason: "LOST_SENDS_EXHAUSTED", stage: midArticle},
		{id: "drop-before-reply", claim: "a drop before the reply, article not stored", command: "FAULT ADD reply action=drop store=no", sticky: "fail", reason: "LOST_SENDS_EXHAUSTED", stage: "AWAITING_REPLY"},
		{id: "drop-before-reply-stored", claim: "a drop before the reply, article stored", command: "FAULT ADD reply action=drop store=yes", sticky: "posted"},
		// A dropped greeting sends nothing and leaves the connection open, so
		// a control channel still gets in: to Weaver, a server that stalls.
		{id: "stall-greeting", claim: "a stall at the greeting", command: "FAULT ADD greeting action=drop", sticky: "uncharged", hold: "POSTING_HELD_SERVER_BACKING_OFF"},
		// Each stalled POST costs the whole reply wait, which the gate's time
		// scale leaves unscaled, while the unreachable bound is scaled: by
		// the third fault the server is past it. The backoff then shows as
		// unreachable, and before it for a few milliseconds only.
		{id: "stall-post", claim: "a stall at POST", command: "FAULT ADD command action=stall delay=10m cmd=POST", sticky: "uncharged", hold: backingOffOrUnreachable},
		{id: "stall-mid-article", claim: "a stall mid-article", command: "FAULT ADD article action=stall delay=10m bytes=4096", sticky: "fail", reason: "LOST_SENDS_EXHAUSTED", stage: midArticle, waitsOut: true},
		{id: "stall-before-reply", claim: "a stall before the reply", command: "FAULT ADD reply action=stall delay=10m store=no", sticky: "fail", reason: "LOST_SENDS_EXHAUSTED", stage: "AWAITING_REPLY", waitsOut: true},
		{id: "interject-441", claim: "an unsolicited 441 mid-article", command: "FAULT ADD article action=interject reply=441 then=close bytes=4096", sticky: "fail", reason: "REJECTED", stage: midArticle, reply: 441, orCutOff: true, checkOnce: true},
		{id: "reply-malformed", claim: "a malformed reply", command: "FAULT ADD reply action=malformed store=no", sticky: "fail", reason: "SERVER_ERRORS_EXHAUSTED", stage: "AWAITING_REPLY"},
		{id: "reply-overlong", claim: "an overlong reply", command: "FAULT ADD reply action=overlong store=no", sticky: "fail", reason: "SERVER_ERRORS_EXHAUSTED", stage: "AWAITING_REPLY"},
		{id: "reply-garbage", claim: "a garbage reply", command: "FAULT ADD reply action=garbage store=no", sticky: "fail", reason: "SERVER_ERRORS_EXHAUSTED", stage: "AWAITING_REPLY"},
		{id: "reply-240-unstored", claim: "a 240 with nothing stored", command: "FAULT ADD reply reply=240 store=no", sticky: "fail", reason: "CHECK_NEVER_FOUND", stage: "CHECK", onceReposts: 1, checkOnce: true},
	}
	var out []Case
	for _, f := range faults {
		f := f
		once := spec{
			inputs: smallSet, arms: []arm{{"a", f.command + " count=1"}},
			store: map[string]string{"a": "all"}, nzbCheck: true, bound: true,
			extra: f.onceExtra, reposts: f.onceReposts, checkReposts: f.checkOnce,
		}
		out = append(out, Case{
			ID: "fault-" + f.id + "-once", Group: "faults",
			Claim: fmt.Sprintf("After one fault, %s, the job completes with an exact store, no duplicate and its POSTs and bytes within the bound.", f.claim),
			Spec:  once,
		})
		sticky := spec{inputs: smallSet, arms: []arm{{"a", f.command + " sticky"}}, bound: true}
		switch f.sticky {
		case "fail":
			sticky.final = []string{"FAILED"}
			sticky.errorCode, sticky.errorReason = "POSTING_POST_FAILED", f.reason
			sticky.failStage, sticky.failReply, sticky.orCutOff = f.stage, f.reply, f.orCutOff
			sticky.asserts = []string{aStatus, aFailure, aNoDup, aBound}
			sticky.exhausts = f.reason == "SERVER_ERRORS_EXHAUSTED" || f.reason == "LOST_SENDS_EXHAUSTED"
			if f.waitsOut {
				sticky.inputs = oneArticleSet
			}
			reason := f.reason
			if f.orCutOff {
				reason += " (or " + serverErrors + ", when the connection goes before the article is out)"
			}
			out = append(out, Case{
				ID: "fault-" + f.id + "-sticky", Group: "faults",
				Claim: fmt.Sprintf("A sticky fault, %s, fails the job with POSTING_POST_FAILED, errorReason %s and the last reply in failedTry, within the POST bound and with no duplicate.", f.claim, reason),
				Spec:  sticky,
			})
		case "uncharged":
			sticky.holds, sticky.uncharged = []string{f.hold}, true
			sticky.store, sticky.nzbCheck = map[string]string{"a": "all"}, true
			sticky.during = func(ctx context.Context, r *caseRun) error { return stickyUncharged(ctx, r, f.hold) }
			out = append(out, Case{
				ID: "fault-" + f.id + "-sticky", Group: "faults",
				Claim: fmt.Sprintf("A sticky fault, %s, charges no article: the job shows %s and does not fail; once cleared it completes with an exact store and no duplicate.", f.claim, strings.ReplaceAll(f.hold, "|", " or ")),
				Spec:  sticky,
			})
		case "posted":
			sticky.store, sticky.nzbCheck = map[string]string{"a": "all"}, true
			sticky.reposts, sticky.checkReposts = 0, true
			out = append(out, Case{
				ID: "fault-" + f.id + "-sticky", Group: "faults",
				Claim: fmt.Sprintf("A sticky fault, %s, still stores every article: each is found by its check, nothing is reposted, and the job completes.", f.claim),
				Spec:  sticky,
			})
		}
	}
	strictRefusal := func(id, claim, posting string, settings map[string]any) Case {
		s := spec{
			inputs: smallSet, settings: settings, arms: []arm{{"a", "POSTING " + posting}},
			final: []string{"FAILED"}, errorCode: "POSTING_POST_FAILED", errorReason: "REJECTED",
			failReply: 441, bound: true,
			asserts: []string{aStatus, aFailure, aNoDup, aBound},
		}
		return Case{ID: id, Group: "faults", Claim: claim, Spec: s}
	}
	out = append(out,
		strictRefusal("fault-over-size-limit", "An article over the server's size limit is refused with 441 under every Message-ID and the job fails with REJECTED.", "max_bytes=65536", nil),
		strictRefusal("fault-group-not-carried", "A group the server does not carry is refused with 441 and the job fails with REJECTED.", "groups=alt.binaries.other", nil),
		strictRefusal("fault-too-many-groups", "More groups than the server allows is refused with 441 and the job fails with REJECTED.", "max_groups=1", map[string]any{"groups": []string{"alt.binaries.test", "alt.binaries.misc"}}),
	)
	pacing := spec{
		inputs: smallSet, arms: []arm{{"a", "FAULT ADD greeting reply=400 sticky"}},
		holds:  []string{"POSTING_HELD_SERVER_BACKING_OFF", "POSTING_HELD_SERVER_UNREACHABLE"},
		pacing: true, store: map[string]string{"a": "all"}, nzbCheck: true,
		during: pacingRun,
	}
	out = append(out, Case{
		ID: "fault-pacing", Group: "faults",
		Claim: "Refused greetings are redialled from 1 s doubling to 60 s (on the gate's time scale): the job shows SERVER_BACKING_OFF, then SERVER_UNREACHABLE, dials a bounded number of times, and completes once the server answers.",
		Spec:  pacing,
	})
	return out
}

// pacingRun waits for both holds, bounds the dials made meanwhile, then
// clears the fault.
func pacingRun(ctx context.Context, r *caseRun) error {
	began := time.Now()
	if err := r.waitHold(ctx, "POSTING_HELD_SERVER_BACKING_OFF"); err != nil {
		return err
	}
	if err := r.waitHold(ctx, "POSTING_HELD_SERVER_UNREACHABLE"); err != nil {
		return err
	}
	conns, err := r.a.connectionMetrics(ctx)
	if err != nil {
		return err
	}
	// Five minutes of redials from 1 s doubling to 60 s is at most 11 dials
	// a connection (1+2+4+8+16+32+60+60+60+60 s), with a few to spare for
	// the dials of each start; a dial per second would be ~300. The time
	// scale divides all three times, so the count is the same under it. The
	// server counts every connection, its container's own health check
	// among them: one each healthInterval.
	const healthInterval = 5 * time.Second
	lanes := int64(4)
	bound := lanes*16 + int64(time.Since(began)/healthInterval) + 2
	r.checkf(aPacing, conns.Attempted <= bound, "%d connections attempted before SERVER_UNREACHABLE, bound %d", conns.Attempted, bound)
	_, err = r.a.mustControl(ctx, "FAULT CLEAR ALL")
	return err
}

// ---- checks ----

// serverChecksPerTry is how many of the server's checks one of Weaver's
// checks spends: STAT, then HEAD when STAT finds nothing. A checks= hold
// counts the server's.
const serverChecksPerTry = 2

func checkCases() []Case {
	const tries = 2
	checks := map[string]any{"check": true, "checkDelayMs": 1000, "recheckDelayMs": 2000, "checkTries": tries, "missingReposts": 1}
	hide := func(weaverTries int) string {
		return fmt.Sprintf("FAULT ADD propagation action=hide checks=%d count=1", weaverTries*serverChecksPerTry)
	}
	one := func() inputSet {
		return inputSet{Picked: "pg-check", Files: []inputFile{payload("check.bin", 300_000)}}
	}
	c := func(id, claim string, s spec) Case {
		s.inputs = one
		if s.settings == nil {
			s.settings = checks
		}
		return Case{ID: id, Group: "checks", Claim: claim, Spec: s}
	}
	out := []Case{
		c("check-hide-short", "An article hidden for fewer checks than the job's tries is found on a recheck: no repost.",
			spec{arms: []arm{{"a", hide(tries - 1)}}, store: map[string]string{"a": "all"}, nzbCheck: true, reposts: 0, checkReposts: true, taker: true}),
		c("check-hide-long", "An article hidden past the job's tries is reposted once under a new Message-ID: exactly one extra stored copy, and the NZB lists an id the server holds.",
			spec{arms: []arm{{"a", hide(tries)}}, store: map[string]string{"a": "posted"}, extra: 1, nzbCheck: true, reposts: 1, checkReposts: true, taker: true}),
		c("check-never-found", "An article never found fails the job with CHECK_NEVER_FOUND and an NZB marked incomplete.",
			spec{arms: []arm{{"a", "FAULT ADD propagation action=hide never"}}, during: hideReposts, final: []string{"FAILED"},
				errorCode: "POSTING_POST_FAILED", errorReason: "CHECK_NEVER_FOUND", failStage: "CHECK", nzbCheck: true,
				asserts: []string{aStatus, aFailure, aNoDup, aNZB}}),
	}
	for _, code := range []int{412, 480, 500, 503} {
		code := code
		out = append(out, c(fmt.Sprintf("check-stat-%d-sticky", code),
			fmt.Sprintf("STAT answered %d is retried, never fails the job, and once cleared the job completes with no repost.", code),
			spec{
				arms:  []arm{{"a", fmt.Sprintf("FAULT ADD check reply=%d cmd=STAT sticky", code)}},
				store: map[string]string{"a": "all"}, nzbCheck: true, reposts: 0, checkReposts: true, taker: true,
				during: func(ctx context.Context, r *caseRun) error { return clearAfterCheckReply(ctx, r, code) },
			}))
	}
	out = append(out,
		c("check-stat-other-id", "A 223 to STAT naming another Message-ID does not count as found; the job completes with no lost article.",
			spec{arms: []arm{{"a", "FAULT ADD check action=statid statid=other cmd=STAT count=1"}}, store: map[string]string{"a": "posted"}, nzbCheck: true, taker: true}),
		c("check-stat-no-id", "A 223 to STAT naming no Message-ID does not count as found; the job completes with no lost article.",
			spec{arms: []arm{{"a", "FAULT ADD check action=statid statid=none cmd=STAT count=1"}}, store: map[string]string{"a": "posted"}, nzbCheck: true, taker: true}),
	)
	return out
}

// hideReposts keeps the article the first post hid missing under every new
// Message-ID: once each article has been posted, every later post, which
// can only be a repost, is hidden too. The other articles are found, so the
// failed job keeps an NZB of them.
func hideReposts(ctx context.Context, r *caseRun) error {
	articles := int(r.plan.ArticleCount)
	posted := func() (int, error) {
		events, _, err := r.a.events(ctx)
		if err != nil {
			return 0, err
		}
		return len(postedIDs(events)), nil
	}
	if err := r.waitFor(ctx, fmt.Sprintf("%d articles posted", articles), func() (bool, string, error) {
		n, err := posted()
		return n >= articles, fmt.Sprintf("%d posted", n), err
	}); err != nil {
		return err
	}
	if _, err := r.a.mustControl(ctx, "FAULT ADD propagation action=hide never sticky"); err != nil {
		return err
	}
	n, err := posted()
	if err != nil {
		return err
	}
	if n != articles {
		return fmt.Errorf("a repost went out before reposts were hidden: %d ids posted for %d articles", n, articles)
	}
	return nil
}

// postedIDs are the Message-IDs a POST was answered for.
func postedIDs(events []postingEvent) map[string]bool {
	ids := map[string]bool{}
	for _, e := range events {
		if e.Cmd == "POST" && e.Stage == "reply" && e.ID != "" {
			ids[e.ID] = true
		}
	}
	return ids
}

// clearAfterCheckReply waits until a STAT was answered with code, then
// clears the fault.
func clearAfterCheckReply(ctx context.Context, r *caseRun, code int) error {
	if err := r.waitFor(ctx, fmt.Sprintf("a STAT answered %d", code), func() (bool, string, error) {
		events, _, err := r.a.events(ctx)
		if err != nil {
			return false, "", err
		}
		for _, e := range events {
			if e.Cmd == "STAT" && e.replyCode() == code {
				return true, "", nil
			}
		}
		return false, fmt.Sprintf("%d events", len(events)), nil
	}); err != nil {
		return err
	}
	_, err := r.a.mustControl(ctx, "FAULT CLEAR ALL")
	return err
}

// ---- two servers ----

func peerArms(delay string) []arm {
	return []arm{
		{"a", "POSTING ihave=on,peers=127.0.0.1:1190,peer_delay=" + delay},
		{"b", "POSTING ihave=on,peers=127.0.0.1:119,peer_delay=" + delay},
	}
}

func twoServerCases() []Case {
	both := []int{1, 2}
	c := func(id, claim string, s spec) Case {
		if s.inputs == nil {
			s.inputs = laneSet
		}
		return Case{ID: id, Group: "two-servers", Claim: claim, Spec: s}
	}
	peeredLate := spec{
		jobServers: both, arms: peerArms("10s"), settings: map[string]any{"checkDelayMs": 1000},
		bothHold: true, nzbCheck: true, taker: true, reposts: 0, checkReposts: true,
	}
	peeredLate.custom = peeredCase
	peeredNow := spec{
		jobServers: both, arms: peerArms("0s"),
		bothHold: true, nzbCheck: true, taker: true, reposts: 0, checkReposts: true,
	}
	peeredNow.custom = peeredCase
	peeredNow.asserts = []string{aStatus, aNoDup, aNZB, aTaker, aReposts, aBothHold}
	peeredLate.asserts = peeredNow.asserts
	return []Case{
		c("two-not-peered", "Two servers that do not peer: each article is stored on exactly one of them, checks go to the server that took it, and nothing is reposted.",
			spec{jobServers: both, once: true, store: map[string]string{"a": "posted", "b": "posted"}, nzbCheck: true, taker: true, reposts: 0, checkReposts: true}),
		c("two-peered-now", "Two servers that peer at once: each holds every article exactly once, checks go only to the server that took it, and nothing is reposted.", peeredNow),
		c("two-peered-late", "Two servers that peer later than the check delay: checks go to the taker and find it, nothing is reposted, and each server ends holding every article once.", peeredLate),
		c("two-limited-to-b", "A job limited to server B never talks to server A.",
			spec{jobServers: []int{2}, store: map[string]string{"a": "none", "b": "all"}, nzbCheck: true, silentA: true}),
		c("two-a-refuses", "With A refusing posting and B working, the job completes and every article is on B.",
			spec{jobServers: both, arms: []arm{{"a", "FAULT ADD command reply=440 cmd=POST sticky"}}, store: map[string]string{"a": "none", "b": "all"}, nzbCheck: true, taker: true}),
		c("two-a-down", "With A dropping every connection and B working, the job completes and every article is on B.",
			spec{jobServers: both, arms: []arm{{"a", "FAULT ADD greeting action=drop sticky"}}, store: map[string]string{"a": "none", "b": "all"}, nzbCheck: true, taker: true}),
	}
}

// peeredCase runs the case's own spec, as the case table completed it,
// through peeredRun.
func peeredCase(ctx context.Context, r *caseRun) error {
	s := r.c.Spec
	s.custom = nil
	return peeredRun(ctx, r, s)
}

// peeredRun posts, then waits until each server holds every NZB article
// (the peer offers land after the job settles when they are late).
func peeredRun(ctx context.Context, r *caseRun, s spec) error {
	s.asserts = nil
	if err := standardRunNoJudge(ctx, r, s); err != nil {
		return err
	}
	nzb, err := r.weaver.nzb(ctx, r.jobID)
	if err != nil {
		r.check(aStatus, err)
		return nil
	}
	doc, err := parseNZB(nzb)
	if err != nil {
		r.check(aStatus, err)
		return nil
	}
	ids := doc.ids()
	if err := r.waitFor(ctx, "both servers to hold every article", func() (bool, string, error) {
		held := 0
		for _, server := range []nntpServer{r.a, r.b} {
			events, _, err := server.events(ctx)
			if err != nil {
				return false, "", err
			}
			stored := map[string]bool{}
			for _, e := range events {
				if e.Stored {
					stored[e.ID] = true
				}
			}
			for _, id := range ids {
				if stored[id] {
					held++
				}
			}
		}
		return held == 2*len(ids), fmt.Sprintf("%d of %d", held, 2*len(ids)), nil
	}); err != nil {
		r.check(aBothHold, err)
		return nil
	}
	p, err := r.collect(ctx)
	if err != nil {
		return err
	}
	judged := s
	judged.bothHold = false
	r.judgePosted(ctx, judged, p)
	var problems []string
	for _, server := range []string{"a", "b"} {
		for _, id := range ids {
			if n := p.log.Stored[server][id]; n != 1 {
				problems = append(problems, fmt.Sprintf("nntp-%s stored %s %d times", server, id, n))
			}
		}
	}
	r.checkf(aBothHold, len(problems) == 0, "%s", strings.Join(firstN(problems, 5), "; "))
	return nil
}

// standardRunNoJudge places the inputs, arms, makes the job and waits for
// it to settle as wanted.
func standardRunNoJudge(ctx context.Context, r *caseRun, s spec) error {
	input, err := r.placeInputs(ctx, s.inputs())
	if err != nil {
		return err
	}
	input["overrides"] = s.overrides()
	input["servers"] = s.servers()
	for _, a := range s.arms {
		if _, err := r.server(a.Server).mustControl(ctx, a.Command); err != nil {
			return err
		}
	}
	if r.jobID, err = r.weaver.createJob(ctx, input); err != nil {
		return err
	}
	final := s.final
	if len(final) == 0 {
		final = []string{"POSTED"}
	}
	return r.waitJob(ctx, final...)
}

// ---- lifecycle ----

func lifecycleCases() []Case {
	c := func(id, claim string, s spec) Case { return Case{ID: id, Group: "lifecycle", Claim: claim, Spec: s} }
	pause := spec{
		inputs: largeSet, settings: map[string]any{"laneCount": 1},
		store: map[string]string{"a": "all"}, nzbCheck: true, progress: true,
		prepare: armMidPost,
		during: func(ctx context.Context, r *caseRun) error {
			if err := r.waitMidPost(ctx); err != nil {
				return err
			}
			if err := r.weaver.jobAction(ctx, opPauseUpload, r.jobID); err != nil {
				return err
			}
			if err := r.releaseMidPost(ctx); err != nil {
				return err
			}
			if err := r.waitJob(ctx, "PAUSED"); err != nil {
				return err
			}
			// The pause comes before any check, so nothing is delivered
			// yet: the progress kept is the articles the server accepted.
			before := r.job.AcceptedArticles
			if err := r.weaver.jobAction(ctx, opResumeUpload, r.jobID); err != nil {
				return err
			}
			if err := r.waitJob(ctx, "POSTED"); err != nil {
				return err
			}
			r.checkf(aProgress, r.job.AcceptedArticles >= before && before >= 2, "paused with %d accepted, ended with %d", before, r.job.AcceptedArticles)
			return nil
		},
	}
	restart := spec{
		inputs: largeSet, jobServers: []int{1, 2},
		settings: map[string]any{"checkDelayMs": 20000},
		once:     true, store: map[string]string{"a": "posted", "b": "posted"}, nzbCheck: true, taker: true,
		during: restartMidPost,
	}
	held := spec{
		inputs: smallSet, arms: []arm{{"a", "FAULT ADD auth reply=481 sticky"}},
		holds: []string{"POSTING_HELD_SERVER_REFUSED"},
		store: map[string]string{"a": "all"}, nzbCheck: true,
		during: func(ctx context.Context, r *caseRun) error {
			if err := r.waitJob(ctx, "HELD"); err != nil {
				return err
			}
			r.check(aFailure, judgeFailure(r.job, spec{errorCode: "POSTING_SERVER_REFUSED", failStage: "LOGIN", failReply: 481, refusal: true}))
			if _, err := r.a.mustControl(ctx, "FAULT CLEAR ALL"); err != nil {
				return err
			}
			return r.weaver.jobAction(ctx, opResumeUpload, r.jobID)
		},
	}
	held.asserts = []string{aStatus, aFailure, aHolds, aExact, aNoDup, aNoLoss, aNZB}
	return []Case{
		c("life-pause-resume", "A job paused mid-post keeps its progress and, resumed, completes with an exact store and no duplicate.", pause),
		{ID: "life-cancel", Group: "lifecycle", Claim: "A job cancelled mid-post ends CANCELLED with no NZB and stores nothing twice.",
			Asserts: []string{aStatus, aNoNZB, aOnce}, Spec: spec{custom: cancelRun}},
		c("life-restart", "Weaver restarted mid-post with checks owing on both servers resumes and completes: each article stored once, checks to the taker.", restart),
		c("life-held-resumed", "A job held by refused logins completes after the fix and a resume.", held),
		{ID: "life-queued", Group: "lifecycle", Claim: "A job made while another posts waits QUEUED and posts only after the first has posted its last article.",
			Asserts: []string{aStatus, aQueued, aNoDup}, Spec: spec{custom: queuedRun}},
		{ID: "life-posting-off", Group: "lifecycle", Claim: "With posting switched off the API refuses a plan and a job with POSTING_DISABLED and nothing reaches a server.",
			Asserts: []string{aRefused, aNothing}, Spec: spec{custom: postingOffRun}},
	}
}

// armMidPost holds the third POST on the job's connection to server A
// unanswered, so a one-lane job is mid-post, two articles posted, for as
// long as the case needs.
func armMidPost(ctx context.Context, r *caseRun) error {
	id, err := armFault(ctx, r.a, "FAULT ADD command action=stall delay=1h cmd=POST kth=3 count=1")
	r.faults["mid-post"] = id
	return err
}

// waitMidPost waits until server A holds the third POST.
func (r *caseRun) waitMidPost(ctx context.Context) error {
	id := r.faults["mid-post"]
	return r.waitFor(ctx, "server A to hold the third POST", func() (bool, string, error) {
		events, _, err := r.a.events(ctx)
		if err != nil {
			return false, "", err
		}
		for _, e := range events {
			if e.Fault == id && e.Stage == "command-stall" {
				return true, "", nil
			}
		}
		return false, fmt.Sprintf("%d events", len(events)), nil
	})
}

// releaseMidPost lets the held POST go.
func (r *caseRun) releaseMidPost(ctx context.Context) error {
	_, err := r.a.mustControl(ctx, fmt.Sprintf("FAULT CLEAR %d", r.faults["mid-post"]))
	return err
}

func restartMidPost(ctx context.Context, r *caseRun) error {
	if err := r.waitProgress(ctx, 4); err != nil {
		return err
	}
	if _, err := r.cfg.Hooks.Compose(ctx, "restart", "weaver"); err != nil {
		return err
	}
	return r.waitWeaver(ctx)
}

func cancelRun(ctx context.Context, r *caseRun) error {
	s := spec{inputs: largeSet, settings: map[string]any{"laneCount": 1}}
	input, err := r.placeInputs(ctx, s.inputs())
	if err != nil {
		return err
	}
	input["overrides"], input["servers"] = s.overrides(), s.servers()
	if err := armMidPost(ctx, r); err != nil {
		return err
	}
	if r.jobID, err = r.weaver.createJob(ctx, input); err != nil {
		return err
	}
	if err := r.waitMidPost(ctx); err != nil {
		return err
	}
	if err := r.weaver.jobAction(ctx, opCancelUpload, r.jobID); err != nil {
		return err
	}
	if err := r.releaseMidPost(ctx); err != nil {
		return err
	}
	if err := r.waitJob(ctx, "CANCELLED"); err != nil {
		r.check(aStatus, err)
		return nil
	}
	r.check(aStatus, nil)
	p, err := r.collect(ctx)
	if err != nil {
		return err
	}
	r.checkf(aNoNZB, p.job.NzbLength == nil, "a cancelled job has an NZB of %d bytes", deref(p.job.NzbLength))
	var twice []string
	for _, server := range sortedKeys(p.log.Stored) {
		for id, n := range p.log.Stored[server] {
			if n > 1 {
				twice = append(twice, id)
			}
		}
	}
	r.checkf(aOnce, len(twice) == 0, "stored twice: %v", firstN(twice, 5))
	return nil
}

func queuedRun(ctx context.Context, r *caseRun) error {
	first := spec{inputs: largeSet, settings: map[string]any{"laneCount": 1}}
	input, err := r.placeInputs(ctx, first.inputs())
	if err != nil {
		return err
	}
	input["overrides"], input["servers"] = first.overrides(), first.servers()
	// The first job is held mid-post while the second is made and read, so
	// the read does not race the first job's end.
	if err := armMidPost(ctx, r); err != nil {
		return err
	}
	firstID, err := r.weaver.createJob(ctx, input)
	if err != nil {
		return err
	}
	r.jobID = firstID
	if err := r.waitMidPost(ctx); err != nil {
		return err
	}
	second := map[string]any{"name": "pgjob-" + r.c.ID + "-second", "baseDir": input["baseDir"], "inputs": input["inputs"], "overrides": first.overrides(), "servers": first.servers()}
	secondID, err := r.weaver.createJob(ctx, second)
	if err != nil {
		return err
	}
	job, _, err := r.weaver.uploadJob(ctx, secondID)
	if err != nil {
		return err
	}
	queuedSeen := job.Status == "QUEUED"
	if err := r.releaseMidPost(ctx); err != nil {
		return err
	}
	if err := r.waitJob(ctx, "POSTED"); err != nil {
		r.check(aStatus, err)
		return nil
	}
	r.jobID = secondID
	if err := r.waitJob(ctx, "POSTED"); err != nil {
		r.check(aStatus, err)
		return nil
	}
	r.check(aStatus, nil)
	firstNZB, err := r.weaver.nzb(ctx, firstID)
	if err != nil {
		return err
	}
	secondNZB, err := r.weaver.nzb(ctx, secondID)
	if err != nil {
		return err
	}
	p, err := r.collect(ctx)
	if err != nil {
		return err
	}
	firstDoc, err1 := parseNZB(firstNZB)
	secondDoc, err2 := parseNZB(secondNZB)
	if err1 != nil || err2 != nil {
		r.check(aQueued, fmt.Errorf("NZBs: %v %v", err1, err2))
		return nil
	}
	firstIDs, secondIDs := map[string]bool{}, map[string]bool{}
	for _, id := range firstDoc.ids() {
		firstIDs[id] = true
	}
	for _, id := range secondDoc.ids() {
		secondIDs[id] = true
	}
	var lastFirst, firstSecond uint64
	firstSecond = ^uint64(0)
	for _, e := range p.log.Events["a"] {
		if e.Cmd != "POST" {
			continue
		}
		if firstIDs[e.ID] && e.Seq > lastFirst {
			lastFirst = e.Seq
		}
		if secondIDs[e.ID] && e.Seq < firstSecond {
			firstSecond = e.Seq
		}
	}
	r.checkf(aQueued, queuedSeen && firstSecond > lastFirst,
		"second job QUEUED while the first posted: %t; its first POST seq %d, the first job's last POST seq %d", queuedSeen, firstSecond, lastFirst)
	all := append(firstDoc.ids(), secondDoc.ids()...)
	r.check(aNoDup, judgeNoDuplicate(p.log, storeClaim{NZB: all}))
	return nil
}

func postingOffRun(ctx context.Context, r *caseRun) error {
	if err := r.weaver.setPosting(ctx, false); err != nil {
		return err
	}
	input, err := r.placeInputs(ctx, smallSet())
	if err != nil {
		return err
	}
	input["overrides"], input["servers"] = baseSettings(), []int{1}
	_, _, planErr := r.weaver.plan(ctx, input)
	_, createErr := r.weaver.createJob(ctx, input)
	r.checkf(aRefused, errorCode(planErr) == "POSTING_DISABLED" && errorCode(createErr) == "POSTING_DISABLED",
		"plan answered %q (%v), create answered %q (%v)", errorCode(planErr), planErr, errorCode(createErr), createErr)
	var posts []string
	for _, s := range []nntpServer{r.a, r.b} {
		m, _, err := s.postingMetrics(ctx)
		if err != nil {
			return err
		}
		if m.PostCommands > 0 || m.Stored > 0 {
			posts = append(posts, fmt.Sprintf("nntp-%s: %d POSTs, %d stored", s.Name, m.PostCommands, m.Stored))
		}
	}
	r.checkf(aNothing, len(posts) == 0, "%s", strings.Join(posts, "; "))
	return r.weaver.setPosting(ctx, true)
}

// ---- route ----

func routeCases() []Case {
	c := func(id, claim string, s spec) Case { return Case{ID: id, Group: "route", Claim: claim, Spec: s} }
	up := spec{inputs: smallSet, routeA: true, store: map[string]string{"a": "all"}, nzbCheck: true}
	up.asserts = []string{aStatus, aExact, aNoDup, aNoLoss, aNZB, aFailClosed}
	up.custom = func(ctx context.Context, r *caseRun) error { return routeRun(ctx, r, up, false) }
	down := up
	down.holds = []string{"POSTING_HELD_ROUTE_DOWN"}
	down.asserts = []string{aStatus, aHolds, aExact, aNoDup, aNoLoss, aNZB, aFailClosed}
	down.custom = func(ctx context.Context, r *caseRun) error { return routeRun(ctx, r, down, true) }
	return []Case{
		c("route-up", "Posting through the server's posting route reaches the server only through the proxy and completes.", up),
		c("route-down", "With the posting route down the job shows POSTING_HELD_ROUTE_DOWN and no connection reaches the server from Weaver's own address; once the route is back it completes with no duplicate.", down),
	}
}

func routeRun(ctx context.Context, r *caseRun, s spec, cut bool) error {
	weaverIP, err := r.cfg.Hooks.ServiceIP(ctx, "weaver")
	if err != nil {
		return err
	}
	capture, err := newCapture(ctx, r)
	if err != nil {
		return err
	}
	filter := "tcp dst port 119 and src host " + weaverIP + " and tcp[tcpflags] & tcp-syn != 0"
	ifaces, err := capture.start(ctx, "pgate-direct", filter)
	if err != nil {
		return err
	}
	proxy, err := newProxyControl(ctx, r)
	if err != nil {
		return err
	}
	if cut {
		if err := proxy.route(ctx, false); err != nil {
			return err
		}
		s.during = func(ctx context.Context, r *caseRun) error {
			if err := r.waitHold(ctx, "POSTING_HELD_ROUTE_DOWN"); err != nil {
				return err
			}
			return proxy.route(ctx, true)
		}
	}
	s.custom = nil
	runErr := standardRun(ctx, r, s)
	if _, err := capture.stop(ctx); err != nil {
		return err
	}
	direct, err := capture.count(ctx, "pgate-direct", ifaces)
	if err != nil {
		return err
	}
	r.checkf(aFailClosed, direct == 0, "%d connections reached server A from Weaver's own address %s", direct, weaverIP)
	if events, err := proxy.events(ctx); err == nil {
		r.evidenceFile("proxy-events.json", events)
	}
	return runErr
}

// ---- with downloads ----

func withDownloadCases() []Case {
	return []Case{{
		ID: "mixed-post-and-download", Group: "with-downloads",
		Claim:   "A download and a post on one server with a two-connection cap both complete, the server never sees more than two sessions, and the download waits for the post.",
		Asserts: []string{aStatus, aDLDone, aConnCap, aDLWaits, aNoDup},
		Spec:    spec{conns: 2, custom: mixedRun},
	}}
}

func mixedRun(ctx context.Context, r *caseRun) error {
	s := spec{inputs: smallSet, conns: 2, settings: map[string]any{"laneCount": 2}}
	input, err := r.placeInputs(ctx, s.inputs())
	if err != nil {
		return err
	}
	input["overrides"], input["servers"] = s.overrides(), s.servers()
	firstID, err := r.weaver.createJob(ctx, input)
	if err != nil {
		return err
	}
	r.jobID = firstID
	if err := r.waitJob(ctx, "POSTED"); err != nil {
		r.check(aStatus, err)
		return nil
	}
	firstNZB, err := r.weaver.nzb(ctx, firstID)
	if err != nil {
		return err
	}
	large := map[string]any{"name": "pgjob-" + r.c.ID + "-large", "baseDir": input["baseDir"], "inputs": input["inputs"], "overrides": s.overrides(), "servers": s.servers()}
	largeInputs := largeSet()
	largeInputs.Picked = "pg-large"
	tarball, err := largeInputs.tarball(strings.TrimPrefix(r.base, "/data/complete/pgate-in/"), r.cfg.Seed+"/"+r.c.ID+"/large")
	if err != nil {
		return err
	}
	if _, err := r.cfg.Hooks.Exec(ctx, "weaver", tarball, "sh", "-c", `tar -x -f - -C /data/complete/pgate-in`); err != nil {
		return err
	}
	large["inputs"] = []string{"pg-large"}
	secondID, err := r.weaver.createJob(ctx, large)
	if err != nil {
		return err
	}
	r.jobID = secondID
	if err := r.waitProgress(ctx, 1); err != nil {
		return err
	}
	downloadErr := make(chan error, 1)
	var d delivery
	go func() {
		var err error
		d, err = r.download(ctx, dlWeaver, "pg-"+r.c.ID+"-download", firstNZB)
		downloadErr <- err
	}()
	if err := r.waitJob(ctx, "POSTED"); err != nil {
		r.check(aStatus, err)
		<-downloadErr
		return nil
	}
	r.check(aStatus, nil)
	if err := <-downloadErr; err != nil {
		r.check(aDLDone, err)
	} else {
		r.checkf(aDLDone, settledWhole(d), "download settled %q", d.Settled)
	}
	r.evidenceJSON("delivery-weaver.json", d)
	conns, err := r.a.connectionMetrics(ctx)
	if err != nil {
		return err
	}
	r.evidenceJSON("connections-a-peak.json", conns)
	r.checkf(aConnCap, conns.PeakActive <= 2, "server A saw %d sessions at once, cap 2", conns.PeakActive)
	secondNZB, err := r.weaver.nzb(ctx, secondID)
	if err != nil {
		return err
	}
	p, err := r.collect(ctx)
	if err != nil {
		return err
	}
	firstDoc, err1 := parseNZB(firstNZB)
	secondDoc, err2 := parseNZB(secondNZB)
	if err1 != nil || err2 != nil {
		r.check(aDLWaits, fmt.Errorf("NZBs: %v %v", err1, err2))
		return nil
	}
	downloaded := map[string]bool{}
	for _, id := range firstDoc.ids() {
		downloaded[id] = true
	}
	postedIDs := map[string]bool{}
	for _, id := range secondDoc.ids() {
		postedIDs[id] = true
	}
	var firstPost, lastPost uint64
	firstPost = ^uint64(0)
	for _, e := range p.log.Events["a"] {
		if e.Cmd == "POST" && postedIDs[e.ID] {
			if e.Seq < firstPost {
				firstPost = e.Seq
			}
			if e.Seq > lastPost {
				lastPost = e.Seq
			}
		}
	}
	var during []uint64
	for _, e := range p.log.Events["a"] {
		if e.Cmd == "BODY" && downloaded[e.ID] && e.Seq > firstPost && e.Seq < lastPost {
			during = append(during, e.Seq)
		}
	}
	r.checkf(aDLWaits, len(during) == 0, "%d download BODYs between the post's first (%d) and last (%d) POST", len(during), firstPost, lastPost)
	all := append(firstDoc.ids(), secondDoc.ids()...)
	r.check(aNoDup, judgeNoDuplicate(p.log, storeClaim{NZB: all}))
	return nil
}

// ---- web ----

func webCases() []Case {
	watch := spec{custom: webCreateAndWatch}
	watch.asserts = []string{aWeb, aStatus, aExact, aNoDup, aNoLoss, aNZB}
	held := spec{custom: webHeldShowsCode}
	held.asserts = []string{aWeb, aStatus, aFailure, aExact, aNoDup, aNoLoss, aNZB}
	return []Case{
		{ID: "web-create-and-watch", Group: "web", Claim: "A job made from the Upload form posts; its page and its list row show POSTED with every article posted, and server A holds exactly its NZB.", Spec: watch},
		{ID: "web-held-shows-code", Group: "web", Claim: "A job held by refused logins shows HELD, its errorCode and the failed try's stage and reply on its page, and completes once resumed from the page.", Spec: held},
	}
}

// webStore is what a web case's job leaves: every article on server A,
// none on B.
var webStore = spec{store: map[string]string{"a": "all", "b": "none"}, nzbCheck: true}

// webStage runs one stage of a web case in the browser and answers the job
// id the stage left.
func (r *caseRun) webStage(ctx context.Context, stage string, env map[string]string) (int, error) {
	if r.cfg.Hooks.Playwright == nil || r.cfg.PlaywrightDir == "" {
		return 0, errors.New("no browser container for the web group")
	}
	all := map[string]string{"E2E_POSTING_CASE": r.c.ID, "E2E_POSTING_STAGE": stage}
	maps.Copy(all, env)
	out, err := r.cfg.Hooks.Playwright(ctx, all, r.c.ID)
	r.evidenceFile("playwright-"+stage+".log", []byte(out))
	if err != nil {
		return 0, fmt.Errorf("browser stage %s: %w", stage, err)
	}
	data, err := os.ReadFile(filepath.Join(r.cfg.PlaywrightDir, fmt.Sprintf("posting-%s-%s.json", r.c.ID, stage)))
	if err != nil {
		return 0, fmt.Errorf("browser stage %s left no job: %w", stage, err)
	}
	var left struct {
		JobID int `json:"jobId"`
	}
	if err := json.Unmarshal(data, &left); err != nil || left.JobID <= 0 {
		return 0, fmt.Errorf("browser stage %s left %q", stage, data)
	}
	return left.JobID, nil
}

// webForm places the small set and saves the defaults the form's job takes,
// and answers the browser's form values and the plan's article count.
func (r *caseRun) webForm(ctx context.Context) (map[string]string, error) {
	input, err := r.placeInputs(ctx, smallSet())
	if err != nil {
		return nil, err
	}
	if err := r.weaver.saveDefaults(ctx, baseSettings()); err != nil {
		return nil, fmt.Errorf("posting defaults: %w", err)
	}
	input["servers"] = []int{1}
	plan, rawPlan, err := r.weaver.plan(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("plan: %w", err)
	}
	r.plan = plan
	r.evidenceFile("plan.json", rawPlan)
	return map[string]string{
		"E2E_POSTING_NAME":     input["name"].(string),
		"E2E_POSTING_BASE":     r.base,
		"E2E_POSTING_INPUT":    r.inputs.Picked,
		"E2E_POSTING_ARTICLES": strconv.FormatInt(plan.ArticleCount, 10),
	}, nil
}

// webSettle judges the posted job the browser made.
func (r *caseRun) webSettle(ctx context.Context) error {
	if err := r.waitJob(ctx, "POSTED"); err != nil {
		r.check(aStatus, err)
		return nil
	}
	p, err := r.collect(ctx)
	if err != nil {
		return err
	}
	r.judgePosted(ctx, webStore, p)
	return nil
}

func webCreateAndWatch(ctx context.Context, r *caseRun) error {
	env, err := r.webForm(ctx)
	if err != nil {
		return err
	}
	id, err := r.webStage(ctx, "create", env)
	r.check(aWeb, err)
	if err != nil {
		return nil
	}
	r.jobID = id
	return r.webSettle(ctx)
}

func webHeldShowsCode(ctx context.Context, r *caseRun) error {
	env, err := r.webForm(ctx)
	if err != nil {
		return err
	}
	if _, err := r.a.mustControl(ctx, "FAULT ADD auth reply=481 sticky"); err != nil {
		return fmt.Errorf("arm: %w", err)
	}
	id, err := r.webStage(ctx, "held", env)
	if err != nil {
		r.check(aWeb, err)
		return nil
	}
	r.jobID = id
	if err := r.waitJob(ctx, "HELD"); err != nil {
		r.check(aStatus, err)
		return nil
	}
	r.check(aFailure, judgeFailure(r.job, spec{errorCode: "POSTING_SERVER_REFUSED", failStage: "LOGIN", failReply: 481, refusal: true}))
	if _, err := r.a.mustControl(ctx, "FAULT CLEAR ALL"); err != nil {
		return err
	}
	env["E2E_POSTING_JOB_ID"] = strconv.Itoa(id)
	_, err = r.webStage(ctx, "resume", env)
	r.check(aWeb, err)
	if err != nil {
		return nil
	}
	return r.webSettle(ctx)
}
