// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"context"
	"strings"
	"testing"
)

func TestRedialDecidesWantsTheNextPostStoredOnANewConnection(t *testing.T) {
	refused := postingEvent{Seq: 2, Conn: 10, Cmd: "POST", Stage: "command", Fault: 1, Reply: "440 Posting not permitted"}
	stored := func(seq, conn uint64) postingEvent {
		return postingEvent{Seq: seq, Conn: conn, Cmd: "POST", Stage: "reply", Stored: true}
	}
	for name, tc := range map[string]struct {
		events []postingEvent
		ok     bool
	}{
		"new connection posts":   {[]postingEvent{refused, {Seq: 3, Conn: 10, Cmd: "-", Stage: "release"}, stored(4, 11)}, true},
		"same connection":        {[]postingEvent{refused, stored(3, 10)}, false},
		"refused again":          {[]postingEvent{refused, {Seq: 3, Conn: 11, Cmd: "POST", Stage: "command", Fault: 1}, stored(4, 12)}, false},
		"nothing after":          {[]postingEvent{refused}, false},
		"no refusal":             {[]postingEvent{stored(1, 10)}, false},
		"propagation is no post": {[]postingEvent{refused, {Seq: 3, Conn: 11, Cmd: "POST", Stage: "propagation"}, stored(4, 11)}, true},
	} {
		if err := judgeRedialDecides(tc.events); (err == nil) != tc.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestRunSpecTurnsAPanicIntoTheCaseError(t *testing.T) {
	s := spec{custom: func(context.Context, *caseRun) error {
		var inputs func() inputSet
		inputs()
		return nil
	}}
	if err := runSpec(context.Background(), &caseRun{}, s); err == nil || !strings.Contains(err.Error(), "case panicked") {
		t.Fatalf("got %v", err)
	}
}

func TestARefusalNamesAnArticleOnlyAtThePost(t *testing.T) {
	id, sends, ids := "a@x", 1, 1
	bare := func(stage string) uploadJob { return uploadJob{FailedTry: &failedTry{Stage: stage}} }
	named := func(stage string) uploadJob {
		return uploadJob{FailedTry: &failedTry{Stage: stage, MessageID: &id, Sends: &sends, MessageIDs: &ids}}
	}
	for _, c := range []struct {
		name string
		job  uploadJob
		ok   bool
	}{
		{"a refused login names none", bare("LOGIN"), true},
		{"a refused login names one", named("LOGIN"), false},
		{"a refused POST names it", named("AT_POST"), true},
		{"a refused POST names none", bare("AT_POST"), false},
	} {
		if err := judgeFailure(c.job, spec{refusal: true}); (err == nil) != c.ok {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

func TestASendBrokenMidArticleMayStandAtEitherStage(t *testing.T) {
	for stage, ok := range map[string]bool{"SENDING": true, "AWAITING_REPLY": true, "AT_POST": false} {
		err := judgeFailure(uploadJob{FailedTry: &failedTry{Stage: stage}}, spec{failStage: midArticle})
		if (err == nil) != ok {
			t.Errorf("%s: %v", stage, err)
		}
	}
}

func TestAReplyBehindAHangUpIsReportedEitherWay(t *testing.T) {
	code, rejected, cutOff, lost := 441, "REJECTED", serverErrors, "LOST_SENDS_EXHAUSTED"
	job := func(reason *string, reply *int) uploadJob {
		return uploadJob{ErrorReason: reason, FailedTry: &failedTry{Stage: "SENDING", ReplyCode: reply}}
	}
	for _, c := range []struct {
		name     string
		job      uploadJob
		orCutOff bool
		ok       bool
	}{
		{"refused", job(&rejected, &code), true, true},
		{"cut off", job(&cutOff, &code), true, true},
		{"refused with no reply", job(&rejected, nil), true, false},
		{"cut off with no reply", job(&cutOff, nil), true, false},
		{"lost with no word of the server", job(&lost, nil), true, false},
		{"cut off where only a refusal will do", job(&cutOff, &code), false, false},
	} {
		s := spec{errorReason: "REJECTED", failStage: midArticle, failReply: 441, orCutOff: c.orCutOff}
		if err := judgeFailure(c.job, s); (err == nil) != c.ok {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

func TestSABnzbdIsDoneOnceItsFolderIsKnown(t *testing.T) {
	for _, c := range []struct {
		status, storage string
		done            bool
	}{
		{"Completed", "", false}, {"Completed", "/complete/x", true},
		{"Failed", "", true}, {"Extracting", "", false},
	} {
		if sabSettled(c.status, c.storage) != c.done {
			t.Errorf("%s in %q: want done %t", c.status, c.storage, c.done)
		}
	}
}
