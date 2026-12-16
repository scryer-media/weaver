// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"fmt"
	"strconv"
	"time"
)

// The limits the gate runs Weaver on, so that a fault that never clears runs
// its course in seconds. Every rule stays the one production follows: an
// article is sent again under its Message-ID, then under a new one, then
// fails its job. Only the counts and waits are smaller; the engine's own
// tests hold the production ones.
const (
	// Weaver's connection and redial waits are divided by this.
	timeScale = 30
	// How long Weaver waits for a server's reply; a minute in production.
	replyTimeout = 5 * time.Second
	// Lost sends of an article under one Message-ID, and the new Message-IDs
	// it is then given; five and three in production.
	sendsPerMessageID = 2
	newMessageIDs     = 1
	// Sends before an article whose every send is lost fails its job.
	retryBudget = sendsPerMessageID * (1 + newMessageIDs)
)

// LimitsEnv is how the gate's stack is told of its limits.
func LimitsEnv() map[string]string {
	return map[string]string{
		"E2E_WEAVER_NETWORK_TIME_SCALE":    strconv.Itoa(timeScale),
		"E2E_WEAVER_NNTP_REPLY_TIMEOUT_MS": strconv.FormatInt(replyTimeout.Milliseconds(), 10),
		"E2E_WEAVER_POST_SEND_LIMITS":      fmt.Sprintf("%dx%d", sendsPerMessageID, newMessageIDs),
	}
}
