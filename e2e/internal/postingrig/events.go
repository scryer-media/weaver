// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// postingEvent is one line of e2e-nntp's EVENTS log: a posting outcome, a
// fault firing, a check (STAT, HEAD, BODY, ARTICLE) or a peer offer.
type postingEvent struct {
	Server string
	Seq    uint64
	Time   time.Time
	Conn   uint64
	User   string
	Cmd    string
	ID     string
	Stage  string
	Reply  string
	Stored bool
	Fault  int
}

// replyCode is the event's reply code, or 0 when it sent none.
func (e postingEvent) replyCode() int {
	reply := e.Reply
	if e.Stage == "peer" {
		// "<peer> <last reply>"
		if _, rest, ok := strings.Cut(reply, " "); ok {
			reply = rest
		}
	}
	if len(reply) < 3 {
		return 0
	}
	code, err := strconv.Atoi(reply[:3])
	if err != nil {
		return 0
	}
	return code
}

func (e postingEvent) isCheck() bool { return e.Stage == "check" }

// isWeaverCheck is a check a poster asks: STAT or HEAD. BODY and ARTICLE are
// reads, by a downloader or the gate.
func (e postingEvent) isWeaverCheck() bool {
	return e.Stage == "check" && (e.Cmd == "STAT" || e.Cmd == "HEAD")
}

// parseEvent reads one EVENTS line: key=value pairs, where user, id and
// reply are Go-quoted strings.
func parseEvent(line string) (postingEvent, error) {
	var e postingEvent
	rest := strings.TrimSpace(line)
	for rest != "" {
		key, after, ok := strings.Cut(rest, "=")
		if !ok {
			return e, fmt.Errorf("no '=' in %q", rest)
		}
		key = strings.TrimSpace(key)
		var value string
		if strings.HasPrefix(after, `"`) {
			quoted, err := strconv.QuotedPrefix(after)
			if err != nil {
				return e, fmt.Errorf("%s: %w", key, err)
			}
			value, _ = strconv.Unquote(quoted)
			rest = strings.TrimSpace(after[len(quoted):])
		} else {
			value, rest, _ = strings.Cut(after, " ")
			rest = strings.TrimSpace(rest)
		}
		switch key {
		case "seq":
			n, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return e, fmt.Errorf("seq: %w", err)
			}
			e.Seq = n
		case "time":
			t, err := time.Parse(time.RFC3339Nano, value)
			if err != nil {
				return e, fmt.Errorf("time: %w", err)
			}
			e.Time = t
		case "conn":
			n, _ := strconv.ParseUint(value, 10, 64)
			e.Conn = n
		case "user":
			e.User = value
		case "cmd":
			if value != "-" {
				e.Cmd = strings.ToUpper(value)
			}
		case "id":
			e.ID = unbracket(value)
		case "stage":
			e.Stage = value
		case "stored":
			e.Stored = value == "true"
		case "fault":
			n, _ := strconv.Atoi(value)
			e.Fault = n
		case "reply":
			e.Reply = value
		}
	}
	return e, nil
}

// storeLog is what the servers' event logs say was stored, posted and
// checked during one case.
type storeLog struct {
	// Stored counts, per server and Message-ID, the events that stored it.
	Stored map[string]map[string]int
	// PostedTo is, per Message-ID, the servers that stored it from a POST.
	PostedTo map[string][]string
	// Checks is, per Message-ID, the servers a STAT or HEAD reached.
	Checks map[string][]string
	// Events per server, in sequence order.
	Events map[string][]postingEvent
}

func newStoreLog(perServer map[string][]postingEvent) storeLog {
	log := storeLog{
		Stored:   map[string]map[string]int{},
		PostedTo: map[string][]string{},
		Checks:   map[string][]string{},
		Events:   map[string][]postingEvent{},
	}
	servers := make([]string, 0, len(perServer))
	for server := range perServer {
		servers = append(servers, server)
	}
	sort.Strings(servers)
	for _, server := range servers {
		events := append([]postingEvent(nil), perServer[server]...)
		sort.Slice(events, func(i, j int) bool { return events[i].Seq < events[j].Seq })
		log.Events[server] = events
		log.Stored[server] = map[string]int{}
		for _, e := range events {
			if e.Stored && e.ID != "" {
				log.Stored[server][e.ID]++
				if e.Cmd == "POST" {
					log.PostedTo[e.ID] = append(log.PostedTo[e.ID], server)
				}
			}
			if e.isWeaverCheck() && e.ID != "" {
				log.Checks[e.ID] = append(log.Checks[e.ID], server)
			}
		}
	}
	return log
}

// storedIDs is every Message-ID stored on any server.
func (l storeLog) storedIDs() map[string]bool {
	out := map[string]bool{}
	for _, ids := range l.Stored {
		for id := range ids {
			out[id] = true
		}
	}
	return out
}

// count is the events on a server that match.
func (l storeLog) count(server string, match func(postingEvent) bool) int {
	n := 0
	for _, e := range l.Events[server] {
		if match(e) {
			n++
		}
	}
	return n
}

func (l storeLog) any(match func(postingEvent) bool) []postingEvent {
	var out []postingEvent
	for _, server := range sortedKeys(l.Events) {
		for _, e := range l.Events[server] {
			if match(e) {
				out = append(out, e)
			}
		}
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
