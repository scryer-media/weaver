// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"encoding/json"
	"fmt"
	"strings"
)

// verdictInput is everything the smoke judges, read once after the capture
// has stopped and written its final stats line.
type verdictInput struct {
	Profile  string
	InfoHash string
	// Keys are every passkey the rig registered (seeder, leecher, client).
	Keys          map[string]string
	LeecherPeerID string
	// Requests are every request line in the tracker's log.
	Requests []announceLine
	// Capture is the sniffer's whole output.
	Capture []sniffLine
	// Route maps a tracker request path to action and key, for the
	// requests the sniffer decoded on the proxy ports. Nil for the Go
	// tracker, whose wire log carries each answer itself.
	Route func([]string) (string, string)
	// PEX is each client's running PEX preference ("seeder", "leecher");
	// an absent role means it could not be read.
	PEX map[string]bool
	// Prefs are each client's running pex/dht/lsd preferences.
	Prefs map[string]map[string]bool
	// ControlHash is the public control torrent the leecher also runs: LSD
	// must announce it, which shows the capture sees LSD at all.
	ControlHash string
	// RequirePlain: the leecher session must include at least one plain
	// (event-less) announce between completed and stopped.
	RequirePlain bool
}

// trackerPorts are the proxy ports whose HTTP the sniffer decodes.
var trackerPorts = map[int]bool{6969: true, 34000: true}

func isTrackerHTTP(src, dst string) bool {
	return trackerPorts[portOf(src)] || trackerPorts[portOf(dst)]
}

// exchange is one tracker request the sniffer saw and the answer it decoded.
type exchange struct {
	Time    string
	Request announceLine
	Status  int
	Answer  map[string]any
	// Answered is false when no decodable response followed the request.
	Answered bool
	Failure  string
}

func (x exchange) failure() string {
	if x.Answer == nil {
		return ""
	}
	if reason, ok := x.Answer["failure reason"]; ok {
		return fmt.Sprint(reason)
	}
	return ""
}

// exchanges pairs each decoded tracker request with the response on the
// same connection (HTTP/1.1 answers in order).
func exchanges(capture []sniffLine, route func([]string) (string, string)) []exchange {
	pending := map[string][]int{}
	var out []exchange
	for _, ev := range capture {
		switch ev.Kind {
		case "http_request":
			req := requestFromURI(ev.URI, route)
			out = append(out, exchange{Time: ev.Time, Request: req})
			pending[ev.Conn] = append(pending[ev.Conn], len(out)-1)
		case "http_response":
			queue := pending[ev.Conn]
			if len(queue) == 0 {
				continue
			}
			i := queue[0]
			pending[ev.Conn] = queue[1:]
			out[i].Status = ev.Status
			if ev.Answer != nil && ev.Note == "" {
				out[i].Answer = ev.Answer
				out[i].Answered = true
				out[i].Failure = out[i].failure()
			}
		}
	}
	return out
}

// judge computes every capture- and log-backed verdict. It is pure: the
// smoke calls it once on the final reads, and the tests feed it synthetic
// input.
func judge(in verdictInput) (checks []smokeCheck, answers []string) {
	add := func(name string, ok bool, format string, args ...any) {
		checks = append(checks, smokeCheck{Name: name, OK: ok, Detail: fmt.Sprintf(format, args...)})
	}
	registered := map[string]bool{}
	for _, k := range in.Keys {
		registered[k] = true
	}
	leecherKey := in.Keys["leecher"]

	// ---- capture integrity -------------------------------------------------
	var start, final string
	var finalPackets, finalDrops uint64
	finalSeen := false
	var holes, captureErrors []string
	isSeeder := func(src, dst string) bool {
		return portOf(src) == seederBTPort || portOf(dst) == leecherBTPort
	}
	var seederExt, pexMessages, handshakes, opaque int
	var offered, clients []string
	var lsdControl, lsdPrivate, lsdOther, dht []string
	for _, ev := range in.Capture {
		switch ev.Kind {
		case "start":
			start = ev.Note
		case "capture_stats":
			if strings.HasPrefix(ev.Note, "final") {
				finalSeen, final = true, ev.Note
				if ev.Packets != nil {
					finalPackets = *ev.Packets
				}
				if ev.Drops != nil {
					finalDrops = *ev.Drops
				}
			}
		case "capture_error":
			captureErrors = append(captureErrors, ev.Note)
		case "gap", "unfollowed":
			if isRigPeer(ev.Src, ev.Dst) || isTrackerHTTP(ev.Src, ev.Dst) {
				holes = append(holes, fmt.Sprintf("%s %s>%s (%s)", ev.Kind, ev.Src, ev.Dst, ev.Note))
			}
		case "handshake":
			if strings.EqualFold(ev.InfoHash, in.InfoHash) {
				handshakes++
			}
		case "opaque":
			if isRigPeer(ev.Src, ev.Dst) {
				opaque++
			}
		case "ext_handshake":
			if isSeeder(ev.Src, ev.Dst) {
				seederExt++
				clients = append(clients, ev.Client)
				if (ev.UTPex != nil && *ev.UTPex) || ev.M["ut_pex"] != 0 {
					offered = append(offered, ev.Src)
				}
			}
		case "ut_pex":
			pexMessages++
		case "lsd":
			desc := fmt.Sprintf("%s %s>%s infohashes %v", mdtStamp(ev.Time), ev.Src, ev.Dst, lsdHashes(ev))
			named := false
			if in.ControlHash != "" && lsdNames(ev, in.ControlHash) {
				lsdControl, named = append(lsdControl, desc), true
			}
			if lsdNames(ev, in.InfoHash) {
				lsdPrivate, named = append(lsdPrivate, desc), true
			}
			if !named || len(lsdHashes(ev)) != 1 {
				lsdOther = append(lsdOther, desc)
			}
		case "dht":
			dht = append(dht, fmt.Sprintf("%s %s>%s", mdtStamp(ev.Time), ev.Src, ev.Dst))
		}
	}
	captureOK := start != "" && finalSeen && finalDrops == 0 && len(holes) == 0 && len(captureErrors) == 0
	add("capture complete", captureOK,
		"start %q; final stats seen %t (%s): kernel packets %d, drops %d; capture errors %d %v; holes on rig-peer or tracker ports %d %v",
		start, finalSeen, final, finalPackets, finalDrops, len(captureErrors), captureErrors, len(holes), holes)
	add("plaintext peer connection captured", handshakes > 0 && opaque == 0,
		"%d BitTorrent handshakes for the infohash, %d opaque (encrypted or unrecognised) rig-peer streams", handshakes, opaque)
	pexOn := in.PEX["seeder"] && in.PEX["leecher"]
	_, seederRead := in.PEX["seeder"]
	_, leecherRead := in.PEX["leecher"]
	add("private flag suppresses ut_pex", captureOK && pexOn && opaque == 0 && seederExt > 0 && len(offered) == 0 && pexMessages == 0,
		"PEX enabled seeder %t (read %t), leecher %t (read %t); %d seeder BEP 10 handshakes (clients %v), %d offering ut_pex, %d ut_pex messages, %d opaque rig-peer streams; capture complete %t",
		in.PEX["seeder"], seederRead, in.PEX["leecher"], leecherRead, seederExt, clients, len(offered), pexMessages, opaque, captureOK)

	// LSD is on in the leecher, which also runs a public control torrent:
	// LSD must announce the control (so a silent capture cannot pass) and
	// never the private torrent. DHT is off in both clients (its bootstrap
	// would leave the rig), so any DHT datagram fails.
	leecherPrefs, prefsRead := in.Prefs["leecher"]
	add("private torrent stays off LSD and DHT",
		captureOK && prefsRead && leecherPrefs["lsd"] && !leecherPrefs["dht"] && !in.Prefs["seeder"]["dht"] &&
			len(lsdControl) > 0 && len(lsdPrivate) == 0 && len(lsdOther) == 0 && len(dht) == 0,
		"leecher prefs read %t (lsd %t, dht %t), seeder dht %t; LSD datagrams naming the public control torrent %s: %d %v; naming the private torrent: %d %v; naming anything else or several: %d %v; DHT datagrams %d %v; capture complete %t",
		prefsRead, leecherPrefs["lsd"], leecherPrefs["dht"], in.Prefs["seeder"]["dht"], in.ControlHash, len(lsdControl), firstN(lsdControl, 3),
		len(lsdPrivate), lsdPrivate, len(lsdOther), lsdOther, len(dht), dht, captureOK)

	// ---- every request carries a registered key -----------------------------
	counted, foreign := 0, []string{}
	for _, r := range in.Requests {
		if r.Action == "health" || r.Action == "site" {
			continue
		}
		counted++
		if !registered[r.Key] {
			foreign = append(foreign, fmt.Sprintf("%s key %q", r.Action, r.Key))
		}
	}
	add("every tracker request carries a registered key", counted > 0 && len(foreign) == 0,
		"%d requests (health and site requests excluded), %d without a registered key %v", counted, len(foreign), foreign)

	// ---- lifecycle: exactly once, every step accepted -----------------------
	session := func(r announceLine) bool {
		return r.Action == "announce" && r.Key == leecherKey && r.PeerID == in.LeecherPeerID
	}
	counts := map[string]int{}
	var refused []string
	for _, r := range in.Requests {
		if !session(r) {
			continue
		}
		counts[r.Event]++
		if r.Answered && (r.Status != 200 || r.Failure != "") {
			refused = append(refused, fmt.Sprintf("event %q HTTP %d failure %q", r.Event, r.Status, r.Failure))
		}
	}
	var xs []exchange
	if in.Route != nil {
		xs = exchanges(in.Capture, in.Route)
		seen := map[string]int{}
		for _, x := range xs {
			if !session(x.Request) {
				continue
			}
			seen[x.Request.Event]++
			if !x.Answered || x.Failure != "" || x.Status != 200 {
				refused = append(refused, fmt.Sprintf("event %q answered %t HTTP %d failure %q", x.Request.Event, x.Answered, x.Status, x.Failure))
			}
		}
		for _, ev := range []string{"started", "completed", "", "stopped"} {
			if seen[ev] != counts[ev] {
				refused = append(refused, fmt.Sprintf("event %q: %d in the tracker log, %d answers on the wire", ev, counts[ev], seen[ev]))
			}
		}
	}
	add("lifecycle accepted exactly once",
		counts["started"] == 1 && counts["completed"] == 1 && counts["stopped"] == 1 && (counts[""] >= 1 || !in.RequirePlain) && len(refused) == 0,
		"leecher session: started %d, completed %d, stopped %d, plain %d; not accepted %d %v",
		counts["started"], counts["completed"], counts["stopped"], counts[""], len(refused), refused)

	// ---- tracker answers on the wire (UNIT3D, Ocelot) -----------------------
	if in.Route != nil {
		var ok, failed, unanswered int
		for _, x := range xs {
			event := x.Request.Event
			if event == "" {
				event = "-"
			}
			raw, _ := json.Marshal(x.Answer)
			answers = append(answers, fmt.Sprintf("%s %s key=%s event=%s HTTP %d answered=%t %s", x.Time, x.Request.Action, keyText(x.Request.Key), event, x.Status, x.Answered, raw))
			switch {
			case !x.Answered:
				unanswered++
			case x.Failure != "":
				failed++
			default:
				ok++
			}
		}
		add("tracker answers decoded, none refused", ok > 0 && failed == 0 && unanswered == 0,
			"%d requests on the tracker ports: %d answered without failure, %d failure answers, %d with no decoded answer", len(xs), ok, failed, unanswered)
	}
	return checks, answers
}

func lsdHashes(ev sniffLine) []string {
	if len(ev.InfoHashes) > 0 {
		return ev.InfoHashes
	}
	if ev.InfoHash != "" {
		return []string{ev.InfoHash}
	}
	return nil
}

func firstN(list []string, n int) []string {
	if len(list) > n {
		return list[:n]
	}
	return list
}

func shortKey(key string) string {
	if len(key) > 8 {
		return key[:8] + "…"
	}
	return key
}
