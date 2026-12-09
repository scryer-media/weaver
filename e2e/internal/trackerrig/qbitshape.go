// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"fmt"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

// ---- Weaver as qBittorrent, against the real qBittorrent --------------------
//
// When Weaver announces as qBittorrent (peer id -qB...), its HTTP announces as
// the tracker received them must have the shape of the real qBittorrent
// peers' announces to the same tracker in the same run: the argument names,
// their order and presence per event, the escaping of info_hash and peer_id,
// the form of key and the counts, the exact compact, no_peer_id, numwant and
// crypto values, where the tracker URL's own query sits, the request line,
// the header names in order and letter case, and the User-Agent,
// Accept-Encoding and Connection values. Values two clients legitimately
// differ in (peer id tail, key, port, counts, Host) are compared by form.
//
// Both clients' requests come from the sniffer in the tracker proxy's
// namespace, which records each request line and header lines as sent.
// Like is compared with like: a started with a started, a regular announce
// with a regular one; a pairing the run did not capture is reported as not
// compared.

// qbitShapeInput is what the comparison reads for one variant.
type qbitShapeInput struct {
	Variant  string
	InfoHash string
	// WeaverKey and WeaverPeerID pick Weaver's session; QbitKeys the real
	// qBittorrent peers' passkeys.
	WeaverKey, WeaverPeerID string
	QbitKeys                []string
	// ProxyIP keeps the requests that arrived at the proxy, not the ones
	// the proxy itself sends on to the tracker.
	ProxyIP string
	// OwnQuery names the query arguments the tracker URLs carry themselves.
	OwnQuery []string
	Capture  []sniffLine
	Route    func([]string) (string, string)
}

type queryArg struct{ Name, Raw string }

type headerField struct{ Name, Value string }

// wireAnnounce is one announce request as the sniffer saw it arrive.
type wireAnnounce struct {
	Event                 string
	Method, Target, Proto string
	Args                  []queryArg
	// Headers are as sent; HaveHeaders is false for a capture without
	// header lines.
	Headers     []headerField
	HaveHeaders bool
}

func parseWireAnnounce(ev sniffLine) wireAnnounce {
	var w wireAnnounce
	if ev.RequestLine != "" {
		parts := strings.SplitN(ev.RequestLine, " ", 3)
		w.Method = parts[0]
		if len(parts) > 1 {
			w.Target = parts[1]
		}
		if len(parts) > 2 {
			w.Proto = parts[2]
		}
	} else {
		w.Target = ev.URI
	}
	_, rawQuery, _ := strings.Cut(w.Target, "?")
	for _, part := range strings.Split(rawQuery, "&") {
		if part == "" {
			continue
		}
		name, raw, _ := strings.Cut(part, "=")
		w.Args = append(w.Args, queryArg{name, raw})
	}
	if raw, ok := w.arg("event"); ok {
		w.Event, _ = url.QueryUnescape(raw)
	}
	for _, line := range ev.HeaderLines {
		name, value, _ := strings.Cut(line, ":")
		w.Headers = append(w.Headers, headerField{name, strings.TrimSpace(value)})
	}
	w.HaveHeaders = len(ev.HeaderLines) > 0
	return w
}

func (w wireAnnounce) arg(name string) (string, bool) {
	for _, a := range w.Args {
		if a.Name == name {
			return a.Raw, true
		}
	}
	return "", false
}

func (w wireAnnounce) argNames(skip map[string]bool) []string {
	var out []string
	for _, a := range w.Args {
		if !skip[a.Name] {
			out = append(out, a.Name)
		}
	}
	return out
}

func (w wireAnnounce) header(name string) (string, bool) {
	for _, h := range w.Headers {
		if strings.EqualFold(h.Name, name) {
			return h.Value, true
		}
	}
	return "", false
}

// shapeEvents are the pairings, "" being the regular announce.
var shapeEvents = []string{"started", "completed", "", "stopped"}

// knownAccept is the one accepted difference: Weaver's HTTP client adds
// Accept: */*, which qBittorrent does not send.
const knownAccept = "*/*"

// withoutKnownAccept drops Weaver's Accept: */* when qBittorrent sends no
// Accept at all, and reports whether it did.
func withoutKnownAccept(q, w wireAnnounce) ([]headerField, bool) {
	if _, ok := q.header("Accept"); ok {
		return w.Headers, false
	}
	for i, h := range w.Headers {
		if strings.EqualFold(h.Name, "Accept") && h.Value == knownAccept {
			out := append(append([]headerField{}, w.Headers[:i]...), w.Headers[i+1:]...)
			return out, true
		}
	}
	return w.Headers, false
}

func judgeQbitShape(in qbitShapeInput) []smokeCheck {
	tag := strings.ToUpper(in.Variant) + ": qBittorrent announce shape: "
	if !strings.HasPrefix(in.WeaverPeerID, "-qB") {
		return []smokeCheck{{Name: tag + "not compared", OK: true, NotCompared: true,
			Detail: fmt.Sprintf("Weaver announced as itself (peer id prefix %q); the comparison runs only when Weaver announces as qBittorrent", peerPrefix(in.WeaverPeerID))}}
	}
	if in.Route == nil {
		return []smokeCheck{{Name: tag + "compared", OK: false, Detail: "this tracker has no proxy capture to compare from"}}
	}
	qbitKey := map[string]bool{}
	for _, k := range in.QbitKeys {
		if k != "" {
			qbitKey[k] = true
		}
	}
	weaver, qbit := map[string]wireAnnounce{}, map[string]wireAnnounce{}
	weaverN, qbitN := map[string]int{}, map[string]int{}
	for _, ev := range in.Capture {
		if ev.Kind != "http_request" || (in.ProxyIP != "" && ipOf(ev.Dst) != in.ProxyIP) {
			continue
		}
		req := requestFromURI(ev.URI, in.Route)
		if req.Action != "announce" || !strings.EqualFold(req.InfoHash, in.InfoHash) {
			continue
		}
		switch {
		case req.Key == in.WeaverKey && req.PeerID == in.WeaverPeerID:
			if weaverN[req.Event] == 0 {
				weaver[req.Event] = parseWireAnnounce(ev)
			}
			weaverN[req.Event]++
		case qbitKey[req.Key] && strings.HasPrefix(req.PeerID, "-qB"):
			if qbitN[req.Event] == 0 {
				qbit[req.Event] = parseWireAnnounce(ev)
			}
			qbitN[req.Event]++
		}
	}

	type pairing struct {
		event string
		q, w  wireAnnounce
	}
	var pairs []pairing
	var checks []smokeCheck
	for _, e := range shapeEvents {
		q, qok := qbit[e]
		w, wok := weaver[e]
		if qok && wok {
			pairs = append(pairs, pairing{e, q, w})
			continue
		}
		checks = append(checks, smokeCheck{Name: tag + eventName(e) + " not compared", OK: true, NotCompared: true,
			Detail: fmt.Sprintf("the proxy capture holds %d %s announces from qBittorrent and %d from Weaver; a pairing needs one of each", qbitN[e], eventName(e), weaverN[e])})
	}
	if len(pairs) == 0 {
		return append(checks, smokeCheck{Name: tag + "compared on at least one event", OK: false,
			Detail: fmt.Sprintf("no event has an announce from both clients in the proxy capture: qBittorrent %v, Weaver %v", eventCounts(qbitN), eventCounts(weaverN))})
	}

	own := map[string]bool{}
	for _, n := range in.OwnQuery {
		own[n] = true
	}
	type dimension struct {
		name string
		diff func(q, w wireAnnounce) []string
		show func(q wireAnnounce) string
	}
	dims := []dimension{
		{"query argument names present", func(q, w wireAnnounce) []string { return diffArgsPresent(q, w) },
			func(q wireAnnounce) string { return strings.Join(q.argNames(nil), ",") }},
		{"query argument order", func(q, w wireAnnounce) []string { return diffArgOrder(q, w, own) },
			func(q wireAnnounce) string { return strings.Join(q.argNames(own), ",") }},
		{"info_hash and peer_id escaping", diffEscaping,
			func(q wireAnnounce) string {
				ih, _ := q.arg("info_hash")
				pid, _ := q.arg("peer_id")
				return fmt.Sprintf("info_hash %s; peer_id %s", escapeForm(ih), escapeForm(pid))
			}},
		{"argument forms", func(q, w wireAnnounce) []string { return diffArgForms(q, w, own) },
			func(q wireAnnounce) string { return argFormsText(q, own) }},
		{"request line", diffRequestLine,
			func(q wireAnnounce) string { return q.Method + " <target> " + q.Proto }},
		{"header names, order and letter case", diffHeaderNames,
			func(q wireAnnounce) string { return headerNames(q.Headers) }},
		{"User-Agent, Accept-Encoding and Connection values, Host by form", diffHeaderValues,
			func(q wireAnnounce) string { return headerValuesText(q) }},
	}
	var compared []string
	for _, p := range pairs {
		compared = append(compared, eventName(p.event))
	}
	for _, d := range dims {
		var diffs []string
		for _, p := range pairs {
			for _, line := range d.diff(p.q, p.w) {
				diffs = append(diffs, eventName(p.event)+": "+line)
			}
		}
		if len(diffs) == 0 {
			checks = append(checks, smokeCheck{Name: tag + d.name, OK: true,
				Detail: fmt.Sprintf("same on %s; qBittorrent's %s: %s", strings.Join(compared, ", "), eventName(pairs[0].event), d.show(pairs[0].q))})
		} else {
			checks = append(checks, smokeCheck{Name: tag + d.name, OK: false, Detail: strings.Join(diffs, "; ")})
		}
	}

	// The tracker URL's own query (a passkey in the query) against the
	// announce arguments.
	if len(own) == 0 {
		checks = append(checks, smokeCheck{Name: tag + "tracker URL query placement not compared", OK: true, NotCompared: true,
			Detail: "the tracker URLs carry no query of their own (the passkey is in the path)"})
	} else {
		var diffs []string
		for _, p := range pairs {
			if qp, wp := placement(p.q, own), placement(p.w, own); qp != wp {
				diffs = append(diffs, fmt.Sprintf("%s: tracker URL query: qBittorrent %s, Weaver %s", eventName(p.event), qp, wp))
			}
		}
		checks = append(checks, smokeCheck{Name: tag + "tracker URL query placement", OK: len(diffs) == 0,
			Detail: strings.Join(append(diffs, fmt.Sprintf("qBittorrent's %s: %s", eventName(pairs[0].event), placement(pairs[0].q, own))), "; ")})
	}

	// The accepted difference stays visible.
	var accepted []string
	for _, p := range pairs {
		if _, known := withoutKnownAccept(p.q, p.w); known {
			accepted = append(accepted, eventName(p.event))
		}
	}
	if len(accepted) > 0 {
		checks = append(checks, smokeCheck{Name: tag + "known difference: Weaver adds Accept: */* (accepted)", OK: true,
			Detail: fmt.Sprintf("on %s Weaver sends Accept: %s and qBittorrent sends no Accept header; not counted against the header check", strings.Join(accepted, ", "), knownAccept)})
	}
	return checks
}

func eventCounts(n map[string]int) string {
	var parts []string
	for _, e := range shapeEvents {
		parts = append(parts, fmt.Sprintf("%s %d", eventName(e), n[e]))
	}
	return strings.Join(parts, ", ")
}

func diffArgsPresent(q, w wireAnnounce) []string {
	var out []string
	for _, a := range q.Args {
		if _, ok := w.arg(a.Name); !ok {
			out = append(out, fmt.Sprintf("%s: qBittorrent sends it (%q), Weaver does not", a.Name, a.Raw))
		}
	}
	for _, a := range w.Args {
		if _, ok := q.arg(a.Name); !ok {
			out = append(out, fmt.Sprintf("%s: Weaver sends it (%q), qBittorrent does not", a.Name, a.Raw))
		}
	}
	return out
}

// diffArgOrder compares the order of the announce arguments both send.
func diffArgOrder(q, w wireAnnounce, own map[string]bool) []string {
	common := func(a, b wireAnnounce) []string {
		var out []string
		for _, n := range a.argNames(own) {
			if _, ok := b.arg(n); ok {
				out = append(out, n)
			}
		}
		return out
	}
	qo, wo := common(q, w), common(w, q)
	if strings.Join(qo, ",") == strings.Join(wo, ",") {
		return nil
	}
	return []string{fmt.Sprintf("argument order: qBittorrent %s, Weaver %s", strings.Join(q.argNames(own), ","), strings.Join(w.argNames(own), ","))}
}

// escapes walks a raw query value: each decoded byte with how it was
// written (bare, or %XX as sent).
type escapedByte struct {
	b       byte
	written string
}

func escapes(raw string) []escapedByte {
	var out []escapedByte
	for i := 0; i < len(raw); i++ {
		if raw[i] == '%' && i+2 < len(raw) && isHexDigit(raw[i+1]) && isHexDigit(raw[i+2]) {
			v, _ := strconv.ParseUint(raw[i+1:i+3], 16, 8)
			out = append(out, escapedByte{byte(v), raw[i : i+3]})
			i += 2
			continue
		}
		out = append(out, escapedByte{raw[i], raw[i : i+1]})
	}
	return out
}

func isHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// hexCase is upper, lower, mixed or none (no letter in any escape).
func hexCase(raws ...string) string {
	upper, lower := false, false
	for _, raw := range raws {
		for _, e := range escapes(raw) {
			if len(e.written) != 3 {
				continue
			}
			for _, c := range e.written[1:] {
				upper = upper || (c >= 'A' && c <= 'F')
				lower = lower || (c >= 'a' && c <= 'f')
			}
		}
	}
	switch {
	case upper && lower:
		return "mixed"
	case upper:
		return "upper"
	case lower:
		return "lower"
	}
	return "none"
}

// escapeForm describes a raw value: bytes, how many escaped, which
// non-alphanumeric bytes were left bare, the hex case.
func escapeForm(raw string) string {
	es := escapes(raw)
	escaped, alnumBare := 0, false
	var bare []string
	seen := map[byte]bool{}
	for _, e := range es {
		switch {
		case len(e.written) == 3:
			escaped++
		case isAlnumByte(e.b):
			alnumBare = true
		case !seen[e.b]:
			seen[e.b] = true
			bare = append(bare, string(e.b))
		}
	}
	alnum := "no alphanumerics bare"
	if alnumBare {
		alnum = "alphanumerics bare"
	}
	return fmt.Sprintf("%d bytes, %d escaped, %s, other bare bytes %q, hex %s", len(es), escaped, alnum, strings.Join(bare, ""), hexCase(raw))
}

func isAlnumByte(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func diffEscaping(q, w wireAnnounce) []string {
	var out []string
	qih, _ := q.arg("info_hash")
	wih, _ := w.arg("info_hash")
	// Same torrent, same bytes: the escaped text must be identical.
	if qih != wih {
		out = append(out, fmt.Sprintf("info_hash: qBittorrent %q (%s), Weaver %q (%s)", qih, escapeForm(qih), wih, escapeForm(wih)))
	}
	qpid, _ := q.arg("peer_id")
	wpid, _ := w.arg("peer_id")
	if qp, wp := peerIDPrefix(qpid), peerIDPrefix(wpid); qp != wp {
		out = append(out, fmt.Sprintf("peer_id prefix: qBittorrent %q, Weaver %q", qp, wp))
	}
	if ql, wl := len(escapes(qpid)), len(escapes(wpid)); ql != wl {
		out = append(out, fmt.Sprintf("peer_id length: qBittorrent %d bytes, Weaver %d bytes", ql, wl))
	}
	// Byte by byte over every byte both wrote (info_hash and peer_id): one
	// leaving a byte bare that the other escapes (or one doing both) is a
	// different rule. Each byte's spellings are kept per client, bare first.
	written := func(raws ...string) map[byte][]string {
		m := map[byte][]string{}
		for _, raw := range raws {
			for _, e := range escapes(raw) {
				kinds := m[e.b]
				has := false
				for _, k := range kinds {
					has = has || (len(k) == 1) == (len(e.written) == 1)
				}
				if !has {
					kinds = append(kinds, e.written)
					sort.Slice(kinds, func(i, j int) bool { return len(kinds[i]) < len(kinds[j]) })
					m[e.b] = kinds
				}
			}
		}
		return m
	}
	qw, ww := written(qih, qpid), written(wih, wpid)
	var bytesDiff []string
	for b := 0; b < 256; b++ {
		qs, qok := qw[byte(b)]
		ws, wok := ww[byte(b)]
		if qok && wok && treatment(qs) != treatment(ws) {
			bytesDiff = append(bytesDiff, fmt.Sprintf("byte %#02x: qBittorrent %s, Weaver %s", b, spellings(qs), spellings(ws)))
		}
	}
	if len(bytesDiff) > 0 {
		out = append(out, "info_hash/peer_id escaping: "+strings.Join(firstN(bytesDiff, 6), ", ")+fmt.Sprintf(" (%d bytes differ; peer_id qBittorrent %s, Weaver %s)", len(bytesDiff), escapeForm(qpid), escapeForm(wpid)))
	}
	qc, wc := hexCase(qih, qpid), hexCase(wih, wpid)
	if qc != "none" && wc != "none" && qc != wc {
		out = append(out, fmt.Sprintf("info_hash/peer_id escape hex case: qBittorrent %s, Weaver %s", qc, wc))
	}
	return out
}

// treatment is bare, escaped, or both, from a byte's spellings.
func treatment(kinds []string) string {
	bare, esc := false, false
	for _, k := range kinds {
		bare = bare || len(k) == 1
		esc = esc || len(k) == 3
	}
	switch {
	case bare && esc:
		return "both"
	case bare:
		return "bare"
	}
	return "escaped"
}

func spellings(kinds []string) string {
	quoted := make([]string, len(kinds))
	for i, k := range kinds {
		quoted[i] = fmt.Sprintf("%q", k)
	}
	return strings.Join(quoted, " and ")
}

// peerIDPrefix is the decoded client-and-version prefix (-qB5300-).
func peerIDPrefix(raw string) string {
	decoded, err := url.QueryUnescape(raw)
	if err != nil {
		decoded = raw
	}
	if len(decoded) > 8 {
		decoded = decoded[:8]
	}
	return decoded
}

// exactArgs are compared by value: they are qBittorrent's fixed choices.
var exactArgs = map[string]bool{"compact": true, "no_peer_id": true, "numwant": true, "supportcrypto": true, "requirecrypto": true, "event": true}

// valueForm is a value's form: decimal digits, upper or lower hex, an IP
// address, or text, with its length.
func valueForm(raw string) (class string, n int) {
	decoded, err := url.QueryUnescape(raw)
	if err != nil {
		decoded = raw
	}
	n = len(decoded)
	if ip := net.ParseIP(decoded); ip != nil && strings.ContainsAny(decoded, ".:") {
		if ip.To4() != nil {
			return "IPv4", n
		}
		return "IPv6", n
	}
	digits, upper, lower, other := 0, 0, 0, 0
	for i := 0; i < len(decoded); i++ {
		c := decoded[i]
		switch {
		case c >= '0' && c <= '9':
			digits++
		case c >= 'A' && c <= 'F':
			upper++
		case c >= 'a' && c <= 'f':
			lower++
		default:
			other++
		}
	}
	switch {
	case n == 0:
		return "empty", n
	case other > 0 || (upper > 0 && lower > 0):
		return "text", n
	case upper > 0:
		return "upper hex", n
	case lower > 0:
		return "lower hex", n
	}
	return "decimal digits", n
}

func formText(raw string) string {
	class, n := valueForm(raw)
	return fmt.Sprintf("%d %s", n, class)
}

// sameForm: digits alone fit decimal and either hex case (a hex key may
// happen to hold no letter), so they match those; anything else must match
// exactly.
func sameForm(a, b string) bool {
	ac, _ := valueForm(a)
	bc, _ := valueForm(b)
	if ac == bc {
		return true
	}
	hexish := func(c string) bool { return c == "upper hex" || c == "lower hex" }
	return (ac == "decimal digits" && hexish(bc)) || (bc == "decimal digits" && hexish(ac))
}

func diffArgForms(q, w wireAnnounce, own map[string]bool) []string {
	var out []string
	for _, a := range q.Args {
		if own[a.Name] || a.Name == "info_hash" || a.Name == "peer_id" {
			continue
		}
		wraw, ok := w.arg(a.Name)
		if !ok {
			continue
		}
		switch {
		case exactArgs[a.Name]:
			if a.Raw != wraw {
				out = append(out, fmt.Sprintf("%s: qBittorrent %q, Weaver %q", a.Name, a.Raw, wraw))
			}
		case a.Name == "key":
			// The key's length is part of its form.
			_, qn := valueForm(a.Raw)
			_, wn := valueForm(wraw)
			if qn != wn || !sameForm(a.Raw, wraw) {
				out = append(out, fmt.Sprintf("key: qBittorrent %s, Weaver %s", formText(a.Raw), formText(wraw)))
			}
		default:
			if !sameForm(a.Raw, wraw) {
				out = append(out, fmt.Sprintf("%s: qBittorrent %q (%s), Weaver %q (%s)", a.Name, a.Raw, formText(a.Raw), wraw, formText(wraw)))
			}
		}
	}
	return out
}

func argFormsText(q wireAnnounce, own map[string]bool) string {
	var parts []string
	for _, a := range q.Args {
		switch {
		case own[a.Name] || a.Name == "info_hash" || a.Name == "peer_id":
		case exactArgs[a.Name]:
			parts = append(parts, a.Name+"="+a.Raw)
		default:
			parts = append(parts, a.Name+" "+formText(a.Raw))
		}
	}
	return strings.Join(parts, ", ")
}

// placement says where the tracker URL's own arguments sit.
func placement(w wireAnnounce, own map[string]bool) string {
	var at []int
	for i, a := range w.Args {
		if own[a.Name] {
			at = append(at, i)
		}
	}
	switch {
	case len(at) == 0:
		return "absent"
	case len(at) == len(w.Args):
		return "alone"
	case at[0] == 0 && at[len(at)-1] == len(at)-1:
		return "before the announce arguments"
	case at[0] == len(w.Args)-len(at) && at[len(at)-1] == len(w.Args)-1:
		return "after the announce arguments"
	}
	return fmt.Sprintf("among the announce arguments (at %v of %d)", at, len(w.Args))
}

func diffRequestLine(q, w wireAnnounce) []string {
	var out []string
	if q.Proto == "" || w.Proto == "" {
		return []string{fmt.Sprintf("request line not in the capture (qBittorrent %t, Weaver %t)", q.Proto != "", w.Proto != "")}
	}
	if q.Method != w.Method {
		out = append(out, fmt.Sprintf("method: qBittorrent %q, Weaver %q", q.Method, w.Method))
	}
	if q.Proto != w.Proto {
		out = append(out, fmt.Sprintf("HTTP version: qBittorrent %q, Weaver %q", q.Proto, w.Proto))
	}
	return out
}

func headerNames(hs []headerField) string {
	names := make([]string, len(hs))
	for i, h := range hs {
		names[i] = h.Name
	}
	return strings.Join(names, ", ")
}

func diffHeaderNames(q, w wireAnnounce) []string {
	if !q.HaveHeaders || !w.HaveHeaders {
		return []string{fmt.Sprintf("header lines not in the capture (qBittorrent %t, Weaver %t)", q.HaveHeaders, w.HaveHeaders)}
	}
	wh, _ := withoutKnownAccept(q, w)
	find := func(hs []headerField, name string) (string, bool) {
		for _, h := range hs {
			if strings.EqualFold(h.Name, name) {
				return h.Name, true
			}
		}
		return "", false
	}
	var out []string
	for _, h := range q.Headers {
		got, ok := find(wh, h.Name)
		switch {
		case !ok:
			out = append(out, fmt.Sprintf("missing %s (qBittorrent sends it, Weaver does not)", h.Name))
		case got != h.Name:
			out = append(out, fmt.Sprintf("re-cased: qBittorrent %q, Weaver %q", h.Name, got))
		}
	}
	for _, h := range wh {
		if _, ok := find(q.Headers, h.Name); !ok {
			out = append(out, fmt.Sprintf("extra %s: %q (Weaver sends it, qBittorrent does not)", h.Name, h.Value))
		}
	}
	if len(out) == 0 && !strings.EqualFold(headerNames(q.Headers), headerNames(wh)) {
		out = append(out, "reordered")
	}
	if len(out) > 0 {
		out = append(out, fmt.Sprintf("qBittorrent [%s], Weaver [%s]", headerNames(q.Headers), headerNames(w.Headers)))
	}
	return out
}

// hostForm: whether Host carries a port (the host itself differs, as the
// two clients' tracker URLs do).
func hostForm(v string, ok bool) string {
	if !ok {
		return "absent"
	}
	if _, _, err := net.SplitHostPort(v); err == nil {
		return "host:port"
	}
	return "host without port"
}

func headerValuesText(q wireAnnounce) string {
	var parts []string
	for _, name := range []string{"User-Agent", "Accept-Encoding", "Connection"} {
		v, ok := q.header(name)
		if !ok {
			v = "(absent)"
		}
		parts = append(parts, fmt.Sprintf("%s %q", name, v))
	}
	h, ok := q.header("Host")
	return strings.Join(append(parts, "Host "+hostForm(h, ok)), ", ")
}

func diffHeaderValues(q, w wireAnnounce) []string {
	if !q.HaveHeaders || !w.HaveHeaders {
		return []string{fmt.Sprintf("header lines not in the capture (qBittorrent %t, Weaver %t)", q.HaveHeaders, w.HaveHeaders)}
	}
	show := func(v string, ok bool) string {
		if !ok {
			return "absent"
		}
		return fmt.Sprintf("%q", v)
	}
	var out []string
	for _, name := range []string{"User-Agent", "Accept-Encoding", "Connection"} {
		qv, qok := q.header(name)
		wv, wok := w.header(name)
		if qok != wok || qv != wv {
			out = append(out, fmt.Sprintf("%s: qBittorrent %s, Weaver %s", name, show(qv, qok), show(wv, wok)))
		}
	}
	qh, qok := q.header("Host")
	wh, wok := w.header("Host")
	if qf, wf := hostForm(qh, qok), hostForm(wh, wok); qf != wf {
		out = append(out, fmt.Sprintf("Host: qBittorrent %s (%q), Weaver %s (%q)", qf, qh, wf, wh))
	}
	return out
}

// queryNames lists the query argument names a URL carries itself.
func queryNames(raw string) []string {
	u, err := url.Parse(raw)
	if err != nil || u.RawQuery == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(u.RawQuery, "&") {
		if name, _, _ := strings.Cut(part, "="); name != "" {
			out = append(out, name)
		}
	}
	return out
}
