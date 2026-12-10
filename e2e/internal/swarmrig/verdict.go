// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"sort"
	"strings"
)

// event is one line of `ptr-tools sniff -swarm` (services/ptr-tools).
type event struct {
	Time     string   `json:"time"`
	Kind     string   `json:"kind"`
	Conn     string   `json:"conn"`
	Src      string   `json:"src"`
	Dst      string   `json:"dst"`
	Proto    string   `json:"proto"`
	InfoHash string   `json:"info_hash"`
	KRPC     string   `json:"krpc"`
	Query    string   `json:"query"`
	Txn      string   `json:"txn"`
	Peers    []string `json:"peers"`
	MsgType  *int64   `json:"msg_type"`
	Piece    *int64   `json:"piece"`
	Method   string   `json:"method"`
	URI      string   `json:"uri"`
	TLS      string   `json:"tls"`
	SNI      string   `json:"sni"`
	Note     string   `json:"note"`
}

// readEvents reads a capture file; a line that is not JSON is skipped (a
// partly written last line).
func readEvents(path string) ([]event, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []event
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	for sc.Scan() {
		var ev event
		if json.Unmarshal(sc.Bytes(), &ev) == nil {
			out = append(out, ev)
		}
	}
	return out, sc.Err()
}

// eventsSince is the events a capture recorded after its first mark: the
// capture file is only appended to, so a leg that counts the events before
// it acts judges only what it caused.
func eventsSince(events []event, mark int) []event {
	if mark >= len(events) {
		return nil
	}
	return events[mark:]
}

func hostOf(endpoint string) string {
	h, _, err := net.SplitHostPort(endpoint)
	if err != nil {
		return endpoint
	}
	return h
}

func portOf(endpoint string) string {
	_, p, _ := net.SplitHostPort(endpoint)
	return p
}

func inNets(ip string, nets []*net.IPNet) bool {
	parsed := net.ParseIP(ip)
	for _, n := range nets {
		if parsed != nil && n.Contains(parsed) {
			return true
		}
	}
	return false
}

// ---- the closed network ----

// swarmKinds are the capture events that are BitTorrent, DHT, LSD, or a
// tracker or web seed request (HTTP).
var swarmKinds = map[string]bool{"handshake": true, "ext_handshake": true, "ut_pex": true, "ut_metadata": true, "dht": true, "lsd": true, "http_request": true}

// Contact is one destination outside the swarm network Weaver opened a flow
// to, with what is known of it.
type Contact struct {
	Proto string `json:"proto"`
	Dst   string `json:"dst"`
	Port  string `json:"port"`
	Known string `json:"known,omitempty"`
	Count int    `json:"count"`
}

// ClosedNetwork is the network verdict: Leaks are BitTorrent, DHT, tracker or
// web-seed traffic Weaver sent outside the swarm subnets (each a failure);
// Contacts is every other destination outside them Weaver opened a flow to,
// listed for the operator's decision and not a failure. known names the
// addresses the run knows (DNS resolver, usenet test servers).
func ClosedNetwork(events []event, weaverIPs []string, swarm []*net.IPNet, known map[string]string) (leaks []string, contacts []Contact) {
	own := map[string]bool{}
	for _, ip := range weaverIPs {
		own[ip] = true
	}
	byDst := map[string]*Contact{}
	for _, ev := range events {
		src, dst := hostOf(ev.Src), hostOf(ev.Dst)
		if !own[src] || own[dst] || dst == "" || inNets(dst, swarm) {
			continue
		}
		if ip := net.ParseIP(dst); ip != nil && ip.IsLoopback() {
			continue
		}
		if swarmKinds[ev.Kind] {
			leaks = append(leaks, fmt.Sprintf("%s %s -> %s %s%s", ev.Kind, ev.Src, ev.Dst, ev.Query, ev.URI))
			continue
		}
		if ev.Kind != "flow" {
			continue
		}
		key := ev.Proto + " " + ev.Dst
		c := byDst[key]
		if c == nil {
			c = &Contact{Proto: ev.Proto, Dst: dst, Port: portOf(ev.Dst), Known: known[dst]}
			byDst[key] = c
		}
		c.Count++
	}
	for _, c := range byDst {
		contacts = append(contacts, *c)
	}
	sort.Slice(contacts, func(i, j int) bool {
		if contacts[i].Dst != contacts[j].Dst {
			return contacts[i].Dst < contacts[j].Dst
		}
		return contacts[i].Port < contacts[j].Port
	})
	return leaks, contacts
}

// ---- transfers ----

// TransferEvidence is what a transfer check reads: the bytes each side
// holds, and the receiving qBittorrent's wasted bytes, ban and block log
// and main log, when the receiver is qBittorrent.
type TransferEvidence struct {
	Want       map[string]string
	Got        map[string]string
	Wasted     int64
	LogPeers   []qbtLogPeer
	LogLines   []qbtLogLine
	WeaverIP   string
	FromWeaver bool
}

// Transfer holds when every file's hash matches; when a qBittorrent took it
// from Weaver, also when it wasted no byte (no hash failure, BEP 3 piece
// check; libtorrent counts failed bytes in total_failed_bytes), banned or
// blocked nothing at Weaver's address and logged nothing naming it.
func Transfer(e TransferEvidence) error {
	var errs []error
	for path, want := range e.Want {
		if got := e.Got[path]; got != want {
			errs = append(errs, fmt.Errorf("%s: sha256 %q, want %q", path, got, want))
		}
	}
	if e.FromWeaver && e.Wasted != 0 {
		errs = append(errs, fmt.Errorf("qBittorrent wasted %d bytes taking the torrent from Weaver alone (failed hash checks or redundant blocks)", e.Wasted))
	}
	if e.WeaverIP != "" {
		for _, p := range e.LogPeers {
			if p.IP == e.WeaverIP {
				what := "banned"
				if p.Blocked {
					what = "blocked (" + p.Reason + ")"
				}
				errs = append(errs, fmt.Errorf("qBittorrent %s Weaver at %s", what, p.IP))
			}
		}
		for _, l := range e.LogLines {
			if strings.Contains(l.Message, e.WeaverIP) {
				errs = append(errs, fmt.Errorf("qBittorrent logged against Weaver: %s", l.Message))
			}
		}
	}
	return errors.Join(errs...)
}

// ---- reciprocity and fair serving ----

// Sample is one reading of a two-sided transfer: what a qBittorrent took from
// Weaver so far, by peer, and whether each side was complete then.
type Sample struct {
	FromWeaver map[string]int64 `json:"from_weaver"`
	Complete   map[string]bool  `json:"complete"`
}

// Reciprocity holds when some reading shows the qBittorrent had bytes from
// Weaver while Weaver was still incomplete: Weaver uploaded while it
// downloaded, as a libtorrent peer does (it answers requests for pieces it
// has whatever it lacks; peer_connection::incoming_request).
func Reciprocity(samples []Sample, qbtName string) error {
	for _, s := range samples {
		if s.FromWeaver[qbtName] > 0 && !s.Complete["weaver"] {
			return nil
		}
	}
	return fmt.Errorf("no reading shows %s holding bytes from Weaver before Weaver completed (%d readings)", qbtName, len(samples))
}

// FairServing holds when some reading shows every leecher had bytes from
// Weaver while none was complete: Weaver's choker served them side by side
// (libtorrent's choker rotates unchoke slots; choker.cpp).
func FairServing(samples []Sample, leechers []string) error {
	for _, s := range samples {
		ok := true
		for _, l := range leechers {
			if s.FromWeaver[l] == 0 || s.Complete[l] {
				ok = false
			}
		}
		if ok {
			return nil
		}
	}
	return fmt.Errorf("no reading shows %v all holding bytes from Weaver before any completed (%d readings)", leechers, len(samples))
}

// CapReading is the bracket the upload-cap scenario reads
// (torrent_scenarios.go scenarioUploadCap): the last reading at or below a
// quarter of the torrent, and the first reading of the whole.
type CapReading struct {
	TotalBytes  int64 `json:"total_bytes"`
	CapBps      int64 `json:"cap_bps"`
	QuarterMs   int64 `json:"quarter_ms"`
	QuarterByte int64 `json:"quarter_bytes"`
	FullMs      int64 `json:"full_ms"`
}

// UploadCap holds when the bytes after the quarter took at least as long as
// the cap allows them, with the scenario's slack: one second of burst and
// 1.25x the rate.
func UploadCap(r CapReading) error {
	measured := r.TotalBytes - r.QuarterByte
	floorMs := float64(max(measured-r.CapBps, 0)) / (1.25 * float64(r.CapBps)) * 1000
	window := r.FullMs - r.QuarterMs
	if float64(window) < floorMs {
		return fmt.Errorf("%d bytes uploaded within %d ms under a %d B/s upload limit; at the limit they take at least %.0f ms", measured, window, r.CapBps, floorMs)
	}
	return nil
}

// ---- PEX ----

// PEXLearned holds when the capture shows `from` sending `to` a ut_pex
// message that adds `learned` (BEP 11), and `to` then opening a TCP
// connection to it.
func PEXLearned(events []event, from, to, learned string) error {
	sawPEX := false
	for _, ev := range events {
		if ev.Kind == "ut_pex" && hostOf(ev.Src) == from && hostOf(ev.Dst) == to {
			for _, p := range ev.Peers {
				if p == learned {
					sawPEX = true
				}
			}
		}
		if sawPEX && ev.Kind == "flow" && ev.Proto == "tcp" && hostOf(ev.Src) == to && ev.Dst == learned {
			return nil
		}
	}
	if !sawPEX {
		return fmt.Errorf("no ut_pex message from %s to %s adds %s", from, to, learned)
	}
	return fmt.Errorf("%s never opened a connection to %s after %s named it in ut_pex", to, learned, from)
}

// NeverAnnounced holds when no tracker event for hash came from ip.
func NeverAnnounced(events []trackerEvent, hash, ip string) error {
	for _, e := range events {
		if strings.EqualFold(e.Infohash, hash) && e.IP == ip {
			return fmt.Errorf("the tracker saw %s announce %s (%s); PEX is not the only way it was learned", ip, hash, e.Event)
		}
	}
	return nil
}

// ---- DHT ----

// DHTFound holds when Weaver asked get_peers for hash, the answer to one of
// those queries carried the seeder, and Weaver sent announce_peer for hash.
func DHTFound(events []event, weaver, hash, seeder string) error {
	asked, found := getPeersFound(events, weaver, hash, seeder)
	announced := AnnouncedOnDHT(events, weaver, hash)
	var errs []error
	if !asked {
		errs = append(errs, fmt.Errorf("Weaver sent no get_peers for %s", hash))
	}
	if !found {
		errs = append(errs, fmt.Errorf("no get_peers answer to Weaver carried %s", seeder))
	}
	if !announced {
		errs = append(errs, fmt.Errorf("Weaver sent no announce_peer for %s", hash))
	}
	return errors.Join(errs...)
}

// DHTPeerFound holds when Weaver asked get_peers for hash and an answer to
// Weaver carried peer. Unlike DHTFound it asks nothing of Weaver's own
// announce: with more than eight nodes, which ones an announce_peer reaches
// depends on the nodes' random ids (each side announces to its eight
// closest).
func DHTPeerFound(events []event, weaver, hash, peer string) error {
	asked, found := getPeersFound(events, weaver, hash, peer)
	var errs []error
	if !asked {
		errs = append(errs, fmt.Errorf("Weaver sent no get_peers for %s", hash))
	}
	if !found {
		errs = append(errs, fmt.Errorf("no get_peers answer to Weaver carried %s", peer))
	}
	return errors.Join(errs...)
}

// getPeersFound reports whether Weaver sent get_peers for hash, and whether
// the answer to one of those queries (same node, same transaction id)
// carried peer. An answer is tied to its query, so a peer list Weaver was
// sent for another hash, or before the events given, does not count.
func getPeersFound(events []event, weaver, hash, peer string) (asked, found bool) {
	queries := map[string]bool{}
	for _, ev := range events {
		if ev.Kind != "dht" {
			continue
		}
		if hostOf(ev.Src) == weaver && ev.KRPC == "q" && ev.Query == "get_peers" && ev.InfoHash == hash {
			asked = true
			queries[ev.Dst+"|"+ev.Txn] = true
		}
		if hostOf(ev.Dst) == weaver && ev.KRPC == "r" && queries[ev.Src+"|"+ev.Txn] && slices.Contains(ev.Peers, peer) {
			found = true
		}
	}
	return asked, found
}

// AnnouncedOnDHT reports whether the capture shows src sending announce_peer
// for hash to any node: src's DHT took the torrent on.
func AnnouncedOnDHT(events []event, src, hash string) bool {
	for _, ev := range events {
		if ev.Kind == "dht" && ev.KRPC == "q" && ev.Query == "announce_peer" && ev.InfoHash == hash && hostOf(ev.Src) == src {
			return true
		}
	}
	return false
}

// WeaverListensOn holds when Weaver's saved torrent settings name want as
// the first route's listen port and the environment pins it there
// (WEAVER_TORRENT_PORT). Without the pin Weaver draws a port at random on a
// fresh database, and every peer list, bootstrap list and probe that names
// Weaver at want reaches a closed port.
func WeaverListensOn(basePort int, pinned bool, want int) error {
	if basePort != want || !pinned {
		return fmt.Errorf("Weaver's torrent listen port is %d (pinned %v), want %d pinned: docker-compose.swarm.yml sets WEAVER_TORRENT_PORT for the weaver service", basePort, pinned, want)
	}
	return nil
}

// DHTFromPort holds when every KRPC datagram src's host sent left from
// port: a DHT node bound elsewhere answers no one who names it at port.
func DHTFromPort(events []event, src, port string) error {
	for _, ev := range events {
		if ev.Kind == "dht" && hostOf(ev.Src) == src && portOf(ev.Src) != port {
			return fmt.Errorf("%s sends KRPC from %s, not from port %s", src, ev.Src, port)
		}
	}
	return nil
}

// ProbesAnswered is the queries of probes (query name to transaction id,
// hex) that weaver answered to asker: a response from weaver to asker's host
// carrying the probe's transaction id (BEP 5). Another node's query and its
// answer do not count.
func ProbesAnswered(events []event, weaver, asker string, probes []krpcProbe) map[string]bool {
	byTxn := map[string]string{}
	for _, p := range probes {
		byTxn[p.txn] = p.query
	}
	answered := map[string]bool{}
	for _, ev := range events {
		if ev.Kind != "dht" || ev.KRPC != "r" || hostOf(ev.Src) != weaver || hostOf(ev.Dst) != asker {
			continue
		}
		if q, ok := byTxn[ev.Txn]; ok {
			answered[q] = true
		}
	}
	return answered
}

// ---- metadata, encryption, SSL ----

// MetadataServed holds when the capture shows `from` sending `to` a
// ut_metadata data message (msg_type 1, BEP 9).
func MetadataServed(events []event, from, to string) error {
	for _, ev := range events {
		if ev.Kind == "ut_metadata" && hostOf(ev.Src) == from && hostOf(ev.Dst) == to && ev.MsgType != nil && *ev.MsgType == 1 {
			return nil
		}
	}
	return fmt.Errorf("no ut_metadata data message from %s to %s", from, to)
}

// Encrypted holds when a and b opened at least one connection with an MSE
// stream (the sniffer's "opaque") and none with a plaintext BitTorrent
// handshake: a peer that requires encryption accepts nothing else.
func Encrypted(events []event, a, b string) error {
	var opaque int
	for _, ev := range pairEvents(events, a, b) {
		switch ev.Kind {
		case "handshake":
			return fmt.Errorf("connection %s opened with a plaintext handshake", ev.Conn)
		case "opaque":
			opaque++
		}
	}
	if opaque == 0 {
		return fmt.Errorf("no connection between %s and %s opened with an encrypted stream", a, b)
	}
	return nil
}

// Plaintext holds when a and b opened at least one connection with a
// plaintext BitTorrent handshake. An MSE attempt the peer refused before it
// is allowed: a client that prefers encryption tries it first and falls back
// (libtorrent bt_peer_connection, on a failed outgoing MSE handshake with
// the policy "enabled").
func Plaintext(events []event, a, b string) error {
	for _, ev := range pairEvents(events, a, b) {
		if ev.Kind == "handshake" {
			return nil
		}
	}
	return fmt.Errorf("no connection between %s and %s opened with a plaintext handshake", a, b)
}

func pairEvents(events []event, a, b string) []event {
	var out []event
	for _, ev := range events {
		s, d := hostOf(ev.Src), hostOf(ev.Dst)
		if (s == a && d == b) || (s == b && d == a) {
			out = append(out, ev)
		}
	}
	return out
}

// TLSOnly holds when a and b exchanged at least one TLS handshake and no
// BitTorrent handshake in the clear.
func TLSOnly(events []event, a, b string) error {
	tls := false
	for _, ev := range pairEvents(events, a, b) {
		if ev.Kind == "handshake" {
			return fmt.Errorf("a BitTorrent handshake in the clear between %s and %s (%s)", a, b, ev.Conn)
		}
		if ev.Kind == "tls" {
			tls = true
		}
	}
	if !tls {
		return fmt.Errorf("no TLS handshake between %s and %s", a, b)
	}
	return nil
}

// ---- leaving, verified data ----

// LeftCleanly holds when the tracker holds Weaver's `stopped` for hash and
// qBittorrent's peer list no longer holds Weaver.
func LeftCleanly(events []trackerEvent, hash, weaver string, peers map[string]qbtPeer) error {
	var errs []error
	stopped := false
	for _, e := range events {
		if strings.EqualFold(e.Infohash, hash) && e.IP == weaver && e.Event == "stopped" {
			stopped = true
		}
	}
	if !stopped {
		errs = append(errs, fmt.Errorf("the tracker holds no stopped from Weaver for %s", hash))
	}
	for key, p := range peers {
		if p.IP == weaver {
			errs = append(errs, fmt.Errorf("qBittorrent still lists Weaver as %s", key))
		}
	}
	return errors.Join(errs...)
}

// VerifiedOnly holds when the leecher completed every piece but the damaged
// ones (pieceStates 2 is "have"), holds none of the damaged ones, wasted no
// byte and banned nobody at Weaver's address.
func VerifiedOnly(states []int, damaged map[int]bool, wasted int64, bans []qbtLogPeer, weaver string) error {
	var errs []error
	for i, s := range states {
		if damaged[i] && s == 2 {
			errs = append(errs, fmt.Errorf("the leecher completed damaged piece %d from Weaver", i))
		}
	}
	if wasted != 0 {
		errs = append(errs, fmt.Errorf("the leecher wasted %d bytes: Weaver sent data that failed its hash", wasted))
	}
	for _, b := range bans {
		if b.IP == weaver {
			errs = append(errs, fmt.Errorf("the leecher banned or blocked Weaver (%s)", b.Reason))
		}
	}
	return errors.Join(errs...)
}

// AllButDamaged reports whether a leecher holds every piece but the damaged.
func AllButDamaged(states []int, damaged map[int]bool) bool {
	if len(states) == 0 {
		return false
	}
	for i, s := range states {
		if !damaged[i] && s != 2 {
			return false
		}
	}
	return true
}

// TLSRefused holds when a TLS connection between a and b was opened by
// `opener` and closed, and nothing in the clear passed between them: the
// peer with a certificate from another root was refused. A refused peer
// moves no byte of the torrent, which the caller reads from the client.
func TLSRefused(events []event, opener, other string) error {
	var hello, closed bool
	conns := map[string]bool{}
	for _, ev := range pairEvents(events, opener, other) {
		switch ev.Kind {
		case "handshake":
			return fmt.Errorf("a BitTorrent handshake in the clear between %s and %s (%s)", opener, other, ev.Conn)
		case "tls":
			if hostOf(ev.Src) == opener && ev.TLS == "client_hello" {
				hello = true
				conns[ev.Conn] = true
			}
		case "tls_close":
			if conns[ev.Conn] {
				closed = true
			}
		}
	}
	if !hello {
		return fmt.Errorf("%s sent %s no TLS client hello", opener, other)
	}
	if !closed {
		return fmt.Errorf("no TLS connection %s opened to %s has closed", opener, other)
	}
	return nil
}
