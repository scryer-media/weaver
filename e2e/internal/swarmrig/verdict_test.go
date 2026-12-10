// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const (
	wIP  = "172.30.0.2"
	aIP  = "172.30.0.3"
	bIP  = "172.30.0.4"
	cIP  = "172.30.0.5"
	outI = "93.184.216.34"
)

func swarmNets(t *testing.T) []*net.IPNet {
	_, n, err := net.ParseCIDR("172.30.0.0/16")
	if err != nil {
		t.Fatal(err)
	}
	return []*net.IPNet{n}
}

func ep(ip string, port int) string { return net.JoinHostPort(ip, itoa(port)) }

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

func i64(v int64) *int64 { return &v }

func TestClosedNetwork(t *testing.T) {
	nets := swarmNets(t)
	weaverIPs := []string{wIP, "10.89.0.7"}
	clean := []event{
		{Kind: "flow", Proto: "tcp", Src: ep(wIP, 40000), Dst: ep(aIP, 6881)},
		{Kind: "handshake", Src: ep(wIP, 40000), Dst: ep(aIP, 6881)},
		{Kind: "dht", KRPC: "q", Src: ep(wIP, 6881), Dst: ep(bIP, 6881)},
		{Kind: "flow", Proto: "udp", Src: ep("10.89.0.7", 50000), Dst: ep("127.0.0.11", 53)},
		{Kind: "flow", Proto: "tcp", Src: ep("10.89.0.7", 40001), Dst: ep("10.89.0.3", 119)},
		{Kind: "flow", Proto: "tcp", Src: ep("10.89.0.7", 40002), Dst: ep(outI, 443)},
		{Kind: "flow", Proto: "tcp", Src: ep("10.89.0.7", 40003), Dst: ep(outI, 443)},
		// The harness opening a connection to Weaver is not Weaver's contact.
		{Kind: "flow", Proto: "tcp", Src: ep("10.89.0.1", 50000), Dst: ep("10.89.0.7", 9090)},
	}
	leaks, contacts := ClosedNetwork(clean, weaverIPs, nets, map[string]string{"10.89.0.3": "nntp"})
	if len(leaks) != 0 {
		t.Fatalf("leaks %v", leaks)
	}
	if len(contacts) != 2 || contacts[0].Dst != "10.89.0.3" || contacts[0].Known != "nntp" || contacts[1].Dst != outI || contacts[1].Count != 2 || contacts[1].Port != "443" {
		t.Fatalf("contacts %+v", contacts)
	}
	leaky := append(clean,
		event{Kind: "dht", KRPC: "q", Query: "find_node", Src: ep("10.89.0.7", 6881), Dst: ep("67.215.246.10", 6881)},
		event{Kind: "http_request", URI: "/announce?info_hash=x", Src: ep("10.89.0.7", 40009), Dst: ep(outI, 80)},
	)
	if leaks, _ := ClosedNetwork(leaky, weaverIPs, nets, nil); len(leaks) != 2 {
		t.Fatalf("leaks %v, want the DHT query and the announce", leaks)
	}
}

func TestTransfer(t *testing.T) {
	ok := TransferEvidence{Want: map[string]string{"a": "1"}, Got: map[string]string{"a": "1"}, WeaverIP: wIP, FromWeaver: true,
		LogPeers: []qbtLogPeer{{IP: bIP, Reason: "other"}}, LogLines: []qbtLogLine{{Message: "Added torrent"}}}
	if err := Transfer(ok); err != nil {
		t.Fatal(err)
	}
	bad := ok
	bad.Got = map[string]string{"a": "2"}
	bad.Wasted = 16384
	bad.LogPeers = []qbtLogPeer{{IP: wIP}}
	bad.LogLines = []qbtLogLine{{Message: "peer " + wIP + " protocol error"}}
	err := Transfer(bad)
	for _, want := range []string{"sha256", "wasted", "banned", "logged"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("verdict %v lacks %q", err, want)
		}
	}
}

func TestReciprocityAndFairServing(t *testing.T) {
	good := []Sample{
		{FromWeaver: map[string]int64{"qbt-a": 0}, Complete: map[string]bool{}},
		{FromWeaver: map[string]int64{"qbt-a": 65536}, Complete: map[string]bool{"weaver": false}},
	}
	if err := Reciprocity(good, "qbt-a"); err != nil {
		t.Fatal(err)
	}
	late := []Sample{{FromWeaver: map[string]int64{"qbt-a": 65536}, Complete: map[string]bool{"weaver": true}}}
	if Reciprocity(late, "qbt-a") == nil {
		t.Fatal("bytes seen only after Weaver completed passed")
	}
	fair := []Sample{{FromWeaver: map[string]int64{"b": 1, "c": 1}, Complete: map[string]bool{}}}
	if err := FairServing(fair, []string{"b", "c"}); err != nil {
		t.Fatal(err)
	}
	serial := []Sample{
		{FromWeaver: map[string]int64{"b": 1}, Complete: map[string]bool{}},
		{FromWeaver: map[string]int64{"b": 9, "c": 1}, Complete: map[string]bool{"b": true}},
	}
	if FairServing(serial, []string{"b", "c"}) == nil {
		t.Fatal("one leecher served to completion before the other passed")
	}
}

func TestUploadCap(t *testing.T) {
	// 6 MiB after the quarter under 1 MiB/s: at least (6-1)/1.25 = 4 s.
	r := CapReading{TotalBytes: 8 << 20, CapBps: 1 << 20, QuarterMs: 1000, QuarterByte: 2 << 20, FullMs: 5100}
	if err := UploadCap(r); err != nil {
		t.Fatal(err)
	}
	r.FullMs = 3000
	if UploadCap(r) == nil {
		t.Fatal("6 MiB in 2 s passed a 1 MiB/s cap")
	}
}

func TestPEXLearned(t *testing.T) {
	c := ep(cIP, 6881)
	events := []event{
		{Kind: "ut_pex", Src: ep(aIP, 6881), Dst: ep(wIP, 40000), Peers: []string{c}},
		{Kind: "flow", Proto: "tcp", Src: ep(wIP, 40001), Dst: c},
	}
	if err := PEXLearned(events, aIP, wIP, c); err != nil {
		t.Fatal(err)
	}
	if PEXLearned(events[1:], aIP, wIP, c) == nil {
		t.Fatal("a connection with no ut_pex before it passed")
	}
	if PEXLearned([]event{events[1], events[0]}, aIP, wIP, c) == nil {
		t.Fatal("a connection opened before the ut_pex passed")
	}
	if err := NeverAnnounced([]trackerEvent{{Infohash: "AB", IP: aIP}}, "ab", cIP); err != nil {
		t.Fatal(err)
	}
	if NeverAnnounced([]trackerEvent{{Infohash: "AB", IP: cIP}}, "ab", cIP) == nil {
		t.Fatal("an announce from the PEX-learned peer passed")
	}
}

func TestDHT(t *testing.T) {
	h := "0123456789abcdef0123456789abcdef01234567"
	events := []event{
		{Kind: "dht", KRPC: "q", Query: "ping", Txn: "01", Src: ep(aIP, 6881), Dst: ep(wIP, 6881)},
		{Kind: "dht", KRPC: "r", Txn: "01", Src: ep(wIP, 6881), Dst: ep(aIP, 6881)},
		{Kind: "dht", KRPC: "q", Query: "find_node", Txn: "02", Src: ep(aIP, 6881), Dst: ep(wIP, 6881)},
		{Kind: "dht", KRPC: "q", Query: "get_peers", Txn: "03", InfoHash: h, Src: ep(wIP, 6881), Dst: ep(aIP, 6881)},
		{Kind: "dht", KRPC: "r", Txn: "03", Peers: []string{ep(aIP, 6881)}, Src: ep(aIP, 6881), Dst: ep(wIP, 6881)},
		{Kind: "dht", KRPC: "q", Query: "announce_peer", Txn: "04", InfoHash: h, Src: ep(wIP, 6881), Dst: ep(aIP, 6881)},
	}
	if err := DHTFound(events, wIP, h, ep(aIP, 6881)); err != nil {
		t.Fatal(err)
	}
	if DHTFound(events[:5], wIP, h, ep(aIP, 6881)) == nil {
		t.Fatal("no announce_peer passed")
	}
}

func TestProbesAnswered(t *testing.T) {
	probes := []krpcProbe{{"ping", "7070"}, {"find_node", "666e"}, {"get_peers", "6770"}}
	events := []event{
		// The gate's ping, answered by Weaver with its id.
		{Kind: "dht", KRPC: "q", Query: "ping", Txn: "7070", Src: ep(cIP, 40000), Dst: ep(wIP, 6881)},
		{Kind: "dht", KRPC: "r", Txn: "7070", Src: ep(wIP, 6881), Dst: ep(cIP, 40000)},
		// Another node's find_node, answered: not the gate's.
		{Kind: "dht", KRPC: "q", Query: "find_node", Txn: "666e", Src: ep(aIP, 6881), Dst: ep(wIP, 6881)},
		{Kind: "dht", KRPC: "r", Txn: "666e", Src: ep(wIP, 6881), Dst: ep(aIP, 6881)},
		// The gate's get_peers, answered by another node, not by Weaver.
		{Kind: "dht", KRPC: "r", Txn: "6770", Src: ep(bIP, 6881), Dst: ep(cIP, 40001)},
		// Weaver answers the gate under a transaction id no probe used.
		{Kind: "dht", KRPC: "r", Txn: "0001", Src: ep(wIP, 6881), Dst: ep(cIP, 40002)},
	}
	got := ProbesAnswered(events, wIP, cIP, probes)
	if !reflect.DeepEqual(got, map[string]bool{"ping": true}) {
		t.Fatalf("answered %v: want ping only", got)
	}
	events = append(events,
		event{Kind: "dht", KRPC: "r", Txn: "666e", Src: ep(wIP, 6881), Dst: ep(cIP, 40003)},
		event{Kind: "dht", KRPC: "r", Txn: "6770", Src: ep(wIP, 6881), Dst: ep(cIP, 40001)},
	)
	if got := ProbesAnswered(events, wIP, cIP, probes); len(got) != len(probes) {
		t.Fatalf("answered %v: want all three", got)
	}
}

func TestDHTFromPort(t *testing.T) {
	events := []event{
		{Kind: "dht", KRPC: "q", Query: "find_node", Src: ep(wIP, 6881), Dst: ep(aIP, 6881)},
		{Kind: "dht", KRPC: "q", Query: "find_node", Src: ep(aIP, 6881), Dst: ep(wIP, 6881)},
		{Kind: "flow", Proto: "tcp", Src: ep(wIP, 50000), Dst: ep(aIP, 6881)},
	}
	if err := DHTFromPort(events, wIP, "6881"); err != nil {
		t.Fatal(err)
	}
	events = append(events, event{Kind: "dht", KRPC: "q", Query: "get_peers", Src: ep(wIP, 27128), Dst: ep(aIP, 6881)})
	if DHTFromPort(events, wIP, "6881") == nil {
		t.Fatal("KRPC from another port passed")
	}
}

func TestWeaverListensOn(t *testing.T) {
	if err := WeaverListensOn(6881, true, 6881); err != nil {
		t.Fatal(err)
	}
	if WeaverListensOn(27128, false, 6881) == nil {
		t.Fatal("a drawn port passed")
	}
	if WeaverListensOn(6881, false, 6881) == nil {
		t.Fatal("an unpinned port passed: a save could move it")
	}
	if WeaverListensOn(6882, true, 6881) == nil {
		t.Fatal("a port pinned elsewhere passed")
	}
}

func TestStreamVerdicts(t *testing.T) {
	enc := []event{{Kind: "opaque", Conn: "x", Src: ep(wIP, 1), Dst: ep(bIP, 6881)}}
	plain := []event{{Kind: "handshake", Conn: "y", Src: ep(bIP, 6881), Dst: ep(wIP, 1)}}
	if Encrypted(enc, wIP, bIP) != nil || Encrypted(append(enc, plain...), wIP, bIP) == nil || Encrypted(nil, wIP, bIP) == nil {
		t.Fatal("encrypted verdict")
	}
	// A refused MSE attempt before the plaintext handshake is the fallback.
	if Plaintext(plain, wIP, bIP) != nil || Plaintext(append(enc, plain...), wIP, bIP) != nil || Plaintext(enc, wIP, bIP) == nil {
		t.Fatal("plaintext verdict")
	}
	hello := event{Kind: "tls", TLS: "client_hello", Conn: "k", Src: ep(cIP, 1), Dst: ep(wIP, 4443)}
	closed := event{Kind: "tls_close", Conn: "k", Src: ep(wIP, 4443), Dst: ep(cIP, 1)}
	if TLSRefused([]event{hello, closed}, cIP, wIP) != nil {
		t.Fatal("a closed TLS attempt is a refusal")
	}
	if TLSRefused([]event{hello}, cIP, wIP) == nil || TLSRefused([]event{hello, closed}, wIP, cIP) == nil {
		t.Fatal("an open connection, or one the other side opened, passed")
	}
	if TLSRefused([]event{hello, closed, {Kind: "handshake", Src: ep(cIP, 2), Dst: ep(wIP, 6881)}}, cIP, wIP) == nil {
		t.Fatal("a cleartext handshake passed")
	}
	tls := []event{{Kind: "tls", TLS: "client_hello", Src: ep(wIP, 1), Dst: ep(aIP, 4443)}}
	if TLSOnly(tls, wIP, aIP) != nil || TLSOnly(append(tls, plain[0]), wIP, bIP) == nil || TLSOnly(append(tls, event{Kind: "handshake", Src: ep(aIP, 4443), Dst: ep(wIP, 1)}), wIP, aIP) == nil {
		t.Fatal("TLS verdict")
	}
	md := []event{{Kind: "ut_metadata", MsgType: i64(1), Src: ep(wIP, 6881), Dst: ep(cIP, 1)}}
	if MetadataServed(md, wIP, cIP) != nil || MetadataServed([]event{{Kind: "ut_metadata", MsgType: i64(0), Src: ep(wIP, 6881), Dst: ep(cIP, 1)}}, wIP, cIP) == nil {
		t.Fatal("metadata verdict")
	}
}

func TestLeftCleanlyAndVerifiedOnly(t *testing.T) {
	ev := []trackerEvent{{Infohash: "ab", IP: wIP, Event: "stopped"}}
	if err := LeftCleanly(ev, "AB", wIP, map[string]qbtPeer{"x": {IP: bIP}}); err != nil {
		t.Fatal(err)
	}
	if LeftCleanly(nil, "ab", wIP, map[string]qbtPeer{"y": {IP: wIP}}) == nil {
		t.Fatal("no stopped and Weaver still listed passed")
	}
	damaged := map[int]bool{2: true}
	states := []int{2, 2, 0, 2}
	if !AllButDamaged(states, damaged) || AllButDamaged([]int{2, 1, 0, 2}, damaged) {
		t.Fatal("AllButDamaged")
	}
	if err := VerifiedOnly(states, damaged, 0, nil, wIP); err != nil {
		t.Fatal(err)
	}
	if VerifiedOnly([]int{2, 2, 2, 2}, damaged, 262144, []qbtLogPeer{{IP: wIP}}, wIP) == nil {
		t.Fatal("a completed damaged piece passed")
	}
}

func TestTransmissionVerdicts(t *testing.T) {
	// A torrent_get answer, as JSON-RPC 2.0 returns it.
	raw := []byte(`{"jsonrpc":"2.0","result":{"torrents":[{"hash_string":"ab","status":6,"error":0,"error_string":"",` +
		`"percent_done":1,"have_valid":5242880,"corrupt_ever":0,"uploaded_ever":0,"downloaded_ever":5242880,` +
		`"peers":[{"address":"` + wIP + `","port":6881,"flag_str":"DEI","is_encrypted":true,"is_incoming":false,"rate_to_client":524288,"rate_to_peer":0}]}]},"id":3}`)
	var out struct {
		Torrents []trTorrent `json:"torrents"`
	}
	if err := decodeTransmission("torrent_get", raw, &out); err != nil || len(out.Torrents) != 1 {
		t.Fatalf("decode: %v %+v", err, out)
	}
	r := newTransmissionReading()
	r.observe(&out.Torrents[0])
	if err := TransmissionTook(r, wIP); err != nil {
		t.Fatalf("a complete take with Weaver sending failed: %v", err)
	}
	if err := TransmissionTook(r, "172.30.0.99"); err == nil {
		t.Fatal("a take with no byte from that address passed")
	}
	bad := r
	bad.Corrupt = 16384
	if err := TransmissionTook(bad, wIP); err == nil {
		t.Fatal("a take with corrupt bytes passed")
	}
	bad = r
	bad.Complete = false
	if err := TransmissionTook(bad, wIP); err == nil {
		t.Fatal("an incomplete take passed")
	}
	// A later read where Weaver has gone keeps what was seen.
	r.observe(&trTorrent{PercentDone: 1, UploadedEver: 4096})
	if err := TransmissionTook(r, wIP); err != nil {
		t.Fatalf("a reading lost an earlier peer: %v", err)
	}
	if err := TransmissionSent(r); err != nil {
		t.Fatalf("a seed that uploaded failed: %v", err)
	}
	if err := TransmissionSent(TransmissionReading{Complete: true}); err == nil {
		t.Fatal("a seed that uploaded nothing passed")
	}

	if err := decodeTransmission("torrent_add", []byte(`{"jsonrpc":"2.0","error":{"code":3,"message":"invalid argument","data":{"error_string":"x"}},"id":1}`), nil); err == nil {
		t.Fatal("a JSON-RPC error decoded as success")
	}
}

func TestTransmissionSettings(t *testing.T) {
	run := t.TempDir()
	if err := writeTransmissionConfigs(run); err != nil {
		t.Fatal(err)
	}
	read := func(dir string) map[string]any {
		raw, err := os.ReadFile(filepath.Join(run, dir, "settings.json"))
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	common := map[string]any{
		"peer-port": float64(transmissionPort), "peer-port-random-on-start": false,
		"port-forwarding-enabled": false, "dht-enabled": true, "lpd-enabled": false,
		"utp-enabled": false, "tcp-enabled": true, "encryption": float64(1),
		"blocklist-enabled": false, "blocklist-updates-enabled": false, "blocklist-url": "",
		"default-trackers": "",
		"rpc-enabled":      true, "rpc-bind-address": "0.0.0.0", "rpc-port": float64(transmissionRPCPort),
		"rpc-authentication-required": false, "rpc-whitelist-enabled": false, "rpc-host-whitelist-enabled": false,
	}
	check := func(dir string, extra map[string]any) {
		got := read(dir)
		for _, want := range []map[string]any{common, extra} {
			for k, v := range want {
				if got[k] != v {
					t.Errorf("%s: %s = %v, want %v", dir, k, got[k], v)
				}
			}
		}
		// The public address lookup has nowhere to go: both lists are
		// present and empty (an absent key would keep the default URLs).
		for _, k := range []string{"ip_endpoints_ipv4", "ip_endpoints_ipv6"} {
			list, ok := got[k].([]any)
			if !ok || len(list) != 0 {
				t.Errorf("%s: %s = %#v, want an empty list", dir, k, got[k])
			}
		}
		// No value names a host: nothing it reads sends it outside the swarm.
		for k, v := range got {
			if s, ok := v.(string); ok && strings.Contains(s, ".") && k != "rpc-bind-address" {
				t.Errorf("%s: %s names %q", dir, k, s)
			}
		}
	}
	check(dirTrCfg, map[string]any{"pex-enabled": true, "download-dir": transmissionDownloads})
	for i := 1; i <= dhtNodes; i++ {
		check(dhtNodeConfigDir(i), map[string]any{"pex-enabled": false, "download-dir": dhtNodeDownloads})
	}
}

func TestDHTBootstrapFiles(t *testing.T) {
	if dhtNodes != 8 {
		t.Fatalf("dhtNodes = %d; the gate sizes the DHT at 8 extra nodes (3 + N >= 9, with two to spare)", dhtNodes)
	}
	run := t.TempDir()
	if err := writeTransmissionConfigs(run); err != nil {
		t.Fatal(err)
	}
	lines := func(dir string) []string {
		raw, err := os.ReadFile(filepath.Join(run, dir, "dht.bootstrap"))
		if err != nil {
			t.Fatal(err)
		}
		return strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	}
	// tr-dht.cc reads "host port" per line.
	peer := lines(dirTrCfg)
	want := []string{"weaver 6881", "swarm-qbt-a 6881", "swarm-qbt-b 6881"}
	for i := 1; i <= dhtNodes; i++ {
		want = append(want, fmt.Sprintf("swarm-dht-%d 6881", i))
	}
	if !reflect.DeepEqual(peer, want) {
		t.Fatalf("the peer's dht.bootstrap is %q, want %q", peer, want)
	}
	if len(peer) < 9 {
		t.Fatalf("the peer bootstraps from %d nodes; Poor needs more than 8", len(peer))
	}
	for i := 1; i <= dhtNodes; i++ {
		got := lines(dhtNodeConfigDir(i))
		self := fmt.Sprintf("swarm-dht-%d 6881", i)
		if slices.Contains(got, self) {
			t.Errorf("node %d bootstraps from itself", i)
		}
		for _, w := range []string{"swarm-transmission 6881", "weaver 6881", "swarm-qbt-a 6881", "swarm-qbt-b 6881"} {
			if !slices.Contains(got, w) {
				t.Errorf("node %d's dht.bootstrap lacks %q: %q", i, w, got)
			}
		}
		if len(got) != 4+dhtNodes-1 {
			t.Errorf("node %d bootstraps from %d nodes, want %d", i, len(got), 4+dhtNodes-1)
		}
	}
	if got := dhtBootstrap([]string{"a:1", "not a node", "b:2"}); got != "a 1\nb 2\n" {
		t.Fatalf("dhtBootstrap = %q", got)
	}
	if got := extraBootstrapNodes(); got != "swarm-dht-1:6881,swarm-dht-2:6881" {
		t.Fatalf("extraBootstrapNodes = %q", got)
	}
	if got := weaverSettings()["dhtBootstrapNodes"]; got != "swarm-qbt-a:6881,swarm-qbt-b:6881,swarm-dht-1:6881,swarm-dht-2:6881" {
		t.Fatalf("Weaver's DHT bootstrap nodes = %v", got)
	}
}

func TestTransmissionDHTVerdicts(t *testing.T) {
	h := "0123456789abcdef0123456789abcdef01234567"
	tIP := "172.30.0.20"
	events := []event{
		{Kind: "dht", KRPC: "q", Query: "get_peers", Txn: "07", InfoHash: h, Src: ep(wIP, 6881), Dst: ep("172.30.0.31", 6881)},
		{Kind: "dht", KRPC: "r", Txn: "07", Peers: []string{ep(tIP, 6881)}, Src: ep("172.30.0.31", 6881), Dst: ep(wIP, 6881)},
		{Kind: "dht", KRPC: "q", Query: "announce_peer", Txn: "08", InfoHash: h, Src: ep(tIP, 6881), Dst: ep("172.30.0.32", 6881)},
	}
	if err := DHTPeerFound(events, wIP, h, ep(tIP, 6881)); err != nil {
		t.Fatalf("Weaver's get_peers answered with Transmission failed: %v", err)
	}
	if DHTPeerFound(events[:1], wIP, h, ep(tIP, 6881)) == nil {
		t.Fatal("a get_peers with no answer carrying Transmission passed")
	}
	if DHTPeerFound(events[1:], wIP, h, ep(tIP, 6881)) == nil {
		t.Fatal("an answer with no get_peers from Weaver for the hash passed")
	}
	if DHTPeerFound(events, wIP, "ff"+h[2:], ep(tIP, 6881)) == nil {
		t.Fatal("a get_peers for another hash passed")
	}
	// An answer carrying Transmission to another of Weaver's queries (an
	// earlier check's, or another hash's) is not an answer for h.
	other := []event{
		{Kind: "dht", KRPC: "q", Query: "get_peers", Txn: "05", InfoHash: "ff" + h[2:], Src: ep(wIP, 6881), Dst: ep("172.30.0.31", 6881)},
		{Kind: "dht", KRPC: "r", Txn: "05", Peers: []string{ep(tIP, 6881)}, Src: ep("172.30.0.31", 6881), Dst: ep(wIP, 6881)},
		events[0],
		{Kind: "dht", KRPC: "r", Txn: "07", Src: ep("172.30.0.31", 6881), Dst: ep(wIP, 6881)},
	}
	if DHTPeerFound(other, wIP, h, ep(tIP, 6881)) == nil {
		t.Fatal("an answer to a get_peers for another hash passed")
	}
	if got := eventsSince(events, 2); len(got) != 1 || got[0].Query != "announce_peer" {
		t.Fatalf("eventsSince(2) = %v", got)
	}
	if got := eventsSince(events, 9); len(got) != 0 {
		t.Fatalf("eventsSince past the end = %v", got)
	}
	if !AnnouncedOnDHT(events, tIP, h) || AnnouncedOnDHT(events, wIP, h) || AnnouncedOnDHT(events, tIP, "ff"+h[2:]) {
		t.Fatal("AnnouncedOnDHT")
	}

	raw := []byte(`{"jsonrpc":"2.0","result":{"torrents":[{"hash_string":"ab","percent_done":1,"corrupt_ever":0,` +
		`"peers_from":{"from_cache":0,"from_dht":1,"from_incoming":0,"from_lpd":0,"from_ltep":0,"from_pex":0,"from_tracker":0},` +
		`"peers":[{"address":"` + wIP + `","port":6881,"flag_str":"DEH","rate_to_client":524288}]}]},"id":4}`)
	var out struct {
		Torrents []trTorrent `json:"torrents"`
	}
	if err := decodeTransmission("torrent_get", raw, &out); err != nil || len(out.Torrents) != 1 {
		t.Fatalf("decode: %v %+v", err, out)
	}
	r := newTransmissionReading()
	r.observe(&out.Torrents[0])
	if err := TransmissionFoundOnDHT(r, wIP); err != nil {
		t.Fatalf("a DHT-found Weaver failed: %v", err)
	}
	// Flags gather across readings; a later reading without Weaver keeps H.
	r.observe(&trTorrent{PercentDone: 1, Peers: []trPeer{{Address: wIP, FlagStr: "UI"}}})
	if r.Flags[wIP] != "DEHUI" {
		t.Fatalf("flags %q, want DEHUI", r.Flags[wIP])
	}
	incoming := newTransmissionReading()
	incoming.observe(&trTorrent{PercentDone: 1, Peers: []trPeer{{Address: wIP, FlagStr: "DEI"}}})
	if TransmissionFoundOnDHT(incoming, wIP) == nil {
		t.Fatal("a Weaver that connected in, never found on the DHT, passed")
	}
	pex := newTransmissionReading()
	pex.observe(&trTorrent{PercentDone: 1, Peers: []trPeer{{Address: wIP, FlagStr: "DX"}}})
	if TransmissionFoundOnDHT(pex, wIP) == nil {
		t.Fatal("a Weaver learned by PEX passed")
	}
	bad := newTransmissionReading()
	bad.observe(&out.Torrents[0])
	bad.Complete = false
	if TransmissionFoundOnDHT(bad, wIP) == nil {
		t.Fatal("an incomplete leecher passed")
	}
	bad.Complete, bad.Corrupt = true, 16384
	if TransmissionFoundOnDHT(bad, wIP) == nil {
		t.Fatal("a leecher with corrupt bytes passed")
	}
}
