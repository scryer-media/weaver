// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package main

import (
	"bytes"
	"compress/gzip"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestTorrentgenIsDeterministicAndPrivate(t *testing.T) {
	dir := t.TempDir()
	announces := map[string]string{"seeder": "http://t/aaa/announce", "client": "http://t/bbb/announce"}
	first, err := generateTorrents(dir, "x.bin", 1<<20+5, 256<<10, "seed-1", "", "", true, announces)
	if err != nil {
		t.Fatal(err)
	}
	second, err := generateTorrents(t.TempDir(), "x.bin", 1<<20+5, 256<<10, "seed-1", "", "", true, map[string]string{"other": "http://u/announce"})
	if err != nil {
		t.Fatal(err)
	}
	if first.InfoHash != second.InfoHash || first.PayloadSHA1 != second.PayloadSHA1 {
		t.Fatalf("not deterministic: %s vs %s", first.InfoHash, second.InfoHash)
	}
	if first.Pieces != 5 {
		t.Fatalf("pieces %d", first.Pieces)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "client.torrent"))
	if err != nil {
		t.Fatal(err)
	}
	value, rest, err := bdecode(raw)
	if err != nil || len(rest) != 0 {
		t.Fatalf("torrent does not decode: %v", err)
	}
	torrent := value.(map[string]any)
	if string(torrent["announce"].([]byte)) != "http://t/bbb/announce" {
		t.Fatalf("announce %q", torrent["announce"])
	}
	info := torrent["info"].(map[string]any)
	if info["private"] != int64(1) || info["piece length"] != int64(256<<10) || info["length"] != int64(1<<20+5) {
		t.Fatalf("info %v", info)
	}
	// The infohash is the SHA-1 of the info dict exactly as written.
	start := bytes.Index(raw, []byte("4:infod")) + len("4:info")
	infoBytes := raw[start : len(raw)-1]
	sum := sha1.Sum(infoBytes)
	if hex.EncodeToString(sum[:]) != first.InfoHash {
		t.Fatalf("infohash %s != sha1(info) %x", first.InfoHash, sum)
	}
	payload, _ := os.ReadFile(first.PayloadPath)
	if len(payload) != 1<<20+5 {
		t.Fatalf("payload size %d", len(payload))
	}
}

// frame builds an Ethernet/IPv4/TCP frame.
func frame(src, dst [4]byte, sport, dport uint16, seq uint32, flags byte, data []byte) []byte {
	tcp := make([]byte, 20)
	binary.BigEndian.PutUint16(tcp[0:], sport)
	binary.BigEndian.PutUint16(tcp[2:], dport)
	binary.BigEndian.PutUint32(tcp[4:], seq)
	tcp[12] = 5 << 4
	tcp[13] = flags
	tcp = append(tcp, data...)
	ip := make([]byte, 20)
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:], uint16(20+len(tcp)))
	ip[9] = 6
	copy(ip[12:], src[:])
	copy(ip[16:], dst[:])
	eth := make([]byte, 14)
	binary.BigEndian.PutUint16(eth[12:], 0x0800)
	return append(append(eth, ip...), tcp...)
}

func btHandshake(reserved [8]byte, peerID string) []byte {
	out := []byte(btProtocol)
	out = append(out, reserved[:]...)
	out = append(out, bytes.Repeat([]byte{0xab}, 20)...)
	return append(out, []byte(peerID)...)
}

func extMessage(extID byte, payload []byte) []byte {
	msg := make([]byte, 4)
	binary.BigEndian.PutUint32(msg, uint32(2+len(payload)))
	msg = append(msg, 20, extID)
	return append(msg, payload...)
}

func TestSnifferPlaintextHandshakeAndPex(t *testing.T) {
	var events []sniffEvent
	s := newSniffer([]uint16{19681}, func(ev sniffEvent) { events = append(events, ev) })
	s.nowFunc = func() time.Time { return time.Unix(0, 0) }
	a, b := [4]byte{10, 0, 0, 2}, [4]byte{10, 0, 0, 3}

	s.handleFrame(frame(a, b, 40000, 19681, 100, 0x02, nil))
	s.handleFrame(frame(b, a, 19681, 40000, 500, 0x12, nil))

	var reserved [8]byte
	reserved[5] = 0x10
	reserved[7] = 0x04
	client := append(btHandshake(reserved, "-WV0100-000000000001"),
		extMessage(0, []byte("d1:md6:ut_pexi1eee"))...)
	// Split across two segments to exercise reassembly.
	s.handleFrame(frame(a, b, 40000, 19681, 101, 0x18, client[:30]))
	s.handleFrame(frame(a, b, 40000, 19681, 101+30, 0x18, client[30:]))

	server := append(btHandshake(reserved, "-qB5230-000000000002"),
		extMessage(0, []byte("d1:md6:ut_pexi3ee1:v4:qBite"))...)
	// A piece message the parser must skip, then a ut_pex sent by the client
	// with the id the server assigned (3).
	piece := make([]byte, 4)
	binary.BigEndian.PutUint32(piece, 1+8+16)
	piece = append(piece, 7)
	piece = append(piece, make([]byte, 24)...)
	server = append(server, piece...)
	s.handleFrame(frame(b, a, 19681, 40000, 501, 0x18, server))
	s.handleFrame(frame(a, b, 40000, 19681, 101+uint32(len(client)), 0x18, extMessage(3, []byte("d5:added0:e"))))

	kinds := []string{}
	for _, ev := range events {
		kinds = append(kinds, ev.Kind)
	}
	want := "[handshake ext_handshake handshake ext_handshake ut_pex]"
	if got := sprint(kinds); got != want {
		t.Fatalf("events %s, want %s", got, want)
	}
	if !*events[0].ExtBit || *events[0].DHTBit || !*events[0].FastBit || events[0].PeerID != "-WV0100-000000000001" {
		t.Fatalf("handshake %+v", events[0])
	}
	if !*events[1].UTPex || events[1].M["ut_pex"] != 1 {
		t.Fatalf("client ext handshake %+v", events[1])
	}
	if events[3].Client != "qBit" || events[4].Src != "10.0.0.2:40000" || *events[4].ExtID != 3 {
		t.Fatalf("server ext %+v / pex %+v", events[3], events[4])
	}
}

func TestSnifferMarksEncryptedConnection(t *testing.T) {
	var events []sniffEvent
	s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
	a, b := [4]byte{10, 0, 0, 2}, [4]byte{10, 0, 0, 3}
	s.handleFrame(frame(a, b, 40000, 19682, 1, 0x02, nil))
	s.handleFrame(frame(a, b, 40000, 19682, 2, 0x18, bytes.Repeat([]byte{0x5c}, 96)))
	if len(events) != 1 || events[0].Kind != "opaque" || *events[0].Plaintext {
		t.Fatalf("events %+v", events)
	}
}

func TestSnifferNoPexWhenIDZero(t *testing.T) {
	var events []sniffEvent
	s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
	a, b := [4]byte{10, 0, 0, 2}, [4]byte{10, 0, 0, 3}
	s.handleFrame(frame(a, b, 1, 2, 1, 0x02, nil))
	data := append(btHandshake([8]byte{}, "-qB5230-000000000002"), extMessage(0, []byte("d1:md11:ut_metadatai2e6:ut_pexi0eee"))...)
	s.handleFrame(frame(a, b, 1, 2, 2, 0x18, data))
	if len(events) != 2 || *events[1].UTPex {
		t.Fatalf("events %+v", events)
	}
}

func sprint(items []string) string {
	var b bytes.Buffer
	b.WriteByte('[')
	for i, item := range items {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(item)
	}
	b.WriteByte(']')
	return b.String()
}

func TestSnifferReordersEarlySegments(t *testing.T) {
	var events []sniffEvent
	s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
	a, b := [4]byte{10, 0, 0, 2}, [4]byte{10, 0, 0, 3}
	s.handleFrame(frame(a, b, 1, 2, 1, 0x02, nil))
	data := append(btHandshake([8]byte{}, "-qB5230-000000000002"), extMessage(0, []byte("d1:md6:ut_pexi1eee"))...)
	// Third piece first, then the second, then the first: one reorder that
	// must be healed, plus a retransmitted overlap.
	s.handleFrame(frame(a, b, 1, 2, 2+40, 0x18, data[40:]))
	s.handleFrame(frame(a, b, 1, 2, 2+20, 0x18, data[20:45]))
	s.handleFrame(frame(a, b, 1, 2, 2, 0x18, data[:20]))
	s.handleFrame(frame(a, b, 1, 2, 2+uint32(len(data)), 0x11, nil))
	kinds := []string{}
	for _, ev := range events {
		kinds = append(kinds, ev.Kind)
	}
	if got := sprint(kinds); got != "[handshake ext_handshake]" {
		t.Fatalf("events %s", got)
	}
}

func TestSnifferReportsHoleAtClose(t *testing.T) {
	var events []sniffEvent
	s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
	a, b := [4]byte{10, 0, 0, 2}, [4]byte{10, 0, 0, 3}
	s.handleFrame(frame(a, b, 1, 2, 1, 0x02, nil))
	s.handleFrame(frame(a, b, 1, 2, 2+10, 0x18, []byte("later bytes")))
	s.handleFrame(frame(a, b, 1, 2, 2+21, 0x11, nil))
	// The hole may still fill after the FIN; it is judged when capture ends.
	if len(events) != 0 {
		t.Fatalf("events before capture end %+v", events)
	}
	s.flushOpen()
	if len(events) != 1 || events[0].Kind != "gap" || events[0].Conn != "10.0.0.2:1<->10.0.0.3:2" {
		t.Fatalf("events %+v", events)
	}
}

func TestSnifferFINSequence(t *testing.T) {
	a, b := [4]byte{10, 0, 0, 2}, [4]byte{10, 0, 0, 3}
	cases := []struct {
		name   string
		frames [][]byte
		gaps   int
	}{
		{"clean close", [][]byte{
			frame(a, b, 1, 2, 1, 0x02, nil),
			frame(a, b, 1, 2, 2, 0x18, []byte("hello")),
			frame(a, b, 1, 2, 7, 0x11, nil),
		}, 0},
		{"last segment before FIN lost", [][]byte{
			frame(a, b, 1, 2, 1, 0x02, nil),
			frame(a, b, 1, 2, 2, 0x18, []byte("hello")),
			frame(a, b, 1, 2, 12, 0x11, nil),
		}, 1},
		{"last segment arrives after FIN", [][]byte{
			frame(a, b, 1, 2, 1, 0x02, nil),
			frame(a, b, 1, 2, 2, 0x18, []byte("hello")),
			frame(a, b, 1, 2, 12, 0x11, nil),
			frame(a, b, 1, 2, 7, 0x18, []byte("world")),
		}, 0},
		{"FIN carrying the last bytes", [][]byte{
			frame(a, b, 1, 2, 1, 0x02, nil),
			frame(a, b, 1, 2, 2, 0x19, []byte("hello")),
		}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var events []sniffEvent
			s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
			for _, f := range tc.frames {
				s.handleFrame(f)
			}
			s.flushOpen()
			gaps := 0
			for _, ev := range events {
				if ev.Kind == "gap" {
					gaps++
				}
			}
			if gaps != tc.gaps {
				t.Fatalf("gaps %d, want %d: %+v", gaps, tc.gaps, events)
			}
		})
	}
}

func TestSnifferReportsUnparseableFrame(t *testing.T) {
	var events []sniffEvent
	s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
	f := frame([4]byte{10, 0, 0, 2}, [4]byte{10, 0, 0, 3}, 1, 2, 1, 0x18, []byte("data"))
	binary.BigEndian.PutUint16(f[14+2:], 0) // tot_len 0, as a GSO super-frame
	s.handleFrame(f)
	if len(events) != 1 || events[0].Kind != "capture_error" {
		t.Fatalf("events %+v", events)
	}
}

func TestSnifferReportsHoleAtCaptureEndAndUnfollowed(t *testing.T) {
	var events []sniffEvent
	s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
	a, b := [4]byte{10, 0, 0, 2}, [4]byte{10, 0, 0, 3}
	s.handleFrame(frame(a, b, 1, 2, 1, 0x02, nil))
	s.handleFrame(frame(a, b, 1, 2, 2+10, 0x18, []byte("later")))
	// No SYN seen for this one: reported once, not parsed.
	s.handleFrame(frame(b, a, 5, 6, 77, 0x18, []byte("x")))
	s.handleFrame(frame(b, a, 5, 6, 78, 0x18, []byte("y")))
	s.flushOpen()
	kinds := []string{}
	for _, ev := range events {
		kinds = append(kinds, ev.Kind)
	}
	if got := sprint(kinds); got != "[unfollowed gap]" {
		t.Fatalf("events %s", got)
	}
}

func TestSnifferDecodesTrackerHTTP(t *testing.T) {
	var events []sniffEvent
	s := newSniffer([]uint16{19681}, func(ev sniffEvent) { events = append(events, ev) })
	s.httpPorts[7070] = true
	a, b := [4]byte{10, 0, 0, 2}, [4]byte{10, 0, 0, 9}
	s.handleFrame(frame(a, b, 40000, 7070, 1, 0x02, nil))
	s.handleFrame(frame(b, a, 7070, 40000, 900, 0x12, nil))
	req := []byte("GET /announce/k?event=started HTTP/1.1\r\nHost: tracker-proxy:7070\r\nuser-agent: qBittorrent/5.3.0\r\nAccept-Encoding: gzip\r\n\r\n")
	s.handleFrame(frame(a, b, 40000, 7070, 2, 0x18, req))
	body := "d8:completei1e10:incompletei0e8:intervali15e12:min intervali5e5:peers6:\x0a\x00\x00\x03\x4c\xe1e"
	chunked := fmt.Sprintf("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: text/plain\r\n\r\n%x\r\n%s\r\n0\r\n\r\n", len(body), body)
	s.handleFrame(frame(b, a, 7070, 40000, 901, 0x18, []byte(chunked[:20])))
	s.handleFrame(frame(b, a, 7070, 40000, 921, 0x18, []byte(chunked[20:])))
	if len(events) != 2 || events[0].Kind != "http_request" || events[0].URI != "/announce/k?event=started" {
		t.Fatalf("events %+v", events)
	}
	// The request's header lines keep their order and letter case as sent.
	if events[0].RequestLine != "GET /announce/k?event=started HTTP/1.1" ||
		sprint(events[0].HeaderLines) != sprint([]string{"Host: tracker-proxy:7070", "user-agent: qBittorrent/5.3.0", "Accept-Encoding: gzip"}) {
		t.Fatalf("request line %q header lines %q", events[0].RequestLine, events[0].HeaderLines)
	}
	if events[1].RequestLine != "" || events[1].HeaderLines != nil {
		t.Fatalf("answer carries request text: %+v", events[1])
	}
	ans := events[1].Answer
	if events[1].Status != 200 || ans["interval"] != int64(15) || ans["min interval"] != int64(5) ||
		fmt.Sprint(ans["peers"]) != "[10.0.0.3:19681]" {
		t.Fatalf("answer %+v", events[1])
	}
}

func TestSnifferDecodesGzipTrackerAnswer(t *testing.T) {
	var events []sniffEvent
	s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
	s.httpPorts[7070] = true
	a, b := [4]byte{10, 0, 0, 2}, [4]byte{10, 0, 0, 9}
	s.handleFrame(frame(a, b, 40000, 7070, 1, 0x02, nil))
	s.handleFrame(frame(b, a, 7070, 40000, 900, 0x12, nil))
	s.handleFrame(frame(a, b, 40000, 7070, 2, 0x18, []byte("GET /announce/k HTTP/1.1\r\n\r\n")))
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write([]byte("d8:intervali120e12:min intervali60ee"))
	_ = zw.Close()
	resp := append([]byte(fmt.Sprintf("HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: %d\r\n\r\n", gz.Len())), gz.Bytes()...)
	s.handleFrame(frame(b, a, 7070, 40000, 901, 0x18, resp))
	if len(events) != 2 {
		t.Fatalf("events %+v", events)
	}
	ans := events[1].Answer
	if ans["interval"] != int64(120) || ans["min interval"] != int64(60) || events[1].Note != "" {
		t.Fatalf("answer %+v", events[1])
	}
}

func TestTorrentgenSourceFlag(t *testing.T) {
	plain, err := generateTorrents(t.TempDir(), "x.bin", 1<<10, 256, "seed-1", "", "", true, map[string]string{"a": "http://u/announce"})
	if err != nil {
		t.Fatal(err)
	}
	sourced, err := generateTorrents(t.TempDir(), "x.bin", 1<<10, 256, "seed-1", "OPS", "", true, map[string]string{"a": "http://u/announce"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(sourced.Torrents["a"])
	if err != nil {
		t.Fatal(err)
	}
	if plain.InfoHash == sourced.InfoHash || !bytes.Contains(raw, []byte("6:source3:OPS")) {
		t.Fatalf("source flag not in info: %s vs %s", plain.InfoHash, sourced.InfoHash)
	}
}

func udpFrame(src, dst [4]byte, sport, dport uint16, data []byte) []byte {
	udp := make([]byte, 8)
	binary.BigEndian.PutUint16(udp[0:], sport)
	binary.BigEndian.PutUint16(udp[2:], dport)
	binary.BigEndian.PutUint16(udp[4:], uint16(8+len(data)))
	udp = append(udp, data...)
	ip := make([]byte, 20)
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:], uint16(20+len(udp)))
	ip[9] = 17
	copy(ip[12:], src[:])
	copy(ip[16:], dst[:])
	eth := make([]byte, 14)
	binary.BigEndian.PutUint16(eth[12:], 0x0800)
	return append(append(eth, ip...), udp...)
}

func TestSnifferReportsLSDAndDHT(t *testing.T) {
	var events []sniffEvent
	s := newSniffer([]uint16{19681}, func(ev sniffEvent) { events = append(events, ev) })
	a, mcast, node := [4]byte{10, 0, 0, 3}, [4]byte{239, 192, 152, 143}, [4]byte{10, 0, 0, 7}
	lsd := "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: 19682\r\nInfohash: 0123456789ABCDEF0123456789ABCDEF01234567\r\nInfohash: 89abcdef0123456789abcdef0123456789abcdef\r\n\r\n\r\n"
	s.handleFrame(udpFrame(a, mcast, 6771, 6771, []byte(lsd)))
	s.handleFrame(udpFrame(a, node, 19682, 6881, []byte("d1:ad2:id20:aaaaaaaaaaaaaaaaaaaae1:q4:ping1:t2:aa1:y1:qe")))
	s.handleFrame(udpFrame(a, node, 40000, 53, []byte("not discovery")))
	if len(events) != 2 {
		t.Fatalf("events %+v", events)
	}
	if events[0].Kind != "lsd" || events[0].InfoHash != "0123456789abcdef0123456789abcdef01234567" || events[0].Dst != "239.192.152.143:6771" {
		t.Errorf("lsd event %+v", events[0])
	}
	if len(events[0].InfoHashes) != 2 || events[0].InfoHashes[1] != "89abcdef0123456789abcdef0123456789abcdef" {
		t.Errorf("lsd event names %v, want both infohashes", events[0].InfoHashes)
	}
	if events[1].Kind != "dht" || events[1].Src != "10.0.0.3:19682" {
		t.Errorf("dht event %+v", events[1])
	}
}

func TestTorrentgenPublicControl(t *testing.T) {
	private, err := generateTorrents(t.TempDir(), "x.bin", 1<<10, 256, "seed-1", "", "", true, map[string]string{"a": "http://u/announce"})
	if err != nil {
		t.Fatal(err)
	}
	public, err := generateTorrents(t.TempDir(), "x.bin", 1<<10, 256, "seed-1", "", "", false, map[string]string{controlLabel: ""})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(public.Torrents[controlLabel])
	if err != nil {
		t.Fatal(err)
	}
	if public.InfoHash == private.InfoHash || bytes.Contains(raw, []byte("7:privatei1e")) || bytes.Contains(raw, []byte("8:announce")) {
		t.Fatalf("control torrent is private or has a tracker: %q", raw)
	}
}

func TestSnifferReportsFragmentsAndTruncatedIPv6(t *testing.T) {
	var events []sniffEvent
	s := newSniffer([]uint16{19681}, func(ev sniffEvent) { events = append(events, ev) })
	a, b := [4]byte{10, 0, 0, 3}, [4]byte{10, 0, 0, 4}
	tcp := frame(a, b, 19681, 40000, 100, 0x18, []byte("payload"))
	binary.BigEndian.PutUint16(tcp[14+6:], 0x2000) // more fragments
	s.handleFrame(tcp)
	udp := udpFrame(a, b, 6771, 6771, []byte("BT-SEARCH"))
	binary.BigEndian.PutUint16(udp[14+6:], 0x0010) // offset 128
	s.handleFrame(udp)

	ip6 := make([]byte, 40)
	ip6[0] = 0x60
	binary.BigEndian.PutUint16(ip6[4:], 100) // claims 100 bytes, carries 20
	ip6[6] = 6
	eth := make([]byte, 14)
	binary.BigEndian.PutUint16(eth[12:], 0x86dd)
	s.handleFrame(append(append(eth, ip6...), make([]byte, 20)...))

	frag := make([]byte, 40)
	frag[0] = 0x60
	binary.BigEndian.PutUint16(frag[4:], 8)
	frag[6] = 44
	s.handleFrame(append(append(append([]byte(nil), eth...), frag...), make([]byte, 8)...))

	icmp := make([]byte, 40)
	icmp[0] = 0x60
	binary.BigEndian.PutUint16(icmp[4:], 8)
	icmp[6] = 0 // hop-by-hop, then ICMPv6 (an MLD report): ignored
	s.handleFrame(append(append(append([]byte(nil), eth...), icmp...), []byte{58, 0, 0, 0, 0, 0, 0, 0}...))

	var errs []string
	for _, ev := range events {
		if ev.Kind == "capture_error" {
			errs = append(errs, ev.Note)
		}
	}
	if len(errs) != 4 {
		t.Fatalf("want 4 capture errors (TCP fragment, UDP fragment, truncated IPv6, IPv6 fragment), got %d: %q", len(errs), errs)
	}
}

func TestSnifferMarksTailLostBeforeReset(t *testing.T) {
	var events []sniffEvent
	s := newSniffer([]uint16{19681}, func(ev sniffEvent) { events = append(events, ev) })
	a, b := [4]byte{10, 0, 0, 3}, [4]byte{10, 0, 0, 4}
	s.handleFrame(frame(a, b, 40000, 19681, 999, 0x02, nil))
	s.handleFrame(frame(a, b, 40000, 19681, 1000, 0x18, []byte("abcd")))
	// bytes 1004..1009 never arrive; the RST names seq 1010.
	s.handleFrame(frame(a, b, 40000, 19681, 1010, 0x04, nil))
	gaps := 0
	for _, ev := range events {
		if ev.Kind == "gap" {
			gaps++
		}
	}
	if gaps != 1 {
		t.Fatalf("want one gap for the lost tail, got %d: %+v", gaps, events)
	}

	events = nil
	s.handleFrame(frame(a, b, 40001, 19681, 1999, 0x02, nil))
	s.handleFrame(frame(a, b, 40001, 19681, 2000, 0x18, []byte("abcd")))
	s.handleFrame(frame(a, b, 40001, 19681, 2004, 0x04, nil))
	for _, ev := range events {
		if ev.Kind == "gap" {
			t.Fatalf("clean reset reported as a gap: %+v", ev)
		}
	}
}

// recorder keeps every byte one side of a relayed connection wrote.
type recorder struct {
	mu  sync.Mutex
	buf []byte
}

func (r *recorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buf = append(r.buf, p...)
	return len(p), nil
}

func (r *recorder) bytes() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]byte(nil), r.buf...)
}

// realTLSHandshake runs a Go TLS 1.3 handshake through a relay and returns
// what the client and the server sent, byte for byte.
func realTLSHandshake(t *testing.T, sni string) (client, server []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"x.bin"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	clientEnd, relayA := net.Pipe()
	relayB, serverEnd := net.Pipe()
	var fromClient, fromServer recorder
	go func() { _, _ = io.Copy(io.MultiWriter(relayB, &fromClient), relayA); relayB.Close() }()
	go func() { _, _ = io.Copy(io.MultiWriter(relayA, &fromServer), relayB); relayA.Close() }()
	done := make(chan error, 1)
	go func() {
		srv := tls.Server(serverEnd, &tls.Config{Certificates: []tls.Certificate{cert}})
		done <- srv.Handshake()
		srv.Close()
	}()
	cli := tls.Client(clientEnd, &tls.Config{ServerName: sni, InsecureSkipVerify: true})
	if err := cli.Handshake(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	cli.Close()
	return fromClient.bytes(), fromServer.bytes()
}

func TestSnifferReadsTLSHellosAndCloses(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef01234567"
	client, server := realTLSHandshake(t, hash)
	var events []sniffEvent
	s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
	a, b := [4]byte{10, 0, 0, 3}, [4]byte{10, 0, 0, 4}
	s.handleFrame(frame(a, b, 40000, 19683, 99, 0x02, nil))
	s.handleFrame(frame(b, a, 19683, 40000, 499, 0x12, nil))
	// The ClientHello in two segments: the record waits to be whole.
	s.handleFrame(frame(a, b, 40000, 19683, 100, 0x18, client[:7]))
	s.handleFrame(frame(a, b, 40000, 19683, 107, 0x18, client[7:]))
	s.handleFrame(frame(b, a, 19683, 40000, 500, 0x18, server))
	s.handleFrame(frame(a, b, 40000, 19683, 100+uint32(len(client)), 0x11, nil))
	s.handleFrame(frame(b, a, 19683, 40000, 500+uint32(len(server)), 0x11, nil))

	var hello, reply *sniffEvent
	closes := map[string]int{}
	for i, ev := range events {
		switch {
		case ev.Kind == "tls" && ev.TLS == "client_hello":
			hello = &events[i]
		case ev.Kind == "tls" && ev.TLS == "server_hello":
			reply = &events[i]
		case ev.Kind == "tls_close":
			closes[ev.Src] = ev.Bytes
		case ev.Kind == "opaque" || ev.Kind == "handshake":
			t.Errorf("TLS stream classified %s: %+v", ev.Kind, ev)
		}
	}
	if hello == nil || hello.SNI != hash || hello.TLSVersion != "up to TLS 1.3" || hello.Plaintext == nil || *hello.Plaintext {
		t.Fatalf("client hello %+v in %+v", hello, events)
	}
	if reply == nil || reply.TLSVersion != "TLS 1.3" || reply.Src != "10.0.0.4:19683" {
		t.Fatalf("server hello %+v", reply)
	}
	if closes["10.0.0.3:40000"] != len(client) || closes["10.0.0.4:19683"] != len(server) {
		t.Fatalf("closes %v, want client %d server %d bytes", closes, len(client), len(server))
	}
}

// A client that closes with FIN and then resets: the server never sends a
// FIN, and its direction still reports every byte it carried.
func TestSnifferResetAfterFINClosesTheServerDirection(t *testing.T) {
	client, server := realTLSHandshake(t, "0123456789abcdef0123456789abcdef01234567")
	var events []sniffEvent
	s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
	a, b := [4]byte{10, 0, 0, 3}, [4]byte{10, 0, 0, 4}
	s.handleFrame(frame(a, b, 40000, 19683, 99, 0x02, nil))
	s.handleFrame(frame(b, a, 19683, 40000, 499, 0x12, nil))
	s.handleFrame(frame(a, b, 40000, 19683, 100, 0x18, client))
	s.handleFrame(frame(b, a, 19683, 40000, 500, 0x18, server))
	end := 100 + uint32(len(client))
	s.handleFrame(frame(a, b, 40000, 19683, end, 0x11, nil))
	s.handleFrame(frame(a, b, 40000, 19683, end+1, 0x04, nil))

	closes := map[string]int{}
	for _, ev := range events {
		switch ev.Kind {
		case "tls_close":
			closes[ev.Src] = ev.Bytes
		case "gap":
			t.Errorf("clean close reported as a gap: %+v", ev)
		}
	}
	if closes["10.0.0.3:40000"] != len(client) || closes["10.0.0.4:19683"] != len(server) {
		t.Fatalf("closes %v, want client %d server %d bytes", closes, len(client), len(server))
	}
	if len(s.dirs) != 0 {
		t.Fatalf("directions left open: %d", len(s.dirs))
	}
}

func TestSnifferCallsANonHelloRecordOpaque(t *testing.T) {
	var events []sniffEvent
	s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
	a, b := [4]byte{10, 0, 0, 3}, [4]byte{10, 0, 0, 4}
	s.handleFrame(frame(a, b, 40000, 19681, 99, 0x02, nil))
	// An MSE public key that happens to start like a TLS record.
	s.handleFrame(frame(a, b, 40000, 19681, 100, 0x18, append([]byte{0x16, 0x03, 0x01, 0x00, 0x08, 0x07}, bytes.Repeat([]byte{0x55}, 90)...)))
	if len(events) != 1 || events[0].Kind != "opaque" {
		t.Fatalf("events %+v", events)
	}
}

func TestTorrentgenSSLCert(t *testing.T) {
	const ca = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
	plain, err := generateTorrents(t.TempDir(), "x.bin", 1<<10, 256, "seed-1", "", "", true, map[string]string{"a": "http://u/announce"})
	if err != nil {
		t.Fatal(err)
	}
	ssl, err := generateTorrents(t.TempDir(), "x.bin", 1<<10, 256, "seed-1", "", ca, true, map[string]string{"a": "http://u/announce"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(ssl.Torrents["a"])
	if err != nil {
		t.Fatal(err)
	}
	if plain.InfoHash == ssl.InfoHash || !bytes.Contains(raw, []byte(fmt.Sprintf("8:ssl-cert%d:%s", len(ca), ca))) {
		t.Fatalf("no ssl-cert in the info dict: %q", raw)
	}
}
