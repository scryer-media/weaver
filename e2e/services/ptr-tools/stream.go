// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package main

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const btProtocol = "\x13BitTorrent protocol"

// sniffEvent is one JSON line of sniffer output.
type sniffEvent struct {
	Time       string `json:"time"`
	Kind       string `json:"kind"`
	Conn       string `json:"conn"`
	Src        string `json:"src"`
	Dst        string `json:"dst"`
	Plaintext  *bool  `json:"plaintext,omitempty"`
	FirstBytes string `json:"first_bytes,omitempty"`
	InfoHash   string `json:"info_hash,omitempty"`
	// InfoHashes is every infohash an LSD datagram names (BEP 14 allows several).
	InfoHashes []string          `json:"info_hashes,omitempty"`
	PeerID     string            `json:"peer_id,omitempty"`
	Reserved   string            `json:"reserved,omitempty"`
	ExtBit     *bool             `json:"extension_protocol_bit,omitempty"`
	DHTBit     *bool             `json:"dht_bit,omitempty"`
	FastBit    *bool             `json:"fast_bit,omitempty"`
	M          map[string]int64  `json:"m,omitempty"`
	Client     string            `json:"client,omitempty"`
	UTPex      *bool             `json:"ut_pex_offered,omitempty"`
	ExtID      *int64            `json:"ext_id,omitempty"`
	Bytes      int               `json:"bytes,omitempty"`
	Method     string            `json:"method,omitempty"`
	URI        string            `json:"uri,omitempty"`
	Status     int               `json:"status,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	// RequestLine and HeaderLines are a request's first line and header
	// lines exactly as sent, in order, letter case and spacing kept (Headers
	// above is lower-cased and unordered).
	RequestLine string         `json:"request_line,omitempty"`
	HeaderLines []string       `json:"header_lines,omitempty"`
	BodyText    string         `json:"body_text,omitempty"`
	BodyB64     string         `json:"body_b64,omitempty"`
	Answer      map[string]any `json:"answer,omitempty"`
	// TLS is the handshake message that opened a TLS stream (client_hello,
	// server_hello); SNI and TLSVersion are read from it.
	TLS        string  `json:"tls,omitempty"`
	SNI        string  `json:"sni,omitempty"`
	TLSVersion string  `json:"tls_version,omitempty"`
	Packets    *uint64 `json:"packets,omitempty"`
	Drops      *uint64 `json:"drops,omitempty"`
	Note       string  `json:"note,omitempty"`
	// The -swarm fields: a flow's transport; a KRPC message's type, query,
	// transaction and the peers its values carry; the peers a ut_pex message
	// adds (also in Peers); a ut_metadata message's type and piece.
	Proto   string   `json:"proto,omitempty"`
	KRPC    string   `json:"krpc,omitempty"`
	Query   string   `json:"query,omitempty"`
	Txn     string   `json:"txn,omitempty"`
	Peers   []string `json:"peers,omitempty"`
	MsgType *int64   `json:"msg_type,omitempty"`
	Piece   *int64   `json:"piece,omitempty"`
}

// maxPending bounds the out-of-order bytes held per direction. A hole that
// stays open this long is a lost frame (capture drop), not a reorder.
const maxPending = 16 << 20

// direction is one half of a TCP connection, reassembled in order.
type direction struct {
	src, dst   string
	haveSeq    bool
	nextSeq    uint32
	classified bool
	plaintext  bool
	gap        bool
	buf        []byte
	skip       int
	handshaken bool
	// tls marks a stream that opened with a TLS handshake record; bytes
	// counts every byte fed, reported when it closes.
	tls     bool
	bytes   int
	peerM   map[string]int64 // the ids this side assigned (from its own ext handshake)
	reverse *direction
	connID  string
	// http marks a tracker HTTP connection (one end on an -http-ports port):
	// requests and answers are decoded instead of the BitTorrent wire.
	http bool
	// pending holds segments that arrived ahead of nextSeq, keyed by seq.
	pending      map[uint32][]byte
	pendingBytes int
	// finSeen/finSeq: the FIN's sequence number, the end of this direction's
	// byte stream. A direction closes cleanly only when nextSeq reaches it.
	finSeen bool
	finSeq  uint32
}

type sniffer struct {
	mu         sync.Mutex
	dirs       map[string]*direction
	unfollowed map[string]bool
	ports      map[uint16]bool
	httpPorts  map[uint16]bool
	emit       func(sniffEvent)
	nowFunc    func() time.Time
	// swarm turns on the public swarm gate's decoding (swarm.go).
	swarm bool
	flows flowBook
}

func newSniffer(ports []uint16, emit func(sniffEvent)) *sniffer {
	set := map[uint16]bool{}
	for _, p := range ports {
		set[p] = true
	}
	return &sniffer{dirs: map[string]*direction{}, unfollowed: map[string]bool{}, ports: set, httpPorts: map[uint16]bool{}, emit: emit, nowFunc: time.Now}
}

func (s *sniffer) portList() []uint16 {
	out := make([]uint16, 0, len(s.ports))
	for p := range s.ports {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (s *sniffer) httpPortList() []uint16 {
	out := make([]uint16, 0, len(s.httpPorts))
	for p := range s.httpPorts {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// flushOpen reports every direction still holding a hole when capture ends.
func (s *sniffer) flushOpen() {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.dirs))
	for k := range s.dirs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		dir := s.dirs[k]
		switch {
		case dir.gap:
		case len(dir.pending) > 0:
			s.markGap(dir, "capture ended with a hole before buffered segments")
		case dir.finSeen && dir.nextSeq != dir.finSeq:
			s.markGap(dir, fmt.Sprintf("FIN at seq %d but bytes end at %d: the last segment before FIN was lost", dir.finSeq, dir.nextSeq))
		}
	}
}

func (s *sniffer) markGap(dir *direction, note string) {
	dir.gap = true
	s.emitEvent(dir, sniffEvent{Kind: "gap", Bytes: dir.pendingBytes, Note: note + "; parsing of this direction stopped"})
	dir.pending, dir.pendingBytes = nil, 0
}

func endpoint(ip []byte, port uint16) string {
	if len(ip) == 16 {
		return "[" + ipString(ip) + "]:" + strconv.Itoa(int(port))
	}
	return ipString(ip) + ":" + strconv.Itoa(int(port))
}

func ipString(ip []byte) string {
	if len(ip) == 4 {
		return fmt.Sprintf("%d.%d.%d.%d", ip[0], ip[1], ip[2], ip[3])
	}
	parts := make([]string, 0, 8)
	for i := 0; i+1 < len(ip); i += 2 {
		parts = append(parts, strconv.FormatUint(uint64(binary.BigEndian.Uint16(ip[i:])), 16))
	}
	return joinColon(parts)
}

func joinColon(parts []string) string {
	var b bytes.Buffer
	for i, p := range parts {
		if i > 0 {
			b.WriteByte(':')
		}
		b.WriteString(p)
	}
	return b.String()
}

// handleFrame takes one Ethernet frame.
func (s *sniffer) handleFrame(frame []byte) {
	if len(frame) < 14 {
		return
	}
	etherType := binary.BigEndian.Uint16(frame[12:14])
	payload := frame[14:]
	if etherType == 0x8100 && len(payload) >= 4 { // one VLAN tag
		etherType = binary.BigEndian.Uint16(payload[2:4])
		payload = payload[4:]
	}
	switch etherType {
	case 0x0800:
		s.handleIPv4(payload)
	case 0x86dd:
		s.handleIPv6(payload)
	}
}

func (s *sniffer) handleIPv4(pkt []byte) {
	if len(pkt) < 20 || pkt[0]>>4 != 4 {
		return
	}
	ihl := int(pkt[0]&0x0f) * 4
	total := int(binary.BigEndian.Uint16(pkt[2:4]))
	if pkt[9] == 6 || pkt[9] == 17 {
		if frag := binary.BigEndian.Uint16(pkt[6:8]); frag&0x1fff != 0 || frag&0x2000 != 0 {
			// Fragments are not reassembled: a TCP or UDP payload split
			// across them cannot be read, so the capture is not complete.
			s.captureError(fmt.Sprintf("IPv4 fragment (protocol %d, offset %d, more %t): not reassembled", pkt[9], int(frag&0x1fff)*8, frag&0x2000 != 0))
			return
		}
	}
	if pkt[9] == 17 {
		if ihl >= 20 && total >= ihl+8 && len(pkt) >= total {
			s.handleUDP(pkt[12:16], pkt[16:20], pkt[ihl:total])
			return
		}
		s.captureError(fmt.Sprintf("unparseable IPv4 UDP frame: ihl %d, tot_len %d, %d bytes captured", ihl, total, len(pkt)))
		return
	}
	if pkt[9] != 6 {
		return
	}
	if ihl < 20 || total < ihl || len(pkt) < total {
		// tot_len 0 (a GSO/BIG TCP super-frame) or a truncated frame: its
		// payload cannot be placed in any stream, so say so.
		s.emit(sniffEvent{
			Time: s.nowFunc().UTC().Format(time.RFC3339Nano), Kind: "capture_error",
			Note: fmt.Sprintf("unparseable IPv4 TCP frame: ihl %d, tot_len %d, %d bytes captured", ihl, total, len(pkt)),
		})
		return
	}
	s.handleTCP(pkt[12:16], pkt[16:20], pkt[ihl:total])
}

func (s *sniffer) captureError(note string) {
	s.emit(sniffEvent{Time: s.nowFunc().UTC().Format(time.RFC3339Nano), Kind: "capture_error", Note: note})
}

// handleIPv6 follows the extension-header chain to TCP or UDP. A fragment
// header or a truncated frame carrying TCP or UDP is a capture error; other
// upper layers (ICMPv6: neighbour discovery, MLD) are ignored.
func (s *sniffer) handleIPv6(pkt []byte) {
	if len(pkt) < 40 || pkt[0]>>4 != 6 {
		return
	}
	length := int(binary.BigEndian.Uint16(pkt[4:6]))
	next, off := pkt[6], 40
	end := 40 + length
	for {
		switch next {
		case 0, 43, 60, 51: // hop-by-hop, routing, destination options, AH
			if len(pkt) < off+2 {
				s.captureError(fmt.Sprintf("truncated IPv6 extension header %d: %d bytes captured", next, len(pkt)))
				return
			}
			size := (int(pkt[off+1]) + 1) * 8
			if next == 51 {
				size = (int(pkt[off+1]) + 2) * 4
			}
			next, off = pkt[off], off+size
			continue
		case 44:
			s.captureError("IPv6 fragment header: not reassembled")
			return
		case 6, 17:
		default:
			return
		}
		break
	}
	if len(pkt) < end || off > end {
		s.captureError(fmt.Sprintf("truncated IPv6 frame: payload length %d, upper layer at %d, %d bytes captured", length, off, len(pkt)))
		return
	}
	if next == 17 {
		if end-off >= 8 {
			s.handleUDP(pkt[8:24], pkt[24:40], pkt[off:end])
		}
		return
	}
	s.handleTCP(pkt[8:24], pkt[24:40], pkt[off:end])
}

// lsdPort is BEP 14 Local Service Discovery (multicast 239.192.152.143 and
// [ff15::efc0:988f], port 6771).
const lsdPort = 6771

// handleUDP reports the two UDP discovery paths a private torrent must not
// use: one "lsd" event per BT-SEARCH datagram (with every infohash it
// names) and one "dht" event per KRPC datagram (a bencoded dict carrying
// "1:y"). Other UDP is ignored.
func (s *sniffer) handleUDP(srcIP, dstIP, dgram []byte) {
	if len(dgram) < 8 {
		return
	}
	sport := binary.BigEndian.Uint16(dgram[0:2])
	dport := binary.BigEndian.Uint16(dgram[2:4])
	payload := dgram[8:]
	s.noteFlow("udp", srcIP, sport, dstIP, dport)
	ev := sniffEvent{
		Time: s.nowFunc().UTC().Format(time.RFC3339Nano),
		Src:  endpoint(srcIP, sport), Dst: endpoint(dstIP, dport), Bytes: len(payload),
	}
	switch {
	case dport == lsdPort && bytes.HasPrefix(payload, []byte("BT-SEARCH")):
		ev.Kind = "lsd"
		for _, line := range strings.Split(string(payload), "\r\n") {
			if name, value, ok := strings.Cut(line, ":"); ok && strings.EqualFold(strings.TrimSpace(name), "infohash") {
				ev.InfoHashes = append(ev.InfoHashes, strings.ToLower(strings.TrimSpace(value)))
			}
		}
		if len(ev.InfoHashes) > 0 {
			ev.InfoHash = ev.InfoHashes[0]
		}
	case len(payload) > 0 && payload[0] == 'd' && bytes.Contains(payload, []byte("1:y1:")):
		ev.Kind = "dht"
		ev.FirstBytes = printable(payload[:min(len(payload), 64)])
		if s.swarm {
			krpcFields(&ev, payload)
		}
	default:
		return
	}
	s.emit(ev)
}

func (s *sniffer) handleTCP(srcIP, dstIP, seg []byte) {
	if len(seg) < 20 {
		return
	}
	sport := binary.BigEndian.Uint16(seg[0:2])
	dport := binary.BigEndian.Uint16(seg[2:4])
	if seg[13]&0x12 == 0x02 { // SYN without ACK: src opened the connection
		s.noteFlow("tcp", srcIP, sport, dstIP, dport)
	}
	if len(s.ports) > 0 && !s.ports[sport] && !s.ports[dport] && !s.httpPorts[sport] && !s.httpPorts[dport] {
		return
	}
	seq := binary.BigEndian.Uint32(seg[4:8])
	offset := int(seg[12]>>4) * 4
	flags := seg[13]
	if offset < 20 || offset > len(seg) {
		return
	}
	data := seg[offset:]
	src := endpoint(srcIP, sport)
	dst := endpoint(dstIP, dport)

	s.mu.Lock()
	defer s.mu.Unlock()
	key := src + ">" + dst
	dir := s.dirs[key]
	const syn, fin, rst = 0x02, 0x01, 0x04
	if flags&syn != 0 {
		if dir != nil && !dir.gap && (len(dir.pending) > 0 || (dir.finSeen && dir.nextSeq != dir.finSeq)) {
			s.markGap(dir, "connection reused before its hole filled")
		}
		dir = &direction{src: src, dst: dst, haveSeq: true, nextSeq: seq + 1, http: s.httpPorts[sport] || s.httpPorts[dport]}
		s.dirs[key] = dir
		if rev := s.dirs[dst+">"+src]; rev != nil {
			dir.reverse, rev.reverse = rev, dir
			dir.connID = rev.connID
		} else {
			dir.connID = src + "<->" + dst
		}
		return
	}
	if dir == nil && flags&rst != 0 {
		// A reset after this direction's FIN still ends the other one.
		s.resetReverse(src, dst)
		return
	}
	if dir == nil {
		// Joined mid-stream: the SYN was never seen (a capture drop, or a
		// connection older than the capture). Say so once.
		if len(data) > 0 && !s.unfollowed[key] {
			s.unfollowed[key] = true
			s.emit(sniffEvent{
				Time: s.nowFunc().UTC().Format(time.RFC3339Nano), Kind: "unfollowed",
				Conn: src + "<->" + dst, Src: src, Dst: dst,
				Note: "data on a connection whose SYN was not captured; not parsed",
			})
		}
		return
	}
	if len(data) > 0 && !dir.gap {
		s.accept(dir, seq, data)
	}
	switch {
	case flags&rst != 0:
		switch {
		case dir.gap:
		case len(dir.pending) > 0:
			s.markGap(dir, "connection reset with a hole before buffered segments")
		case int32(seq+uint32(len(data))-dir.nextSeq) > 0:
			s.markGap(dir, fmt.Sprintf("connection reset at seq %d but bytes end at %d: the tail before the reset was lost", seq, dir.nextSeq))
		}
		s.closeTLS(dir, "rst")
		delete(s.dirs, key)
		s.resetReverse(src, dst)
	case flags&fin != 0:
		dir.finSeen, dir.finSeq = true, seq+uint32(len(data))
	}
	// A FIN closes the direction once every byte before it has been fed; a
	// later segment may still fill the hole, so a short one is judged when
	// the capture ends (flushOpen).
	if dir.finSeen && !dir.gap && dir.nextSeq == dir.finSeq {
		s.closeTLS(dir, "fin")
		delete(s.dirs, key)
	}
}

// accept feeds data in sequence order, holding segments that arrive early
// until the hole before them fills.
func (s *sniffer) accept(dir *direction, seq uint32, data []byte) {
	if int32(seq-dir.nextSeq) > 0 {
		if have, ok := dir.pending[seq]; !ok || len(have) < len(data) {
			if dir.pending == nil {
				dir.pending = map[uint32][]byte{}
			}
			dir.pendingBytes += len(data) - len(have)
			dir.pending[seq] = append([]byte(nil), data...)
		}
		if dir.pendingBytes > maxPending {
			s.markGap(dir, fmt.Sprintf("hole at seq %d never filled (lost frame)", dir.nextSeq))
		}
		return
	}
	s.feedFrom(dir, seq, data)
	for progressed := true; progressed && !dir.gap && len(dir.pending) > 0; {
		progressed = false
		for pseq, pdata := range dir.pending {
			if int32(pseq-dir.nextSeq) > 0 {
				continue
			}
			delete(dir.pending, pseq)
			dir.pendingBytes -= len(pdata)
			s.feedFrom(dir, pseq, pdata)
			progressed = true
		}
	}
}

// feedFrom feeds the part of a segment starting at seq (<= nextSeq) that is
// past nextSeq.
func (s *sniffer) feedFrom(dir *direction, seq uint32, data []byte) {
	end := seq + uint32(len(data))
	if int32(end-dir.nextSeq) <= 0 {
		return // retransmission of bytes already fed
	}
	fresh := data[len(data)-int(end-dir.nextSeq):]
	dir.nextSeq = end
	dir.bytes += len(fresh)
	s.feed(dir, fresh)
}

func (s *sniffer) emitEvent(dir *direction, ev sniffEvent) {
	ev.Time = s.nowFunc().UTC().Format(time.RFC3339Nano)
	ev.Conn = dir.connID
	ev.Src = dir.src
	ev.Dst = dir.dst
	s.emit(ev)
}

// feed advances the BitTorrent parser for one direction.
func (s *sniffer) feed(dir *direction, data []byte) {
	for len(data) > 0 {
		if dir.skip > 0 {
			n := dir.skip
			if n > len(data) {
				n = len(data)
			}
			dir.skip -= n
			data = data[n:]
			continue
		}
		dir.buf = append(dir.buf, data...)
		data = nil
		s.parse(dir)
	}
}

func boolPtr(v bool) *bool { return &v }

func (s *sniffer) parse(dir *direction) {
	if dir.http {
		s.parseHTTP(dir)
		return
	}
	for {
		if !dir.classified {
			if len(dir.buf) > 0 && dir.buf[0] == tlsHandshakeRecord {
				if !s.classifyTLS(dir) {
					return
				}
				if dir.tls {
					dir.buf = nil
					return
				}
			}
			if len(dir.buf) < len(btProtocol) {
				if !bytes.HasPrefix([]byte(btProtocol), dir.buf) {
					s.classifyOpaque(dir)
				}
				return
			}
			if !bytes.HasPrefix(dir.buf, []byte(btProtocol)) {
				s.classifyOpaque(dir)
				return
			}
			dir.classified, dir.plaintext = true, true
		}
		if !dir.plaintext {
			dir.buf = nil
			return
		}
		if !dir.handshaken {
			if len(dir.buf) < 68 {
				return
			}
			reserved := dir.buf[20:28]
			s.emitEvent(dir, sniffEvent{
				Kind:      "handshake",
				Plaintext: boolPtr(true),
				Reserved:  hex.EncodeToString(reserved),
				ExtBit:    boolPtr(reserved[5]&0x10 != 0),
				DHTBit:    boolPtr(reserved[7]&0x01 != 0),
				FastBit:   boolPtr(reserved[7]&0x04 != 0),
				InfoHash:  hex.EncodeToString(dir.buf[28:48]),
				PeerID:    printable(dir.buf[48:68]),
			})
			dir.handshaken = true
			dir.buf = dir.buf[68:]
			continue
		}
		if len(dir.buf) < 4 {
			return
		}
		length := int(binary.BigEndian.Uint32(dir.buf[:4]))
		if length == 0 {
			dir.buf = dir.buf[4:]
			continue
		}
		if len(dir.buf) < 5 {
			return
		}
		id := dir.buf[4]
		if id == 7 || length > 1<<20 { // piece data: skip without buffering
			have := len(dir.buf) - 4
			if have >= length {
				dir.buf = dir.buf[4+length:]
				continue
			}
			dir.skip = length - have
			dir.buf = nil
			return
		}
		if len(dir.buf) < 4+length {
			return
		}
		msg := dir.buf[5 : 4+length]
		dir.buf = dir.buf[4+length:]
		if id == 20 && len(msg) >= 1 {
			s.handleExtended(dir, int64(msg[0]), msg[1:])
		}
	}
}

// tlsHandshakeRecord is the TLS record content type of a handshake message,
// the first byte of every TLS stream.
const tlsHandshakeRecord = 0x16

// classifyTLS reads the first TLS record of a stream: a ClientHello (with its
// SNI, which an SSL torrent's peer sets to the hex infohash) or a
// ServerHello. It reports false while that record is still incomplete. A
// record that parses as neither leaves the stream unclassified, and parse
// then calls it opaque.
func (s *sniffer) classifyTLS(dir *direction) bool {
	buf := dir.buf
	if len(buf) < 6 {
		return false
	}
	length := int(binary.BigEndian.Uint16(buf[3:5]))
	if buf[1] != 0x03 || length == 0 || length > 1<<14+256 || (buf[5] != 1 && buf[5] != 2) {
		return true
	}
	if len(buf) < 5+length {
		return false
	}
	ev, ok := parseHello(buf[5 : 5+length])
	if !ok {
		return true
	}
	dir.classified, dir.plaintext, dir.tls = true, false, true
	ev.Kind = "tls"
	ev.Plaintext = boolPtr(false)
	s.emitEvent(dir, ev)
	return true
}

// resetReverse ends the direction toward src of a connection src reset: the
// peer sends nothing after a reset, so that direction carried what it holds.
func (s *sniffer) resetReverse(src, dst string) {
	key := dst + ">" + src
	rev := s.dirs[key]
	if rev == nil {
		return
	}
	switch {
	case rev.gap:
	case len(rev.pending) > 0:
		s.markGap(rev, "connection reset by the peer with a hole before buffered segments")
	case rev.finSeen && rev.nextSeq != rev.finSeq:
		s.markGap(rev, fmt.Sprintf("FIN at seq %d but bytes end at %d: the last segment before FIN was lost", rev.finSeq, rev.nextSeq))
	}
	s.closeTLS(rev, "peer rst")
	delete(s.dirs, key)
}

// closeTLS reports the end of a TLS stream with every byte it carried.
func (s *sniffer) closeTLS(dir *direction, how string) {
	if dir.tls && !dir.gap {
		s.emitEvent(dir, sniffEvent{Kind: "tls_close", Bytes: dir.bytes, Note: how})
	}
}

// parseHello decodes one TLS handshake message, a ClientHello or a
// ServerHello, through its extensions.
func parseHello(msg []byte) (sniffEvent, bool) {
	var ev sniffEvent
	if len(msg) < 4 {
		return ev, false
	}
	kind := msg[0]
	body := msg[4:]
	if n := int(msg[1])<<16 | int(msg[2])<<8 | int(msg[3]); n < len(body) {
		body = body[:n]
	}
	take := func(n int) ([]byte, bool) {
		if len(body) < n {
			return nil, false
		}
		out := body[:n]
		body = body[n:]
		return out, true
	}
	vector := func(prefix int) ([]byte, bool) {
		raw, ok := take(prefix)
		if !ok {
			return nil, false
		}
		n := 0
		for _, b := range raw {
			n = n<<8 | int(b)
		}
		return take(n)
	}
	legacy, ok := take(2)
	if !ok {
		return ev, false
	}
	ev.TLSVersion = tlsVersionName(binary.BigEndian.Uint16(legacy))
	if _, ok := take(32); !ok {
		return ev, false
	}
	if _, ok := vector(1); !ok { // session id
		return ev, false
	}
	switch kind {
	case 1:
		ev.TLS = "client_hello"
		if _, ok := vector(2); !ok { // cipher suites
			return ev, false
		}
		if _, ok := vector(1); !ok { // compression methods
			return ev, false
		}
	case 2:
		ev.TLS = "server_hello"
		if _, ok := take(3); !ok { // cipher suite, compression method
			return ev, false
		}
	default:
		return ev, false
	}
	exts, ok := vector(2)
	if !ok {
		return ev, true // a hello without extensions
	}
	for len(exts) >= 4 {
		typ := binary.BigEndian.Uint16(exts[0:2])
		n := int(binary.BigEndian.Uint16(exts[2:4]))
		if len(exts) < 4+n {
			break
		}
		data := exts[4 : 4+n]
		exts = exts[4+n:]
		switch {
		case typ == 0 && kind == 1 && len(data) >= 5 && data[2] == 0: // server_name, host_name
			if l := int(binary.BigEndian.Uint16(data[3:5])); len(data) >= 5+l {
				ev.SNI = string(data[5 : 5+l])
			}
		case typ == 43 && kind == 2 && len(data) == 2: // supported_versions, the server's choice
			ev.TLSVersion = tlsVersionName(binary.BigEndian.Uint16(data))
		case typ == 43 && kind == 1 && len(data) >= 3: // supported_versions, the client's offer
			best := uint16(0)
			for i := 1; i+1 <= int(data[0]) && i+1 < len(data); i += 2 {
				// GREASE values (0x?a?a) are not versions.
				if v := binary.BigEndian.Uint16(data[i:]); v > best && v&0x0f0f != 0x0a0a {
					best = v
				}
			}
			if best != 0 {
				ev.TLSVersion = "up to " + tlsVersionName(best)
			}
		}
	}
	return ev, true
}

func tlsVersionName(v uint16) string {
	switch v {
	case 0x0301:
		return "TLS 1.0"
	case 0x0302:
		return "TLS 1.1"
	case 0x0303:
		return "TLS 1.2"
	case 0x0304:
		return "TLS 1.3"
	}
	return fmt.Sprintf("0x%04x", v)
}

func (s *sniffer) classifyOpaque(dir *direction) {
	dir.classified, dir.plaintext = true, false
	first := dir.buf
	if len(first) > 16 {
		first = first[:16]
	}
	s.emitEvent(dir, sniffEvent{
		Kind:       "opaque",
		Plaintext:  boolPtr(false),
		FirstBytes: hex.EncodeToString(first),
		Note:       "first bytes are not the plaintext BitTorrent handshake (MSE/PE encrypted, or not BitTorrent)",
	})
	dir.buf = nil
}

func (s *sniffer) handleExtended(dir *direction, extID int64, payload []byte) {
	if extID == 0 {
		value, _, err := bdecode(payload)
		dict, ok := value.(map[string]any)
		if err != nil || !ok {
			s.emitEvent(dir, sniffEvent{Kind: "ext_handshake", Note: "undecodable extension handshake"})
			return
		}
		m := map[string]int64{}
		if raw, ok := dict["m"].(map[string]any); ok {
			for k, v := range raw {
				if n, ok := v.(int64); ok {
					m[k] = n
				}
			}
		}
		dir.peerM = m
		client := ""
		if v, ok := dict["v"].([]byte); ok {
			client = string(v)
		}
		_, pex := m["ut_pex"]
		if pex && m["ut_pex"] == 0 {
			pex = false // id 0 disables the extension (BEP 10)
		}
		s.emitEvent(dir, sniffEvent{Kind: "ext_handshake", M: m, Client: client, UTPex: boolPtr(pex)})
		return
	}
	// A message dir sends uses the id the receiving side assigned.
	if dir.reverse != nil && dir.reverse.peerM != nil {
		if id, ok := dir.reverse.peerM["ut_pex"]; ok && id == extID && id != 0 {
			ev := sniffEvent{Kind: "ut_pex", ExtID: &extID, Bytes: len(payload)}
			if s.swarm {
				ev.Peers = pexAdded(payload)
			}
			s.emitEvent(dir, ev)
		}
	}
	s.swarmExtended(dir, extID, payload)
}

func printable(raw []byte) string {
	var b bytes.Buffer
	for _, c := range raw {
		if c >= 0x20 && c < 0x7f && c != '\\' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, `\x%02x`, c)
		}
	}
	return b.String()
}

// bdecode reads one bencoded value.
func bdecode(in []byte) (any, []byte, error) {
	if len(in) == 0 {
		return nil, nil, fmt.Errorf("empty")
	}
	switch c := in[0]; {
	case c == 'i':
		end := bytes.IndexByte(in, 'e')
		if end < 0 {
			return nil, nil, fmt.Errorf("unterminated int")
		}
		n, err := strconv.ParseInt(string(in[1:end]), 10, 64)
		return n, in[end+1:], err
	case c == 'l':
		var list []any
		rest := in[1:]
		for len(rest) > 0 && rest[0] != 'e' {
			var item any
			var err error
			if item, rest, err = bdecode(rest); err != nil {
				return nil, nil, err
			}
			list = append(list, item)
		}
		if len(rest) == 0 {
			return nil, nil, fmt.Errorf("unterminated list")
		}
		return list, rest[1:], nil
	case c == 'd':
		dict := map[string]any{}
		rest := in[1:]
		for len(rest) > 0 && rest[0] != 'e' {
			key, after, err := bdecode(rest)
			if err != nil {
				return nil, nil, err
			}
			k, ok := key.([]byte)
			if !ok {
				return nil, nil, fmt.Errorf("non-string key")
			}
			var value any
			if value, rest, err = bdecode(after); err != nil {
				return nil, nil, err
			}
			dict[string(k)] = value
		}
		if len(rest) == 0 {
			return nil, nil, fmt.Errorf("unterminated dict")
		}
		return dict, rest[1:], nil
	case c >= '0' && c <= '9':
		colon := bytes.IndexByte(in, ':')
		if colon < 0 {
			return nil, nil, fmt.Errorf("bad string")
		}
		n, err := strconv.Atoi(string(in[:colon]))
		if err != nil || n < 0 || colon+1+n > len(in) {
			return nil, nil, fmt.Errorf("bad string length")
		}
		return in[colon+1 : colon+1+n], in[colon+1+n:], nil
	default:
		return nil, nil, fmt.Errorf("unexpected byte %q", c)
	}
}

// maxHTTPMessage bounds one buffered tracker request or answer.
const maxHTTPMessage = 1 << 20

// parseHTTP decodes HTTP/1.x messages on a tracker connection: the request
// line from the client, and the status, headers and body of each answer, with
// the bencoded body summarised (interval, min interval, tracker id, failure
// reason, peer counts).
func (s *sniffer) parseHTTP(dir *direction) {
	response := s.httpPorts[portOfEndpoint(dir.src)]
	for len(dir.buf) > 0 {
		head := bytes.Index(dir.buf, []byte("\r\n\r\n"))
		if head < 0 {
			if len(dir.buf) > maxHTTPMessage {
				s.markGap(dir, "HTTP header larger than 1 MiB")
			}
			return
		}
		lines := bytes.Split(dir.buf[:head], []byte("\r\n"))
		headers := map[string]string{}
		for _, line := range lines[1:] {
			if k, v, ok := bytes.Cut(line, []byte(":")); ok {
				headers[string(bytes.ToLower(bytes.TrimSpace(k)))] = string(bytes.TrimSpace(v))
			}
		}
		rest := dir.buf[head+4:]
		var body []byte
		consumed := head + 4
		switch {
		case strings.EqualFold(headers["transfer-encoding"], "chunked"):
			decoded, used, complete := dechunk(rest)
			if !complete {
				if len(dir.buf) > maxHTTPMessage {
					s.markGap(dir, "chunked HTTP body larger than 1 MiB")
				}
				return
			}
			body, consumed = decoded, consumed+used
		case headers["content-length"] != "":
			n, err := strconv.Atoi(headers["content-length"])
			if err != nil || n < 0 || n > maxHTTPMessage {
				s.markGap(dir, "unusable Content-Length "+headers["content-length"])
				return
			}
			if len(rest) < n {
				return
			}
			body, consumed = rest[:n], consumed+n
		}
		first := strings.SplitN(string(lines[0]), " ", 3)
		ev := sniffEvent{Kind: "http_request", Headers: headers}
		if response {
			ev.Kind = "http_response"
			if len(first) >= 2 {
				ev.Status, _ = strconv.Atoi(first[1])
			}
			// body_b64 keeps the bytes as sent; body_text and answer read
			// the decoded entity (a tracker may gzip its announce answers).
			ev.BodyB64 = base64.StdEncoding.EncodeToString(body)
			if strings.EqualFold(headers["content-encoding"], "gzip") {
				zr, err := gzip.NewReader(bytes.NewReader(body))
				if err == nil {
					body, err = io.ReadAll(zr)
				}
				if err != nil {
					ev.Note = "gzip body did not decode: " + err.Error()
				}
			}
			ev.BodyText = printable(body)
			ev.Answer = summariseAnswer(body)
		} else {
			if len(first) >= 2 {
				ev.Method, ev.URI = first[0], first[1]
			}
			ev.RequestLine = string(lines[0])
			for _, line := range lines[1:] {
				ev.HeaderLines = append(ev.HeaderLines, string(line))
			}
		}
		s.emitEvent(dir, ev)
		dir.buf = dir.buf[consumed:]
	}
}

// dechunk decodes a complete chunked body, or reports it incomplete.
func dechunk(in []byte) (body []byte, used int, complete bool) {
	pos := 0
	for {
		eol := bytes.Index(in[pos:], []byte("\r\n"))
		if eol < 0 {
			return nil, 0, false
		}
		sizeField, _, _ := bytes.Cut(in[pos:pos+eol], []byte(";"))
		size, err := strconv.ParseInt(string(bytes.TrimSpace(sizeField)), 16, 64)
		if err != nil || size < 0 {
			return nil, 0, false
		}
		pos += eol + 2
		if size == 0 {
			end := bytes.Index(in[pos:], []byte("\r\n"))
			if end < 0 {
				return nil, 0, false
			}
			return body, pos + end + 2, true
		}
		if len(in) < pos+int(size)+2 {
			return nil, 0, false
		}
		body = append(body, in[pos:pos+int(size)]...)
		pos += int(size) + 2
	}
}

// summariseAnswer pulls the fields a tracker regression asserts on out of a
// bencoded announce or scrape answer.
func summariseAnswer(body []byte) map[string]any {
	value, _, err := bdecode(body)
	dict, ok := value.(map[string]any)
	if err != nil || !ok {
		return nil
	}
	out := map[string]any{}
	keys := make([]string, 0, len(dict))
	for k := range dict {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out["keys"] = keys
	for _, k := range []string{"interval", "min interval", "complete", "incomplete", "downloaded", "retry in"} {
		if v, ok := dict[k]; ok {
			out[k] = v
		}
	}
	for _, k := range []string{"tracker id", "failure reason", "warning message", "retry in"} {
		if v, ok := dict[k].([]byte); ok {
			out[k] = string(v)
		}
	}
	switch peers := dict["peers"].(type) {
	case []byte:
		out["peers_compact_count"] = len(peers) / 6
		var list []string
		for i := 0; i+6 <= len(peers); i += 6 {
			list = append(list, endpoint(peers[i:i+4], binary.BigEndian.Uint16(peers[i+4:i+6])))
		}
		out["peers"] = list
	case []any:
		out["peers_dict_count"] = len(peers)
	}
	if six, ok := dict["peers6"].([]byte); ok {
		out["peers6_count"] = len(six) / 18
	}
	if files, ok := dict["files"].(map[string]any); ok {
		out["files_count"] = len(files)
	}
	return out
}

func portOfEndpoint(addr string) uint16 {
	idx := strings.LastIndexByte(addr, ':')
	if idx < 0 {
		return 0
	}
	n, _ := strconv.ParseUint(addr[idx+1:], 10, 16)
	return uint16(n)
}
