// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package main

import (
	"encoding/binary"
	"encoding/hex"
	"net"
	"strconv"
	"sync"
	"time"
)

// The public swarm gate's decoding, on only under `sniff -swarm`: every flow
// the namespace opens or answers (so the gate can list where a client went),
// the KRPC message type of a DHT datagram, the peers a ut_pex message adds,
// and the type and piece of a ut_metadata message. Without -swarm none of it
// is emitted and the output is unchanged.

// maxFlows bounds the flows remembered for first-sight reporting; past it a
// flow is reported each time it is seen again after being forgotten, which
// only repeats a line.
const maxFlows = 1 << 16

type flowBook struct {
	mu   sync.Mutex
	seen map[string]bool
}

// note emits one "flow" event the first time a flow is seen: a TCP SYN
// without ACK (the side that opened the connection is src), or the first UDP
// datagram from src to dst.
func (s *sniffer) noteFlow(proto string, srcIP []byte, sport uint16, dstIP []byte, dport uint16) {
	if !s.swarm {
		return
	}
	src, dst := endpoint(srcIP, sport), endpoint(dstIP, dport)
	key := proto + " " + src + ">" + dst
	s.flows.mu.Lock()
	if s.flows.seen == nil || len(s.flows.seen) >= maxFlows {
		s.flows.seen = map[string]bool{}
	}
	if s.flows.seen[key] {
		s.flows.mu.Unlock()
		return
	}
	s.flows.seen[key] = true
	s.flows.mu.Unlock()
	s.emit(sniffEvent{Time: s.nowFunc().UTC().Format(time.RFC3339Nano), Kind: "flow", Proto: proto, Src: src, Dst: dst})
}

// krpcFields fills a DHT event's message type ("q", "r", "e"), query name,
// transaction id (hex), the info_hash a get_peers or announce_peer names, and
// the peers a get_peers answer carries in values (BEP 5).
func krpcFields(ev *sniffEvent, payload []byte) {
	value, _, err := bdecode(payload)
	dict, ok := value.(map[string]any)
	if err != nil || !ok {
		ev.Note = "undecodable KRPC message"
		return
	}
	if y, ok := dict["y"].([]byte); ok {
		ev.KRPC = string(y)
	}
	if q, ok := dict["q"].([]byte); ok {
		ev.Query = string(q)
	}
	if t, ok := dict["t"].([]byte); ok {
		ev.Txn = hex.EncodeToString(t)
	}
	if a, ok := dict["a"].(map[string]any); ok {
		if ih, ok := a["info_hash"].([]byte); ok && len(ih) == 20 {
			ev.InfoHash = hex.EncodeToString(ih)
		}
	}
	if r, ok := dict["r"].(map[string]any); ok {
		if values, ok := r["values"].([]any); ok {
			for _, v := range values {
				if raw, ok := v.([]byte); ok {
					ev.Peers = append(ev.Peers, compactPeers(raw, 6)...)
				}
			}
		}
	}
}

// compactPeers reads BEP 23 compact peers: 4 address bytes and a port for
// IPv4 (width 6), 16 and a port for IPv6 (width 18).
func compactPeers(raw []byte, width int) []string {
	var out []string
	for i := 0; i+width <= len(raw); i += width {
		ip := net.IP(raw[i : i+width-2])
		port := binary.BigEndian.Uint16(raw[i+width-2 : i+width])
		out = append(out, net.JoinHostPort(ip.String(), strconv.Itoa(int(port))))
	}
	return out
}

// pexAdded is every peer a ut_pex message adds (BEP 11 added and added6).
func pexAdded(payload []byte) []string {
	value, _, err := bdecode(payload)
	dict, ok := value.(map[string]any)
	if err != nil || !ok {
		return nil
	}
	var out []string
	if raw, ok := dict["added"].([]byte); ok {
		out = append(out, compactPeers(raw, 6)...)
	}
	if raw, ok := dict["added6"].([]byte); ok {
		out = append(out, compactPeers(raw, 18)...)
	}
	return out
}

// metadataMessage reads a ut_metadata message's msg_type (0 request, 1 data,
// 2 reject) and piece (BEP 9). ok is false for anything else.
func metadataMessage(payload []byte) (msgType, piece int64, ok bool) {
	value, _, err := bdecode(payload)
	dict, isDict := value.(map[string]any)
	if err != nil || !isDict {
		return 0, 0, false
	}
	t, okT := dict["msg_type"].(int64)
	p, okP := dict["piece"].(int64)
	return t, p, okT && okP
}

// swarmExtended emits what -swarm adds for one extension message dir sent
// under the id the receiving side assigned.
func (s *sniffer) swarmExtended(dir *direction, extID int64, payload []byte) {
	if !s.swarm || dir.reverse == nil || dir.reverse.peerM == nil {
		return
	}
	if id, ok := dir.reverse.peerM["ut_metadata"]; ok && id == extID && id != 0 {
		if t, p, ok := metadataMessage(payload); ok {
			s.emitEvent(dir, sniffEvent{Kind: "ut_metadata", ExtID: &extID, MsgType: &t, Piece: &p, Bytes: len(payload)})
		}
	}
}
