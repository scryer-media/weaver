// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package main

import (
	"testing"
)

// Without -swarm the sniffer's output is what it was: no flow lines, no KRPC
// fields.
func TestSwarmDecodingIsOffByDefault(t *testing.T) {
	var events []sniffEvent
	s := newSniffer(nil, func(ev sniffEvent) { events = append(events, ev) })
	a, node := [4]byte{10, 0, 0, 3}, [4]byte{10, 0, 0, 7}
	s.handleFrame(udpFrame(a, node, 19682, 6881, []byte("d1:ad2:id20:aaaaaaaaaaaaaaaaaaaae1:q4:ping1:t2:aa1:y1:qe")))
	s.handleFrame(frame(a, node, 40000, 6881, 1, 0x02, nil))
	if len(events) != 1 || events[0].Kind != "dht" || events[0].KRPC != "" || events[0].Query != "" {
		t.Fatalf("events %+v", events)
	}
}

func TestSwarmReportsFlowsOnceAndKRPC(t *testing.T) {
	var events []sniffEvent
	s := newSniffer([]uint16{6881}, func(ev sniffEvent) { events = append(events, ev) })
	s.swarm = true
	a, node, out := [4]byte{10, 0, 0, 3}, [4]byte{10, 0, 0, 7}, [4]byte{93, 184, 216, 34}
	// A SYN to a port the sniffer does not follow is still a flow; its
	// SYN-ACK and a repeat SYN are not new ones.
	s.handleFrame(frame(a, out, 40000, 443, 1, 0x02, nil))
	s.handleFrame(frame(out, a, 443, 40000, 9, 0x12, nil))
	s.handleFrame(frame(a, out, 40000, 443, 1, 0x02, nil))
	peers := string([]byte{10, 0, 0, 9, 0x1a, 0xe1})
	s.handleFrame(udpFrame(node, a, 6881, 19682, []byte("d1:rd2:id20:bbbbbbbbbbbbbbbbbbbb6:valuesl6:"+peers+"ee1:t2:aa1:y1:re")))
	s.handleFrame(udpFrame(a, node, 19682, 6881, []byte("d1:ad2:id20:aaaaaaaaaaaaaaaaaaaa9:info_hash20:cccccccccccccccccccce1:q9:get_peers1:t2:ab1:y1:qe")))
	var flows, dht []sniffEvent
	for _, ev := range events {
		switch ev.Kind {
		case "flow":
			flows = append(flows, ev)
		case "dht":
			dht = append(dht, ev)
		}
	}
	if len(flows) != 3 || flows[0].Proto != "tcp" || flows[0].Src != "10.0.0.3:40000" || flows[0].Dst != "93.184.216.34:443" {
		t.Fatalf("flows %+v", flows)
	}
	if len(dht) != 2 || dht[0].KRPC != "r" || len(dht[0].Peers) != 1 || dht[0].Peers[0] != "10.0.0.9:6881" || dht[0].Txn != "6161" {
		t.Fatalf("answer %+v", dht)
	}
	if dht[1].KRPC != "q" || dht[1].Query != "get_peers" || dht[1].InfoHash != "6363636363636363636363636363636363636363" {
		t.Fatalf("query %+v", dht[1])
	}
}

func TestSwarmDecodesPexAddedAndMetadata(t *testing.T) {
	added := string([]byte{10, 0, 0, 9, 0x1a, 0xe1, 10, 0, 0, 10, 0x1a, 0xe2})
	if got := pexAdded([]byte("d5:added12:" + added + "e")); len(got) != 2 || got[0] != "10.0.0.9:6881" || got[1] != "10.0.0.10:6882" {
		t.Fatalf("pex added %v", got)
	}
	if typ, piece, ok := metadataMessage([]byte("d8:msg_typei1e5:piecei0e10:total_sizei5eeHELLO")); !ok || typ != 1 || piece != 0 {
		t.Fatalf("metadata data message: %d %d %t", typ, piece, ok)
	}
	if _, _, ok := metadataMessage([]byte("not bencode")); ok {
		t.Fatal("garbage read as a ut_metadata message")
	}
}
