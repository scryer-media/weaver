// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestI2POnlyAllowsTheRouterAlone(t *testing.T) {
	_, swarm, err := net.ParseCIDR("10.9.0.0/24")
	if err != nil {
		t.Fatal(err)
	}
	judge := func(events ...event) []string {
		return I2POnly(events, []string{"10.9.0.2", "10.8.0.2"}, []*net.IPNet{swarm}, []string{"10.9.0.4:7656", "10.9.0.5:7656"})
	}
	sam := event{Kind: "flow", Proto: "tcp", Src: "10.9.0.2:40000", Dst: "10.9.0.5:7656"}
	if got := judge(sam,
		event{Kind: "flow", Proto: "udp", Src: "10.9.0.2:40001", Dst: "10.9.0.1:53"},
		event{Kind: "flow", Proto: "tcp", Src: "10.8.0.2:40002", Dst: "10.8.0.9:119"},
		event{Kind: "flow", Proto: "tcp", Src: "10.9.0.9:40003", Dst: "10.9.0.2:9090"},
	); len(got) != 0 {
		t.Fatalf("allowed flows were refused: %v", got)
	}
	for name, ev := range map[string]event{
		"a peer":                   {Kind: "flow", Proto: "tcp", Src: "10.9.0.2:1", Dst: "10.9.0.7:6881"},
		"a tracker":                {Kind: "http_request", Src: "10.9.0.2:1", Dst: "10.9.0.8:8080"},
		"a DHT node":               {Kind: "dht", Proto: "udp", Src: "10.9.0.2:1", Dst: "10.9.0.8:8080"},
		"the router's other port":  {Kind: "flow", Proto: "tcp", Src: "10.9.0.2:1", Dst: "10.9.0.5:21000"},
		"the router by a datagram": {Kind: "flow", Proto: "udp", Src: "10.9.0.2:1", Dst: "10.9.0.5:7656"},
	} {
		if got := judge(sam, ev); len(got) != 1 {
			t.Errorf("%s: %v, want one finding", name, got)
		}
	}
	if got := judge(); len(got) != 1 || !strings.Contains(got[0], "no connection") {
		t.Fatalf("a capture without the router passed: %v", got)
	}
}

func TestI2PAnnouncesNameTheirOwnAddress(t *testing.T) {
	clients := []string{"a.b32.i2p", "b.b32.i2p"}
	good := []trackerEvent{
		{Infohash: "h", IP: "a.b32.i2p", Named: "a.b32.i2p"},
		{Infohash: "h", IP: "b.b32.i2p"},
		{Infohash: "other", IP: "c.b32.i2p"},
	}
	if err := I2PAnnounces(good, "h", clients); err != nil {
		t.Fatal(err)
	}
	for name, ev := range map[string]trackerEvent{
		"a stranger":        {Infohash: "h", IP: "c.b32.i2p"},
		"another's address": {Infohash: "h", IP: "a.b32.i2p", Named: "b.b32.i2p"},
	} {
		if err := I2PAnnounces([]trackerEvent{ev}, "h", clients); err == nil {
			t.Errorf("%s passed", name)
		}
	}
}

func TestI2PFixtureListsSourcesOffI2PAndKeepsItsHash(t *testing.T) {
	fix, err := Build(t.TempDir(), Spec{Name: "x", Format: V1, Piece: 16 << 10, Files: twoFiles(40000, 70), Announce: "http://t.b32.i2p/announce", Seed: "s"})
	if err != nil {
		t.Fatal(err)
	}
	addClearSources(fix)
	path := filepath.Join(t.TempDir(), "x.torrent")
	if err := fix.WriteVariant(path, fix.Spec.Announce); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"8:announce", "13:announce-list", "http://swarm-clear:8080/announce", "8:url-list"} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("the torrent lacks %q", want)
		}
	}
}

// The services the checks name are the compose file's.
func TestI2PServicesAreInTheComposeFile(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "docker-compose.swarm-i2p.yml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, service := range []string{svcWeaver, svcCapture, svcI2PRouter, svcI2PQbtSAM, svcI2PQbt, svcI2PClear, svcAPI} {
		if !strings.Contains(string(raw), "\n  "+service+":\n") {
			t.Errorf("no service %s", service)
		}
	}
	relay, err := os.ReadFile(filepath.Join("..", "..", "services", "swarm-i2p-api", "default.conf"))
	if err != nil {
		t.Fatal(err)
	}
	var ports []string
	for _, line := range strings.Split(string(relay), "\n") {
		if port, ok := strings.CutPrefix(strings.TrimSpace(line), "listen "); ok {
			ports = append(ports, strings.TrimSuffix(port, ";")+"/tcp")
		}
	}
	if want := []string{apiI2PQbt, apiI2PTracker, apiI2PClear}; !reflect.DeepEqual(ports, want) {
		t.Errorf("the relay listens on %v, want %v", ports, want)
	}
}
