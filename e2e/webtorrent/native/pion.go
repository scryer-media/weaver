// SPDX-License-Identifier: GPL-3.0-or-later
// Framed binary echo for peer.py --echo --echo-peer. Use a local Pion
// checkout (tested with f96e3a1) and its populated Go module cache.
//
//	GOPROXY=off GOTOOLCHAIN=local GOWORK=off CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
//	  go -C "$PION" build -trimpath -mod=readonly -o "$PWD/target/pion-echo" "$PWD/e2e/webtorrent/native/pion.go"

//go:build ignore

package main

import (
	"encoding/binary"
	"io"
	"net"
	"os"
	"strings"

	"github.com/pion/ice/v4"
	"github.com/pion/webrtc/v4"
)

func check(err error) {
	if err != nil {
		panic("Pion operation failed")
	}
}

func remote(pc *webrtc.PeerConnection, typ webrtc.SDPType) {
	var n uint32
	check(binary.Read(os.Stdin, binary.BigEndian, &n))
	if n > 65536 {
		panic("oversized SDP")
	}
	body := make([]byte, n)
	_, err := io.ReadFull(os.Stdin, body)
	check(err)
	validate(string(body))
	check(pc.SetRemoteDescription(webrtc.SessionDescription{Type: typ, SDP: string(body)}))
}

func validate(s string) {
	count := 0
	var port string
	for _, line := range strings.Split(s, "\r\n") {
		if strings.HasPrefix(line, "a=candidate:") {
			f := strings.Fields(line)
			if len(f) < 8 || f[4] != "127.0.0.1" || !strings.EqualFold(f[2], "udp") || f[7] != "host" {
				panic("non-loopback candidate")
			}
			if port != "" && port != f[5] {
				panic("distinct candidate addresses")
			}
			port = f[5]
			if f[1] == "1" {
				count++
			} else if f[1] != "2" {
				panic("unexpected component")
			}
		}
	}
	if count != 1 {
		panic("expected one loopback candidate")
	}
}

func local(pc *webrtc.PeerConnection, local webrtc.SessionDescription, err error) {
	check(err)
	gathered := webrtc.GatheringCompletePromise(pc)
	check(pc.SetLocalDescription(local))
	<-gathered
	s := pc.LocalDescription().SDP
	validate(s)
	check(binary.Write(os.Stdout, binary.BigEndian, uint32(len(s))))
	_, err = io.WriteString(os.Stdout, s)
	check(err)
}

func echo(dc *webrtc.DataChannel) {
	dc.OnMessage(func(m webrtc.DataChannelMessage) {
		if m.IsString {
			panic("binary channel required")
		}
		check(dc.Send(m.Data))
	})
}

func main() {
	if len(os.Args) != 2 || (os.Args[1] != "offer" && os.Args[1] != "answer") {
		panic("expected offer or answer")
	}
	var settings webrtc.SettingEngine
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetIPFilter(func(ip net.IP) bool { return ip.Equal(net.IPv4(127, 0, 0, 1)) })
	settings.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	check(err)
	defer pc.Close()
	if os.Args[1] == "offer" {
		dc, err := pc.CreateDataChannel("data", nil)
		check(err)
		echo(dc)
		offer, err := pc.CreateOffer(nil)
		local(pc, offer, err)
		remote(pc, webrtc.SDPTypeAnswer)
	} else {
		pc.OnDataChannel(echo)
		remote(pc, webrtc.SDPTypeOffer)
		answer, err := pc.CreateAnswer(nil)
		local(pc, answer, err)
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
}
