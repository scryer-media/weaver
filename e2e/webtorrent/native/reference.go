// SPDX-License-Identifier: GPL-3.0-or-later
// Fixed BitTorrent counterpart for head_to_head.py. Build in an external
// Go module with Pion WebRTC v4.0.0 and ICE v4.0.2, as used by the Go fixture.
// No torrent library, disk scheduling, peer discovery or remote services.

//go:build ignore

package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"strings"

	"github.com/pion/ice/v4"
	"github.com/pion/webrtc/v4"
)

const block = 16384
const count = 4096
const window = 128
const identity = "-PI0001-012345678901"

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func require(ok bool) {
	if !ok {
		panic("reference peer contract failed")
	}
}

func signal(sdp string) string {
	lines := []string{}
	candidates := 0
	for _, line := range strings.Split(sdp, "\r\n") {
		if strings.HasPrefix(line, "a=candidate:") {
			f := strings.Fields(line)
			require(len(f) >= 8 && strings.EqualFold(f[2], "udp") && f[4] == "127.0.0.1")
			if f[1] != "1" {
				continue
			}
			candidates++
		}
		lines = append(lines, line)
	}
	require(candidates == 1)
	return strings.Join(lines, "\r\n")
}

func connect(input *bufio.Scanner) (*webrtc.PeerConnection, *webrtc.DataChannel, io.Reader) {
	var settings webrtc.SettingEngine
	settings.DetachDataChannels()
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetIPFilter(func(ip net.IP) bool { return ip.Equal(net.IPv4(127, 0, 0, 1)) })
	settings.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	pc, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings)).NewPeerConnection(webrtc.Configuration{})
	must(err)
	dc, err := pc.CreateDataChannel("data", nil)
	must(err)
	ready := make(chan io.Reader, 1)
	dc.OnOpen(func() {
		// A libtorrent message can exceed the default OnMessage read buffer.
		stream, err := dc.Detach()
		must(err)
		ready <- bufio.NewReaderSize(stream, 1<<20)
	})
	offer, err := pc.CreateOffer(nil)
	must(err)
	done := webrtc.GatheringCompletePromise(pc)
	must(pc.SetLocalDescription(offer))
	<-done
	must(json.NewEncoder(os.Stdout).Encode(signal(pc.LocalDescription().SDP)))
	require(input.Scan())
	var answer string
	must(json.Unmarshal(input.Bytes(), &answer))
	must(pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: signal(answer)}))
	return pc, dc, <-ready
}

func message(id byte, payload []byte) []byte {
	packet := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(packet, uint32(1+len(payload)))
	packet[4] = id
	copy(packet[5:], payload)
	return packet
}

func main() {
	require(len(os.Args) == 3 && (os.Args[1] == "upload" || os.Args[1] == "download"))
	seed := os.Args[1] == "download" // direction is relative to the client under test
	hash, err := hex.DecodeString(os.Args[2])
	must(err)
	require(len(hash) == 20)
	data, err := os.ReadFile("/tmp/reference.data")
	must(err)
	require(len(data) == count*block)
	input := bufio.NewScanner(os.Stdin)
	pc, dc, in := connect(input)
	defer pc.Close()
	header := make([]byte, 68)
	copy(header, "\x13BitTorrent protocol")
	copy(header[28:], hash)
	copy(header[48:], identity)
	must(dc.Send(header))
	_, err = io.ReadFull(in, header)
	must(err)
	require(string(header[:20]) == "\x13BitTorrent protocol" && bytes.Equal(header[28:48], hash))
	fmt.Println("READY")
	require(input.Scan() && input.Text() == "GO")
	if seed {
		must(dc.Send(message(5, bytes.Repeat([]byte{255}, count/8))))
		must(dc.Send(message(1, nil)))
	} else {
		must(dc.Send(message(2, nil)))
	}
	var seen [count]bool
	var next, received int
	choked := true
	var size [4]byte
	buf := make([]byte, block+9)
	for {
		if _, err = io.ReadFull(in, size[:]); err != nil {
			if seed && received == count {
				break
			}
			must(err)
		}
		n := binary.BigEndian.Uint32(size[:])
		if n == 0 {
			continue
		}
		require(n <= uint32(len(buf)))
		msg := buf[:n]
		_, err = io.ReadFull(in, msg)
		must(err)
		switch msg[0] {
		case 0, 1:
			choked = msg[0] == 0
		case 6:
			require(seed && n == 13)
			i := int(binary.BigEndian.Uint32(msg[1:]))
			require(i < count && binary.BigEndian.Uint32(msg[5:]) == 0 && binary.BigEndian.Uint32(msg[9:]) == block)
			piece := make([]byte, 8+block)
			copy(piece, msg[1:9])
			copy(piece[8:], data[i*block:(i+1)*block])
			must(dc.Send(message(7, piece)))
			if !seen[i] {
				seen[i] = true
				received++
				if received == count {
					fmt.Println("SENT")
				}
			}
		case 7:
			require(!seed && n == 9+block)
			i := int(binary.BigEndian.Uint32(msg[1:]))
			require(i < next && !seen[i] && binary.BigEndian.Uint32(msg[5:]) == 0)
			require(bytes.Equal(msg[9:], data[i*block:(i+1)*block]))
			seen[i] = true
			received++
			if received == count {
				fmt.Println("COMPLETE")
			}
		}
		if !seed && !choked {
			for next < count && next-received < window {
				var req [12]byte
				binary.BigEndian.PutUint32(req[:], uint32(next))
				binary.BigEndian.PutUint32(req[8:], block)
				must(dc.Send(message(6, req[:])))
				next++
			}
		}
		if received == count && !seed {
			break
		}
	}
	input.Scan()
}
