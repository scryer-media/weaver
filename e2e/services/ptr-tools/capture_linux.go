// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//go:build linux

package main

import (
	"fmt"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

const (
	// captureRcvBuf is the kernel receive buffer asked for. At veth speed the
	// default (~200 KiB) overflows within milliseconds of a bulk transfer, and
	// every dropped frame is a hole in a reassembled stream.
	captureRcvBuf     = 256 << 20
	solPacket         = 263
	packetStatistics  = 6
	soRcvBufForce     = 33
	captureQueueDepth = 1 << 16
	statsEvery        = 2 * time.Second
)

// capture reads every frame in this network namespace (both directions) from
// an AF_PACKET socket. It needs CAP_NET_RAW, and CAP_NET_ADMIN for a receive
// buffer above net.core.rmem_max. It emits "start" once the socket is open
// and "capture_stats" (cumulative kernel packet and drop counts) whenever they
// change. On SIGTERM/SIGINT it drains the kernel buffer, parses every frame,
// reports open holes and ends with a capture_stats line whose note starts
// "final": only after that line is the capture complete.
func capture(s *sniffer) error {
	const ethPAll = 0x0003
	proto := int((ethPAll<<8)&0xff00 | ethPAll>>8) // htons(ETH_P_ALL)
	fd, err := syscall.Socket(syscall.AF_PACKET, syscall.SOCK_RAW, proto)
	if err != nil {
		return fmt.Errorf("AF_PACKET socket (needs CAP_NET_RAW): %w", err)
	}
	defer syscall.Close(fd)
	how := "SO_RCVBUFFORCE"
	if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, soRcvBufForce, captureRcvBuf); err != nil {
		how = "SO_RCVBUF (SO_RCVBUFFORCE refused: " + err.Error() + ")"
		_ = syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_RCVBUF, captureRcvBuf)
	}
	effective, _ := syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_RCVBUF)
	s.emit(sniffEvent{
		Time: s.nowFunc().UTC().Format(time.RFC3339Nano),
		Kind: "start",
		Note: fmt.Sprintf("AF_PACKET open; following ports %v; tracker HTTP ports %v; rcvbuf %d bytes via %s", s.portList(), s.httpPortList(), effective, how),
	})

	var (
		statsMu        sync.Mutex
		packets, drops uint64
	)
	readStats := func() (uint64, uint64, bool) {
		var st struct{ Packets, Drops uint32 }
		size := uint32(unsafe.Sizeof(st))
		_, _, errno := syscall.Syscall6(syscall.SYS_GETSOCKOPT, uintptr(fd), solPacket, packetStatistics,
			uintptr(unsafe.Pointer(&st)), uintptr(unsafe.Pointer(&size)), 0)
		statsMu.Lock()
		defer statsMu.Unlock()
		if errno != 0 {
			s.emit(sniffEvent{
				Time: s.nowFunc().UTC().Format(time.RFC3339Nano), Kind: "capture_error",
				Note: "PACKET_STATISTICS getsockopt failed: " + errno.Error() + "; drop counts are stale",
			})
			return packets, drops, false
		}
		// Reading PACKET_STATISTICS resets the kernel counters; keep totals.
		packets += uint64(st.Packets)
		drops += uint64(st.Drops)
		return packets, drops, st.Packets != 0 || st.Drops != 0
	}
	emitStats := func(note string) {
		p, d, _ := readStats()
		s.emit(sniffEvent{
			Time: s.nowFunc().UTC().Format(time.RFC3339Nano), Kind: "capture_stats",
			Packets: &p, Drops: &d, Note: note,
		})
	}

	// The reader owns the socket. A receive timeout lets it notice the stop
	// request; once asked to stop it drains the kernel buffer with
	// non-blocking reads until EAGAIN, so no frame queued before the signal is
	// left unread, then closes frames.
	_ = syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &syscall.Timeval{Usec: 200000})
	frames := make(chan []byte, captureQueueDepth)
	readErr := make(chan error, 1)
	var stopping atomic.Bool
	drainedFrames := make(chan int, 1)
	go func() {
		defer close(frames)
		buf := make([]byte, 1<<18)
		drained := 0
		for {
			flags := syscall.MSG_TRUNC
			if stopping.Load() {
				flags |= syscall.MSG_DONTWAIT
			}
			n, from, err := syscall.Recvfrom(fd, buf, flags)
			if err != nil {
				if err == syscall.EINTR {
					continue
				}
				if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
					if stopping.Load() {
						drainedFrames <- drained
						return
					}
					continue
				}
				readErr <- err
				return
			}
			if stopping.Load() {
				drained++
			}
			if ll, ok := from.(*syscall.SockaddrLinklayer); ok && ll.Hatype == syscall.ARPHRD_LOOPBACK {
				continue
			}
			if n > len(buf) {
				s.emit(sniffEvent{
					Time: s.nowFunc().UTC().Format(time.RFC3339Nano), Kind: "capture_error",
					Note: fmt.Sprintf("frame of %d bytes truncated to %d; its stream cannot be trusted", n, len(buf)),
				})
				n = len(buf)
			}
			frame := make([]byte, n)
			copy(frame, buf[:n])
			frames <- frame
		}
	}()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	ticker := time.NewTicker(statsEvery)
	defer ticker.Stop()
	var stopNote string
	var failed error
	for {
		select {
		case frame, ok := <-frames:
			if !ok {
				// The reader drained the kernel buffer after the signal (or
				// failed): every frame captured is now parsed.
				drained := -1
				select {
				case drained = <-drainedFrames:
				default:
				}
				if failed == nil {
					select {
					case failed = <-readErr:
					default:
					}
				}
				s.flushOpen()
				emitStats(fmt.Sprintf("final, at %s; %d frames drained from the kernel buffer after the signal", stopNote, drained))
				return failed
			}
			s.handleFrame(frame)
		case <-ticker.C:
			if p, d, changed := readStats(); changed {
				s.emit(sniffEvent{
					Time: s.nowFunc().UTC().Format(time.RFC3339Nano), Kind: "capture_stats",
					Packets: &p, Drops: &d,
				})
			}
		case sig := <-signals:
			if stopNote == "" {
				stopNote = sig.String()
				stopping.Store(true)
			}
		case err := <-readErr:
			// The reader has stopped; consume what it queued until it
			// closes the channel.
			failed = err
			if stopNote == "" {
				stopNote = "read error: " + err.Error()
				stopping.Store(true)
			}
		}
	}
}
