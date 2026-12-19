// SPDX-License-Identifier: GPL-3.0-or-later
// Linux peer for peer.py --anacrolix. Build with anacrolix/torrent v1.66.2.
// In a disposable Go module containing this file, fetch the test dependency
// with go get github.com/anacrolix/torrent@v1.66.2, then build offline.
//
//	GOPROXY=off CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -mod=readonly -trimpath -o anacrolix anacrolix.go

//go:build ignore

package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/anacrolix/torrent"
)

func main() {
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM)
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = "/tmp/data"
	cfg.NoDHT = true
	cfg.DisablePEX = true
	cfg.DisableWebseeds = true
	cfg.NoDefaultPortForwarding = true
	cfg.DisableIPv6 = true
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.Seed = true
	cfg.SetListenAddr("127.0.0.1:0")
	cfg.ICEServers = []string{"stun:127.0.0.1:3478"}
	client, err := torrent.NewClient(cfg)
	if err != nil {
		panic(err)
	}
	defer client.Close()
	t, err := client.AddTorrentFromFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	t.DownloadAll()
	select {
	case <-t.Complete().On():
		fmt.Println("COMPLETE")
		<-stop
	case <-stop:
	}
}
