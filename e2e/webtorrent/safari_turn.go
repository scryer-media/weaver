// SPDX-License-Identifier: GPL-3.0-or-later
// Ephemeral loopback TURN for safari.py. Build in a populated Pion Go
// module with github.com/pion/turn/v5 v5.1.4, as for native/pion.go.
//
//	GOPROXY=off GOTOOLCHAIN=local GOWORK=off CGO_ENABLED=0 \
//	  go -C "$PION" build -trimpath -mod=readonly -o "$PWD/target/safari-turn" "$PWD/e2e/webtorrent/safari_turn.go"

//go:build ignore

package main

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"os"

	"github.com/pion/turn/v5"
)

func main() {
	const user, realm = "browser", "fixture"
	local := net.IPv4(127, 0, 0, 1)
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: local})
	if err != nil {
		panic(err)
	}
	defer listener.Close()
	var secret [32]byte
	rand.Read(secret[:])
	password := hex.EncodeToString(secret[:])
	server, err := turn.NewServer(turn.ServerConfig{
		Realm: realm,
		AuthHandler: func(request *turn.RequestAttributes) (string, []byte, bool) {
			if request.Username != user || request.Realm != realm {
				return "", nil, false
			}
			return user, turn.GenerateAuthKey(user, realm, password), true
		},
		ListenerConfigs: []turn.ListenerConfig{{
			Listener: listener,
			PermissionHandler: func(_ net.Addr, peer net.IP) bool {
				return peer.Equal(local)
			},
			RelayAddressGenerator: &turn.RelayAddressGeneratorStatic{
				RelayAddress: local,
				Address:      local.String(),
			},
		}},
	})
	if err != nil {
		panic(err)
	}
	defer server.Close()
	// Only the parent process receives this per-run credential.
	fmt.Println(listener.Addr().(*net.TCPAddr).Port, password)
	_, _ = io.Copy(io.Discard, os.Stdin)
}
