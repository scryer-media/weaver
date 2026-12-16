// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// trackerDecode reads a binary announce parameter as UNIT3D-Announce does
// (utils::urlencoded_to_bytes): %XX is one byte, every other character is
// itself, so '+' is the byte 0x2B.
func trackerDecode(t *testing.T, s string) []byte {
	t.Helper()
	var out []byte
	for i := 0; i < len(s); i++ {
		if s[i] != '%' {
			out = append(out, s[i])
			continue
		}
		b, err := hex.DecodeString(s[i+1 : i+3])
		if err != nil {
			t.Fatalf("bad escape in %q: %v", s, err)
		}
		out = append(out, b...)
		i += 2
	}
	return out
}

func TestAnnounceEscapeEveryByteRoundTrips(t *testing.T) {
	all := make([]byte, 256)
	for i := range all {
		all[i] = byte(i)
	}
	got := announceEscape(all)
	if strings.ContainsAny(got, "+ &=?#") {
		t.Fatalf("escaped form holds a character a query reads specially: %q", got)
	}
	if back := trackerDecode(t, got); !bytes.Equal(back, all) {
		t.Fatalf("round trip lost bytes:\n got %x\nwant %x", back, all)
	}
}

func TestSendControlsNamesTheTorrentWithASpaceByte(t *testing.T) {
	// The infohash of the failing run: byte 16 is 0x20.
	const infoHash = "d84c59088f2399dbf6adc468e269c4c020698fe4"
	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := r.URL.RawQuery
		var ih string
		for _, part := range strings.Split(raw, "&") {
			if v, ok := strings.CutPrefix(part, "info_hash="); ok {
				ih = v
			}
		}
		mu.Lock()
		seen = append(seen, ih)
		mu.Unlock()
		fmt.Fprint(w, "d8:completei0e10:incompletei0e8:intervali1800ee")
	}))
	defer srv.Close()

	out, err := sendControls(context.Background(), srv.URL+"/announce/key", infoHash)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 3 || len(seen) != 3 {
		t.Fatalf("want 3 controls answered, got %d answers and %d requests", len(out), len(seen))
	}
	for i, ih := range seen {
		if got := hex.EncodeToString(trackerDecode(t, ih)); got != infoHash {
			t.Fatalf("control %d: the tracker reads info_hash %q as %s, want %s", i, ih, got, infoHash)
		}
	}
}
