// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// ---- control announces ------------------------------------------------------
//
// A positive control for the tracker rules the table oracle checks: one peer,
// announcing from the rig under the client passkey, sends a started announce
// asking for more peers than the tracker allows, then at once a plain
// announce that the interval rule must rate-limit, then stopped. The table
// row for each and the tracker's own answer to each are what the numwant and
// interval checks key on, so a check that could not see a violation fails
// here instead of passing.

const (
	controlPeerID  = "-PT0001-ptrcontrol01"
	controlPort    = 19690
	controlNumwant = 50
	// controlAgent is free of every substring the service refuses as a
	// browser.
	controlAgent = "ptr-rig-control/1"
)

// controlAnnounce is one control request and the tracker's answer.
type controlAnnounce struct {
	Label   string         `json:"label"`
	Event   string         `json:"event"`
	Numwant int            `json:"numwant_requested"`
	Sent    time.Time      `json:"sent"`
	Status  int            `json:"status"`
	Answer  map[string]any `json:"answer"`
	Failure string         `json:"failure,omitempty"`
	Warning string         `json:"warning,omitempty"`
	// Body is the raw bencoded answer.
	Body string `json:"body"`
}

// controlProber is a tracker that takes the control announces.
type controlProber interface {
	controlAnnounces(ctx context.Context, key, infoHash string) ([]controlAnnounce, error)
}

func (t *unit3dTracker) controlAnnounces(ctx context.Context, key, infoHash string) ([]controlAnnounce, error) {
	return sendControls(ctx, t.macAnnounceURL(key), infoHash)
}

// sendControls sends C1 started (numwant 50), C2 plain at once, C3 stopped,
// each after the previous answer arrived.
func sendControls(ctx context.Context, announce, infoHash string) ([]controlAnnounce, error) {
	raw, err := hex.DecodeString(infoHash)
	if err != nil || len(raw) != 20 {
		return nil, fmt.Errorf("control infohash %q is not 40 hex", infoHash)
	}
	steps := []struct{ label, event string }{
		{"C1 started", "started"},
		{"C2 plain at once", ""},
		{"C3 stopped", "stopped"},
	}
	var out []controlAnnounce
	for _, step := range steps {
		query := "info_hash=" + announceEscape(raw) +
			"&peer_id=" + announceEscape([]byte(controlPeerID)) +
			"&port=" + strconv.Itoa(controlPort) +
			"&uploaded=0&downloaded=0&left=0&compact=1&numwant=" + strconv.Itoa(controlNumwant)
		if step.event != "" {
			query += "&event=" + step.event
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, announce+"?"+query, nil)
		if err != nil {
			return out, err
		}
		req.Header.Set("User-Agent", controlAgent)
		c := controlAnnounce{Label: step.label, Event: step.event, Numwant: controlNumwant, Sent: time.Now()}
		resp, err := httpClient.Do(req)
		if err != nil {
			return out, fmt.Errorf("%s: %w", step.label, err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return out, fmt.Errorf("%s: %w", step.label, err)
		}
		c.Status, c.Body = resp.StatusCode, string(body)
		c.Answer, err = summariseBencode(body)
		if err != nil {
			return out, fmt.Errorf("%s: answer HTTP %d not bencoded (%v): %q", step.label, resp.StatusCode, err, body)
		}
		if v, ok := c.Answer["failure reason"].(string); ok {
			c.Failure = v
		}
		if v, ok := c.Answer["warning message"].(string); ok {
			c.Warning = v
		}
		logf("control %s: HTTP %d answer %v", step.label, c.Status, c.Answer)
		out = append(out, c)
	}
	return out, nil
}

// announceEscape percent-encodes a binary announce parameter (info_hash,
// peer_id) the way BitTorrent clients do: every byte outside the unreserved
// set A-Z a-z 0-9 - . _ ~ as %XX. Form encoding is wrong here: it writes a
// 0x20 byte as '+', which a tracker decodes as the byte 0x2B, so the
// announce names another torrent (UNIT3D-Announce answers "InfoHash not
// found.").
func announceEscape(raw []byte) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	for _, c := range raw {
		switch {
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9', c == '-', c == '.', c == '_', c == '~':
			b.WriteByte(c)
		default:
			b.WriteByte('%')
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&0x0f])
		}
	}
	return b.String()
}

// summariseBencode decodes a tracker answer into the shape the sniffer
// reports: integers as float64, strings as strings, and the peer lists as
// peers_compact_count / peers6_count / peers_dict_count.
func summariseBencode(body []byte) (map[string]any, error) {
	v, rest, err := bdecode(body)
	if err != nil {
		return nil, err
	}
	if len(rest) != 0 {
		return nil, fmt.Errorf("%d trailing bytes", len(rest))
	}
	dict, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("top level is not a dictionary")
	}
	out := map[string]any{}
	for k, val := range dict {
		switch x := val.(type) {
		case int64:
			out[k] = float64(x)
		case string:
			switch k {
			case "peers":
				out["peers_compact_count"] = float64(len(x) / 6)
			case "peers6":
				out["peers6_count"] = float64(len(x) / 18)
			default:
				out[k] = x
			}
		case []any:
			if k == "peers" {
				out["peers_dict_count"] = float64(len(x))
			} else {
				out[k+"_count"] = float64(len(x))
			}
		default:
			out[k] = fmt.Sprint(x)
		}
	}
	return out, nil
}

// bdecode decodes one bencoded value and returns the bytes after it.
func bdecode(b []byte) (any, []byte, error) {
	if len(b) == 0 {
		return nil, nil, fmt.Errorf("unexpected end")
	}
	switch {
	case b[0] == 'i':
		end := bytes.IndexByte(b, 'e')
		if end < 2 {
			return nil, nil, fmt.Errorf("bad integer")
		}
		n, err := strconv.ParseInt(string(b[1:end]), 10, 64)
		if err != nil {
			return nil, nil, err
		}
		return n, b[end+1:], nil
	case b[0] >= '0' && b[0] <= '9':
		colon := bytes.IndexByte(b, ':')
		if colon < 1 {
			return nil, nil, fmt.Errorf("bad string length")
		}
		n, err := strconv.Atoi(string(b[:colon]))
		if err != nil || n < 0 || colon+1+n > len(b) {
			return nil, nil, fmt.Errorf("bad string length %q", b[:colon])
		}
		return string(b[colon+1 : colon+1+n]), b[colon+1+n:], nil
	case b[0] == 'l':
		var list []any
		rest := b[1:]
		for len(rest) > 0 && rest[0] != 'e' {
			var v any
			var err error
			v, rest, err = bdecode(rest)
			if err != nil {
				return nil, nil, err
			}
			list = append(list, v)
		}
		if len(rest) == 0 {
			return nil, nil, fmt.Errorf("unterminated list")
		}
		return list, rest[1:], nil
	case b[0] == 'd':
		dict := map[string]any{}
		rest := b[1:]
		for len(rest) > 0 && rest[0] != 'e' {
			k, r, err := bdecode(rest)
			if err != nil {
				return nil, nil, err
			}
			key, ok := k.(string)
			if !ok {
				return nil, nil, fmt.Errorf("dictionary key is not a string")
			}
			var v any
			v, rest, err = bdecode(r)
			if err != nil {
				return nil, nil, err
			}
			dict[key] = v
		}
		if len(rest) == 0 {
			return nil, nil, fmt.Errorf("unterminated dictionary")
		}
		return dict, rest[1:], nil
	}
	return nil, nil, fmt.Errorf("unexpected byte %q", b[0])
}
