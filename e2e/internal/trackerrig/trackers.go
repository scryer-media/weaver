// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// httpClient has no timeout of its own: every call carries the step's
// context, whose -wait bound is the only deadline.
var httpClient = &http.Client{}

// getStatus GETs target under ctx and returns the status code.
func getStatus(ctx context.Context, target string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return 0, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

func httpJSON(ctx context.Context, method, target string, body any, out any) error {
	var reader io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: HTTP %d: %s", method, target, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}

// requestFromURI reads action/key/event/peer_id/uploaded/downloaded/left/
// port/numwant from a request URI. route maps the path segments to an action and key; a path it does not
// know is action "other" with no key.
func requestFromURI(uri string, route func(segments []string) (action, key string)) announceLine {
	u, err := url.Parse(uri)
	if err != nil {
		return announceLine{Action: "other"}
	}
	segments := strings.Split(strings.Trim(u.Path, "/"), "/")
	action, key := route(segments)
	q, _ := url.ParseQuery(u.RawQuery)
	return announceLine{
		Action: action, Key: key, InfoHash: hex.EncodeToString([]byte(q.Get("info_hash"))),
		Event: q.Get("event"), PeerID: q.Get("peer_id"),
		Uploaded: q.Get("uploaded"), Downloaded: q.Get("downloaded"), Left: q.Get("left"),
		Port: q.Get("port"), Numwant: q.Get("numwant"),
	}
}

// ocelotRoute: /<passkey>/<announce|scrape>; the site secret routes
// /<secret>/<update|report> (Gazelle and the rig's readiness probe).
func ocelotRoute(seg []string) (string, string) {
	if len(seg) != 2 {
		return "other", ""
	}
	switch {
	case seg[0] == ocelotSiteSecret && (seg[1] == "update" || seg[1] == "report"):
		return "site", ""
	case seg[1] == "announce" || seg[1] == "scrape":
		return seg[1], seg[0]
	}
	return "other", seg[0]
}
