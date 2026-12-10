// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// qbitHashes is one torrent's ids as qBittorrent's torrents/info lists
// them: hash is its TorrentID (libtorrent's best hash, the v2 hash cut to
// 20 bytes when there is one), infohash_v1 and infohash_v2 the hashes it
// holds, empty where it has none.
type qbitHashes struct {
	Hash     string  `json:"hash"`
	V1       string  `json:"infohash_v1"`
	V2       string  `json:"infohash_v2"`
	Name     string  `json:"name"`
	State    string  `json:"state"`
	Progress float64 `json:"progress"`
	Size     int64   `json:"size"`
	Private  *bool   `json:"private"`
}

// hashesOf lists every torrent qBittorrent holds with its hashes.
func (q *qbit) hashesOf(ctx context.Context) ([]qbitHashes, error) {
	raw, err := q.get(ctx, "/api/v2/torrents/info")
	if err != nil {
		return nil, err
	}
	var list []qbitHashes
	return list, json.Unmarshal(raw, &list)
}

// waitHashes waits for qBittorrent to list a torrent under id.
func (q *qbit) waitHashes(ctx context.Context, id string) (qbitHashes, error) {
	var found qbitHashes
	err := poll(ctx, fmt.Sprintf("%s: torrent %s listed", q.base, id), func() (bool, error) {
		list, err := q.hashesOf(ctx)
		if err != nil {
			return false, err
		}
		for _, t := range list {
			if strings.EqualFold(t.Hash, id) {
				found = t
				return true, nil
			}
		}
		return false, fmt.Errorf("%d torrents listed, not %s", len(list), id)
	})
	return found, err
}

// waitGone waits for qBittorrent to list no torrent under id.
func (q *qbit) waitGone(ctx context.Context, id string) error {
	return poll(ctx, fmt.Sprintf("%s: torrent %s removed", q.base, id), func() (bool, error) {
		list, err := q.hashesOf(ctx)
		if err != nil {
			return false, err
		}
		for _, t := range list {
			if strings.EqualFold(t.Hash, id) {
				return false, nil
			}
		}
		return true, nil
	})
}
