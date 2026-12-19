// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

// The GraphQL operations the gate sends Weaver, by name. A unit test checks
// each against api/graphql/schema.graphql.
const (
	opSettings = `mutation($input: GeneralSettingsInput!) { updateSettings(input: $input) { torrent { enabled basePort basePortPinned dht lsd pex upnp encryption dhtBootstrapNodes sslEnabled sslPort peerUtp } } }`
	opSubmit   = `mutation($input: SubmitTorrentInput!) { submitTorrent(input: $input) { accepted status torrent { ` + torrentSel + ` } } }`
	opTorrent  = `query($id: Int!) { torrent(id: $id) { ` + torrentSel + ` } }`
	opPeers    = `query($id: Int!) { torrent(id: $id) { id peerConnections { address client outgoing encryption sources downloadedBytes uploadedBytes } } }`
	opTrackers = `query($id: Int!) { torrent(id: $id) { id trackers { url updating } } }`
	opRemove   = `mutation($id: Int!, $deleteFiles: Boolean!) { removeTorrent(id: $id, deleteFiles: $deleteFiles) }`
	opRecheck  = `mutation($id: Int!) { recheckTorrent(id: $id) { ` + torrentSel + ` } }`
	opSuper    = `mutation($id: Int!, $on: Boolean!) { setTorrentSuperSeeding(id: $id, superSeeding: $on) { id superSeeding } }`
	opDHTAnn   = `mutation($id: Int!) { dhtAnnounceTorrent(id: $id) { id } }`
	opBand     = `mutation($input: BandwidthInput!) { setBandwidth(input: $input) { uploadBps } }`
	opRule     = `mutation($input: TrackerRuleInput!) { saveTrackerRule(input: $input) { id name hostPatterns hasSsl } }`
	opCreate   = `mutation($input: TorrentJobInput!) { createTorrentJob(input: $input) { id status } }`
	opPrio     = `mutation($id: Int!, $priorities: [TorrentFilePriorityInput!]!) { setTorrentFilePriorities(id: $id, priorities: $priorities) { id } }`
	opResume   = `mutation($id: Int!) { resumeQueueItem(id: $id) { success message } }`
	opPause    = `mutation($id: Int!) { pauseQueueItem(id: $id) { success message } }`
	opRates    = `mutation($id: Int!, $uploadBps: Int, $downloadBps: Int) { setTorrentRateLimits(id: $id, uploadBps: $uploadBps, downloadBps: $downloadBps) { id } }`
	opUpload   = `query($id: Int!) { uploadJob(id: $id) { id status errorCode errorText torrent { format infoHashV1 infoHashV2 seedJobId } } }`
	opI2PProxy = `mutation($input: ProxyProfileInput!) { saveProxyProfile(input: $input) { id } }`
	opI2PRoute = `mutation($input: RouteInput!) { saveNetworkRoute(kind: TORRENT_DEFAULT, id: 0, input: $input) { __typename } }`
)

const torrentSel = `id name infohashV1 infohashV2 state stateReason stateDetail progress totalBytes haveBytes uploadedBytes downloadedBytes superSeeding storageDir`

// Operations is every operation above, for the schema test.
func Operations() map[string]string {
	return map[string]string{
		"settings": opSettings, "submit": opSubmit, "torrent": opTorrent, "peers": opPeers, "trackers": opTrackers,
		"remove": opRemove, "recheck": opRecheck, "superSeed": opSuper, "dhtAnnounce": opDHTAnn,
		"bandwidth": opBand, "rule": opRule, "createTorrentJob": opCreate, "uploadJob": opUpload,
		"filePriorities": opPrio, "resume": opResume, "pause": opPause, "rates": opRates,
		"i2pProxy": opI2PProxy, "i2pRoute": opI2PRoute,
	}
}

type wTorrent struct {
	ID           int     `json:"id"`
	Name         string  `json:"name"`
	V1           *string `json:"infohashV1"`
	V2           *string `json:"infohashV2"`
	State        string  `json:"state"`
	Reason       *string `json:"stateReason"`
	Detail       *string `json:"stateDetail"`
	Progress     float64 `json:"progress"`
	TotalBytes   int64   `json:"totalBytes"`
	HaveBytes    int64   `json:"haveBytes"`
	Uploaded     int64   `json:"uploadedBytes"`
	Downloaded   int64   `json:"downloadedBytes"`
	SuperSeeding bool    `json:"superSeeding"`
	StorageDir   *string `json:"storageDir"`
}

func (t *wTorrent) summary() string {
	if t == nil {
		return "absent"
	}
	d := ""
	if t.Detail != nil {
		d = " " + *t.Detail
	}
	return fmt.Sprintf("%s%s have=%d/%d up=%d", t.State, d, t.HaveBytes, t.TotalBytes, t.Uploaded)
}

// complete is a torrent holding every byte it wants, its files where
// storageDir says: not while it is checking them or moving them
// (schema.graphql TorrentState CHECKING_FILES, MOVING), so the files read
// after a wait on it are where they stay.
func (t *wTorrent) complete() bool {
	return t != nil && t.TotalBytes > 0 && t.HaveBytes == t.TotalBytes &&
		t.State != "MOVING" && t.State != "CHECKING_FILES"
}

type wPeer struct {
	Address    string   `json:"address"`
	Client     string   `json:"client"`
	Outgoing   bool     `json:"outgoing"`
	Encryption string   `json:"encryption"`
	Sources    []string `json:"sources"`
	Downloaded int64    `json:"downloadedBytes"`
	Uploaded   int64    `json:"uploadedBytes"`
}

type weaver struct {
	api WeaverAPI
	ip  string // on the swarm network
	ctr string
}

func (w *weaver) gql(query string, vars map[string]any, out any) error {
	payload, err := json.Marshal(map[string]any{"query": query, "variables": vars})
	if err != nil {
		return err
	}
	resp, err := w.api.PostGraphQL(payload)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var env struct {
		Data   json.RawMessage `json:"data"`
		Errors []struct {
			Message    string         `json:"message"`
			Extensions map[string]any `json:"extensions"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return fmt.Errorf("graphql HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if len(env.Errors) > 0 {
		var msgs []string
		for _, e := range env.Errors {
			msgs = append(msgs, fmt.Sprintf("%s %v", e.Message, e.Extensions["code"]))
		}
		return fmt.Errorf("graphql: %s", strings.Join(msgs, "; "))
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(env.Data, out)
}

// submitFile adds a .torrent; submitMagnet adds by magnet.
func (w *weaver) submitFile(path string) (*wTorrent, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return w.submit(map[string]any{"metainfoBase64": base64.StdEncoding.EncodeToString(raw)})
}

func (w *weaver) submitMagnet(magnet string) (*wTorrent, error) {
	return w.submit(map[string]any{"magnet": magnet})
}

func (w *weaver) submit(source map[string]any) (*wTorrent, error) { return w.submitAs(source, false) }

// submitAs adds a torrent, paused when paused is set.
func (w *weaver) submitAs(source map[string]any, paused bool) (*wTorrent, error) {
	var out struct {
		R struct {
			Accepted bool     `json:"accepted"`
			Status   string   `json:"status"`
			Torrent  wTorrent `json:"torrent"`
		} `json:"submitTorrent"`
	}
	if err := w.gql(opSubmit, map[string]any{"input": map[string]any{"source": source, "paused": paused}}, &out); err != nil {
		return nil, err
	}
	if !out.R.Accepted {
		return nil, fmt.Errorf("submitTorrent answered %s", out.R.Status)
	}
	return &out.R.Torrent, nil
}

func (w *weaver) torrent(id int) (*wTorrent, error) {
	var out struct {
		T *wTorrent `json:"torrent"`
	}
	err := w.gql(opTorrent, map[string]any{"id": id}, &out)
	return out.T, err
}

func (w *weaver) peers(id int) ([]wPeer, error) {
	var out struct {
		T *struct {
			Peers []wPeer `json:"peerConnections"`
		} `json:"torrent"`
	}
	if err := w.gql(opPeers, map[string]any{"id": id}, &out); err != nil || out.T == nil {
		return nil, err
	}
	return out.T.Peers, nil
}

// wTracker is one of a torrent's trackers: its URL, and whether an
// announce to it is in flight.
type wTracker struct {
	URL      string `json:"url"`
	Updating bool   `json:"updating"`
}

func (w *weaver) trackers(id int) ([]wTracker, error) {
	var out struct {
		T *struct {
			Trackers []wTracker `json:"trackers"`
		} `json:"torrent"`
	}
	if err := w.gql(opTrackers, map[string]any{"id": id}, &out); err != nil || out.T == nil {
		return nil, err
	}
	return out.T.Trackers, nil
}

func (w *weaver) remove(id int) error {
	return w.gql(opRemove, map[string]any{"id": id, "deleteFiles": true}, nil)
}

func (w *weaver) wait(ctx context.Context, id int, what string, want func(*wTorrent) bool) (*wTorrent, error) {
	var seen *wTorrent
	err := waitFor(ctx, "Weaver "+what, func() (bool, string, error) {
		t, err := w.torrent(id)
		if err != nil {
			return false, "", err
		}
		// A torrent no longer listed is gone: nothing brings it back, so
		// the wait ends, with its history row when it has one.
		if t == nil {
			left, err := w.historyEnd(id)
			if left == "" {
				left = "no history row"
			}
			return false, "", settled(errors.Join(err, fmt.Errorf("torrent %d is gone: %s", id, left)))
		}
		seen = t
		return want(t), t.summary(), nil
	})
	return seen, err
}

// historyEnd is the state and error of job id's history row, or "" when it
// has none.
func (w *weaver) historyEnd(id int) (string, error) {
	var out struct {
		Item *struct {
			State string  `json:"state"`
			Error *string `json:"error"`
		} `json:"historyItem"`
	}
	if err := w.gql(`query($id: Int!) { historyItem(id: $id) { state error } }`, map[string]any{"id": id}, &out); err != nil {
		return "", err
	}
	if out.Item == nil {
		return "", nil
	}
	end := out.Item.State
	if out.Item.Error != nil {
		end += " " + *out.Item.Error
	}
	return end, nil
}

// settings applies torrent settings.
func (w *weaver) settings(torrent map[string]any) error {
	return w.gql(opSettings, map[string]any{"input": map[string]any{"torrent": torrent}}, nil)
}

// madeTorrent reads a torrent an upload job made (GET /api/uploads/{id}/torrent).
func (w *weaver) madeTorrent(job int) ([]byte, error) {
	resp, err := w.api.Get(fmt.Sprintf("/api/uploads/%d/torrent", job))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET upload %d torrent: HTTP %d", job, resp.StatusCode)
	}
	return raw, nil
}

// fileSHA256 hashes a file in Weaver's container.
func (w *weaver) fileSHA256(ctx context.Context, path string) (string, error) {
	out, err := execIn(ctx, w.ctr, nil, "sha256sum", path)
	if err != nil {
		return "", err
	}
	sum, _, _ := strings.Cut(strings.TrimSpace(string(out)), " ")
	return sum, nil
}

// rates sets a torrent's own limits; nil is no limit.
func (w *weaver) rates(id int, upload, download *int64) error {
	return w.gql(opRates, map[string]any{"id": id, "uploadBps": upload, "downloadBps": download}, nil)
}

// bandwidth sets the global upload limit; nil is no limit.
func (w *weaver) uploadCap(bps *int64) error {
	return w.gql(opBand, map[string]any{"input": map[string]any{"uploadBps": bps}}, nil)
}

// priorities sets file priorities by index.
func (w *weaver) priorities(id int, prio map[int]string) error {
	var list []map[string]any
	for i, p := range prio {
		list = append(list, map[string]any{"index": i, "priority": p})
	}
	return w.gql(opPrio, map[string]any{"id": id, "priorities": list}, nil)
}

// resume starts a torrent added paused.
func (w *weaver) resume(id int) error { return w.queueCommand(opResume, "resumeQueueItem", id) }

func (w *weaver) pause(id int) error { return w.queueCommand(opPause, "pauseQueueItem", id) }

// queueCommand runs a mutation that answers with a queue command result.
func (w *weaver) queueCommand(op, field string, id int) error {
	var out map[string]struct {
		Success bool    `json:"success"`
		Message *string `json:"message"`
	}
	if err := w.gql(op, map[string]any{"id": id}, &out); err != nil {
		return err
	}
	if r := out[field]; !r.Success {
		msg := ""
		if r.Message != nil {
			msg = *r.Message
		}
		return fmt.Errorf("%s %d: %s", field, id, msg)
	}
	return nil
}

func (w *weaver) recheck(id int) error { return w.gql(opRecheck, map[string]any{"id": id}, nil) }

func (w *weaver) superSeed(id int, on bool) error {
	return w.gql(opSuper, map[string]any{"id": id, "on": on}, nil)
}

func (w *weaver) saveRule(rule map[string]any) error {
	return w.gql(opRule, map[string]any{"input": rule}, nil)
}

// createTorrent starts an upload job that makes a torrent of sourcePath
// (a path in Weaver's container) and seeds it.
func (w *weaver) createTorrent(name, sourcePath, format string, trackers []string) (int, error) {
	var out struct {
		J struct {
			ID int `json:"id"`
		} `json:"createTorrentJob"`
	}
	tiers := make([][]string, len(trackers))
	for i, t := range trackers {
		tiers[i] = []string{t}
	}
	err := w.gql(opCreate, map[string]any{"input": map[string]any{
		"name": name, "sourcePath": sourcePath, "format": format, "startSeeding": true, "trackers": tiers,
	}}, &out)
	return out.J.ID, err
}

type uploadJob struct {
	ID        int     `json:"id"`
	Status    string  `json:"status"`
	ErrorCode *string `json:"errorCode"`
	ErrorText *string `json:"errorText"`
	Torrent   *struct {
		Format string  `json:"format"`
		V1     *string `json:"infoHashV1"`
		V2     *string `json:"infoHashV2"`
		SeedID *int    `json:"seedJobId"`
	} `json:"torrent"`
}

func (w *weaver) uploadJob(id int) (*uploadJob, error) {
	var out struct {
		J *uploadJob `json:"uploadJob"`
	}
	err := w.gql(opUpload, map[string]any{"id": id}, &out)
	return out.J, err
}
