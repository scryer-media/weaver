// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
)

// Every Transmission (the peer and the DHT-only nodes) starts through
// services/swarm-transmission/start.sh: as root it adds an on-link default
// route on the container's one interface, then runs `transmission-daemon
// --foreground --config-dir /config` (daemon/daemon.cc options) as nobody,
// over the settings.json and dht.bootstrap the run writes into its config
// directory before the stack starts. The image's own init and environment
// are not used.
//
// The route is there because Transmission sends no UDP datagram, and so no
// DHT message, to a non-loopback address while it has no source address
// (tr-udp.cc sendto), and it finds one by connecting a UDP socket to a
// public address (ip-cache.cc get_global_source_address), which fails on a
// network with no default route. The network stays internal: nothing on it
// forwards a packet out.

// transmissionSettings is a settings.json. Keys are the kebab-case names
// every Transmission 4 release reads (libtransmission/api-compat.cc maps
// them to the current names on load, session.cc), and the snake-case
// ip_endpoints_*, which have no other name (quark.cc). Nothing in it names
// a host outside the swarm:
//   - ip_endpoints_ipv4 and ip_endpoints_ipv6 are empty, so the public
//     address lookup that starts once a source address exists is never made
//     (ip-cache.cc update_global_addr returns on an empty list; an empty JSON
//     array loads as an empty list, serializer.h to_push_back_range);
//   - the DHT bootstraps from dht.bootstrap (in-swarm names); the built-in
//     names (tr-dht.cc DefaultBootstraps) are looked up too, and the compose
//     file points them at loopback;
//   - the blocklist and its updates, port forwarding (NAT-PMP, UPnP), LPD
//     and uTP are off; default trackers are empty; the port test and a
//     blocklist download happen only on an RPC call the rig never makes.
//
// dht turns the DHT on; pex is off on the DHT-only nodes, which hold no
// torrent.
func transmissionSettings(dht, pex bool, downloadDir string) map[string]any {
	return map[string]any{
		"peer-port":                 transmissionPort,
		"peer-port-random-on-start": false,
		"port-forwarding-enabled":   false,
		"dht-enabled":               dht,
		"lpd-enabled":               false,
		"pex-enabled":               pex,
		"utp-enabled":               false,
		"tcp-enabled":               true,
		// 1 is TR_ENCRYPTION_PREFERRED (libtransmission/types.h), the
		// default; serializer.cc reads an integer or its name.
		"encryption":                  1,
		"blocklist-enabled":           false,
		"blocklist-updates-enabled":   false,
		"blocklist-url":               "",
		"default-trackers":            "",
		"ip_endpoints_ipv4":           []string{},
		"ip_endpoints_ipv6":           []string{},
		"download-dir":                downloadDir,
		"incomplete-dir-enabled":      false,
		"rename-partial-files":        false,
		"start-added-torrents":        true,
		"download-queue-enabled":      false,
		"seed-queue-enabled":          false,
		"queue-stalled-enabled":       false,
		"seed-ratio-limited":          false,
		"idle-seeding-limit-enabled":  false,
		"speed-limit-down-enabled":    false,
		"speed-limit-up-enabled":      false,
		"alt-speed-enabled":           false,
		"rpc-enabled":                 true,
		"rpc-bind-address":            "0.0.0.0",
		"rpc-port":                    transmissionRPCPort,
		"rpc-authentication-required": false,
		"rpc-whitelist-enabled":       false,
		"rpc-host-whitelist-enabled":  false,
		"anti-brute-force-enabled":    false,
	}
}

// dhtBootstrap is a dht.bootstrap file: one "host port" line per node, the
// format tr-dht.cc get_nodes_from_bootstrap_file reads (each host is looked
// up with getaddrinfo when the DHT starts).
func dhtBootstrap(nodes []string) string {
	var b strings.Builder
	for _, n := range nodes {
		host, port, err := net.SplitHostPort(n)
		if err != nil {
			continue
		}
		fmt.Fprintf(&b, "%s %s\n", host, port)
	}
	return b.String()
}

// peerBootstrapNodes is the peer Transmission's dht.bootstrap: every other
// mainline node in the swarm, so it pings each of them itself.
func peerBootstrapNodes() []string {
	nodes := []string{
		peerAddr(svcWeaver, weaverPeer),
		peerAddr(svcQbtA, peerPort),
		peerAddr(svcQbtB, peerPort),
	}
	for i := 1; i <= dhtNodes; i++ {
		nodes = append(nodes, peerAddr(dhtNodeService(i), transmissionPort))
	}
	return nodes
}

// dhtNodeBootstrapNodes is DHT-only node i's dht.bootstrap: the peer
// Transmission, Weaver, the two qBittorrent DHT nodes and the other DHT-only
// nodes.
func dhtNodeBootstrapNodes(i int) []string {
	nodes := []string{
		peerAddr(svcTransmission, transmissionPort),
		peerAddr(svcWeaver, weaverPeer),
		peerAddr(svcQbtA, peerPort),
		peerAddr(svcQbtB, peerPort),
	}
	for j := 1; j <= dhtNodes; j++ {
		if j != i {
			nodes = append(nodes, peerAddr(dhtNodeService(j), transmissionPort))
		}
	}
	return nodes
}

// writeTransmissionConfig writes settings.json and dht.bootstrap into the
// directory mounted at the container's config path.
func writeTransmissionConfig(dir string, settings map[string]any, bootstrap []string) error {
	if err := os.MkdirAll(dir, 0o777); err != nil {
		return err
	}
	// The daemon runs as nobody and writes its state here.
	_ = os.Chmod(dir, 0o777)
	raw, err := json.MarshalIndent(settings, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "settings.json"), raw, 0o666); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "dht.bootstrap"), []byte(dhtBootstrap(bootstrap)), 0o666)
}

// writeTransmissionConfigs writes the peer's and every DHT-only node's
// config directory under runDir.
func writeTransmissionConfigs(runDir string) error {
	if err := writeTransmissionConfig(filepath.Join(runDir, dirTrCfg), transmissionSettings(true, true, transmissionDownloads), peerBootstrapNodes()); err != nil {
		return err
	}
	for i := 1; i <= dhtNodes; i++ {
		dir := filepath.Join(runDir, dhtNodeConfigDir(i))
		if err := writeTransmissionConfig(dir, transmissionSettings(true, false, dhtNodeDownloads), dhtNodeBootstrapNodes(i)); err != nil {
			return err
		}
	}
	return nil
}

// dhtNodeDownloads is a DHT-only node's download folder, inside its config
// directory: it holds no torrent, and the folder only has to be writable.
const dhtNodeDownloads = "/config/downloads"

// transmission is its JSON-RPC 2.0 endpoint (docs/rpc-spec.md section 2,
// served since 4.1.0) at /transmission/rpc through the swarm-api relay.
type transmission struct {
	base    string // http://127.0.0.1:<port>
	ip      string // on the swarm network
	dir     string // the host side of its /downloads
	http    *http.Client
	session atomic.Value // X-Transmission-Session-Id
	id      atomic.Int64
}

// transmissionRequest and transmissionResponse are JSON-RPC 2.0 envelopes.
type transmissionRequest struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
	ID      int64  `json:"id"`
}

type transmissionResponse struct {
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	} `json:"error"`
}

// call sends one method. A 409 answers with the session id to send
// (rpc-server.cc, CSRF protection): the call is sent again once with it.
func (t *transmission) call(ctx context.Context, method string, params, out any) error {
	body, err := json.Marshal(transmissionRequest{JSONRPC: "2.0", Method: method, Params: params, ID: t.id.Add(1)})
	if err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, t.base+"/transmission/rpc", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if id, ok := t.session.Load().(string); ok {
			req.Header.Set("X-Transmission-Session-Id", id)
		}
		resp, err := t.http.Do(req)
		if err != nil {
			return err
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusConflict && attempt == 0 {
			t.session.Store(resp.Header.Get("X-Transmission-Session-Id"))
			continue
		}
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("transmission %s: HTTP %d: %s", method, resp.StatusCode, bytes.TrimSpace(raw))
		}
		return decodeTransmission(method, raw, out)
	}
}

func decodeTransmission(method string, raw []byte, out any) error {
	var r transmissionResponse
	if err := json.Unmarshal(raw, &r); err != nil {
		return fmt.Errorf("transmission %s: %w", method, err)
	}
	if r.Error != nil {
		return fmt.Errorf("transmission %s: %d %s %s", method, r.Error.Code, r.Error.Message, r.Error.Data)
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(r.Result, out)
}

// ready waits until the RPC answers session_get.
func (t *transmission) ready(ctx context.Context) error {
	return waitFor(ctx, "Transmission RPC", func() (bool, string, error) {
		var out map[string]any
		err := t.call(ctx, "session_get", map[string]any{"fields": []string{"version"}}, &out)
		return err == nil, fmt.Sprint(out["version"]), err
	})
}

// add hands it a .torrent (torrent_add with metainfo) to save under dir, a
// path in its container, and answers the hash it lists it under.
func (t *transmission) add(ctx context.Context, torrentPath, dir string) (string, error) {
	raw, err := os.ReadFile(torrentPath)
	if err != nil {
		return "", err
	}
	var out struct {
		Added *struct {
			HashString string `json:"hash_string"`
		} `json:"torrent_added"`
		Duplicate *struct {
			HashString string `json:"hash_string"`
		} `json:"torrent_duplicate"`
	}
	params := map[string]any{
		"metainfo":     base64.StdEncoding.EncodeToString(raw),
		"download_dir": dir,
		"paused":       false,
	}
	if err := t.call(ctx, "torrent_add", params, &out); err != nil {
		return "", err
	}
	switch {
	case out.Added != nil:
		return out.Added.HashString, nil
	case out.Duplicate != nil:
		return out.Duplicate.HashString, nil
	}
	return "", errors.New("transmission torrent_add: no torrent in the answer")
}

// remove removes the torrent and its data (torrent_remove with
// delete_local_data).
func (t *transmission) remove(ctx context.Context, hash string) error {
	return t.call(ctx, "torrent_remove", map[string]any{"ids": []string{hash}, "delete_local_data": true}, nil)
}

// Transmission's encryption modes (tr_encryption_mode, libtransmission
// types.h); session_set takes the number or its name (serializer.cc).
const (
	trClearPreferred      = 0
	trEncryptionPreferred = 1
)

// encryption sets the session's encryption mode. Under trClearPreferred an
// outgoing connection opens with the plaintext handshake, which names the
// info hash in the capture; under the default it opens with MSE
// (handshake.cc tr_handshake::tr_handshake).
func (t *transmission) encryption(ctx context.Context, mode int) error {
	return t.call(ctx, "session_set", map[string]any{"encryption": mode}, nil)
}

// trTorrent is what torrent_get answers for one torrent, by the fields
// transmissionFields asks for (rpcimpl.cc).
type trTorrent struct {
	HashString     string   `json:"hash_string"`
	Status         int      `json:"status"`
	Error          int      `json:"error"`
	ErrorString    string   `json:"error_string"`
	PercentDone    float64  `json:"percent_done"`
	HaveValid      int64    `json:"have_valid"`
	CorruptEver    int64    `json:"corrupt_ever"`
	UploadedEver   int64    `json:"uploaded_ever"`
	DownloadedEver int64    `json:"downloaded_ever"`
	Peers          []trPeer `json:"peers"`
	// PeersFrom counts the connected peers by where each was first learned
	// (rpcimpl.cc make_peer_counts_map, tr_stat peers_from).
	PeersFrom struct {
		FromDHT      int64 `json:"from_dht"`
		FromIncoming int64 `json:"from_incoming"`
		FromPEX      int64 `json:"from_pex"`
		FromTracker  int64 `json:"from_tracker"`
	} `json:"peers_from"`
}

// trPeer is one connected peer. bytes_to_client is newer than the other
// fields (its docs entry has no release note); a daemon without it leaves it
// zero, and the rates stand in.
type trPeer struct {
	Address       string `json:"address"`
	Port          int    `json:"port"`
	FlagStr       string `json:"flag_str"`
	IsEncrypted   bool   `json:"is_encrypted"`
	IsIncoming    bool   `json:"is_incoming"`
	RateToClient  int64  `json:"rate_to_client"`
	RateToPeer    int64  `json:"rate_to_peer"`
	BytesToClient int64  `json:"bytes_to_client"`
}

var transmissionFields = []string{
	"hash_string", "status", "error", "error_string", "percent_done", "have_valid",
	"corrupt_ever", "uploaded_ever", "downloaded_ever", "peers", "peers_from",
}

// get reads one torrent; nil when it is not listed.
func (t *transmission) get(ctx context.Context, hash string) (*trTorrent, error) {
	var out struct {
		Torrents []trTorrent `json:"torrents"`
	}
	if err := t.call(ctx, "torrent_get", map[string]any{"ids": []string{hash}, "fields": transmissionFields}, &out); err != nil {
		return nil, err
	}
	if len(out.Torrents) == 0 {
		return nil, nil
	}
	return &out.Torrents[0], nil
}

// wait reads the torrent until it is complete, keeping what each peer
// address was seen to send: the peer list holds connected peers only.
func (t *transmission) wait(ctx context.Context, hash, what string) (TransmissionReading, error) {
	r := newTransmissionReading()
	err := waitFor(ctx, "Transmission "+what, func() (bool, string, error) {
		tt, err := t.get(ctx, hash)
		if err != nil || tt == nil {
			return false, "not listed", err
		}
		r.observe(tt)
		return transmissionProgress(tt)
	})
	return r, err
}

// trLocalError is tr_stat::Error::LocalError (libtransmission/types.h): a
// disk or permission error, which holds until the torrent is started or
// verified again. The tracker warning and error (1, 2) may clear on the
// next announce.
const trLocalError = 3

// transmissionProgress is a wait's reading of one torrent: whole, or how far.
// A local error ends the wait.
func transmissionProgress(tt *trTorrent) (bool, string, error) {
	if tt.Error == trLocalError {
		return false, tt.ErrorString, settled(fmt.Errorf("Transmission: %s", tt.ErrorString))
	}
	if tt.Error != 0 {
		return false, tt.ErrorString, nil
	}
	return tt.PercentDone >= 1, strconv.FormatFloat(tt.PercentDone*100, 'f', 1, 64) + "%", nil
}

// TransmissionReading is what the waits saw of one Transmission torrent.
type TransmissionReading struct {
	Complete    bool
	Corrupt     int64
	Uploaded    int64
	ErrorString string
	// FromPeer is the most bytes_to_client seen from each address, and
	// RateFromPeer the highest rate_to_client.
	FromPeer     map[string]int64
	RateFromPeer map[string]int64
	// Flags is every flag_str letter seen on each address's connections:
	// "H" when the peer was first learned from the DHT, "X" from PEX, "I"
	// for a connection it opened (peer-mgr.cc peer stats).
	Flags map[string]string
	// FromDHT is the most connected peers peers_from.from_dht counted.
	FromDHT int64
}

func newTransmissionReading() TransmissionReading {
	return TransmissionReading{FromPeer: map[string]int64{}, RateFromPeer: map[string]int64{}, Flags: map[string]string{}}
}

func (r *TransmissionReading) observe(t *trTorrent) {
	r.Complete = t.PercentDone >= 1
	r.Corrupt = max(r.Corrupt, t.CorruptEver)
	r.Uploaded = max(r.Uploaded, t.UploadedEver)
	r.ErrorString = t.ErrorString
	r.FromDHT = max(r.FromDHT, t.PeersFrom.FromDHT)
	for _, p := range t.Peers {
		r.FromPeer[p.Address] = max(r.FromPeer[p.Address], p.BytesToClient)
		r.RateFromPeer[p.Address] = max(r.RateFromPeer[p.Address], p.RateToClient)
		for _, c := range p.FlagStr {
			if !strings.ContainsRune(r.Flags[p.Address], c) {
				r.Flags[p.Address] += string(c)
			}
		}
	}
}

// TransmissionFoundOnDHT judges a Transmission leecher that had to find
// Weaver on the DHT: complete and no corrupt byte. How it found Weaver is
// DHTDialled's, from Transmission's capture: its peer list, flags and
// peers_from count live connections only, and a short transfer can open
// and close between two readings, so they are evidence, not a verdict.
func TransmissionFoundOnDHT(r TransmissionReading) error {
	var errs []error
	if !r.Complete {
		errs = append(errs, errors.New("Transmission did not complete"))
	}
	if r.Corrupt != 0 {
		errs = append(errs, fmt.Errorf("Transmission counts %d corrupt bytes", r.Corrupt))
	}
	return errors.Join(errs...)
}

// TransmissionTook judges Transmission's side of a transfer from Weaver
// alone: complete, no corrupt byte, and Weaver's own count of bytes it
// uploaded for the torrent above zero. Transmission's peer list shows
// Weaver only while they are connected, which a short transfer can end
// between two readings; Weaver's count runs from the add and stays.
func TransmissionTook(r TransmissionReading, weaverUploaded int64) error {
	var errs []error
	if !r.Complete {
		errs = append(errs, errors.New("Transmission did not complete"))
	}
	if r.Corrupt != 0 {
		errs = append(errs, fmt.Errorf("Transmission counts %d corrupt bytes", r.Corrupt))
	}
	if weaverUploaded == 0 {
		errs = append(errs, errors.New("Weaver counts no byte uploaded for the torrent"))
	}
	return errors.Join(errs...)
}

// TransmissionSent judges Transmission's side of a transfer to Weaver: it
// seeded the whole torrent, uploaded, and counts no corrupt byte.
func TransmissionSent(r TransmissionReading) error {
	var errs []error
	if !r.Complete {
		errs = append(errs, errors.New("Transmission does not hold the whole torrent"))
	}
	if r.Uploaded == 0 {
		errs = append(errs, errors.New("Transmission reports no byte uploaded"))
	}
	if r.Corrupt != 0 {
		errs = append(errs, fmt.Errorf("Transmission counts %d corrupt bytes", r.Corrupt))
	}
	return errors.Join(errs...)
}
