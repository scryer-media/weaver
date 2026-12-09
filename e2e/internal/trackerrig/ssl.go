// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// The SSL torrent's name, which every leaf the local root signs carries in
// its subjectAltName, and the clients' SSL listen ports (published 1:1).
const (
	sslTorrentName = "ptr-ssl-64MiB.bin"
	seederSSLPort  = 19683
	leecherSSLPort = 19684
)

// sslState is what the SSL leg set up, for a client under test on the Mac.
type sslState struct {
	InfoHash string            `json:"info_hash"`
	Name     string            `json:"name"`
	Size     int64             `json:"size"`
	SHA1     string            `json:"payload_sha1"`
	Torrents map[string]string `json:"torrents"`
	PKI      *sslPKI           `json:"pki"`
}

// sslLeg runs an SSL torrent over the Go tracker profile, end to end with
// real TLS: a local root signs a leaf for each peer naming the torrent, the
// torrent carries the root in info.ssl-cert, and both qBittorrent clients
// listen on their SSL port and take their identity through
// torrents/setSSLParameters. It proves: the seeder announces its SSL port;
// the leecher under a foreign root opens TLS naming the torrent by its
// infohash in the SNI and gets nothing; under the local root it downloads
// the payload whole; no BitTorrent handshake for the torrent ever crosses
// the wire in the clear. With keep the rig stays up, the SSL torrent stopped
// in the leecher, for a client on the Mac (sslState in ssl.json).
func (r *rig) sslLeg(out string, keep bool) (err error) {
	if r.spec.name != "private-tracker-go" {
		return fmt.Errorf("the SSL leg needs the deterministic Go tracker, which this suite does not carry: UNIT3D strips info.ssl-cert on upload")
	}
	res := &smokeResult{Profile: r.spec.name, Started: mdt(time.Now()), PlainMode: "ssl"}
	var st sslState
	defer func() {
		if err != nil {
			res.Error = err.Error()
		}
		res.Finished = mdt(time.Now())
		res.Passed = err == nil
		for _, c := range res.Checks {
			if !c.OK {
				res.Passed = false
			}
		}
		if evErr := r.collectEvidence(out, res); evErr != nil {
			logf("evidence: %v", evErr)
		}
		if wErr := writeJSON(filepath.Join(out, "ssl.json"), st); wErr != nil {
			logf("ssl.json: %v", wErr)
		}
		if !keep {
			if downErr := r.down(); downErr != nil {
				logf("down: %v", downErr)
			}
		}
		if err == nil && !res.Passed {
			err = fmt.Errorf("SSL leg failed; see %s", filepath.Join(out, "smoke.json"))
		}
	}()

	if err := r.up(); err != nil {
		return err
	}
	s := r.state
	pki, err := writePKI(filepath.Join(r.runDir, "ssl"), sslTorrentName)
	if err != nil {
		return fmt.Errorf("PKI: %w", err)
	}
	for _, role := range sslPeers {
		if err := verifyLeaf(pki.CA, pki.Peers[role].Cert, sslTorrentName); err != nil {
			return fmt.Errorf("%s leaf: %w", role, err)
		}
	}
	manifest, err := r.generateSSLTorrent(context.Background(), pki.CA)
	if err != nil {
		return err
	}
	st = sslState{InfoHash: manifest.InfoHash, Name: manifest.Name, Size: manifest.Size, SHA1: manifest.PayloadSHA1, Torrents: manifest.Torrents, PKI: pki}
	if err := r.within(func(ctx context.Context) error { return r.tracker.register(ctx, manifest) }); err != nil {
		return fmt.Errorf("register SSL torrent: %w", err)
	}
	if err := os.Rename(manifest.PayloadPath, filepath.Join(r.runDir, "seeder", "downloads", manifest.Name)); err != nil {
		return err
	}
	logf("SSL torrent %s (%s) under %s", manifest.InfoHash, manifest.Name, pki.CA)

	seeder, err := r.webUI(r.ctx, "seeder")
	if err != nil {
		return err
	}
	leecher, err := r.webUI(r.ctx, "leecher")
	if err != nil {
		return err
	}
	clients := []struct {
		role string
		q    *qbit
		port int
	}{{"seeder", seeder, seederSSLPort}, {"leecher", leecher, leecherSSLPort}}
	for _, c := range clients {
		if err := r.within(c.q.login); err != nil {
			return fmt.Errorf("%s login: %w", c.role, err)
		}
		var version string
		var info map[string]any
		if err := r.within(func(ctx context.Context) (err error) {
			version, info, err = c.q.build(ctx)
			return err
		}); err != nil {
			return fmt.Errorf("%s build info: %w", c.role, err)
		}
		res.check(c.role+" build", version != "", "qBittorrent %s, libtorrent %v, OpenSSL %v", version, info["libtorrent"], info["openssl"])
		if err := r.within(func(ctx context.Context) error {
			return c.q.setPreferences(ctx, map[string]any{"ssl_enabled": true, "ssl_listen_port": c.port})
		}); err != nil {
			return fmt.Errorf("%s SSL preferences: %w", c.role, err)
		}
		var prefs map[string]any
		if err := r.within(func(ctx context.Context) (err error) {
			prefs, err = c.q.preferences(ctx)
			return err
		}); err != nil {
			return err
		}
		enabled, _ := prefs["ssl_enabled"].(bool)
		port, _ := prefs["ssl_listen_port"].(float64)
		res.check(c.role+" SSL listener", enabled && int(port) == c.port, "ssl_enabled %v, ssl_listen_port %v (want %d)", prefs["ssl_enabled"], prefs["ssl_listen_port"], c.port)
	}

	// The seeder: added stopped, its identity set and read back, then
	// started.
	if err := r.within(func(ctx context.Context) error {
		if err := seeder.addTorrentAs(ctx, manifest.Torrents["seeder"], true, true); err != nil {
			return err
		}
		return seeder.waitListed(ctx, manifest.InfoHash)
	}); err != nil {
		return fmt.Errorf("seeder add: %w", err)
	}
	if err := r.giveIdentity(res, seeder, "seeder", manifest.InfoHash, pki, pki.Peers["seeder"]); err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error { return seeder.start(ctx, manifest.InfoHash) }); err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error {
		_, err := seeder.waitTorrent(ctx, manifest.InfoHash, "seeding", func(t qbitTorrent) bool {
			return t.Progress >= 1 && (t.State == "uploading" || t.State == "stalledUP" || t.State == "forcedUP" || t.State == "queuedUP")
		})
		return err
	}); err != nil {
		return fmt.Errorf("seeder never seeded the SSL torrent: %w", err)
	}
	seederPort := strconv.Itoa(seederSSLPort)
	seederStarted, err := r.waitAnnounce(func(a announceLine) bool {
		return a.Key == s.Keys["seeder"] && a.Event == "started" && strings.EqualFold(a.InfoHash, manifest.InfoHash) && a.Answered && a.Status == 200
	})
	if err != nil {
		return err
	}
	res.Announces = append(res.Announces, seederStarted)
	res.check("seeder announces its SSL port", seederStarted.Port == seederPort, "started announce port %s (want %s) at %s", seederStarted.Port, seederPort, mdt(seederStarted.Time))

	// The leecher under the foreign root: it reaches the seeder over TLS,
	// naming the torrent, and is refused.
	if err := r.within(func(ctx context.Context) error {
		if err := leecher.addTorrentAs(ctx, manifest.Torrents["leecher"], false, true); err != nil {
			return err
		}
		return leecher.waitListed(ctx, manifest.InfoHash)
	}); err != nil {
		return fmt.Errorf("leecher add: %w", err)
	}
	if err := r.giveIdentity(res, leecher, "leecher (foreign root)", manifest.InfoHash, pki, pki.Peers["leecher-foreign"]); err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error { return leecher.start(ctx, manifest.InfoHash) }); err != nil {
		return err
	}
	var refused sniffLine
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, "a TLS connection to the seeder naming the SSL torrent, closed", 2*time.Second, func() (bool, error) {
			lines, err := r.readCapture()
			if err != nil {
				return false, err
			}
			hello := tlsHellos(lines, manifest.InfoHash)
			for _, ev := range lines {
				if ev.Kind == "tls_close" && hello[ev.Conn] {
					refused = ev
					return true, nil
				}
			}
			return false, nil
		})
	}); err != nil {
		return err
	}
	var before qbitTorrent
	if err := r.within(func(ctx context.Context) (err error) {
		before, err = leecher.waitTorrent(ctx, manifest.InfoHash, "listed", func(qbitTorrent) bool { return true })
		return err
	}); err != nil {
		return err
	}
	res.check("foreign root refused", before.Progress == 0 && refused.Bytes < 64<<10,
		"TLS naming %s closed (%s) after %d bytes, %s -> %s at %s; leecher progress %.3f",
		manifest.InfoHash, refused.Note, refused.Bytes, refused.Src, refused.Dst, mdtStamp(refused.Time), before.Progress)

	// Under the local root: the download completes, whole.
	if err := r.giveIdentity(res, leecher, "leecher", manifest.InfoHash, pki, pki.Peers["leecher"]); err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error { return leecher.reannounce(ctx, manifest.InfoHash) }); err != nil {
		return err
	}
	var done qbitTorrent
	if err := r.within(func(ctx context.Context) (err error) {
		done, err = leecher.waitTorrent(ctx, manifest.InfoHash, "complete", func(t qbitTorrent) bool { return t.Progress >= 1 })
		return err
	}); err != nil {
		return err
	}
	res.check("leecher downloaded over TLS", true, "state %s at %s", done.State, mdt(time.Now()))
	sum, err := fileSHA1(filepath.Join(r.runDir, "leecher", "downloads", manifest.Name))
	res.check("payload intact", err == nil && sum == manifest.PayloadSHA1, "leecher sha1 %s, generated %s (err %v)", sum, manifest.PayloadSHA1, err)

	// Stopped, the leecher closes its connections, and the capture sees the
	// payload's bytes carried inside TLS.
	if err := r.within(func(ctx context.Context) error { return leecher.stop(ctx, manifest.InfoHash) }); err != nil {
		return err
	}
	var carried sniffLine
	if err := r.within(func(ctx context.Context) error {
		return pollEvery(ctx, "a TLS stream that carried the payload, closed", 2*time.Second, func() (bool, error) {
			lines, err := r.readCapture()
			if err != nil {
				return false, err
			}
			for _, ev := range lines {
				if ev.Kind == "tls_close" && int64(ev.Bytes) >= manifest.Size && sslPeerPorts(ev.Src, ev.Dst) {
					carried = ev
					return true, nil
				}
			}
			return false, nil
		})
	}); err != nil {
		return err
	}
	res.check("payload carried in TLS", true, "%s -> %s carried %d bytes, closed (%s) at %s", carried.Src, carried.Dst, carried.Bytes, carried.Note, mdtStamp(carried.Time))
	lines, err := r.readCapture()
	if err != nil {
		return err
	}
	var plain []string
	for _, ev := range lines {
		if ev.Kind == "handshake" && strings.EqualFold(ev.InfoHash, manifest.InfoHash) {
			plain = append(plain, fmt.Sprintf("%s -> %s at %s", ev.Src, ev.Dst, mdtStamp(ev.Time)))
		}
	}
	res.check("no handshake in the clear", len(plain) == 0, "%d plaintext BitTorrent handshakes for the SSL torrent %v", len(plain), plain)
	if keep {
		logf("rig kept up; SSL torrent stopped in the leecher. client: %s, %s, torrent %s", pki.Peers["client"].Cert, pki.Peers["client"].Key, manifest.Torrents["client"])
	}
	return nil
}

// giveIdentity sets a client's SSL parameters for the torrent and reads them
// back: the certificate qBittorrent holds is the one given.
func (r *rig) giveIdentity(res *smokeResult, q *qbit, role, hash string, pki *sslPKI, id sslIdentity) error {
	cert, err := os.ReadFile(id.Cert)
	if err != nil {
		return err
	}
	key, err := os.ReadFile(id.Key)
	if err != nil {
		return err
	}
	dh, err := os.ReadFile(pki.DHParams)
	if err != nil {
		return err
	}
	if err := r.within(func(ctx context.Context) error {
		return q.setSSLParameters(ctx, hash, sslParameters{Certificate: string(cert), PrivateKey: string(key), DHParams: string(dh)})
	}); err != nil {
		return fmt.Errorf("%s setSSLParameters: %w", role, err)
	}
	var got sslParameters
	if err := r.within(func(ctx context.Context) (err error) {
		got, err = q.sslParameters(ctx, hash)
		return err
	}); err != nil {
		return fmt.Errorf("%s SSLParameters: %w", role, err)
	}
	same := sameCertificate(got.Certificate, string(cert))
	res.check(role+" SSL identity", same && got.PrivateKey != "" && got.DHParams != "", "certificate read back matches %s: %v; key %d bytes, DH %d bytes", filepath.Base(id.Cert), same, len(got.PrivateKey), len(got.DHParams))
	return nil
}

// sameCertificate compares two PEM certificates by their DER: qBittorrent
// writes PEM back in its own layout.
func sameCertificate(a, b string) bool {
	der := func(raw string) []byte {
		block, _ := pem.Decode([]byte(raw))
		if block == nil {
			return nil
		}
		if _, err := x509.ParseCertificate(block.Bytes); err != nil {
			return nil
		}
		return block.Bytes
	}
	x, y := der(a), der(b)
	return x != nil && string(x) == string(y)
}

// tlsHellos are the connections whose ClientHello names infoHash in the SNI
// and goes to the seeder's SSL port.
func tlsHellos(lines []sniffLine, infoHash string) map[string]bool {
	out := map[string]bool{}
	for _, ev := range lines {
		if ev.Kind == "tls" && ev.TLS == "client_hello" && strings.EqualFold(ev.SNI, infoHash) && portOf(ev.Dst) == seederSSLPort {
			out[ev.Conn] = true
		}
	}
	return out
}

func sslPeerPorts(src, dst string) bool {
	for _, p := range []int{portOf(src), portOf(dst)} {
		if p == seederSSLPort || p == leecherSSLPort {
			return true
		}
	}
	return false
}

// generateSSLTorrent builds the SSL torrent: its own payload and name, the
// local root in info.ssl-cert, one .torrent per client key.
func (r *rig) generateSSLTorrent(ctx context.Context, caPath string) (*torrentManifest, error) {
	out := filepath.Join(r.runDir, "torrent-ssl")
	keys := r.state.Keys
	args := []string{"-C", filepath.Join(r.repo, "services", "ptr-tools"), "run", ".", "torrentgen", "-out", out,
		"-name", sslTorrentName, "-seed", "ptr-ssl-v1", "-ssl-cert", caPath,
		"-announce", "seeder=" + r.tracker.announceURL(keys["seeder"]),
		"-announce", "leecher=" + r.tracker.announceURL(keys["leecher"]),
		"-announce", "client=" + r.tracker.macAnnounceURL(keys["client"]),
		"-announce", "client-container=" + r.tracker.announceURL(keys["client"]),
	}
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Stderr = os.Stderr
	raw, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("torrentgen (SSL): %w", err)
	}
	var manifest torrentManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, fmt.Errorf("torrentgen (SSL) output: %w", err)
	}
	if manifest.Name != sslTorrentName || len(manifest.InfoHash) != 40 || manifest.Torrents["leecher"] == "" {
		return nil, fmt.Errorf("torrentgen (SSL) wrote %+v", manifest)
	}
	return &manifest, nil
}
