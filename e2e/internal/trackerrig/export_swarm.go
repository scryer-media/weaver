// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"context"
	"io"
)

// This file exports thin wrappers over the rig's qBittorrent client and SSL
// trust for the public swarm gate (internal/swarmrig). Nothing here changes
// what the private-tracker rig does.

// QBit is the rig's qBittorrent Web API v2 client: the same login, headers
// and session cookie the private-tracker rig uses.
type QBit struct{ q *qbit }

// NewQBit is a client for the WebUI at base.
func NewQBit(base string) *QBit { return &QBit{q: newQbit(base)} }

// Login polls until the WebUI hands out a session, bounded by ctx.
func (c *QBit) Login(ctx context.Context) error { return c.q.login(ctx) }

// Do sends one request and answers the body; HTTP 4xx and 5xx are errors.
func (c *QBit) Do(ctx context.Context, method, path string, body io.Reader, contentType string) ([]byte, error) {
	return c.q.do(ctx, method, path, body, contentType)
}

// AddTorrentFile adds a .torrent file, its data taken as complete (no check)
// when complete is set and the torrent left stopped when stopped is set.
func (c *QBit) AddTorrentFile(ctx context.Context, path string, complete, stopped bool) error {
	return c.q.addTorrentAs(ctx, path, complete, stopped)
}

// AddPeers hands the client peers ("ip:port") for a torrent, which it dials.
func (c *QBit) AddPeers(ctx context.Context, hash string, peers ...string) error {
	return c.q.addPeers(ctx, hash, peers...)
}

// SetPreferences applies app/setPreferences.
func (c *QBit) SetPreferences(ctx context.Context, prefs map[string]any) error {
	return c.q.setPreferences(ctx, prefs)
}

// Preferences reads app/preferences.
func (c *QBit) Preferences(ctx context.Context) (map[string]any, error) { return c.q.preferences(ctx) }

// SetSSLParameters hands an SSL torrent its peer certificate, key and DH
// parameters.
func (c *QBit) SetSSLParameters(ctx context.Context, hash, cert, key, dh string) error {
	return c.q.setSSLParameters(ctx, hash, sslParameters{Certificate: cert, PrivateKey: key, DHParams: dh})
}

// Start and Stop resume and stop one torrent; Delete removes it and its data.
func (c *QBit) Start(ctx context.Context, hash string) error  { return c.q.start(ctx, hash) }
func (c *QBit) Stop(ctx context.Context, hash string) error   { return c.q.stop(ctx, hash) }
func (c *QBit) Delete(ctx context.Context, hash string) error { return c.q.deleteTorrent(ctx, hash) }

// SSLIdentity is one certificate and key pair the PKI wrote, as file paths.
type SSLIdentity struct{ Cert, Key string }

// SSLPKI is the rig's SSL torrent trust: a local root an SSL torrent names in
// info.ssl-cert, a leaf per role it signed ("seeder", "leecher", "client"),
// "leecher-foreign" signed by a second, foreign root, and the DH parameters
// qBittorrent needs beside a certificate.
type SSLPKI struct {
	Dir, CA, ForeignCA, DHParams string
	Peers                        map[string]SSLIdentity
}

// WritePKI writes the trust for an SSL torrent named torrentName under dir.
func WritePKI(dir, torrentName string) (*SSLPKI, error) {
	p, err := writePKI(dir, torrentName)
	if err != nil {
		return nil, err
	}
	out := &SSLPKI{Dir: p.Dir, CA: p.CA, ForeignCA: p.ForeignCA, DHParams: p.DHParams, Peers: map[string]SSLIdentity{}}
	for role, id := range p.Peers {
		out.Peers[role] = SSLIdentity{Cert: id.Cert, Key: id.Key}
	}
	return out, nil
}

// VerifyLeaf checks that the leaf at leafPath chains to the root at caPath
// for torrentName.
func VerifyLeaf(caPath, leafPath, torrentName string) error {
	return verifyLeaf(caPath, leafPath, torrentName)
}

// SameCertificate reports whether two PEM texts hold the same certificate.
func SameCertificate(a, b string) bool { return sameCertificate(a, b) }
