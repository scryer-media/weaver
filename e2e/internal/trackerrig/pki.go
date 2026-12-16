// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"time"
)

// sslIdentity is one peer's certificate and key, as PEM files.
type sslIdentity struct {
	Cert string `json:"cert"`
	Key  string `json:"key"`
}

// sslPKI is the rig's SSL torrent trust: a local root that the torrent names
// in info.ssl-cert, a leaf for each peer it signed, and a foreign root with a
// leaf of its own that the torrent's peers must refuse.
type sslPKI struct {
	Dir       string                 `json:"dir"`
	CA        string                 `json:"ca"`
	ForeignCA string                 `json:"foreign_ca"`
	DHParams  string                 `json:"dh_params"`
	Peers     map[string]sslIdentity `json:"peers"`
}

// ffdhe2048 is the RFC 7919 (appendix A.1) 2048-bit group, generator 2.
// libtorrent takes DH parameters with an SSL torrent's certificate, and
// qBittorrent refuses SSL parameters without them.
const ffdhe2048 = "FFFFFFFFFFFFFFFFADF85458A2BB4A9AAFDC5620273D3CF1" +
	"D8B9C583CE2D3695A9E13641146433FBCC939DCE249B3EF9" +
	"7D2FE363630C75D8F681B202AEC4617AD3DF1ED5D5FD6561" +
	"2433F51F5F066ED0856365553DED1AF3B557135E7F57C935" +
	"984F0C70E0E68B77E2A689DAF3EFE8721DF158A136ADE735" +
	"30ACCA4F483A797ABC0AB182B324FB61D108A94BB2C8E3FB" +
	"B96ADAB760D7F4681D4F42A3DE394DF4AE56EDE76372BB19" +
	"0B07A7C8EE0A6D709E02FCE1CDF7E2ECC03404CD28342F61" +
	"9172FE9CE98583FF8E4F1232EEF28183C3FE3B1B4C6FAD73" +
	"3BB5FCBC2EC22005C58EF1837D1683B2C6F34A26C1B2EFFA" +
	"886B423861285C97FFFFFFFFFFFFFFFF"

// dhParamsPEM is ffdhe2048 as PKCS #3 "DH PARAMETERS".
func dhParamsPEM() ([]byte, error) {
	raw, err := hex.DecodeString(ffdhe2048)
	if err != nil {
		return nil, err
	}
	der, err := asn1.Marshal(struct{ P, G *big.Int }{new(big.Int).SetBytes(raw), big.NewInt(2)})
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "DH PARAMETERS", Bytes: der}), nil
}

// sslPeers are the peers the local root signs: the two qBittorrent clients
// and the client under test on the Mac.
var sslPeers = []string{"seeder", "leecher", "client"}

// writePKI makes the roots and leaves under dir. Every leaf names the
// torrent in its subjectAltName, as libtorrent requires of the peer at the
// other end (torrent.cpp verify_peer_cert), and is good for both ends of a
// connection (serverAuth and clientAuth).
func writePKI(dir, torrentName string) (*sslPKI, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	p := &sslPKI{Dir: dir, Peers: map[string]sslIdentity{}}
	root, rootKey, err := newCA("ptr-rig local root")
	if err != nil {
		return nil, err
	}
	foreign, foreignKey, err := newCA("ptr-rig foreign root")
	if err != nil {
		return nil, err
	}
	if p.CA, err = writeCert(dir, "ca.pem", root); err != nil {
		return nil, err
	}
	if _, err = writeKey(dir, "ca-key.pem", rootKey); err != nil {
		return nil, err
	}
	if p.ForeignCA, err = writeCert(dir, "foreign-ca.pem", foreign); err != nil {
		return nil, err
	}
	for _, role := range sslPeers {
		id, err := writeLeaf(dir, role, torrentName, root, rootKey)
		if err != nil {
			return nil, err
		}
		p.Peers[role] = id
	}
	// The leecher's second identity: the same torrent name, signed by a root
	// the torrent does not name.
	id, err := writeLeaf(dir, "leecher-foreign", torrentName, foreign, foreignKey)
	if err != nil {
		return nil, err
	}
	p.Peers["leecher-foreign"] = id
	dh, err := dhParamsPEM()
	if err != nil {
		return nil, err
	}
	p.DHParams = filepath.Join(dir, "dh.pem")
	return p, os.WriteFile(p.DHParams, dh, 0o644)
}

func serial() (*big.Int, error) {
	return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
}

func newCA(name string) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	sn, err := serial()
	if err != nil {
		return nil, nil, err
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          sn,
		Subject:               pkix.Name{CommonName: name, Organization: []string{"ptr-rig"}},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(7 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	return cert, key, err
}

func writeLeaf(dir, role, torrentName string, ca *x509.Certificate, caKey *ecdsa.PrivateKey) (sslIdentity, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return sslIdentity{}, err
	}
	sn, err := serial()
	if err != nil {
		return sslIdentity{}, err
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          sn,
		Subject:               pkix.Name{CommonName: role, Organization: []string{"ptr-rig"}},
		DNSNames:              []string{torrentName},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(7 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		return sslIdentity{}, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return sslIdentity{}, err
	}
	var id sslIdentity
	if id.Cert, err = writeCert(dir, role+".pem", cert); err != nil {
		return id, err
	}
	id.Key, err = writeKey(dir, role+"-key.pem", key)
	return id, err
}

func writeCert(dir, name string, cert *x509.Certificate) (string, error) {
	path := filepath.Join(dir, name)
	return path, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}), 0o644)
}

// writeKey writes an SEC 1 "EC PRIVATE KEY", which qBittorrent (QSslKey,
// QSsl::Ec) and weaver (rustls PrivateKeyDer) both read.
func writeKey(dir, name string, key *ecdsa.PrivateKey) (string, error) {
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, name)
	return path, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), 0o600)
}

// verifyLeaf checks a leaf against a root the way a TLS peer does, and that
// it names the torrent.
func verifyLeaf(caPath, leafPath, torrentName string) error {
	pool := x509.NewCertPool()
	raw, err := os.ReadFile(caPath)
	if err != nil {
		return err
	}
	if !pool.AppendCertsFromPEM(raw) {
		return fmt.Errorf("%s holds no certificate", caPath)
	}
	raw, err = os.ReadFile(leafPath)
	if err != nil {
		return err
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return fmt.Errorf("%s holds no PEM", leafPath)
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return err
	}
	_, err = leaf.Verify(x509.VerifyOptions{
		Roots:     pool,
		DNSName:   torrentName,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	})
	return err
}
