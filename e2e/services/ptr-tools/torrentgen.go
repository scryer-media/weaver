// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package main

import (
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type announceFlag map[string]string

func (a announceFlag) String() string { return fmt.Sprint(map[string]string(a)) }

func (a announceFlag) Set(value string) error {
	label, url, ok := strings.Cut(value, "=")
	if !ok || strings.TrimSpace(label) == "" || strings.TrimSpace(url) == "" {
		return fmt.Errorf("want label=url, got %q", value)
	}
	a[strings.TrimSpace(label)] = strings.TrimSpace(url)
	return nil
}

// torrentManifest is written next to the torrents as torrent.json.
type torrentManifest struct {
	InfoHash    string            `json:"info_hash"`
	Name        string            `json:"name"`
	Size        int64             `json:"size"`
	PieceLength int64             `json:"piece_length"`
	Pieces      int               `json:"pieces"`
	Seed        string            `json:"seed"`
	PayloadPath string            `json:"payload_path"`
	PayloadSHA1 string            `json:"payload_sha1"`
	Torrents    map[string]string `json:"torrents"`
	Announce    map[string]string `json:"announce"`
}

func runTorrentgen(args []string) error {
	fs := flag.NewFlagSet("torrentgen", flag.ContinueOnError)
	out := fs.String("out", "", "output directory (payload/ and <label>.torrent are written here)")
	name := fs.String("name", "ptr-synthetic-64MiB.bin", "file name inside the torrent")
	size := fs.Int64("size", 64<<20, "payload size in bytes")
	piece := fs.Int64("piece", 256<<10, "piece length in bytes")
	seed := fs.String("seed", "ptr-rig-v1", "seed for the deterministic payload bytes")
	source := fs.String("source", "", "info.source value (empty = none); a site that stamps its own source flag (Gazelle: SOURCE_FLAG) would otherwise change the infohash on upload")
	public := fs.Bool("public", false, "leave info.private out; with no -announce, write one trackerless control.torrent")
	sslCert := fs.String("ssl-cert", "", "PEM file of the CA put in info.ssl-cert, which makes an SSL torrent: peers connect over TLS with certificates that CA signed")
	announces := announceFlag{}
	fs.Var(announces, "announce", "label=announce-url, repeatable; one .torrent per label")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *out == "" || (len(announces) == 0 && !*public) {
		return fmt.Errorf("-out and at least one -announce (or -public) are required")
	}
	if len(announces) == 0 {
		announces[controlLabel] = ""
	}
	var ca string
	if *sslCert != "" {
		raw, err := os.ReadFile(*sslCert)
		if err != nil {
			return err
		}
		ca = string(raw)
	}
	manifest, err := generateTorrents(*out, *name, *size, *piece, *seed, *source, ca, !*public, announces)
	if err != nil {
		return err
	}
	raw, _ := json.MarshalIndent(manifest, "", "  ")
	fmt.Println(string(raw))
	return nil
}

// controlLabel names the one .torrent a trackerless -public run writes.
const controlLabel = "control"

func generateTorrents(out, name string, size, piece int64, seed, source, sslCert string, private bool, announces map[string]string) (*torrentManifest, error) {
	if size <= 0 || piece <= 0 {
		return nil, fmt.Errorf("size and piece must be positive")
	}
	payloadDir := filepath.Join(out, "payload")
	if err := os.MkdirAll(payloadDir, 0o755); err != nil {
		return nil, err
	}
	payloadPath := filepath.Join(payloadDir, name)
	file, err := os.Create(payloadPath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	key := sha256.Sum256([]byte(seed))
	stream := rand.NewChaCha8(key)
	whole := sha1.New()
	pieces := make([]byte, 0, int((size+piece-1)/piece)*sha1.Size)
	buf := make([]byte, piece)
	for remaining := size; remaining > 0; {
		n := piece
		if remaining < n {
			n = remaining
		}
		chunk := buf[:n]
		if _, err := io.ReadFull(stream, chunk); err != nil {
			return nil, err
		}
		if _, err := file.Write(chunk); err != nil {
			return nil, err
		}
		whole.Write(chunk)
		sum := sha1.Sum(chunk)
		pieces = append(pieces, sum[:]...)
		remaining -= n
	}
	if err := file.Close(); err != nil {
		return nil, err
	}

	infoDict := map[string]any{
		"length":       size,
		"name":         name,
		"piece length": piece,
		"pieces":       pieces,
	}
	if private {
		infoDict["private"] = int64(1)
	}
	if source != "" {
		infoDict["source"] = source
	}
	if sslCert != "" {
		infoDict["ssl-cert"] = sslCert
	}
	info := bencode(infoDict)
	infoSum := sha1.Sum(info)
	manifest := &torrentManifest{
		InfoHash:    hex.EncodeToString(infoSum[:]),
		Name:        name,
		Size:        size,
		PieceLength: piece,
		Pieces:      len(pieces) / sha1.Size,
		Seed:        seed,
		PayloadPath: payloadPath,
		PayloadSHA1: hex.EncodeToString(whole.Sum(nil)),
		Torrents:    map[string]string{},
		Announce:    map[string]string{},
	}
	labels := make([]string, 0, len(announces))
	for label := range announces {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	for _, label := range labels {
		dict := map[string]any{
			"created by": "ptr-tools torrentgen",
			"info":       rawBencode(info),
		}
		if announces[label] != "" {
			dict["announce"] = announces[label]
		}
		torrent := bencode(dict)
		path := filepath.Join(out, label+".torrent")
		if err := os.WriteFile(path, torrent, 0o644); err != nil {
			return nil, err
		}
		manifest.Torrents[label] = path
		manifest.Announce[label] = announces[label]
	}
	raw, _ := json.MarshalIndent(manifest, "", "  ")
	if err := os.WriteFile(filepath.Join(out, "torrent.json"), append(raw, '\n'), 0o644); err != nil {
		return nil, err
	}
	return manifest, nil
}

type rawBencode []byte

func bencode(value any) []byte {
	switch typed := value.(type) {
	case rawBencode:
		return append([]byte(nil), typed...)
	case []byte:
		return append([]byte(fmt.Sprintf("%d:", len(typed))), typed...)
	case string:
		return append([]byte(fmt.Sprintf("%d:", len(typed))), typed...)
	case int64:
		return []byte(fmt.Sprintf("i%de", typed))
	case int:
		return []byte(fmt.Sprintf("i%de", typed))
	case map[string]any:
		keys := make([]string, 0, len(typed))
		for k := range typed {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := []byte{'d'}
		for _, k := range keys {
			out = append(out, bencode(k)...)
			out = append(out, bencode(typed[k])...)
		}
		return append(out, 'e')
	case []any:
		out := []byte{'l'}
		for _, item := range typed {
			out = append(out, bencode(item)...)
		}
		return append(out, 'e')
	default:
		panic(fmt.Sprintf("bencode: unsupported %T", value))
	}
}
