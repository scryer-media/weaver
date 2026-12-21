// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
)

// Format is a torrent's metadata version: BEP 3 (v1), BEP 52 (v2) or both
// (hybrid, BEP 52 with BEP 47 pad files in the v1 list).
type Format string

const (
	V1     Format = "v1"
	V2     Format = "v2"
	Hybrid Format = "hybrid"
)

// blockSize is BEP 52's merkle leaf: a 16 KiB block.
const blockSize = 16 << 10

// FileSpec is one file of a fixture: its path inside the torrent and size.
// Its bytes come from the fixture's seed.
type FileSpec struct {
	Path string
	Size int64
}

// Spec describes one fixture torrent. Announce is empty for a trackerless
// torrent; WebSeeds become BEP 19 url-list; SSLCert (PEM) becomes
// info.ssl-cert.
type Spec struct {
	Name     string
	Format   Format
	Piece    int64
	Files    []FileSpec
	Announce string
	WebSeeds []string
	SSLCert  []byte
	Seed     string
}

// Fixture is a written torrent: its .torrent, its payload root (a single
// file torrent's payload is Dir/Name, a multi-file one's is Dir/Name/...),
// the hashes peers announce it under, and each file's SHA-256.
type Fixture struct {
	Spec        Spec
	TorrentPath string
	Dir         string
	V1Hash      string // hex SHA-1 of info, v1 and hybrid
	V2Hash      string // hex SHA-256 of info, v2 and hybrid
	FileSHA256  map[string]string
	PieceCount  int
	TotalBytes  int64
	// top is the .torrent without its announce, for variants.
	top map[string]any
}

// WriteVariant writes the same torrent (same info, same infohash) at path
// with announce as its only tracker, or none when announce is empty: a
// client handed the trackerless copy learns peers only from what the check
// gives it.
func (f *Fixture) WriteVariant(path, announce string) error {
	top := map[string]any{}
	for k, v := range f.top {
		top[k] = v
	}
	if announce != "" {
		top["announce"] = announce
	}
	return os.WriteFile(path, Encode(top), 0o644)
}

// ClientHash is the id qBittorrent and its WebUI know the torrent by:
// libtorrent's info_hash_t::get_best(), the v2 SHA-256 truncated to 20 bytes
// whenever there is one, else v1's. A tracker and the DHT see a hybrid under
// both of AnnounceHashes.
func (f *Fixture) ClientHash() string {
	if f.V2Hash != "" {
		return f.V2Hash[:40]
	}
	return f.V1Hash
}

// AnnounceHashes are the 20-byte infohashes a tracker and the DHT may see:
// v1's, the v2 SHA-256 truncated (BEP 52), or both for a hybrid.
func (f *Fixture) AnnounceHashes() []string {
	var out []string
	if f.V1Hash != "" {
		out = append(out, f.V1Hash)
	}
	if f.V2Hash != "" {
		out = append(out, f.V2Hash[:40])
	}
	return out
}

// Magnet is the torrent's magnet link with no trackers.
func (f *Fixture) Magnet() string {
	q := url.Values{}
	q.Set("dn", f.Spec.Name)
	out := "magnet:?"
	if f.V1Hash != "" {
		out += "xt=urn:btih:" + f.V1Hash + "&"
	}
	if f.V2Hash != "" {
		out += "xt=urn:btmh:1220" + f.V2Hash + "&"
	}
	return out + q.Encode()
}

// fileBytes is a file's deterministic content: a ChaCha8 stream keyed by the
// seed and path, so two runs write the same bytes and two files differ.
func fileBytes(seed, path string, size int64) []byte {
	key := sha256.Sum256([]byte(seed + "\x00" + path))
	r := rand.NewChaCha8(key)
	out := make([]byte, size)
	_, _ = r.Read(out)
	return out
}

// Build writes spec's payload under dir and its .torrent beside it, and
// answers the fixture.
func Build(dir string, spec Spec) (*Fixture, error) {
	if spec.Piece < blockSize || spec.Piece&(spec.Piece-1) != 0 {
		return nil, fmt.Errorf("piece length %d is not a power of two of at least 16 KiB", spec.Piece)
	}
	if len(spec.Files) == 0 {
		return nil, fmt.Errorf("%s has no files", spec.Name)
	}
	data := make([][]byte, len(spec.Files))
	fix := &Fixture{Spec: spec, Dir: dir, FileSHA256: map[string]string{}}
	multi := len(spec.Files) > 1
	for i, f := range spec.Files {
		data[i] = fileBytes(spec.Seed, f.Path, f.Size)
		fix.TotalBytes += f.Size
		sum := sha256.Sum256(data[i])
		fix.FileSHA256[f.Path] = hex.EncodeToString(sum[:])
		target := filepath.Join(dir, spec.Name)
		if multi {
			target = filepath.Join(dir, spec.Name, filepath.FromSlash(f.Path))
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return nil, err
		}
		if err := os.WriteFile(target, data[i], 0o644); err != nil {
			return nil, err
		}
	}
	info := map[string]any{"name": spec.Name, "piece length": spec.Piece}
	if spec.SSLCert != nil {
		info["ssl-cert"] = spec.SSLCert
	}
	top := map[string]any{}
	if spec.Format == V2 || spec.Format == Hybrid {
		tree := map[string]any{}
		layers := map[string]any{}
		for i, f := range spec.Files {
			leaf := map[string]any{"length": f.Size}
			if f.Size > 0 {
				root, layer := merkleFile(data[i], spec.Piece)
				leaf["pieces root"] = root
				if f.Size > spec.Piece {
					layers[string(root)] = layer
				}
			}
			node := tree
			parts := splitPath(f.Path)
			if !multi {
				parts = []string{spec.Name}
			}
			for _, part := range parts[:len(parts)-1] {
				next, ok := node[part].(map[string]any)
				if !ok {
					next = map[string]any{}
					node[part] = next
				}
				node = next
			}
			node[parts[len(parts)-1]] = map[string]any{"": leaf}
		}
		info["meta version"] = int64(2)
		info["file tree"] = tree
		if len(layers) > 0 {
			top["piece layers"] = layers
		}
	}
	if spec.Format == V1 || spec.Format == Hybrid {
		var stream bytes.Buffer
		if !multi {
			info["length"] = spec.Files[0].Size
			stream.Write(data[0])
		} else {
			var files []any
			for i, f := range spec.Files {
				files = append(files, map[string]any{"length": f.Size, "path": toAny(splitPath(f.Path))})
				stream.Write(data[i])
				// Hybrid aligns every file but the last to a piece (BEP 47).
				if pad := (spec.Piece - f.Size%spec.Piece) % spec.Piece; spec.Format == Hybrid && pad > 0 && i < len(spec.Files)-1 {
					files = append(files, map[string]any{"attr": "p", "length": pad, "path": []any{".pad", strconv.FormatInt(pad, 10)}})
					stream.Write(make([]byte, pad))
				}
			}
			info["files"] = files
		}
		var pieces bytes.Buffer
		raw := stream.Bytes()
		for off := 0; off < len(raw); off += int(spec.Piece) {
			sum := sha1.Sum(raw[off:min(off+int(spec.Piece), len(raw))])
			pieces.Write(sum[:])
		}
		info["pieces"] = pieces.Bytes()
		fix.PieceCount = pieces.Len() / 20
	} else {
		fix.PieceCount = int((fix.TotalBytes + spec.Piece - 1) / spec.Piece)
	}
	encodedInfo := Encode(info)
	if spec.Format == V1 || spec.Format == Hybrid {
		sum := sha1.Sum(encodedInfo)
		fix.V1Hash = hex.EncodeToString(sum[:])
	}
	if spec.Format == V2 || spec.Format == Hybrid {
		sum := sha256.Sum256(encodedInfo)
		fix.V2Hash = hex.EncodeToString(sum[:])
	}
	top["info"] = rawValue(encodedInfo)
	if len(spec.WebSeeds) > 0 {
		top["url-list"] = toAny(spec.WebSeeds)
	}
	fix.top = top
	fix.TorrentPath = filepath.Join(dir, spec.Name+".torrent")
	if err := fix.WriteVariant(fix.TorrentPath, spec.Announce); err != nil {
		return nil, err
	}
	return fix, nil
}

// merkleFile is a file's BEP 52 pieces root and its piece layer: leaves are
// the SHA-256 of each 16 KiB block (the last one short), padded with zero
// hashes to a power of two; the piece layer is the level whose nodes each
// cover one piece, cut to the file's piece count.
func merkleFile(data []byte, piece int64) (root []byte, layer []byte) {
	var level [][]byte
	for off := 0; off < len(data); off += blockSize {
		sum := sha256.Sum256(data[off:min(off+blockSize, len(data))])
		level = append(level, sum[:])
	}
	width := 1
	for width < len(level) {
		width *= 2
	}
	zero := make([]byte, 32)
	for len(level) < width {
		level = append(level, zero)
	}
	perPiece := int(piece / blockSize)
	pieces := int((int64(len(data)) + piece - 1) / piece)
	span := 1
	for len(level) > 1 {
		if span == perPiece {
			layer = bytes.Join(level[:pieces], nil)
		}
		next := make([][]byte, len(level)/2)
		for i := range next {
			sum := sha256.Sum256(append(append([]byte{}, level[2*i]...), level[2*i+1]...))
			next[i] = sum[:]
		}
		level = next
		span *= 2
	}
	if span == perPiece {
		layer = level[0]
	}
	return level[0], layer
}

func splitPath(p string) []string {
	var out []string
	start := 0
	for i := 0; i <= len(p); i++ {
		if i == len(p) || p[i] == '/' {
			if i > start {
				out = append(out, p[start:i])
			}
			start = i + 1
		}
	}
	return out
}

func toAny(items []string) []any {
	out := make([]any, len(items))
	for i, s := range items {
		out[i] = s
	}
	return out
}

// rawValue is an already encoded value Encode writes as is.
type rawValue []byte

// Encode bencodes v: integers, strings, byte slices, lists and dictionaries
// with their keys in raw byte order.
func Encode(v any) []byte {
	var b bytes.Buffer
	encode(&b, v)
	return b.Bytes()
}

func encode(b *bytes.Buffer, v any) {
	switch t := v.(type) {
	case rawValue:
		b.Write(t)
	case int:
		fmt.Fprintf(b, "i%de", t)
	case int64:
		fmt.Fprintf(b, "i%de", t)
	case bool:
		if t {
			b.WriteString("i1e")
		} else {
			b.WriteString("i0e")
		}
	case string:
		fmt.Fprintf(b, "%d:%s", len(t), t)
	case []byte:
		fmt.Fprintf(b, "%d:", len(t))
		b.Write(t)
	case []any:
		b.WriteByte('l')
		for _, item := range t {
			encode(b, item)
		}
		b.WriteByte('e')
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		b.WriteByte('d')
		for _, k := range keys {
			encode(b, k)
			encode(b, t[k])
		}
		b.WriteByte('e')
	default:
		panic(fmt.Sprintf("bencode: unsupported %T", v))
	}
}

// PieceOf is the v1 piece that holds byte offset off of file index i, the
// files laid out as the torrent's v1 stream lays them out (pad files after
// every file but the last in a hybrid).
func (f *Fixture) PieceOf(i int, off int64) int {
	var start int64
	for j := 0; j < i; j++ {
		start += f.Spec.Files[j].Size
		if f.Spec.Format == Hybrid || f.Spec.Format == V2 {
			start += (f.Spec.Piece - f.Spec.Files[j].Size%f.Spec.Piece) % f.Spec.Piece
		}
	}
	return int((start + off) / f.Spec.Piece)
}
