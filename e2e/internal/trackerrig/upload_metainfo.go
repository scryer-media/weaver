// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// The upload flow reads each .torrent Weaver makes byte by byte: the order
// of every dictionary's keys, which keys are there, and their values,
// against a layout the flow computes itself from the files it placed.

// bnode is one bencoded value with its dictionary keys in the order the
// file holds them, and the bytes it spans.
type bnode struct {
	kind byte // 'i', 's', 'l' or 'd'
	num  int64
	str  []byte
	list []bnode
	keys []string
	vals []bnode
	raw  []byte
}

// get is the value of a dictionary key, and whether it is there.
func (n bnode) get(key string) (bnode, bool) {
	for i, k := range n.keys {
		if k == key {
			return n.vals[i], true
		}
	}
	return bnode{}, false
}

// parseBencode reads one whole value: nothing may follow it.
func parseBencode(b []byte) (bnode, error) {
	n, rest, err := parseBnode(b, 0)
	if err != nil {
		return bnode{}, err
	}
	if len(rest) != 0 {
		return bnode{}, fmt.Errorf("%d bytes after the value", len(rest))
	}
	return n, nil
}

// maxBencodeDepth bounds nesting; a .torrent's deepest value is a file
// tree, one level per folder.
const maxBencodeDepth = 64

func parseBnode(b []byte, depth int) (bnode, []byte, error) {
	if depth > maxBencodeDepth {
		return bnode{}, nil, fmt.Errorf("nested deeper than %d", maxBencodeDepth)
	}
	if len(b) == 0 {
		return bnode{}, nil, fmt.Errorf("unexpected end")
	}
	start := b
	switch {
	case b[0] == 'i':
		end := bytes.IndexByte(b, 'e')
		if end < 2 {
			return bnode{}, nil, fmt.Errorf("bad integer")
		}
		digits := string(b[1:end])
		n, err := strconv.ParseInt(digits, 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != digits {
			return bnode{}, nil, fmt.Errorf("integer %q is not canonical", digits)
		}
		return bnode{kind: 'i', num: n, raw: start[:end+1]}, b[end+1:], nil
	case b[0] >= '0' && b[0] <= '9':
		colon := bytes.IndexByte(b, ':')
		if colon < 1 {
			return bnode{}, nil, fmt.Errorf("bad string length")
		}
		n, err := strconv.Atoi(string(b[:colon]))
		if err != nil || n < 0 || colon+1+n > len(b) || strconv.Itoa(n) != string(b[:colon]) {
			return bnode{}, nil, fmt.Errorf("bad string length %q", b[:colon])
		}
		end := colon + 1 + n
		return bnode{kind: 's', str: b[colon+1 : end], raw: start[:end]}, b[end:], nil
	case b[0] == 'l':
		n := bnode{kind: 'l'}
		rest := b[1:]
		for len(rest) > 0 && rest[0] != 'e' {
			var v bnode
			var err error
			if v, rest, err = parseBnode(rest, depth+1); err != nil {
				return bnode{}, nil, err
			}
			n.list = append(n.list, v)
		}
		if len(rest) == 0 {
			return bnode{}, nil, fmt.Errorf("unterminated list")
		}
		n.raw = start[:len(start)-len(rest)+1]
		return n, rest[1:], nil
	case b[0] == 'd':
		n := bnode{kind: 'd'}
		rest := b[1:]
		for len(rest) > 0 && rest[0] != 'e' {
			k, r, err := parseBnode(rest, depth+1)
			if err != nil {
				return bnode{}, nil, err
			}
			if k.kind != 's' {
				return bnode{}, nil, fmt.Errorf("dictionary key is not a string")
			}
			var v bnode
			if v, rest, err = parseBnode(r, depth+1); err != nil {
				return bnode{}, nil, err
			}
			n.keys = append(n.keys, string(k.str))
			n.vals = append(n.vals, v)
		}
		if len(rest) == 0 {
			return bnode{}, nil, fmt.Errorf("unterminated dictionary")
		}
		n.raw = start[:len(start)-len(rest)+1]
		return n, rest[1:], nil
	}
	return bnode{}, nil, fmt.Errorf("unexpected byte %q", b[0])
}

// unsortedKeys names each dictionary, by its path from the root, whose keys
// are not in strictly ascending byte order (BEP 3: "keys must be strings and
// appear in sorted order", raw byte order; a key twice is out of order too).
// Dictionaries keyed by binary hashes (piece layers) are held to the same.
func unsortedKeys(n bnode, path string) []string {
	var out []string
	switch n.kind {
	case 'd':
		for i := 1; i < len(n.keys); i++ {
			if n.keys[i-1] >= n.keys[i] {
				out = append(out, fmt.Sprintf("%s: %q before %q", pathOr(path), printable(n.keys[i-1]), printable(n.keys[i])))
			}
		}
		for i, v := range n.vals {
			out = append(out, unsortedKeys(v, path+"/"+printable(n.keys[i]))...)
		}
	case 'l':
		for i, v := range n.list {
			out = append(out, unsortedKeys(v, path+"["+strconv.Itoa(i)+"]")...)
		}
	}
	return out
}

func pathOr(p string) string {
	if p == "" {
		return "/"
	}
	return p
}

// printable shows a key as text, or as hex when it is binary.
func printable(s string) string {
	for _, c := range []byte(s) {
		if c < 0x20 || c > 0x7e {
			return "0x" + hex.EncodeToString([]byte(s))
		}
	}
	return s
}

// ---- the layout the flow expects -------------------------------------------

// placedFile is one file the flow placed in a source: its path below the
// source folder (none for a single-file source), length and whether its
// owner may run it.
type placedFile struct {
	Path       []string `json:"path"`
	Length     int64    `json:"length"`
	Executable bool     `json:"executable,omitempty"`
}

// layoutEntry is one entry of a torrent's file list: a file or a pad.
type layoutEntry struct {
	Path   []string `json:"path"`
	Length int64    `json:"length"`
	Pad    bool     `json:"pad,omitempty"`
	// Attr is the entry's attr string ("p", "x", ...) or empty.
	Attr string `json:"attr,omitempty"`
}

// expectedLayout is what a source must become.
type expectedLayout struct {
	Name        string        `json:"name"`
	SingleFile  bool          `json:"single_file"`
	Format      string        `json:"format"` // V1, V2 or HYBRID
	PieceLength int64         `json:"piece_length"`
	Pieces      int64         `json:"pieces"`
	FileCount   int           `json:"file_count"`
	TotalBytes  int64         `json:"total_bytes"`
	Entries     []layoutEntry `json:"entries"`
}

func formatHasV1(f string) bool { return f == "V1" || f == "HYBRID" }
func formatHasV2(f string) bool { return f == "V2" || f == "HYBRID" }

// autoPieceSteps are the payload sizes past which the automatic piece size
// doubles from 16 KiB (engines/weaver-torrent/src/create/piece_size.rs
// AUTO_STEPS: libtorrent create_torrent's automatic piece size, 16 KiB at
// 2.5 MiB, doubling every four-fold).
var autoPieceSteps = []int64{
	2_684_355, 10_737_418, 42_949_673, 171_798_692, 687_194_767,
	2_748_779_069, 10_995_116_278, 43_980_465_111, 175_921_860_444, 703_687_441_777,
}

const (
	pieceBlock    = 16 * 1024
	maxPieceBytes = 128 * 1024 * 1024
)

// choosePieceLength is the piece size a job of format gets for a payload of
// total bytes, asked = 0 meaning automatic; ok is false where Weaver refuses
// the size (TORRENT_INVALID_PIECE_SIZE). v1 takes a multiple of 16 KiB or a
// power of two; v2 and hybrid a power of two of at least 16 KiB (a smaller
// one is raised to 16 KiB, as libtorrent's create_torrent raises it).
func choosePieceLength(format string, total, asked int64) (int64, bool) {
	length := asked
	if asked == 0 {
		steps := 0
		for _, s := range autoPieceSteps {
			if s < total {
				steps++
			}
		}
		length = pieceBlock << steps
	}
	pow2 := length > 0 && length&(length-1) == 0
	switch format {
	case "V1":
		if length <= 0 || !(length%pieceBlock == 0 || pow2) {
			return 0, false
		}
	default:
		if length < pieceBlock {
			length = pieceBlock
			pow2 = true
		}
		if !pow2 {
			return 0, false
		}
	}
	if length > maxPieceBytes {
		return 0, false
	}
	return length, true
}

// layoutOf is the torrent a source of files must make: files sorted by their
// path components; for v2 and hybrid with more than one file a pad after
// each non-empty file that does not end on a piece boundary, the last one
// included (libtorrent file_storage::canonicalize_impl); never a pad in a v1
// or single-file torrent. A single file carries its executable attribute;
// the files of a folder carry none.
func layoutOf(name string, singleFile bool, files []placedFile, format string, asked int64) (expectedLayout, bool) {
	sorted := slices.Clone(files)
	sort.SliceStable(sorted, func(i, j int) bool { return slices.Compare(sorted[i].Path, sorted[j].Path) < 0 })
	var total int64
	for _, f := range sorted {
		total += f.Length
	}
	piece, ok := choosePieceLength(format, total, asked)
	if !ok {
		return expectedLayout{}, false
	}
	l := expectedLayout{Name: name, SingleFile: singleFile, Format: format, PieceLength: piece, FileCount: len(sorted), TotalBytes: total}
	pads := formatHasV2(format) && len(sorted) > 1
	var offset int64
	for _, f := range sorted {
		e := layoutEntry{Path: f.Path, Length: f.Length}
		if singleFile && f.Executable {
			e.Attr = "x"
		}
		l.Entries = append(l.Entries, e)
		offset += f.Length
		if pads && f.Length > 0 && offset%piece != 0 {
			pad := piece - offset%piece
			l.Entries = append(l.Entries, layoutEntry{Path: []string{".pad", strconv.FormatInt(pad, 10)}, Length: pad, Pad: true, Attr: "p"})
			offset += pad
		}
	}
	l.Pieces = (offset + piece - 1) / piece
	return l, true
}

// ---- the byte check ----------------------------------------------------------

// metainfoWant is what one made .torrent must hold besides its layout.
type metainfoWant struct {
	Layout   expectedLayout
	Private  bool
	Source   string
	Comment  string
	Trackers [][]string
	WebSeeds []string
	// HashV1 and HashV2 are the hashes Weaver reports for the job, in hex;
	// empty where the format has none.
	HashV1, HashV2 string
}

// metainfoFacts is what the check read from the file.
type metainfoFacts struct {
	HashV1       string   `json:"info_hash_v1,omitempty"`
	HashV2       string   `json:"info_hash_v2,omitempty"`
	TopKeys      []string `json:"top_keys"`
	InfoKeys     []string `json:"info_keys"`
	CreatedBy    string   `json:"created_by"`
	CreationDate int64    `json:"creation_date,omitempty"`
	PieceLayers  int      `json:"piece_layers"`
}

// infoHashes are the v1 (SHA-1) and v2 (SHA-256) hashes of a .torrent's info
// dictionary bytes, as they stand in the file.
func infoHashes(root bnode) (string, string, bool) {
	info, ok := root.get("info")
	if !ok || info.kind != 'd' {
		return "", "", false
	}
	v1 := sha1.Sum(info.raw)
	v2 := sha256.Sum256(info.raw)
	return hex.EncodeToString(v1[:]), hex.EncodeToString(v2[:]), true
}

// judgeMetainfo checks one made .torrent against want, key by key (the
// writer's order is engines/weaver-torrent/src/create/write.rs, which
// follows libtorrent create_torrent::generate). label names the job.
func judgeMetainfo(label string, raw []byte, want metainfoWant) ([]smokeCheck, metainfoFacts) {
	var facts metainfoFacts
	var checks []smokeCheck
	add := func(name string, ok bool, format string, args ...any) {
		checks = append(checks, smokeCheck{Name: label + ": " + name, OK: ok, Detail: fmt.Sprintf(format, args...)})
	}
	root, err := parseBencode(raw)
	if err != nil || root.kind != 'd' {
		add("the .torrent decodes as one dictionary", false, "%d bytes: %v", len(raw), err)
		return checks, facts
	}
	facts.TopKeys = slices.Clone(root.keys)
	bad := unsortedKeys(root, "")
	add("every dictionary's keys are in byte order, none twice", len(bad) == 0, "%d out of order: %s", len(bad), strings.Join(firstN(bad, 5), "; "))
	l := want.Layout
	info, _ := root.get("info")
	facts.InfoKeys = slices.Clone(info.keys)
	facts.HashV1, facts.HashV2, _ = infoHashes(root)

	// Top-level keys.
	urls := 0
	var tiers [][]string
	for _, t := range want.Trackers {
		if len(t) > 0 {
			tiers = append(tiers, t)
			urls += len(t)
		}
	}
	wantTop := []string{}
	if urls > 0 {
		wantTop = append(wantTop, "announce")
	}
	if urls > 1 {
		wantTop = append(wantTop, "announce-list")
	}
	if want.Comment != "" {
		wantTop = append(wantTop, "comment")
	}
	wantTop = append(wantTop, "created by")
	if _, ok := root.get("creation date"); ok {
		wantTop = append(wantTop, "creation date")
	}
	wantTop = append(wantTop, "info")
	if formatHasV2(l.Format) {
		wantTop = append(wantTop, "piece layers")
	}
	if len(want.WebSeeds) > 0 {
		wantTop = append(wantTop, "url-list")
	}
	add("top-level keys", slices.Equal(root.keys, wantTop), "got %q, want %q", root.keys, wantTop)

	if urls > 0 {
		a, _ := root.get("announce")
		add("announce is the first tier's first URL", a.kind == 's' && string(a.str) == tiers[0][0], "announce %s, want %s", redactURL(string(a.str)), redactURL(tiers[0][0]))
	}
	if urls > 1 {
		al, _ := root.get("announce-list")
		got := stringTiers(al)
		add("announce-list holds the tiers in order", tiersEqual(got, tiers), "got %s, want %s", tiersText(got), tiersText(tiers))
	}
	if want.Comment != "" {
		c, _ := root.get("comment")
		add("comment", c.kind == 's' && string(c.str) == want.Comment, "got %q, want %q", c.str, want.Comment)
	}
	by, _ := root.get("created by")
	facts.CreatedBy = string(by.str)
	add("created by names Weaver and its version", by.kind == 's' && strings.HasPrefix(string(by.str), "Weaver ") && len(by.str) > len("Weaver "), "created by %q", by.str)
	if d, ok := root.get("creation date"); ok {
		facts.CreationDate = d.num
		add("creation date is a positive integer", d.kind == 'i' && d.num > 0, "creation date %d", d.num)
	}
	switch len(want.WebSeeds) {
	case 0:
	case 1:
		u, _ := root.get("url-list")
		add("url-list is one string for one web seed", u.kind == 's' && string(u.str) == want.WebSeeds[0], "url-list kind %q %s", u.kind, redactURL(string(u.str)))
	default:
		u, _ := root.get("url-list")
		got := stringList(u)
		add("url-list lists the web seeds in order", u.kind == 'l' && slices.Equal(got, want.WebSeeds), "got %d entries, want %d", len(got), len(want.WebSeeds))
	}

	// The info dictionary.
	wantInfo := []string{}
	if formatHasV1(l.Format) && l.SingleFile && len(l.Entries) == 1 && l.Entries[0].Attr != "" {
		wantInfo = append(wantInfo, "attr")
	}
	if formatHasV2(l.Format) {
		wantInfo = append(wantInfo, "file tree")
	}
	if formatHasV1(l.Format) {
		if l.SingleFile {
			wantInfo = append(wantInfo, "length")
		} else {
			wantInfo = append(wantInfo, "files")
		}
	}
	if formatHasV2(l.Format) {
		wantInfo = append(wantInfo, "meta version")
	}
	wantInfo = append(wantInfo, "name", "piece length")
	if formatHasV1(l.Format) {
		wantInfo = append(wantInfo, "pieces")
	}
	if want.Private {
		wantInfo = append(wantInfo, "private")
	}
	if want.Source != "" {
		wantInfo = append(wantInfo, "source")
	}
	if info.kind != 'd' {
		add("info is a dictionary", false, "info kind %q", info.kind)
		return checks, facts
	}
	slices.Sort(wantInfo)
	add("info keys", slices.Equal(info.keys, wantInfo), "got %q, want %q", info.keys, wantInfo)
	name, _ := info.get("name")
	add("name", string(name.str) == l.Name, "got %q, want %q", name.str, l.Name)
	pl, _ := info.get("piece length")
	add("piece length", pl.kind == 'i' && pl.num == l.PieceLength, "got %d, want %d", pl.num, l.PieceLength)
	priv, hasPriv := info.get("private")
	add("private", hasPriv == want.Private && (!hasPriv || (priv.kind == 'i' && priv.num == 1)), "private key present %t (value %d), want %t", hasPriv, priv.num, want.Private)
	src, hasSrc := info.get("source")
	add("source", hasSrc == (want.Source != "") && string(src.str) == want.Source, "got %q (present %t), want %q", src.str, hasSrc, want.Source)
	if a, ok := info.get("attr"); ok || slices.Contains(wantInfo, "attr") {
		add("single file attr", string(a.str) == l.Entries[0].Attr, "got %q, want %q", a.str, l.Entries[0].Attr)
	}

	if formatHasV1(l.Format) {
		p, _ := info.get("pieces")
		add("pieces holds one SHA-1 per piece", p.kind == 's' && int64(len(p.str)) == 20*l.Pieces, "%d bytes, want 20 × %d", len(p.str), l.Pieces)
		if l.SingleFile {
			n, _ := info.get("length")
			add("length", n.kind == 'i' && n.num == l.TotalBytes, "got %d, want %d", n.num, l.TotalBytes)
		} else {
			files, _ := info.get("files")
			got, ferr := v1Files(files)
			add("files: order, lengths, pads and attributes", ferr == nil && entriesEqual(got, l.Entries), "got %s, want %s (%v)", entriesText(got), entriesText(l.Entries), ferr)
		}
	}
	if formatHasV2(l.Format) {
		mv, _ := info.get("meta version")
		add("meta version 2", mv.kind == 'i' && mv.num == 2, "meta version %d", mv.num)
		tree, _ := info.get("file tree")
		leaves, terr := v2Leaves(tree, nil)
		var wantLeaves []layoutEntry
		for _, e := range l.Entries {
			if e.Pad {
				continue
			}
			p := e.Path
			if l.SingleFile {
				p = []string{l.Name}
			}
			wantLeaves = append(wantLeaves, layoutEntry{Path: p, Length: e.Length, Attr: e.Attr})
		}
		add("file tree: files, lengths and attributes, no pads", terr == nil && entriesEqual(stripRoots(leaves), wantLeaves),
			"got %s, want %s (%v)", entriesText(stripRoots(leaves)), entriesText(wantLeaves), terr)
		layers, _ := root.get("piece layers")
		facts.PieceLayers = len(layers.keys)
		add("piece layers: one per file longer than a piece, of its pieces' hashes", layers.kind == 'd' && layersMatch(layers, leaves, l.PieceLength),
			"%d layers for %d files longer than %d", len(layers.keys), countLonger(leaves, l.PieceLength), l.PieceLength)
		var total int64
		for _, e := range l.Entries {
			total += e.Length
		}
		add("v2 piece count", (total+l.PieceLength-1)/l.PieceLength == l.Pieces, "padded total %d over %d is not %d pieces", total, l.PieceLength, l.Pieces)
	}
	if want.HashV1 != "" || formatHasV1(l.Format) {
		add("v1 info hash is SHA-1 of the info bytes and is Weaver's", formatHasV1(l.Format) && strings.EqualFold(facts.HashV1, want.HashV1),
			"file %s, Weaver %s", facts.HashV1, want.HashV1)
	}
	if want.HashV2 != "" || formatHasV2(l.Format) {
		add("v2 info hash is SHA-256 of the info bytes and is Weaver's", formatHasV2(l.Format) && strings.EqualFold(facts.HashV2, want.HashV2),
			"file %s, Weaver %s", facts.HashV2, want.HashV2)
	}
	return checks, facts
}

func stringList(n bnode) []string {
	var out []string
	for _, v := range n.list {
		out = append(out, string(v.str))
	}
	return out
}

func stringTiers(n bnode) [][]string {
	var out [][]string
	for _, t := range n.list {
		out = append(out, stringList(t))
	}
	return out
}

func tiersEqual(a, b [][]string) bool {
	return slices.EqualFunc(a, b, func(x, y []string) bool { return slices.Equal(x, y) })
}

// tiersText shows tiers with every URL as scheme, host and port.
func tiersText(t [][]string) string {
	var parts []string
	for _, tier := range t {
		var urls []string
		for _, u := range tier {
			urls = append(urls, redactURL(u))
		}
		parts = append(parts, "["+strings.Join(urls, " ")+"]")
	}
	return strings.Join(parts, " ")
}

// v1Files reads a v1 files list in its order.
func v1Files(n bnode) ([]layoutEntry, error) {
	if n.kind != 'l' {
		return nil, fmt.Errorf("files is not a list")
	}
	var out []layoutEntry
	for i, f := range n.list {
		if f.kind != 'd' {
			return nil, fmt.Errorf("files[%d] is not a dictionary", i)
		}
		length, _ := f.get("length")
		path, _ := f.get("path")
		attr, _ := f.get("attr")
		wantKeys := []string{"length", "path"}
		if _, ok := f.get("attr"); ok {
			wantKeys = []string{"attr", "length", "path"}
		}
		if !slices.Equal(f.keys, wantKeys) {
			return nil, fmt.Errorf("files[%d] keys %q", i, f.keys)
		}
		e := layoutEntry{Path: stringList(path), Length: length.num, Attr: string(attr.str)}
		e.Pad = strings.Contains(e.Attr, "p")
		out = append(out, e)
	}
	return out, nil
}

// v2Leaf is a file of a v2 file tree with its pieces root.
type v2Leaf struct {
	layoutEntry
	root []byte
}

// v2Leaves walks a file tree in its order. A leaf is the dictionary under
// the empty key: length, an optional attr and, for a non-empty file, its
// pieces root (BEP 52).
func v2Leaves(n bnode, prefix []string) ([]v2Leaf, error) {
	if n.kind != 'd' {
		return nil, fmt.Errorf("%s is not a dictionary", strings.Join(prefix, "/"))
	}
	var out []v2Leaf
	for i, k := range n.keys {
		v := n.vals[i]
		if k == "" {
			length, _ := v.get("length")
			attr, _ := v.get("attr")
			root, hasRoot := v.get("pieces root")
			if length.num > 0 && (!hasRoot || len(root.str) != 32) {
				return nil, fmt.Errorf("%s: no 32-byte pieces root", strings.Join(prefix, "/"))
			}
			out = append(out, v2Leaf{layoutEntry{Path: slices.Clone(prefix), Length: length.num, Attr: string(attr.str)}, root.str})
			continue
		}
		inner, err := v2Leaves(v, append(slices.Clone(prefix), k))
		if err != nil {
			return nil, err
		}
		out = append(out, inner...)
	}
	return out, nil
}

func stripRoots(l []v2Leaf) []layoutEntry {
	out := make([]layoutEntry, len(l))
	for i, x := range l {
		out[i] = x.layoutEntry
	}
	return out
}

func countLonger(l []v2Leaf, piece int64) int {
	n := 0
	for _, x := range l {
		if x.Length > piece {
			n++
		}
	}
	return n
}

// layersMatch: every file longer than a piece has a layer under its pieces
// root of 32 bytes per piece, and no other layer is there.
func layersMatch(layers bnode, leaves []v2Leaf, piece int64) bool {
	want := map[string]int64{}
	for _, x := range leaves {
		if x.Length > piece {
			want[string(x.root)] = 32 * ((x.Length + piece - 1) / piece)
		}
	}
	if len(layers.keys) != len(want) {
		return false
	}
	for i, k := range layers.keys {
		n, ok := want[k]
		if !ok || int64(len(layers.vals[i].str)) != n {
			return false
		}
	}
	return true
}

func entriesEqual(a, b []layoutEntry) bool {
	return slices.EqualFunc(a, b, func(x, y layoutEntry) bool {
		return slices.Equal(x.Path, y.Path) && x.Length == y.Length && x.Attr == y.Attr
	})
}

func entriesText(l []layoutEntry) string {
	var parts []string
	for _, e := range l {
		s := strings.Join(e.Path, "/") + ":" + strconv.FormatInt(e.Length, 10)
		if e.Attr != "" {
			s += "[" + e.Attr + "]"
		}
		parts = append(parts, s)
	}
	return "{" + strings.Join(parts, " ") + "}"
}

// qbitTorrentID is the id qBittorrent gives a torrent of these hashes:
// InfoHash::toTorrentID() is libtorrent info_hash_t::get_best(), the v2 hash
// cut to 20 bytes when there is one, else the v1 hash
// (qBittorrent src/base/bittorrent/infohash.cpp, TorrentID::fromInfoHash).
func qbitTorrentID(v1, v2 string) string {
	if len(v2) == 64 {
		return strings.ToLower(v2[:40])
	}
	return strings.ToLower(v1)
}
