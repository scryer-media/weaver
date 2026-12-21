// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// kv is one dictionary entry, kept in the order written.
type kv struct {
	k string
	v any
}

// benc writes a value the way a test needs it: a []kv dictionary keeps its
// order, so a sample can put keys out of order on purpose.
func bencOrdered(v any) []byte {
	var b bytes.Buffer
	var w func(any)
	w = func(v any) {
		switch x := v.(type) {
		case int:
			b.WriteString("i" + strconv.Itoa(x) + "e")
		case int64:
			b.WriteString("i" + strconv.FormatInt(x, 10) + "e")
		case string:
			b.WriteString(strconv.Itoa(len(x)) + ":" + x)
		case []byte:
			b.WriteString(strconv.Itoa(len(x)) + ":")
			b.Write(x)
		case []any:
			b.WriteByte('l')
			for _, e := range x {
				w(e)
			}
			b.WriteByte('e')
		case []kv:
			b.WriteByte('d')
			for _, e := range x {
				w(e.k)
				w(e.v)
			}
			b.WriteByte('e')
		default:
			panic("benc: unsupported value")
		}
	}
	w(v)
	return b.Bytes()
}

func TestParseBencodeKeepsKeyOrderAndSpans(t *testing.T) {
	raw := bencOrdered([]kv{{"b", 1}, {"a", []any{"x", 2}}, {"info", []kv{{"name", "n"}}}})
	n, err := parseBencode(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(n.keys, []string{"b", "a", "info"}) {
		t.Fatalf("keys %q", n.keys)
	}
	info, _ := n.get("info")
	if string(info.raw) != "d4:name1:ne" {
		t.Fatalf("info span %q", info.raw)
	}
	if bad := unsortedKeys(n, ""); len(bad) != 1 || !strings.Contains(bad[0], `"b" before "a"`) {
		t.Fatalf("unsorted %q", bad)
	}
	for _, broken := range []string{"", "i01e", "i-0e", "3:ab", "d1:ai1e", "l", "di1ei2ee", "02:ab", "i1ei2e"} {
		if _, err := parseBencode([]byte(broken)); err == nil {
			t.Fatalf("%q parsed", broken)
		}
	}
}

func TestChoosePieceLengthFollowsWeaver(t *testing.T) {
	for _, c := range []struct {
		format       string
		total, asked int64
		want         int64
		ok           bool
	}{
		{"V1", 3_000_000, 0, 32 * 1024, true},
		{"V1", 2_684_355, 0, 16 * 1024, true},
		{"V1", 2_684_356, 0, 32 * 1024, true},
		{"HYBRID", 181_234, 0, 16 * 1024, true},
		{"V1", 1 << 20, 49152, 49152, true},
		{"V2", 1 << 20, 49152, 0, false},
		{"V2", 1 << 20, 4096, 16 * 1024, true},
		{"V1", 1 << 20, 4096, 4096, true},
		{"V1", 1 << 20, 5000, 0, false},
		{"HYBRID", 1 << 20, 256 * 1024 * 1024, 0, false},
		{"V1", 1 << 20, 128 * 1024 * 1024, 128 * 1024 * 1024, true},
	} {
		got, ok := choosePieceLength(c.format, c.total, c.asked)
		if got != c.want || ok != c.ok {
			t.Fatalf("%s %d asked %d: %d %v, want %d %v", c.format, c.total, c.asked, got, ok, c.want, c.ok)
		}
	}
}

func TestLayoutOfPadsOnlyMultiFileV2(t *testing.T) {
	files := []placedFile{
		{Path: []string{"sub", "c.txt"}, Length: 1234},
		{Path: []string{"a.bin"}, Length: 100_000},
		{Path: []string{"sub", "b.bin"}, Length: 70_000},
	}
	hy, ok := layoutOf("folder", false, files, "HYBRID", 0)
	if !ok {
		t.Fatal("refused")
	}
	// 16 KiB pieces: a.bin 100000 → pad 14688 to 114688; b.bin 70000 →
	// 184688, pad 11920 to 196608; c.txt 1234 → pad 15150 to 212992.
	want := "{a.bin:100000 .pad/14688:14688[p] sub/b.bin:70000 .pad/11920:11920[p] sub/c.txt:1234 .pad/15150:15150[p]}"
	if got := entriesText(hy.Entries); got != want {
		t.Fatalf("hybrid layout %s", got)
	}
	if hy.Pieces != 13 || hy.TotalBytes != 171_234 || hy.FileCount != 3 {
		t.Fatalf("pieces %d total %d files %d", hy.Pieces, hy.TotalBytes, hy.FileCount)
	}
	v1, _ := layoutOf("folder", false, files, "V1", 0)
	if got := entriesText(v1.Entries); got != "{a.bin:100000 sub/b.bin:70000 sub/c.txt:1234}" || v1.Pieces != 11 {
		t.Fatalf("v1 layout %s, %d pieces", got, v1.Pieces)
	}
	single, _ := layoutOf("one.bin", true, []placedFile{{Length: 3_000_000, Executable: true}}, "HYBRID", 0)
	if len(single.Entries) != 1 || single.Entries[0].Attr != "x" || single.PieceLength != 32*1024 || single.Pieces != 92 {
		t.Fatalf("single %+v", single)
	}
}

// madeTorrent writes a .torrent the way Weaver's writer orders it, for a
// layout, with pieces and roots filled with marker bytes.
func madeTorrent(l expectedLayout, want metainfoWant, mutate func(top, info *[]kv)) []byte {
	var info []kv
	if formatHasV1(l.Format) && l.SingleFile && l.Entries[0].Attr != "" {
		info = append(info, kv{"attr", l.Entries[0].Attr})
	}
	var layers []kv
	if formatHasV2(l.Format) {
		tree := []kv{}
		for i, e := range l.Entries {
			if e.Pad {
				continue
			}
			leaf := []kv{}
			if e.Attr != "" {
				leaf = append(leaf, kv{"attr", e.Attr})
			}
			leaf = append(leaf, kv{"length", e.Length})
			root := bytes.Repeat([]byte{byte('A' + i)}, 32)
			if e.Length > 0 {
				leaf = append(leaf, kv{"pieces root", root})
			}
			if e.Length > l.PieceLength {
				layers = append(layers, kv{string(root), bytes.Repeat([]byte{1}, int(32*((e.Length+l.PieceLength-1)/l.PieceLength)))})
			}
			path := e.Path
			if l.SingleFile {
				path = []string{l.Name}
			}
			tree = insertLeaf(tree, path, leaf)
		}
		info = append(info, kv{"file tree", tree})
	}
	if formatHasV1(l.Format) {
		if l.SingleFile {
			info = append(info, kv{"length", l.TotalBytes})
		} else {
			var files []any
			for _, e := range l.Entries {
				f := []kv{}
				if e.Attr != "" {
					f = append(f, kv{"attr", e.Attr})
				}
				var path []any
				for _, p := range e.Path {
					path = append(path, p)
				}
				f = append(f, kv{"length", e.Length}, kv{"path", path})
				files = append(files, f)
			}
			info = append(info, kv{"files", files})
		}
	}
	if formatHasV2(l.Format) {
		info = append(info, kv{"meta version", 2})
	}
	info = append(info, kv{"name", l.Name}, kv{"piece length", l.PieceLength})
	if formatHasV1(l.Format) {
		info = append(info, kv{"pieces", bytes.Repeat([]byte{7}, int(20*l.Pieces))})
	}
	if want.Private {
		info = append(info, kv{"private", 1})
	}
	if want.Source != "" {
		info = append(info, kv{"source", want.Source})
	}
	var top []kv
	var urls []string
	var tiers []any
	for _, tier := range want.Trackers {
		var list []any
		for _, u := range tier {
			urls = append(urls, u)
			list = append(list, u)
		}
		if len(list) > 0 {
			tiers = append(tiers, list)
		}
	}
	if len(urls) > 0 {
		top = append(top, kv{"announce", urls[0]})
	}
	if len(urls) > 1 {
		top = append(top, kv{"announce-list", tiers})
	}
	if want.Comment != "" {
		top = append(top, kv{"comment", want.Comment})
	}
	top = append(top, kv{"created by", "Weaver 0.18.0"}, kv{"creation date", 1765300000})
	if mutate != nil {
		mutate(&top, &info)
	}
	top = append(top, kv{"info", info})
	if formatHasV2(l.Format) {
		slices.SortFunc(layers, func(a, b kv) int { return strings.Compare(a.k, b.k) })
		top = append(top, kv{"piece layers", layers})
	}
	switch len(want.WebSeeds) {
	case 0:
	case 1:
		top = append(top, kv{"url-list", want.WebSeeds[0]})
	default:
		var list []any
		for _, u := range want.WebSeeds {
			list = append(list, u)
		}
		top = append(top, kv{"url-list", list})
	}
	return bencOrdered(top)
}

// insertLeaf places a leaf at path in a sorted file tree.
func insertLeaf(tree []kv, path []string, leaf []kv) []kv {
	name := path[0]
	i := slices.IndexFunc(tree, func(e kv) bool { return e.k == name })
	if len(path) == 1 {
		node := []kv{{"", leaf}}
		if i < 0 {
			tree = append(tree, kv{name, node})
		}
	} else {
		var inner []kv
		if i >= 0 {
			inner = tree[i].v.([]kv)
		}
		inner = insertLeaf(inner, path[1:], leaf)
		if i >= 0 {
			tree[i].v = inner
		} else {
			tree = append(tree, kv{name, inner})
		}
	}
	slices.SortFunc(tree, func(a, b kv) int { return strings.Compare(a.k, b.k) })
	return tree
}

// withHashes fills want's hashes from the file's info bytes.
func withHashes(t *testing.T, raw []byte, want metainfoWant) metainfoWant {
	t.Helper()
	n, err := parseBencode(raw)
	if err != nil {
		t.Fatal(err)
	}
	info, _ := n.get("info")
	v1, v2 := sha1.Sum(info.raw), sha256.Sum256(info.raw)
	if formatHasV1(want.Layout.Format) {
		want.HashV1 = hex.EncodeToString(v1[:])
	}
	if formatHasV2(want.Layout.Format) {
		want.HashV2 = hex.EncodeToString(v2[:])
	}
	return want
}

func notOK(checks []smokeCheck) []string {
	var out []string
	for _, c := range checks {
		if !c.OK {
			out = append(out, c.Name+": "+c.Detail)
		}
	}
	return out
}

func sampleFolder() []placedFile {
	return []placedFile{
		{Path: []string{"a.bin"}, Length: 100_000},
		{Path: []string{"sub", "b.bin"}, Length: 70_000},
		{Path: []string{"sub", "c.txt"}, Length: 1234},
	}
}

func TestJudgeMetainfoPassesWeaverShapedFiles(t *testing.T) {
	for _, format := range []string{"V1", "V2", "HYBRID"} {
		for _, single := range []bool{true, false} {
			var l expectedLayout
			if single {
				l, _ = layoutOf("one.bin", true, []placedFile{{Length: 3_000_000, Executable: true}}, format, 0)
			} else {
				l, _ = layoutOf("folder", false, sampleFolder(), format, 0)
			}
			want := metainfoWant{
				Layout: l, Private: true, Source: "UNIT3D", Comment: "c",
				Trackers: [][]string{{"http://a.test/announce", "http://b.test/announce"}, {"udp://c.test:6969"}},
				WebSeeds: []string{"http://ws.test/x"},
			}
			raw := madeTorrent(l, want, nil)
			want = withHashes(t, raw, want)
			checks, facts := judgeMetainfo(format, raw, want)
			if bad := notOK(checks); len(bad) != 0 {
				t.Fatalf("%s single=%v: %q", format, single, bad)
			}
			if facts.CreatedBy != "Weaver 0.18.0" {
				t.Fatalf("facts %+v", facts)
			}
		}
	}
	// One tracker, no announce-list; two web seeds as a list; public.
	l, _ := layoutOf("folder", false, sampleFolder(), "HYBRID", 0)
	want := metainfoWant{Layout: l, Trackers: [][]string{{"http://a.test/announce"}}, WebSeeds: []string{"http://w1.test/", "http://w2.test/"}}
	raw := madeTorrent(l, want, nil)
	want = withHashes(t, raw, want)
	if bad := notOK(first(judgeMetainfo("hy", raw, want))); len(bad) != 0 {
		t.Fatalf("%q", bad)
	}
}

func first(c []smokeCheck, _ metainfoFacts) []smokeCheck { return c }

func TestJudgeMetainfoCatchesEachDifference(t *testing.T) {
	l, _ := layoutOf("folder", false, sampleFolder(), "HYBRID", 0)
	base := metainfoWant{Layout: l, Private: true, Source: "S", Trackers: [][]string{{"http://a.test/announce", "http://b.test/announce"}}, WebSeeds: []string{"http://ws.test/"}}
	cases := map[string]struct {
		mutate func(top, info *[]kv)
		want   func(w *metainfoWant)
		name   string
	}{
		"key out of order": {mutate: func(top, _ *[]kv) {
			(*top)[0], (*top)[1] = (*top)[1], (*top)[0]
		}, name: "keys are in byte order"},
		"private missing": {want: func(w *metainfoWant) { w.Private = false }, name: "private"},
		"source differs":  {want: func(w *metainfoWant) { w.Source = "T" }, name: "source"},
		"piece length differs": {want: func(w *metainfoWant) {
			w.Layout.PieceLength *= 2
		}, name: "piece length"},
		"tiers differ": {want: func(w *metainfoWant) {
			w.Trackers = [][]string{{"http://a.test/announce"}, {"http://b.test/announce"}}
		}, name: "announce-list"},
		"web seeds differ": {want: func(w *metainfoWant) { w.WebSeeds = []string{"http://other.test/"} }, name: "url-list"},
		"file order differs": {want: func(w *metainfoWant) {
			e := slices.Clone(w.Layout.Entries)
			e[0], e[2] = e[2], e[0]
			w.Layout.Entries = e
		}, name: "files: order"},
		"pad missing": {want: func(w *metainfoWant) {
			w.Layout.Entries = slices.DeleteFunc(slices.Clone(w.Layout.Entries), func(e layoutEntry) bool { return e.Pad })
		}, name: "files: order"},
		"hash differs": {want: func(w *metainfoWant) { w.HashV1 = strings.Repeat("0", 40) }, name: "v1 info hash"},
	}
	for label, c := range cases {
		want := base
		raw := madeTorrent(l, want, c.mutate)
		want = withHashes(t, raw, want)
		if c.want != nil {
			c.want(&want)
		}
		bad := notOK(first(judgeMetainfo(label, raw, want)))
		if !slices.ContainsFunc(bad, func(s string) bool { return strings.Contains(s, c.name) }) {
			t.Fatalf("%s: no failure naming %q in %q", label, c.name, bad)
		}
	}
	if bad := notOK(first(judgeMetainfo("garbage", []byte("not bencode"), base))); len(bad) != 1 {
		t.Fatalf("garbage: %q", bad)
	}
}

func TestQbitTorrentIDIsTheBestHash(t *testing.T) {
	v1 := strings.Repeat("ab", 20)
	v2 := strings.Repeat("CD", 32)
	if qbitTorrentID(v1, "") != v1 || qbitTorrentID(v1, v2) != strings.Repeat("cd", 20) || qbitTorrentID("", v2) != strings.Repeat("cd", 20) {
		t.Fatal("torrent id")
	}
}
