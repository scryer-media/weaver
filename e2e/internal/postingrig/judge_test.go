// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"bytes"
	"encoding/binary"
	"encoding/xml"
	"fmt"
	"hash/crc32"
	"strings"
	"testing"
)

// yencArticles encodes data as one file's yEnc articles, the way a poster
// lays them out, and answers them keyed by Message-ID with the NZB segments.
func yencArticles(t *testing.T, name string, data []byte, articleBytes, line int, idPrefix string) (map[string]article, []nzbSegment) {
	t.Helper()
	starts := []int{0}
	for at := articleBytes; at < len(data); at += articleBytes {
		starts = append(starts, at)
	}
	return yencArticlesAt(t, name, data, starts, line, idPrefix)
}

// yencArticlesAt cuts data into one article from each of starts to the next.
func yencArticlesAt(t *testing.T, name string, data []byte, starts []int, line int, idPrefix string) (map[string]article, []nzbSegment) {
	t.Helper()
	arts := map[string]article{}
	var segs []nzbSegment
	total := len(starts)
	for part := 1; part <= total; part++ {
		begin, end := starts[part-1], len(data)
		if part < total {
			end = starts[part]
		}
		chunk := data[begin:end]
		var text bytes.Buffer
		fmt.Fprintf(&text, "=ybegin part=%d total=%d line=%d size=%d name=%s\r\n", part, total, line, len(data), name)
		fmt.Fprintf(&text, "=ypart begin=%d end=%d\r\n", begin+1, end)
		col := 0
		for _, b := range chunk {
			c := b + 42
			if c == 0 || c == '\n' || c == '\r' || c == '=' {
				text.WriteByte('=')
				c += 64
				col++
			}
			text.WriteByte(c)
			col++
			if col >= line {
				text.WriteString("\r\n")
				col = 0
			}
		}
		if col > 0 {
			text.WriteString("\r\n")
		}
		fmt.Fprintf(&text, "=yend size=%d part=%d pcrc32=%08x\r\n", len(chunk), part, crc32.ChecksumIEEE(chunk))
		id := fmt.Sprintf("%s-%d@test", idPrefix, part)
		header := []byte("From: poster <poster@example.invalid>\r\nNewsgroups: alt.binaries.test\r\nSubject: s\r\nMessage-ID: <" + id + ">\r\n")
		arts[id] = article{MessageID: id, Header: header, Body: text.Bytes()}
		segs = append(segs, nzbSegment{Bytes: int64(text.Len()) + 3, Number: part, ID: id})
	}
	return arts, segs
}

func nzbXML(files ...nzbFile) []byte {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">` + "\n")
	for _, f := range files {
		var subject strings.Builder
		_ = xml.EscapeText(&subject, []byte(f.Subject))
		fmt.Fprintf(&b, `<file poster="p" date="1" subject="%s"><groups>`, strings.ReplaceAll(subject.String(), `"`, "&#34;"))
		for _, g := range f.Groups {
			fmt.Fprintf(&b, "<group>%s</group>", g)
		}
		b.WriteString("</groups><segments>")
		for _, s := range f.Segments {
			fmt.Fprintf(&b, `<segment bytes="%d" number="%d">%s</segment>`, s.Bytes, s.Number, s.ID)
		}
		b.WriteString("</segments></file>\n")
	}
	b.WriteString("</nzb>\n")
	return []byte(b.String())
}

func patterned(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(i*7 + i/251)
	}
	return out
}

func TestDecodeYEncRebuildsTheFile(t *testing.T) {
	data := patterned(10_000)
	arts, segs := yencArticles(t, "file.bin", data, 4096, 128, "x")
	doc := &nzbDoc{Files: []nzbFile{{Subject: `"file.bin" yEnc (1/3)`, Groups: []string{"alt.binaries.test"}, Segments: segs}}}
	files, err := rebuild(doc, arts)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || !bytes.Equal(files[0].Data, data) || files[0].Name != "file.bin" || len(files[0].Missing) != 0 {
		t.Fatalf("rebuilt %+v", files)
	}
	delete(arts, segs[1].ID)
	files, err = rebuild(doc, arts)
	if err != nil || len(files[0].Missing) != 1 || files[0].Missing[0] != 2 {
		t.Fatalf("a missing article is listed: %v %+v", err, files)
	}
}

func TestDecodeYEncRefusesABadPartCRC(t *testing.T) {
	arts, segs := yencArticles(t, "f.bin", patterned(500), 4096, 128, "c")
	a := arts[segs[0].ID]
	a.Body = bytes.Replace(a.Body, []byte("pcrc32="), []byte("pcrc32=1"), 1)
	if _, err := decodeYEnc(a.Body); err == nil {
		t.Fatal("a wrong pcrc32 was accepted")
	}
	if _, err := decodeYEnc([]byte("=ybegin part=1 size=1 name=a\r\nk\r\n")); err == nil {
		t.Fatal("a body with no =yend was accepted")
	}
}

// par2Packet is one PAR2 packet of length bytes: a recovery slice or a small
// packet of another type.
func par2Packet(length int, recovery bool) []byte {
	packet := patterned(length)
	copy(packet, par2Magic)
	binary.LittleEndian.PutUint64(packet[8:], uint64(length))
	kind := []byte("PAR 2.0\x00Main\x00\x00\x00\x00")
	if recovery {
		kind = par2RecoveryType
	}
	copy(packet[48:64], kind)
	return packet
}

func TestJudgeNZBHoldsAPAR2FileToItsPacketCut(t *testing.T) {
	const articleBytes = 4096
	// A small packet, then two recovery packets a little over an article
	// each: the 68 bytes over ride in the packet's one article.
	data := bytes.Join([][]byte{par2Packet(100, false), par2Packet(articleBytes+68, true), par2Packet(articleBytes+68, true)}, nil)
	claim := nzbClaim{Groups: []string{"alt.binaries.test"}, ArticleBytes: articleBytes}
	file := func(segs []nzbSegment) nzbFile {
		return nzbFile{Subject: `"set.vol0+2.par2" yEnc (1/3)`, Groups: claim.Groups, Segments: segs}
	}

	arts, segs := yencArticlesAt(t, "set.vol0+2.par2", data, []int{0, 100, 100 + articleBytes + 68}, 128, "a")
	if err := judgeNZB(nzbXML(file(segs)), arts, claim); err != nil {
		t.Fatalf("a PAR2 file cut at its recovery packets failed: %v", err)
	}

	arts, segs = yencArticles(t, "set.vol0+2.par2", data, articleBytes, 128, "f")
	if err := judgeNZB(nzbXML(file(segs)), arts, claim); err == nil || !strings.Contains(err.Error(), "starts at byte") {
		t.Fatalf("a PAR2 file cut every article size passed: %v", err)
	}

	// A long recovery packet is cut every article size from its start, and
	// a rest of an eighth of an article or more is an article of its own.
	long := bytes.Join([][]byte{par2Packet(100, false), par2Packet(2*articleBytes+1024, true)}, nil)
	arts, segs = yencArticlesAt(t, "set.vol0+1.par2", long, []int{0, 100, 100 + articleBytes, 100 + 2*articleBytes}, 128, "l")
	if err := judgeNZB(nzbXML(file(segs)), arts, claim); err != nil {
		t.Fatalf("a long recovery packet cut from its start failed: %v", err)
	}
}

func TestJudgeNZB(t *testing.T) {
	data := patterned(9_000)
	arts, segs := yencArticles(t, "movie.bin", data, 4096, 128, "n")
	good := nzbFile{Subject: `"movie.bin" yEnc (1/3)`, Groups: []string{"alt.binaries.test"}, Segments: segs}
	claim := nzbClaim{Groups: []string{"alt.binaries.test"}, ArticleBytes: 4096}
	if err := judgeNZB(nzbXML(good), arts, claim); err != nil {
		t.Fatalf("a correct NZB failed: %v", err)
	}

	wrongBytes := good
	wrongBytes.Segments = append([]nzbSegment(nil), segs...)
	wrongBytes.Segments[0].Bytes--
	if err := judgeNZB(nzbXML(wrongBytes), arts, claim); err == nil || !strings.Contains(err.Error(), "bytes=") {
		t.Fatalf("segment bytes off by one passed: %v", err)
	}

	if err := judgeNZB(nzbXML(good), arts, nzbClaim{Groups: claim.Groups, ArticleBytes: 2048}); err == nil {
		t.Fatal("a segment count that does not match the article size passed")
	}

	nested := good
	nested.Subject = `"dir/movie.bin" yEnc (1/3)`
	if err := judgeNZB(nzbXML(nested), arts, claim); err == nil || !strings.Contains(err.Error(), "not bare") {
		t.Fatalf("a nested subject name passed: %v", err)
	}

	if err := judgeNZB(nzbXML(good), arts, nzbClaim{Groups: claim.Groups, ArticleBytes: 4096, Incomplete: true}); err == nil {
		t.Fatal("an NZB without the incomplete mark passed for an incomplete job")
	}

	twice := good
	twice.Segments = append(append([]nzbSegment(nil), segs...), segs[0])
	if err := judgeNZB(nzbXML(twice), arts, claim); err == nil || !strings.Contains(err.Error(), "twice") {
		t.Fatalf("a Message-ID listed twice passed: %v", err)
	}

	otherGroup := good
	otherGroup.Groups = []string{"alt.binaries.other"}
	if err := judgeNZB(nzbXML(otherGroup), arts, claim); err == nil {
		t.Fatal("a group the job did not name passed")
	}

	if err := judgeNZB([]byte("<nzb><file>"), arts, claim); err == nil {
		t.Fatal("broken XML passed")
	}
}

func storeEvents(server string, events ...postingEvent) []postingEvent {
	for i := range events {
		events[i].Server = server
		events[i].Seq = uint64(i + 1)
	}
	return events
}

func postEvt(id string) postingEvent {
	return postingEvent{Cmd: "POST", ID: id, Stage: "reply", Reply: "240 ok", Stored: true}
}

func statEvt(id string) postingEvent {
	return postingEvent{Cmd: "STAT", ID: id, Stage: "check", Reply: "223 0 <" + id + ">"}
}

func TestStoreJudges(t *testing.T) {
	log := newStoreLog(map[string][]postingEvent{
		"a": storeEvents("a", postEvt("1"), postEvt("2"), statEvt("1")),
		"b": storeEvents("b"),
	})
	claim := storeClaim{NZB: []string{"1", "2"}, JobServers: []string{"a"}, Want: map[string][]string{"a": {"1", "2"}, "b": nil}}
	if err := judgeStore(log, claim); err != nil {
		t.Fatalf("an exact store failed: %v", err)
	}

	dup := newStoreLog(map[string][]postingEvent{"a": storeEvents("a", postEvt("1"), postEvt("1"), postEvt("2"))})
	if err := judgeNoDuplicate(dup, claim); err == nil || !strings.Contains(err.Error(), "2 times") {
		t.Fatalf("a second copy passed: %v", err)
	}

	extra := newStoreLog(map[string][]postingEvent{"a": storeEvents("a", postEvt("1"), postEvt("2"), postEvt("2b"))})
	if err := judgeNoDuplicate(extra, claim); err == nil {
		t.Fatal("an unlisted stored article passed")
	}
	withRepost := claim
	withRepost.Extra = 1
	if err := judgeNoDuplicate(extra, withRepost); err != nil {
		t.Fatalf("one documented extra copy failed: %v", err)
	}
	notPosted := claim
	notPosted.Extra = -1
	if err := judgeNoDuplicate(extra, notPosted); err != nil {
		t.Fatalf("unlisted articles of a job that did not post are not judged: %v", err)
	}

	lost := newStoreLog(map[string][]postingEvent{"a": storeEvents("a", postEvt("1"))})
	if err := judgeNoLoss(lost, claim); err == nil || !strings.Contains(err.Error(), "2") {
		t.Fatalf("a lost article passed: %v", err)
	}
	if err := judgeExactStore(lost, claim); err == nil || !strings.Contains(err.Error(), "lacks") {
		t.Fatalf("a missing article passed the exact store: %v", err)
	}
	onB := newStoreLog(map[string][]postingEvent{"a": storeEvents("a", postEvt("1"), postEvt("2")), "b": storeEvents("b", postEvt("1"))})
	if err := judgeExactStore(onB, claim); err == nil || !strings.Contains(err.Error(), "nntp-b holds") {
		t.Fatalf("an article on a server meant to hold none passed: %v", err)
	}
	if err := judgeNoLoss(onB, storeClaim{NZB: []string{"1"}, JobServers: []string{"b"}}); err != nil {
		t.Fatalf("an article on a job server failed no-loss: %v", err)
	}
}

func TestWhichServerJudges(t *testing.T) {
	log := newStoreLog(map[string][]postingEvent{
		"a": storeEvents("a", postEvt("1"), statEvt("1")),
		"b": storeEvents("b", postEvt("2"), statEvt("2")),
	})
	if err := judgeChecksToTaker(log); err != nil {
		t.Fatalf("checks to the taker failed: %v", err)
	}
	wrong := newStoreLog(map[string][]postingEvent{
		"a": storeEvents("a", postEvt("1")),
		"b": storeEvents("b", statEvt("1")),
	})
	if err := judgeChecksToTaker(wrong); err == nil {
		t.Fatal("a check to the other server passed")
	}
	// A BODY is a read, not a poster's check.
	read := newStoreLog(map[string][]postingEvent{
		"a": storeEvents("a", postEvt("1")),
		"b": storeEvents("b", postingEvent{Cmd: "BODY", ID: "1", Stage: "check"}),
	})
	if err := judgeChecksToTaker(read); err != nil {
		t.Fatalf("a BODY counted as a check: %v", err)
	}
	if err := judgeSilent(log, "a"); err == nil {
		t.Fatal("a server with events passed as silent")
	}
	if err := judgeSilent(newStoreLog(map[string][]postingEvent{"a": nil}), "a"); err != nil {
		t.Fatalf("a silent server failed: %v", err)
	}
	table := whichServer(log)
	if got := table["2"]["posted"]; len(got) != 1 || got[0] != "b" {
		t.Fatalf("which-server table %v", table)
	}
}

func TestPrivacyScanFindsUTF8AndUTF16(t *testing.T) {
	needles := []needle{{Label: "host", Value: "secret-host"}, {Label: "empty", Value: ""}}
	blobs := map[string][]byte{
		"clean":  []byte("nothing here"),
		"utf8":   []byte("xx secret-host yy"),
		"utf16":  append([]byte{0, 1}, utf16le("secret-host")...),
		"nearby": []byte("secret_host"),
	}
	leaks := privacyScan(blobs, needles)
	if len(leaks) != 2 {
		t.Fatalf("leaks %+v", leaks)
	}
	got := map[string]string{}
	for _, l := range leaks {
		got[l.Where] = l.Encoding
	}
	if got["utf8"] != "utf-8" || got["utf16"] != "utf-16le" {
		t.Fatalf("leaks %+v", leaks)
	}
	if n := pathNeedles("/data/complete/pgate-in/pgbase-0123456789ab"); len(n) != 3 {
		t.Fatalf("path needles %+v", n)
	}
	if !bytes.Equal(utf16le("é"), []byte{0xe9, 0x00}) {
		t.Fatal("utf16le")
	}
}

func TestJudgeOracle(t *testing.T) {
	data := patterned(6_000)
	a, _ := yencArticles(t, "o.bin", data, 4096, 128, "w")
	b, _ := yencArticles(t, "o.bin", data, 4096, 128, "y")
	wa, err := yencBodies(a)
	if err != nil {
		t.Fatal(err)
	}
	wb, err := yencBodies(b)
	if err != nil {
		t.Fatal(err)
	}
	if err := judgeOracle(wa, wb); err != nil {
		t.Fatalf("identical posts differ: %v", err)
	}
	c, _ := yencArticles(t, "o.bin", data, 4096, 64, "z")
	wc, _ := yencBodies(c)
	if err := judgeOracle(wa, wc); err == nil || !strings.Contains(err.Error(), "line") {
		t.Fatalf("a different line length passed: %v", err)
	}
	delete(wb, "o.bin#2")
	if err := judgeOracle(wa, wb); err == nil || !strings.Contains(err.Error(), "Nyuu posted no such part") {
		t.Fatalf("a missing oracle part passed: %v", err)
	}
}

func TestJudgeRoundTripIsAHashMultiset(t *testing.T) {
	x, y := sha256Hex([]byte("x")), sha256Hex([]byte("y"))
	inputs := map[string]string{"a": x, "b": x, "c": y}
	if err := judgeRoundTrip(inputs, map[string]string{"1": x, "2": x, "renamed": y}); err != nil {
		t.Fatalf("a full delivery failed: %v", err)
	}
	if err := judgeRoundTrip(inputs, map[string]string{"1": x, "renamed": y}); err == nil {
		t.Fatal("one copy passed for two equal inputs")
	}
	listing := parseSHA256Listing(x + "  /d/one.bin\n" + y + " */d/two words.bin\nnot a line\n")
	if listing["/d/one.bin"] != x || listing["/d/two words.bin"] != y || len(listing) != 2 {
		t.Fatalf("listing %v", listing)
	}
}

func TestPostBound(t *testing.T) {
	b := boundFor(10, 131072, false)
	if b.Posts != 40 {
		t.Fatalf("posts bound %d", b.Posts)
	}
	if err := judgeBound(postingMetrics{PostCommands: 40, BytesReceived: b.Bytes}, b); err != nil {
		t.Fatalf("at the bound failed: %v", err)
	}
	if err := judgeBound(postingMetrics{PostCommands: 41}, b); err == nil {
		t.Fatal("one POST past the bound passed")
	}
	if err := judgeBound(postingMetrics{BytesReceived: b.Bytes + 1}, b); err == nil {
		t.Fatal("one byte past the bound passed")
	}
	if b := boundFor(7, 131072, true); b.Posts != 7*retryBudget {
		t.Fatalf("posts bound %d when every part spends its budget", b.Posts)
	}
}

func TestSubjectFileName(t *testing.T) {
	if name, ok := subjectFileName(`[1/2] - "a b.bin" yEnc (1/3) 100`); !ok || name != "a b.bin" {
		t.Fatalf("%q %v", name, ok)
	}
	if _, ok := subjectFileName("no quotes"); ok {
		t.Fatal("a subject without a quoted name")
	}
}
