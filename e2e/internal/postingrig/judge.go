// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/crc32"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf16"
)

// ---- NZB ----

type nzbDoc struct {
	XMLName xml.Name  `xml:"nzb"`
	Meta    []nzbMeta `xml:"head>meta"`
	Files   []nzbFile `xml:"file"`
}

type nzbMeta struct {
	Type  string `xml:"type,attr"`
	Value string `xml:",chardata"`
}

type nzbFile struct {
	Poster   string       `xml:"poster,attr"`
	Date     string       `xml:"date,attr"`
	Subject  string       `xml:"subject,attr"`
	Groups   []string     `xml:"groups>group"`
	Segments []nzbSegment `xml:"segments>segment"`
}

type nzbSegment struct {
	Bytes  int64  `xml:"bytes,attr"`
	Number int    `xml:"number,attr"`
	ID     string `xml:",chardata"`
}

func parseNZB(raw []byte) (*nzbDoc, error) {
	var doc nzbDoc
	decoder := xml.NewDecoder(bytes.NewReader(raw))
	decoder.Strict = true
	if err := decoder.Decode(&doc); err != nil {
		return nil, fmt.Errorf("NZB is not well-formed XML: %w", err)
	}
	for i := range doc.Files {
		for j := range doc.Files[i].Segments {
			doc.Files[i].Segments[j].ID = unbracket(doc.Files[i].Segments[j].ID)
		}
	}
	return &doc, nil
}

// ids is every Message-ID the NZB lists, in document order.
func (d *nzbDoc) ids() []string {
	var out []string
	for _, f := range d.Files {
		for _, s := range f.Segments {
			out = append(out, s.ID)
		}
	}
	return out
}

func (d *nzbDoc) meta(kind string) (string, bool) {
	for _, m := range d.Meta {
		if strings.EqualFold(m.Type, kind) {
			return m.Value, true
		}
	}
	return "", false
}

var subjectName = regexp.MustCompile(`"([^"]*)"`)

// subjectFileName is the quoted file name of a subject, when it has one.
func subjectFileName(subject string) (string, bool) {
	m := subjectName.FindStringSubmatch(subject)
	if m == nil {
		return "", false
	}
	return m[1], true
}

// ---- yEnc ----

type yencPart struct {
	Name  string
	Size  int64
	Part  int
	Total int
	Line  int
	Begin int64
	End   int64
	Data  []byte
	// Text is the yEnc text from =ybegin through the =yend line, CRLF
	// included: what an NZB segment's bytes count, with the terminator.
	Text  []byte
	PCRC  string
	CRC32 string
}

func yencField(line, key string) string {
	for _, field := range strings.Fields(line) {
		if k, v, ok := strings.Cut(field, "="); ok && k == key {
			return v
		}
	}
	return ""
}

// decodeYEnc decodes one article body.
func decodeYEnc(body []byte) (yencPart, error) {
	var p yencPart
	start := bytes.Index(body, []byte("=ybegin "))
	if start < 0 {
		return p, errors.New("no =ybegin line")
	}
	text := body[start:]
	lines := bytes.SplitAfter(text, []byte("\n"))
	if len(lines) == 0 {
		return p, errors.New("empty yEnc text")
	}
	begin := strings.TrimRight(string(lines[0]), "\r\n")
	if i := strings.Index(begin, " name="); i >= 0 {
		p.Name = begin[i+len(" name="):]
		begin = begin[:i]
	}
	p.Size, _ = strconv.ParseInt(yencField(begin, "size"), 10, 64)
	p.Part, _ = strconv.Atoi(yencField(begin, "part"))
	p.Total, _ = strconv.Atoi(yencField(begin, "total"))
	p.Line, _ = strconv.Atoi(yencField(begin, "line"))
	consumed := len(lines[0])
	rest := lines[1:]
	if len(rest) > 0 && bytes.HasPrefix(rest[0], []byte("=ypart ")) {
		part := strings.TrimRight(string(rest[0]), "\r\n")
		p.Begin, _ = strconv.ParseInt(yencField(part, "begin"), 10, 64)
		p.End, _ = strconv.ParseInt(yencField(part, "end"), 10, 64)
		consumed += len(rest[0])
		rest = rest[1:]
	}
	ended := false
	for _, line := range rest {
		consumed += len(line)
		if bytes.HasPrefix(line, []byte("=yend")) {
			end := strings.TrimRight(string(line), "\r\n")
			p.PCRC = yencField(end, "pcrc32")
			p.CRC32 = yencField(end, "crc32")
			ended = true
			break
		}
		trimmed := bytes.TrimRight(line, "\r\n")
		for i := 0; i < len(trimmed); i++ {
			c := trimmed[i]
			if c == '=' && i+1 < len(trimmed) {
				i++
				c = trimmed[i] - 64
			}
			p.Data = append(p.Data, c-42)
		}
	}
	if !ended {
		return p, errors.New("no =yend line")
	}
	p.Text = text[:consumed]
	if p.Begin == 0 && p.Part <= 1 {
		p.Begin = 1
		p.End = int64(len(p.Data))
	}
	if want := p.End - p.Begin + 1; want != int64(len(p.Data)) {
		return p, fmt.Errorf("part %d decodes to %d bytes, =ypart says %d", p.Part, len(p.Data), want)
	}
	if p.PCRC != "" {
		if got := fmt.Sprintf("%08x", crc32.ChecksumIEEE(p.Data)); !strings.EqualFold(strings.TrimLeft(got, "0"), strings.TrimLeft(p.PCRC, "0")) {
			return p, fmt.Errorf("part %d pcrc32 %s, data hashes to %s", p.Part, p.PCRC, got)
		}
	}
	return p, nil
}

// rebuiltFile is one NZB file put back together from its stored articles.
type rebuiltFile struct {
	Name     string
	Size     int64
	Data     []byte
	Missing  []int
	Segments int
}

// rebuild decodes every article of every NZB file. A segment whose article
// is not in arts is listed as missing.
func rebuild(doc *nzbDoc, arts map[string]article) ([]rebuiltFile, error) {
	var out []rebuiltFile
	for fi, f := range doc.Files {
		r := rebuiltFile{Segments: len(f.Segments)}
		for _, s := range f.Segments {
			a, ok := arts[s.ID]
			if !ok {
				r.Missing = append(r.Missing, s.Number)
				continue
			}
			part, err := decodeYEnc(a.Body)
			if err != nil {
				return out, fmt.Errorf("file %d segment %d (%s): %w", fi+1, s.Number, s.ID, err)
			}
			if r.Data == nil {
				r.Name, r.Size = part.Name, part.Size
				r.Data = make([]byte, part.Size)
			}
			if part.Begin < 1 || part.End > int64(len(r.Data)) {
				return out, fmt.Errorf("file %d segment %d places bytes %d-%d in a %d-byte file", fi+1, s.Number, part.Begin, part.End, len(r.Data))
			}
			copy(r.Data[part.Begin-1:], part.Data)
		}
		out = append(out, r)
	}
	return out, nil
}

// ---- exact store ----

// storeClaim is what EXACT STORE holds a case to.
type storeClaim struct {
	// NZB is every Message-ID the job's final NZB lists.
	NZB []string
	// JobServers are the servers the job may post to.
	JobServers []string
	// Want, per server, is the exact set of Message-IDs it must hold from
	// this case. A server left out is not held to a set.
	Want map[string][]string
	// Extra is how many stored Message-IDs the NZB may leave out: the
	// documented extra copies of a repost. Zero for every case without one;
	// below zero when only second copies on one server are judged.
	Extra int
}

// judgeNoDuplicate: no server stores an article twice, and no article is
// stored that the final NZB does not list, past the documented extra copies.
func judgeNoDuplicate(log storeLog, claim storeClaim) error {
	listed := map[string]bool{}
	for _, id := range claim.NZB {
		listed[id] = true
	}
	var problems []string
	for _, server := range sortedKeys(log.Stored) {
		for _, id := range sortedKeys(log.Stored[server]) {
			if n := log.Stored[server][id]; n > 1 {
				problems = append(problems, fmt.Sprintf("nntp-%s stored %s %d times", server, id, n))
			}
		}
	}
	var unlisted []string
	for id := range log.storedIDs() {
		if !listed[id] {
			unlisted = append(unlisted, id)
		}
	}
	sort.Strings(unlisted)
	if claim.Extra >= 0 && len(unlisted) != claim.Extra {
		problems = append(problems, fmt.Sprintf("%d stored articles the NZB does not list (want %d): %s",
			len(unlisted), claim.Extra, strings.Join(firstN(unlisted, 5), ", ")))
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

// judgeNoLoss: every Message-ID the NZB lists is stored on a server the job
// may post to.
func judgeNoLoss(log storeLog, claim storeClaim) error {
	var missing []string
	for _, id := range claim.NZB {
		found := false
		for _, server := range claim.JobServers {
			if log.Stored[server][id] > 0 {
				found = true
				break
			}
		}
		if !found {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("%d NZB articles stored on none of %v: %s", len(missing), claim.JobServers, strings.Join(firstN(missing, 5), ", "))
	}
	return nil
}

// judgeExactStore: each server named in Want holds exactly that set.
func judgeExactStore(log storeLog, claim storeClaim) error {
	var problems []string
	for _, server := range sortedKeys(claim.Want) {
		want := map[string]bool{}
		for _, id := range claim.Want[server] {
			want[id] = true
		}
		var extra, missing []string
		for id := range log.Stored[server] {
			if !want[id] {
				extra = append(extra, id)
			}
		}
		for id := range want {
			if log.Stored[server][id] == 0 {
				missing = append(missing, id)
			}
		}
		sort.Strings(extra)
		sort.Strings(missing)
		if len(extra) > 0 {
			problems = append(problems, fmt.Sprintf("nntp-%s holds %d unexpected: %s", server, len(extra), strings.Join(firstN(extra, 5), ", ")))
		}
		if len(missing) > 0 {
			problems = append(problems, fmt.Sprintf("nntp-%s lacks %d: %s", server, len(missing), strings.Join(firstN(missing, 5), ", ")))
		}
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

// judgeStore runs the three store claims as one EXACT STORE verdict.
func judgeStore(log storeLog, claim storeClaim) error {
	return errors.Join(judgeExactStore(log, claim), judgeNoDuplicate(log, claim), judgeNoLoss(log, claim))
}

// ---- which server ----

// judgeChecksToTaker: every STAT or HEAD for an article reached only the
// server that took its POST.
func judgeChecksToTaker(log storeLog) error {
	var problems []string
	for _, id := range sortedKeys(log.Checks) {
		takers := map[string]bool{}
		for _, server := range log.PostedTo[id] {
			takers[server] = true
		}
		for _, server := range log.Checks[id] {
			if !takers[server] {
				problems = append(problems, fmt.Sprintf("%s checked on nntp-%s, posted to %v", id, server, log.PostedTo[id]))
				break
			}
		}
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(firstN(problems, 5), "; "))
	}
	return nil
}

// judgeSilent: Weaver opened nothing on the server: no post, check or
// login event at all.
func judgeSilent(log storeLog, server string) error {
	if n := len(log.Events[server]); n > 0 {
		return fmt.Errorf("nntp-%s logged %d events; first: %s %s %s", server, n, log.Events[server][0].Cmd, log.Events[server][0].Stage, log.Events[server][0].Reply)
	}
	return nil
}

// whichServer is the evidence table: per Message-ID, where it was posted
// and checked.
func whichServer(log storeLog) map[string]map[string][]string {
	out := map[string]map[string][]string{}
	for id, servers := range log.PostedTo {
		out[id] = map[string][]string{"posted": servers}
	}
	for id, servers := range log.Checks {
		if out[id] == nil {
			out[id] = map[string][]string{}
		}
		out[id]["checked"] = servers
	}
	return out
}

// ---- NZB check ----

// nzbClaim is what NZB CHECK holds a job's NZB to.
type nzbClaim struct {
	Groups       []string
	ArticleBytes int64
	Incomplete   bool
}

// The cut of a posted file, as the product makes it. A file is cut every
// articleBytes. A file that reads as whole PAR2 packets is cut so that each
// recovery packet starts an article: the bytes from one recovery packet to
// the next are a span, as are those before the first, each span is cut every
// articleBytes, and what is left over rides in the article before it when it
// is under an eighth of articleBytes and the two fit maxArticleBytes.
const (
	maxArticleBytes = 1_048_576
	mergedShare     = 8
	par2HeaderBytes = 64
)

var (
	par2Magic        = []byte("PAR2\x00PKT")
	par2RecoveryType = []byte("PAR 2.0\x00RecvSlic")
)

// par2RecoveryStarts is where the recovery packets of data start, and
// whether data reads as whole PAR2 packets end to end.
func par2RecoveryStarts(data []byte) ([]int64, bool) {
	var starts []int64
	offset := 0
	for offset < len(data) {
		left := len(data) - offset
		if left < par2HeaderBytes || !bytes.Equal(data[offset:offset+8], par2Magic) {
			return nil, false
		}
		length := binary.LittleEndian.Uint64(data[offset+8 : offset+16])
		if length < par2HeaderBytes || length%4 != 0 || length > uint64(left) {
			return nil, false
		}
		if bytes.Equal(data[offset+48:offset+64], par2RecoveryType) {
			starts = append(starts, int64(offset))
		}
		offset += int(length)
	}
	return starts, len(data) > 0
}

// spanParts is how many articles a span of length bytes is cut into.
func spanParts(length, articleBytes int64) int64 {
	whole, rest := length/articleBytes, length%articleBytes
	merged := whole > 0 && rest*mergedShare < articleBytes && articleBytes+rest <= maxArticleBytes
	if rest > 0 && !merged {
		whole++
	}
	return whole
}

// cutStarts is where each article of a size-byte file starts: cut every
// articleBytes, or at its recovery packets when aligned.
func cutStarts(size, articleBytes int64, recovery []int64, aligned bool) []int64 {
	var starts []int64
	if !aligned {
		for at := int64(0); at < size; at += articleBytes {
			starts = append(starts, at)
		}
		if size == 0 {
			starts = []int64{0}
		}
		return starts
	}
	from := int64(0)
	for _, to := range append(append([]int64(nil), recovery...), size) {
		for part := int64(0); part < spanParts(to-from, articleBytes); part++ {
			starts = append(starts, from+part*articleBytes)
		}
		from = to
	}
	return starts
}

// judgeCut holds one NZB file's segments to the product's cut. parts are
// its articles that were found and decoded; with any missing only the count
// of the fixed cut can be held to.
func judgeCut(f nzbFile, parts []yencPart, size, articleBytes int64) string {
	var recovery []int64
	aligned := false
	whole := len(parts) == len(f.Segments) && size > 0
	if whole {
		data := make([]byte, size)
		for _, part := range parts {
			if part.Begin < 1 || part.End > size {
				return fmt.Sprintf("part %d spans %d..%d of %d bytes", part.Part, part.Begin, part.End, size)
			}
			copy(data[part.Begin-1:], part.Data)
		}
		recovery, aligned = par2RecoveryStarts(data)
	}
	want := cutStarts(size, articleBytes, recovery, aligned)
	if len(f.Segments) != len(want) {
		return fmt.Sprintf("%d segments for %d bytes at %d per article, want %d", len(f.Segments), size, articleBytes, len(want))
	}
	if !whole {
		return ""
	}
	got := make([]int64, 0, len(parts))
	for _, part := range parts {
		got = append(got, part.Begin-1)
	}
	sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
	for i := range want {
		if got[i] != want[i] {
			return fmt.Sprintf("segment %d starts at byte %d, want %d", i+1, got[i], want[i])
		}
	}
	return ""
}

// judgeNZB: well-formed, segments numbered 1..n with distinct Message-IDs,
// each file's segments cut as the product cuts the file, each segment's
// bytes the article's yEnc text plus its terminator (the product rule), the
// incomplete mark as the job says, and bare names.
func judgeNZB(raw []byte, arts map[string]article, claim nzbClaim) error {
	doc, err := parseNZB(raw)
	if err != nil {
		return err
	}
	var problems []string
	if len(doc.Files) == 0 {
		problems = append(problems, "no files")
	}
	_, marked := doc.meta("x-weaver-incomplete")
	if !marked {
		marked = bytes.Contains(raw, []byte("x-weaver-incomplete"))
	}
	if marked != claim.Incomplete {
		problems = append(problems, fmt.Sprintf("x-weaver-incomplete present=%t, job nzbIncomplete=%t", marked, claim.Incomplete))
	}
	seen := map[string]bool{}
	allowedGroups := map[string]bool{}
	for _, g := range claim.Groups {
		allowedGroups[g] = true
	}
	for fi, f := range doc.Files {
		label := fmt.Sprintf("file %d", fi+1)
		if name, ok := subjectFileName(f.Subject); ok {
			label = fmt.Sprintf("file %d %q", fi+1, name)
			if strings.ContainsAny(name, `/\`) {
				problems = append(problems, label+": subject name is not bare")
			}
		}
		if len(f.Groups) == 0 {
			problems = append(problems, label+": no groups")
		}
		for _, g := range f.Groups {
			if len(allowedGroups) > 0 && !allowedGroups[strings.TrimSpace(g)] {
				problems = append(problems, fmt.Sprintf("%s: group %q not the job's", label, g))
			}
		}
		numbers := map[int]bool{}
		var size int64 = -1
		var yname string
		var parts []yencPart
		for _, s := range f.Segments {
			if s.ID == "" {
				problems = append(problems, label+": empty segment id")
			}
			if seen[s.ID] {
				problems = append(problems, fmt.Sprintf("%s: %s listed twice", label, s.ID))
			}
			seen[s.ID] = true
			if numbers[s.Number] {
				problems = append(problems, fmt.Sprintf("%s: segment number %d twice", label, s.Number))
			}
			numbers[s.Number] = true
			a, ok := arts[s.ID]
			if !ok {
				continue
			}
			part, err := decodeYEnc(a.Body)
			if err != nil {
				problems = append(problems, fmt.Sprintf("%s segment %d: %v", label, s.Number, err))
				continue
			}
			size, yname = part.Size, part.Name
			parts = append(parts, part)
			if want := int64(len(part.Text)) + 3; s.Bytes != want {
				problems = append(problems, fmt.Sprintf("%s segment %d: bytes=%d, yEnc text plus terminator is %d", label, s.Number, s.Bytes, want))
			}
			if part.Part != s.Number {
				problems = append(problems, fmt.Sprintf("%s segment %d holds yEnc part %d", label, s.Number, part.Part))
			}
		}
		if strings.ContainsAny(yname, `/\`) {
			problems = append(problems, fmt.Sprintf("%s: yEnc name %q is not bare", label, yname))
		}
		if !claim.Incomplete {
			for n := 1; n <= len(f.Segments); n++ {
				if !numbers[n] {
					problems = append(problems, fmt.Sprintf("%s: segment %d missing from 1..%d", label, n, len(f.Segments)))
					break
				}
			}
			if size >= 0 && claim.ArticleBytes > 0 {
				if problem := judgeCut(f, parts, size, claim.ArticleBytes); problem != "" {
					problems = append(problems, label+": "+problem)
				}
			}
		}
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(firstN(problems, 8), "; "))
	}
	return nil
}

// ---- privacy ----

// needle is one value no posted byte may carry.
type needle struct {
	Label string
	Value string
}

// leak is one place a needle was found.
type leak struct {
	Needle   string `json:"needle"`
	Encoding string `json:"encoding"`
	Where    string `json:"where"`
	Offset   int    `json:"offset"`
}

func utf16le(s string) []byte {
	units := utf16.Encode([]rune(s))
	out := make([]byte, 0, len(units)*2)
	for _, u := range units {
		out = append(out, byte(u), byte(u>>8))
	}
	return out
}

// privacyScan looks for every needle, as UTF-8 and as UTF-16LE, in every
// blob. Blobs are named by where they came from.
func privacyScan(blobs map[string][]byte, needles []needle) []leak {
	var out []leak
	for _, where := range sortedKeys(blobs) {
		blob := blobs[where]
		for _, n := range needles {
			if n.Value == "" {
				continue
			}
			for _, enc := range []struct {
				name  string
				bytes []byte
			}{{"utf-8", []byte(n.Value)}, {"utf-16le", utf16le(n.Value)}} {
				if i := bytes.Index(blob, enc.bytes); i >= 0 {
					out = append(out, leak{Needle: n.Label, Encoding: enc.name, Where: where, Offset: i})
				}
			}
		}
	}
	return out
}

// pathNeedles are the components of the folder above a job's picked inputs
// that are long and distinctive enough to scan for: a short or common one
// (`data`, `tmp`) would match bytes by chance.
func pathNeedles(baseDir string) []needle {
	var out []needle
	for _, part := range strings.Split(baseDir, "/") {
		if len(part) < 6 {
			continue
		}
		out = append(out, needle{Label: "path component " + part, Value: part})
	}
	return out
}

// ---- oracle ----

// oracleKey names one article by its file's yEnc name and its part number.
func oracleKey(p yencPart) string { return fmt.Sprintf("%s#%d", p.Name, p.Part) }

// yencBodies indexes each article's yEnc text by file name and part.
func yencBodies(arts map[string]article) (map[string][]byte, error) {
	out := map[string][]byte{}
	for id, a := range arts {
		p, err := decodeYEnc(a.Body)
		if err != nil {
			return out, fmt.Errorf("%s: %w", id, err)
		}
		out[oracleKey(p)] = p.Text
	}
	return out, nil
}

// judgeOracle: every article of one poster has a byte-identical yEnc text
// in the other's.
func judgeOracle(weaver, oracle map[string][]byte) error {
	var problems []string
	for _, key := range sortedKeys(oracle) {
		got, ok := weaver[key]
		if !ok {
			problems = append(problems, key+": Weaver posted no such part")
			continue
		}
		if !bytes.Equal(got, oracle[key]) {
			problems = append(problems, fmt.Sprintf("%s: %s", key, firstDifference(got, oracle[key])))
		}
	}
	for _, key := range sortedKeys(weaver) {
		if _, ok := oracle[key]; !ok {
			problems = append(problems, key+": Nyuu posted no such part")
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("%d differences: %s", len(problems), strings.Join(firstN(problems, 5), "; "))
	}
	return nil
}

func firstDifference(a, b []byte) string {
	al := bytes.SplitAfter(a, []byte("\n"))
	bl := bytes.SplitAfter(b, []byte("\n"))
	for i := 0; i < len(al) && i < len(bl); i++ {
		if !bytes.Equal(al[i], bl[i]) {
			return fmt.Sprintf("line %d: Weaver %q, Nyuu %q", i+1, clip(al[i], 80), clip(bl[i], 80))
		}
	}
	return fmt.Sprintf("Weaver %d lines, Nyuu %d lines", len(al), len(bl))
}

func clip(b []byte, n int) string {
	if len(b) > n {
		return string(b[:n]) + "..."
	}
	return string(b)
}

// ---- round trip ----

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// judgeRoundTrip: every input's hash is among the hashes of the files a
// downloader delivered. Names are not compared: obfuscation and cleaning
// rename on purpose, and a downloader may restore or keep either name.
func judgeRoundTrip(inputs map[string]string, delivered map[string]string) error {
	have := map[string]int{}
	for _, sum := range delivered {
		have[sum]++
	}
	var missing []string
	for _, name := range sortedKeys(inputs) {
		sum := inputs[name]
		if have[sum] == 0 {
			missing = append(missing, name)
			continue
		}
		have[sum]--
	}
	if len(missing) > 0 {
		return fmt.Errorf("%d of %d inputs not delivered byte for byte: %s (delivered %d files)",
			len(missing), len(inputs), strings.Join(firstN(missing, 5), ", "), len(delivered))
	}
	return nil
}

// parseSHA256Listing reads `sha256sum` output: "<hex>  <path>" per line.
func parseSHA256Listing(out string) map[string]string {
	sums := map[string]string{}
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if len(line) < 66 {
			continue
		}
		sum, path := line[:64], strings.TrimLeft(line[64:], " *")
		if _, err := hex.DecodeString(sum); err != nil {
			continue
		}
		sums[path] = sum
	}
	return sums
}

// ---- bounds ----

// postBound is the most POST commands and bytes a job may cost a server:
// twice its articles and spareSends, each article taken at its article size
// plus yEnc overhead and headers. When a fault meets every send until a part has
// spent its budget (exhausts), the parts are retried side by side, so each
// may spend its own retryBudget.
type postBound struct {
	Posts int64
	Bytes int64
}

// spareSends is the room past two sends an article, for an article that is
// refused or sent again a few times.
const spareSends = 20

func boundFor(articles, articleBytes int64, exhausts bool) postBound {
	per := articleBytes + articleBytes/20 + 4096
	posts := 2*articles + spareSends
	if exhausts {
		posts = articles * retryBudget
	}
	return postBound{Posts: posts, Bytes: posts * per}
}

func judgeBound(m postingMetrics, b postBound) error {
	var problems []string
	if m.PostCommands > b.Posts {
		problems = append(problems, fmt.Sprintf("%d POST commands, bound %d", m.PostCommands, b.Posts))
	}
	if m.BytesReceived > b.Bytes {
		problems = append(problems, fmt.Sprintf("%d bytes received, bound %d", m.BytesReceived, b.Bytes))
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

func firstN(items []string, n int) []string {
	if len(items) > n {
		return append(append([]string(nil), items[:n]...), fmt.Sprintf("... %d more", len(items)-n))
	}
	return items
}
