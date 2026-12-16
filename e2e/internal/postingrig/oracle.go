// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"context"
	"fmt"
	"path"
	"strings"
)

// oracleArticleBytes and oracleLineLength are the article size and line
// length both posters use, so each article covers the same bytes.
const (
	oracleArticleBytes = 262144
	oracleLineLength   = 128
)

// oracleRun posts one input set with Weaver to server A and with Nyuu to
// server B, then compares each article's yEnc text, keyed by file name and
// part number.
func oracleRun(ctx context.Context, r *caseRun) error {
	set := inputSet{Picked: "pg-oracle", Files: []inputFile{
		payload("first.bin", 700_000),
		payload("second.bin", 262_144),
		payload("third.bin", 1_000),
	}}
	input, err := r.placeInputs(ctx, set)
	if err != nil {
		return err
	}
	overrides := baseSettings()
	overrides["articleBytes"] = oracleArticleBytes
	overrides["lineLength"] = oracleLineLength
	overrides["obfuscation"] = "NONE"
	overrides["recovery"] = "NONE"
	overrides["packaging"] = "DIRECT"
	input["overrides"] = overrides
	input["servers"] = []int{1}
	if r.jobID, err = r.weaver.createJob(ctx, input); err != nil {
		return fmt.Errorf("create: %w", err)
	}
	if err := r.waitJob(ctx, "POSTED"); err != nil {
		r.check(aStatus, err)
		return nil
	}
	r.check(aStatus, nil)
	p, err := r.collect(ctx)
	if err != nil {
		return err
	}
	if p.doc == nil {
		r.check(aOracle, fmt.Errorf("Weaver's NZB: %v", p.nzbError))
		return nil
	}
	weaverArts := map[string]article{}
	for _, id := range p.doc.ids() {
		if a, ok := p.perSrv["a"][id]; ok {
			weaverArts[id] = a
		}
	}

	// Nyuu posts the same files to server B, which shares server A's
	// network namespace with the Nyuu container.
	dir := "/tmp/pgate-in/" + path.Base(r.base) + "/" + set.Picked
	argv := []string{
		"/opt/nyuu/node_modules/.bin/nyuu",
		"-h", "127.0.0.1", "-P", "1190", "--ssl=false",
		"-u", r.cfg.NNTPUser, "-p", r.cfg.NNTPPass,
		"-n", "1",
		"-g", "alt.binaries.test",
		"-f", "poster <poster@example.invalid>",
		"-a", fmt.Sprint(oracleArticleBytes),
		"--article-line-size", fmt.Sprint(oracleLineLength),
		"-o", "/tmp/pgate-oracle.nzb", "-O",
		"--check-connections", "0",
	}
	for _, f := range set.Files {
		argv = append(argv, dir+"/"+f.Rel)
	}
	out, err := r.cfg.Hooks.Exec(ctx, "nyuu", nil, argv...)
	r.evidenceFile("nyuu.log", []byte(out))
	if err != nil {
		r.check(aOracle, fmt.Errorf("nyuu: %w", err))
		return nil
	}
	rawNZB, err := r.cfg.Hooks.Exec(ctx, "nyuu", nil, "cat", "/tmp/pgate-oracle.nzb")
	if err != nil {
		return fmt.Errorf("read Nyuu's NZB: %w", err)
	}
	r.evidenceFile("nyuu.nzb", []byte(rawNZB))
	nyuuDoc, err := parseNZB([]byte(rawNZB))
	if err != nil {
		r.check(aOracle, fmt.Errorf("Nyuu's NZB: %w", err))
		return nil
	}
	nyuuArts, err := r.b.fetchArticles(ctx, nyuuDoc.ids())
	if err != nil {
		return err
	}
	if len(nyuuArts) != len(nyuuDoc.ids()) {
		r.check(aOracle, fmt.Errorf("server B holds %d of Nyuu's %d articles", len(nyuuArts), len(nyuuDoc.ids())))
		return nil
	}
	weaverBodies, err := yencBodies(weaverArts)
	if err != nil {
		r.check(aOracle, fmt.Errorf("Weaver's articles: %w", err))
		return nil
	}
	nyuuBodies, err := yencBodies(nyuuArts)
	if err != nil {
		r.check(aOracle, fmt.Errorf("Nyuu's articles: %w", err))
		return nil
	}
	r.check(aOracle, judgeOracle(weaverBodies, nyuuBodies))

	headers := map[string]map[string][]string{"weaver": {}, "nyuu": {}}
	for id, a := range weaverArts {
		headers["weaver"][id] = headerNames(a.Header)
	}
	for id, a := range nyuuArts {
		headers["nyuu"][id] = headerNames(a.Header)
	}
	r.evidenceJSON("headers.json", headers)
	var empty []string
	for side, byID := range headers {
		for id, names := range byID {
			if len(names) == 0 {
				empty = append(empty, side+" "+id)
			}
		}
	}
	r.checkf(aHeaders, len(empty) == 0 && len(headers["weaver"]) > 0 && len(headers["nyuu"]) > 0,
		"articles with no headers listed: %s", strings.Join(firstN(empty, 5), ", "))
	return nil
}
