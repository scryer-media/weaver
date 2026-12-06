// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/scryer-media/weaver/e2e/internal/corpus"
)

func TestChaosStatFixtureCrossesProbeThresholdWithoutTerminalDamage(t *testing.T) {
	root := filepath.Join("..", "..")
	scenario, err := loadScenario(filepath.Join(root, "testdata", chaosStatProbeSlug))
	if err != nil {
		t.Fatal(err)
	}
	ledger, _, err := corpus.LoadLedger(root)
	if err != nil {
		t.Fatal(err)
	}
	sizes := make(map[string]int64)
	for _, file := range ledger.Files {
		sizes[file.Path] = file.Size
	}
	if len(scenario.FixtureAssets) < 2 || scenario.SegmentSize <= 0 {
		t.Fatal("STAT probe needs damage across multiple segmented payload files")
	}
	segments := make(map[int]bool)
	for _, number := range scenario.DeleteSegmentNumbers {
		if number < 1 || segments[number] {
			t.Fatalf("invalid or repeated deleted segment %d", number)
		}
		segments[number] = true
	}
	var total, missing int64
	for _, asset := range scenario.FixtureAssets {
		size := sizes["testdata/"+asset]
		if size <= 0 || filepath.Ext(asset) != ".mkv" {
			t.Fatalf("probe asset %s must have a pinned payload size and no recovery", asset)
		}
		total += size
		for number := range segments {
			end := int64(number) * int64(scenario.SegmentSize)
			if end > size {
				t.Fatalf("deleted segment %d is not a full article in %s", number, asset)
			}
			missing += int64(scenario.SegmentSize)
		}
	}
	// Leave margin for yEnc/NZB byte estimates around the 2% activation fence.
	// Without PAR2, 15% missing is terminal damage rather than a probe fixture.
	percent := 100 * float64(missing) / float64(total)
	if percent <= 2.5 || percent >= 15 {
		t.Fatalf("STAT fixture loses %.2f%% of payload; need >2.5%% and <15%%", percent)
	}
}

func TestSeededArticleIDsAreScopedToExactFixtureNZB(t *testing.T) {
	root := t.TempDir()
	t.Setenv("FIXTURES_DIR", root)
	const slug = "rar5-multi-member"
	want := []string{
		"e2e-rar5-multi-member-1-001@e2e-test",
		"e2e-rar5-multi-member-1-002@e2e-test",
		"e2e-rar5-multi-member-2-1@e2e-test",
	}
	writeFile(t, filepath.Join(root, slug, slug+".nzb"), `<?xml version="1.0"?>
<nzb>
  <file><segments>
    <segment number="1">e2e-rar5-multi-member-1-001@e2e-test</segment>
    <segment number="2">e2e-rar5-multi-member-1-002@e2e-test</segment>
  </segments></file>
  <file><segments>
    <segment number="1">e2e-rar5-multi-member-2-1@e2e-test</segment>
  </segments></file>
</nzb>`)
	writeFile(t, filepath.Join(root, slug+"-encrypted", slug+"-encrypted.nzb"),
		`<nzb><file><segments><segment>e2e-rar5-multi-member-encrypted-1-001@e2e-test</segment></segments></file></nzb>`)

	messageIDs, err := seededArticleIDs(slug)
	if err != nil {
		t.Fatalf("seededArticleIDs(): %v", err)
	}
	if !reflect.DeepEqual(messageIDs, want) {
		t.Fatalf("seededArticleIDs() = %v, want %v", messageIDs, want)
	}
}

func TestExtractMessageIDsIncludesFirstArticleFromEverySegmentsContainer(t *testing.T) {
	nzb := `<nzb>
  <file><segments><segment number="1">first-file-first@e2e</segment><segment number="2">first-file-second@e2e</segment></segments></file>
  <file><segments><segment number="1">second-file-first@e2e</segment></segments></file>`
	want := []string{"first-file-first@e2e", "first-file-second@e2e", "second-file-first@e2e"}
	if got := extractMessageIDs(nzb); !reflect.DeepEqual(got, want) {
		t.Fatalf("extractMessageIDs() = %v, want %v", got, want)
	}
}

// deleteSubjectContains deletes whole files, so a scenario that wants one
// interior article of one named file kept out of NNTP — and the rest of that
// file kept in it — needs its own filter for the segment-number selector.
func TestSegmentDeleteNeedlesAreSeparateFromTheWholeFileFilter(t *testing.T) {
	nzb := []byte(`<nzb>
  <file subject="Cobalt.Harbor - test-media.mkv (1/2)"><segments>
    <segment number="1">payload-1@e2e</segment>
    <segment number="2">payload-2@e2e</segment>
  </segments></file>
  <file subject="Cobalt.Harbor - test-media.mkv.vol24+24.par2 (1/3)"><segments>
    <segment number="1">volume-1@e2e</segment>
    <segment number="2">volume-2@e2e</segment>
    <segment number="3">volume-3@e2e</segment>
  </segments></file>
</nzb>`)

	scenario := &Scenario{
		DeleteSegmentSubjectContains: []string{"test-media.mkv.vol24+24.par2"},
		DeleteSegmentNumbers:         []int{3},
	}
	if got := segmentDeleteNeedles(scenario); !reflect.DeepEqual(got, scenario.DeleteSegmentSubjectContains) {
		t.Fatalf("segmentDeleteNeedles() = %v, want its own filter", got)
	}
	ids, err := extractMessageIDsBySegmentNumbers(nzb, segmentDeleteNeedles(scenario), scenario.DeleteSegmentNumbers)
	if err != nil {
		t.Fatalf("extract segment ids: %v", err)
	}
	if want := []string{"volume-3@e2e"}; !reflect.DeepEqual(ids, want) {
		t.Fatalf("segment ids = %v, want %v", ids, want)
	}

	// With no filter of its own the field falls back to deleteSubjectContains,
	// which is what every scenario predating it relies on.
	fallback := &Scenario{DeleteSubjectContains: []string{"test-media.mkv.vol24+24.par2"}}
	if got := segmentDeleteNeedles(fallback); !reflect.DeepEqual(got, fallback.DeleteSubjectContains) {
		t.Fatalf("segmentDeleteNeedles() fallback = %v, want the whole-file filter", got)
	}
	if got := segmentDeleteNeedles(&Scenario{}); len(got) != 0 {
		t.Fatalf("segmentDeleteNeedles() with no filters = %v, want none", got)
	}
}

// The column-repair scenario names the payload by its quoted subject name, so
// its filter takes articles of the payload alone and never of the PAR2 files
// whose names start with the payload's.
func TestColumnRepairDeletesOnlyPayloadArticles(t *testing.T) {
	scenario, err := loadScenario(filepath.Join("..", "..", "testdata", "par2-column-repair"))
	if err != nil {
		t.Fatalf("load scenario: %v", err)
	}
	nzb := []byte(`<nzb>
  <file subject="[1/3] - &quot;test-media.mkv&quot; yEnc (1/120) 85923101"><segments>
    <segment number="10">payload-10@e2e</segment>
    <segment number="11">payload-11@e2e</segment>
    <segment number="41">payload-41@e2e</segment>
  </segments></file>
  <file subject="[2/3] - &quot;test-media.mkv.par2&quot; yEnc (1/1) 2056"><segments>
    <segment number="11">index-11@e2e</segment>
  </segments></file>
  <file subject="[3/3] - &quot;test-media.mkv.vol0+2.par2&quot; yEnc (1/3) 2101292"><segments>
    <segment number="11">volume-11@e2e</segment>
    <segment number="41">volume-41@e2e</segment>
  </segments></file>
</nzb>`)
	ids, err := extractMessageIDsBySegmentNumbers(nzb, segmentDeleteNeedles(scenario), scenario.DeleteSegmentNumbers)
	if err != nil {
		t.Fatalf("extract segment ids: %v", err)
	}
	if want := []string{"payload-11@e2e", "payload-41@e2e"}; !reflect.DeepEqual(ids, want) {
		t.Fatalf("segment ids = %v, want %v", ids, want)
	}
	if scenario.SegmentSize != 716800 {
		t.Fatalf("segment_size = %d, want 716800: the lost articles must straddle 1 MiB slices", scenario.SegmentSize)
	}
}
