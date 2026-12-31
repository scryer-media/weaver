// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import "testing"

// A job no lane holds an article of has no sample. That reads as zero for a
// job the scrape describes, and as unknown for one it does not.
func TestLaneHeldArticles(t *testing.T) {
	exposition := []byte(`# HELP weaver_job_info Descriptive labels for a job; always 1.
# TYPE weaver_job_info gauge
weaver_job_info{job_id="7",job_name="first",category="",has_password="false"} 1
weaver_job_info{job_id="8",job_name="second",category="",has_password="false"} 1
# HELP weaver_job_download_lane_held_articles Articles of the job held by download lanes.
# TYPE weaver_job_download_lane_held_articles gauge
weaver_job_download_lane_held_articles{job_id="7"} 3
`)
	for _, test := range []struct {
		name  string
		jobID int
		held  float64
		known bool
	}{
		{"a job with articles on a lane", 7, 3, true},
		{"a described job without a sample", 8, 0, true},
		{"a job the scrape does not describe", 78, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			held, known := laneHeldArticles(exposition, test.jobID)
			if held != test.held || known != test.known {
				t.Fatalf("held %v known %t, want %v and %t", held, known, test.held, test.known)
			}
		})
	}
	if _, known := laneHeldArticles(nil, 7); known {
		t.Fatal("an empty scrape says nothing of the job")
	}
}
