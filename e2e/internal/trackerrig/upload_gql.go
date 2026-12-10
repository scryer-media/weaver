// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
)

// The upload flow's GraphQL operations, and the HTTP routes it reads beside
// them. uploadOperations lists each one for the schema test.

const uploadJobFields = "id kind name status createdAt startedAt settledAt baseDir totalBytes errorCode errorText " +
	"torrent { sourcePath format pieceLength totalPieces private ignoreDotfiles startSeeding infoHashV1 infoHashV2 " +
	"torrentLength seedJobId trackers webSeeds comment source }"

const uploadTorrentFields = "id name state private progress totalBytes uploadedBytes downloadedBytes infohashV1 infohashV2 superSeeding"

var (
	opUploadPlan   = "query($input: TorrentJobInput!) { torrentCreatePlan(input: $input) { name singleFile format fileCount totalBytes pieceLength pieceCount } }"
	opUploadCreate = "mutation($input: TorrentJobInput!) { createTorrentJob(input: $input) { " + uploadJobFields + " } }"
	opUploadJob    = "query($id: Int!) { uploadJob(id: $id) { " + uploadJobFields + " } }"
	opUploadJobs   = "query($first: Int, $after: Int) { uploadJobs(first: $first, after: $after) { items { id kind status } nextAfter } }"
	opUploadPause  = "mutation($id: Int!) { pauseUploadJob(id: $id) { id status } }"
	opUploadResume = "mutation($id: Int!) { resumeUploadJob(id: $id) { id status } }"
	opUploadCancel = "mutation($id: Int!) { cancelUploadJob(id: $id) { id status } }"
	opUploadRemove = "mutation($id: Int!) { removeUploadJob(id: $id) { id status } }"
	opUploadCopy   = "mutation($id: Int!, $torrent: Upload!) { addTrackerTorrent(id: $id, torrent: $torrent) { outcome torrentJobId } }"
	opUploadSuper  = "mutation($id: Int!, $on: Boolean!) { setTorrentSuperSeeding(id: $id, superSeeding: $on) { id superSeeding } }"
	opUploadSeed   = "query($id: Int!) { torrent(id: $id) { " + uploadTorrentFields + " } }"
	opUploadMagnet = "query($id: Int!) { torrent(id: $id) { id private magnetLink } }"
	opUploadSeeds  = "{ torrents(first: 500) { items { id name infohashV1 infohashV2 state } } }"
	opUploadDrop   = "mutation($id: Int!) { removeTorrent(id: $id, deleteFiles: false) }"
)

// uploadOperations is every GraphQL operation the upload stages send.
func uploadOperations() map[string]string {
	return map[string]string{
		"uploadPlan": opUploadPlan, "uploadCreate": opUploadCreate, "uploadJob": opUploadJob, "uploadJobs": opUploadJobs,
		"uploadPause": opUploadPause, "uploadResume": opUploadResume, "uploadCancel": opUploadCancel,
		"uploadRemove": opUploadRemove, "uploadCopy": opUploadCopy, "uploadSuper": opUploadSuper,
		"uploadSeed": opUploadSeed, "uploadMagnet": opUploadMagnet, "uploadSeeds": opUploadSeeds,
		"uploadDrop":   opUploadDrop,
		"torrentPause": opPause, "torrentResume": opResume,
	}
}

// gqlUploadTorrent is UploadTorrent.
type gqlUploadTorrent struct {
	SourcePath     string     `json:"sourcePath"`
	Format         string     `json:"format"`
	PieceLength    int64      `json:"pieceLength"`
	TotalPieces    int64      `json:"totalPieces"`
	Private        bool       `json:"private"`
	IgnoreDotfiles bool       `json:"ignoreDotfiles"`
	StartSeeding   bool       `json:"startSeeding"`
	InfoHashV1     *string    `json:"infoHashV1"`
	InfoHashV2     *string    `json:"infoHashV2"`
	TorrentLength  *int64     `json:"torrentLength"`
	SeedJobID      *int       `json:"seedJobId"`
	Trackers       [][]string `json:"trackers"`
	WebSeeds       []string   `json:"webSeeds"`
	Comment        *string    `json:"comment"`
	Source         *string    `json:"source"`
}

// gqlUploadJob is UploadJob, as uploadJobFields reads it.
type gqlUploadJob struct {
	ID         int               `json:"id"`
	Kind       string            `json:"kind"`
	Name       string            `json:"name"`
	Status     string            `json:"status"`
	CreatedAt  *string           `json:"createdAt"`
	StartedAt  *string           `json:"startedAt"`
	SettledAt  *string           `json:"settledAt"`
	BaseDir    string            `json:"baseDir"`
	TotalBytes int64             `json:"totalBytes"`
	ErrorCode  *string           `json:"errorCode"`
	ErrorText  *string           `json:"errorText"`
	Torrent    *gqlUploadTorrent `json:"torrent"`
}

// gqlPlan is TorrentCreatePlan.
type gqlPlan struct {
	Name        string `json:"name"`
	SingleFile  bool   `json:"singleFile"`
	Format      string `json:"format"`
	FileCount   int    `json:"fileCount"`
	TotalBytes  int64  `json:"totalBytes"`
	PieceLength int64  `json:"pieceLength"`
	PieceCount  int64  `json:"pieceCount"`
}

// gqlSeed is the Torrent fields the upload stages read.
type gqlSeed struct {
	ID              int     `json:"id"`
	Name            string  `json:"name"`
	State           string  `json:"state"`
	Private         bool    `json:"private"`
	Progress        float64 `json:"progress"`
	TotalBytes      int64   `json:"totalBytes"`
	UploadedBytes   int64   `json:"uploadedBytes"`
	DownloadedBytes int64   `json:"downloadedBytes"`
	InfohashV1      *string `json:"infohashV1"`
	InfohashV2      *string `json:"infohashV2"`
	SuperSeeding    bool    `json:"superSeeding"`
	MagnetLink      string  `json:"magnetLink"`
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// gqlError is one GraphQL error with Weaver's code (extensions.code).
type gqlError struct {
	Message string `json:"message"`
	Code    string `json:"code"`
}

// errorCodes reads every error's code from a GraphQL answer's body.
func errorCodes(body []byte) []gqlError {
	var decoded struct {
		Errors []struct {
			Message    string `json:"message"`
			Extensions struct {
				Code string `json:"code"`
			} `json:"extensions"`
		} `json:"errors"`
	}
	if json.Unmarshal(body, &decoded) != nil {
		return nil
	}
	out := make([]gqlError, 0, len(decoded.Errors))
	for _, e := range decoded.Errors {
		out = append(out, gqlError{Message: e.Message, Code: e.Extensions.Code})
	}
	return out
}

// refusedWith reports whether a GraphQL answer is a refusal under code and
// nothing else: errors only, each carrying code, and no data for the field.
func refusedWith(body []byte, code string) (bool, string) {
	errs := errorCodes(body)
	if len(errs) == 0 {
		return false, "no error: " + snippet(body)
	}
	var got []string
	ok := true
	for _, e := range errs {
		got = append(got, e.Code+" ("+e.Message+")")
		ok = ok && e.Code == code
	}
	return ok, strings.Join(got, "; ")
}

// withKey is the same Weaver called with another API key, writing to the
// same transcript.
func (w *weaverAPI) withKey(key string) *weaverAPI {
	return &weaverAPI{base: w.base, key: key, log: w.log}
}

// addTrackerCopy sends addTrackerTorrent as a GraphQL multipart request
// (the web's own shape: operations, map, and the file as part "0").
func (w *weaverAPI) addTrackerCopy(ctx context.Context, label string, id int, torrent []byte, name string) (gqlReply, error) {
	var reply gqlReply
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	ops, _ := json.Marshal(map[string]any{"query": opUploadCopy, "variables": map[string]any{"id": id, "torrent": nil}})
	_ = mw.WriteField("operations", string(ops))
	_ = mw.WriteField("map", `{"0":["variables.torrent"]}`)
	part, _ := mw.CreateFormFile("0", name)
	_, _ = part.Write(torrent)
	_ = mw.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.base+"/graphql", &body)
	if err != nil {
		return reply, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if w.key != "" {
		req.Header.Set("Authorization", "Bearer "+w.key)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return reply, err
	}
	defer resp.Body.Close()
	if reply.Body, err = io.ReadAll(resp.Body); err != nil {
		return reply, err
	}
	err = decodeReply(label, resp.StatusCode, &reply)
	w.record(label, map[string]any{"id": id, "file": fmt.Sprintf("<%d bytes>", len(torrent))}, reply)
	return reply, err
}

// httpAnswer is one answer of a plain HTTP route.
type httpAnswer struct {
	Status      int
	Body        []byte
	ContentType string
	Disposition string
}

// fetch calls one of Weaver's HTTP routes with the API key. form, when not
// nil, is sent as a urlencoded POST.
func (w *weaverAPI) fetch(ctx context.Context, method, path string, form url.Values) (httpAnswer, error) {
	var ans httpAnswer
	var body io.Reader
	if form != nil {
		body = strings.NewReader(form.Encode())
	}
	req, err := http.NewRequestWithContext(ctx, method, w.base+path, body)
	if err != nil {
		return ans, err
	}
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if w.key != "" {
		req.Header.Set("Authorization", "Bearer "+w.key)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return ans, err
	}
	defer resp.Body.Close()
	ans.Status = resp.StatusCode
	ans.ContentType = resp.Header.Get("Content-Type")
	ans.Disposition = resp.Header.Get("Content-Disposition")
	ans.Body, err = io.ReadAll(io.LimitReader(resp.Body, 256<<20))
	return ans, err
}

// facadeTask is one task of the facade's torrentcreator/status.
type facadeTask struct {
	TaskID         string   `json:"taskID"`
	SourcePath     string   `json:"sourcePath"`
	PieceSize      int64    `json:"pieceSize"`
	IgnoreDotfiles bool     `json:"ignoreDotfiles"`
	Private        bool     `json:"private"`
	TimeAdded      int64    `json:"timeAdded"`
	Format         string   `json:"format"`
	Status         string   `json:"status"`
	Comment        string   `json:"comment,omitempty"`
	Source         string   `json:"source,omitempty"`
	Trackers       []string `json:"trackers,omitempty"`
	URLSeeds       []string `json:"urlSeeds,omitempty"`
	TimeStarted    *int64   `json:"timeStarted,omitempty"`
	TimeFinished   *int64   `json:"timeFinished,omitempty"`
	ErrorMessage   string   `json:"errorMessage,omitempty"`
	Progress       *int64   `json:"progress,omitempty"`
}
