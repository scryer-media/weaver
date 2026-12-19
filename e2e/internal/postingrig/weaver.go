// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// The GraphQL operations the gate sends. Each is checked against the schema
// Weaver serves by a unit test, so a schema change that breaks one fails
// before a stack is started.
const (
	opCreateKey = `mutation PgateKey($name: String!) {
  createApiKey(name: $name, scope: ADMIN) { rawKey }
}`
	opVersion        = `query PgateVersion { version }`
	opPostingEnabled = `mutation PgatePosting($on: Boolean!) {
  updateSettings(input: { posting: { enabled: $on } }) { posting { enabled } }
}`
	opUpdateServer = `mutation PgateServer($id: Int!, $input: ServerInput!) {
  updateServer(id: $id, input: $input) { id host port postingAllowed }
}`
	opSaveProxy = `mutation PgateProxy($id: Int, $input: ProxyProfileInput!) {
  saveProxyProfile(id: $id, input: $input) { id }
}`
	opPlan = `query PgatePlan($input: PostingJobInput!) {
  postingPlan(input: $input) {
    fileCount articleCount payloadBytes recoveryBytes stagingBytes archiveName
    emptyFileCount emptyDirCount packsEmptyEntries par3RecordsEmptyEntries
    servers filesInFolders foldersNotCarried
    renamedFiles { count listed { from to setName reasons } }
    leftOutFiles { count listed { path reason } }
    settings { values { groups from articleBytes lineLength obfuscation recovery packaging check laneCount } }
  }
}`
	opCreateJob = `mutation PgateCreate($input: PostingJobInput!) {
  createPostingJob(input: $input) { id status }
}`
	uploadJobFields = `id kind name status baseDir totalBytes totalArticles postedArticles acceptedArticles
    failedTries reposts elapsedMs errorCode errorText errorReason
    failedTry { server messageId stage replyCode replyText sends messageIds }
    nzbLength nzbBlake3 nzbIncomplete servers
    progress { phase postedArticles sentArticles checkedArticles bytes failedTries reposts elapsedMs hold { code egress } }`
	opUploadJob = `query PgateUpload($id: Int!) {
  uploadJob(id: $id) { ` + uploadJobFields + ` }
}`
	opPauseUpload = `mutation PgatePause($id: Int!) {
  pauseUploadJob(id: $id) { id status }
}`
	opResumeUpload = `mutation PgateResume($id: Int!) {
  resumeUploadJob(id: $id) { id status }
}`
	opCancelUpload = `mutation PgateCancel($id: Int!) {
  cancelUploadJob(id: $id) { id status }
}`
	opSubmitNzb = `mutation PgateSubmit($input: SubmitNzbInput!) {
  submitNzb(input: $input) { accepted jobId errorCode message }
}`
	// A job lists its renamed files only while it is live.
	opRenames = `query PgateRenames($id: Int!) {
  uploadJob(id: $id) { status renamedFiles { count listed { from to setName reasons } } }
}`
	opSaveDefaults = `mutation PgateDefaults($settings: PostingJobSettingsInput!) {
  savePostingDefaults(settings: $settings) { groups from }
}`
	opDownloadJob = `query PgateJob($id: Int!) {
  job(id: $id) { id status outcome error outputDir }
}`
)

// Operations is every operation the gate sends, by name.
func Operations() map[string]string {
	return map[string]string{
		"PgateKey":      opCreateKey,
		"PgateVersion":  opVersion,
		"PgatePosting":  opPostingEnabled,
		"PgateServer":   opUpdateServer,
		"PgateProxy":    opSaveProxy,
		"PgatePlan":     opPlan,
		"PgateCreate":   opCreateJob,
		"PgateUpload":   opUploadJob,
		"PgatePause":    opPauseUpload,
		"PgateResume":   opResumeUpload,
		"PgateCancel":   opCancelUpload,
		"PgateSubmit":   opSubmitNzb,
		"PgateJob":      opDownloadJob,
		"PgateRenames":  opRenames,
		"PgateDefaults": opSaveDefaults,
	}
}

// gqlError is one GraphQL error, with the code its extensions carry.
type gqlError struct {
	Message    string         `json:"message"`
	Extensions map[string]any `json:"extensions"`
}

func (e gqlError) code() string {
	if s, ok := e.Extensions["code"].(string); ok {
		return s
	}
	return ""
}

// apiError is a GraphQL answer that carried errors.
type apiError struct {
	Op     string
	Errors []gqlError
}

func (e *apiError) Error() string {
	parts := make([]string, 0, len(e.Errors))
	for _, g := range e.Errors {
		parts = append(parts, fmt.Sprintf("%s (%s)", g.Message, g.code()))
	}
	return e.Op + ": " + strings.Join(parts, "; ")
}

// errorCode is the first error's code, or "" for an error that is not a
// GraphQL answer.
func errorCode(err error) string {
	var api *apiError
	if errors.As(err, &api) && len(api.Errors) > 0 {
		return api.Errors[0].code()
	}
	return ""
}

// weaverClient talks to Weaver with an ADMIN API key.
type weaverClient struct {
	base string
	key  string
	http *http.Client
}

func newWeaverClient(base, key string) *weaverClient {
	return &weaverClient{base: strings.TrimRight(base, "/"), key: key, http: &http.Client{Timeout: 60 * time.Second}}
}

func (w *weaverClient) do(ctx context.Context, op string, vars map[string]any, out any) error {
	payload, err := json.Marshal(map[string]any{"query": op, "variables": vars})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.base+"/graphql", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+w.key)
	resp, err := w.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return decodeGraphQL(resp, opName(op), out)
}

func decodeGraphQL(resp *http.Response, name string, out any) error {
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: HTTP %d: %s", name, resp.StatusCode, clip(body, 300))
	}
	var envelope struct {
		Data   json.RawMessage `json:"data"`
		Errors []gqlError      `json:"errors"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return fmt.Errorf("%s: decode: %w", name, err)
	}
	if len(envelope.Errors) > 0 {
		return &apiError{Op: name, Errors: envelope.Errors}
	}
	if out == nil || len(envelope.Data) == 0 {
		return nil
	}
	return json.Unmarshal(envelope.Data, out)
}

func opName(op string) string {
	fields := strings.Fields(op)
	if len(fields) > 1 {
		return strings.TrimSuffix(strings.SplitN(fields[1], "(", 2)[0], "{")
	}
	return "operation"
}

// get fetches a path with the key, for the NZB download.
func (w *weaverClient) get(ctx context.Context, path string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, w.base+path, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+w.key)
	resp, err := w.http.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	return body, resp.StatusCode, err
}

// ---- typed views ----

type failedTry struct {
	Server     *string `json:"server"`
	MessageID  *string `json:"messageId"`
	Stage      string  `json:"stage"`
	ReplyCode  *int    `json:"replyCode"`
	ReplyText  *string `json:"replyText"`
	Sends      *int    `json:"sends"`
	MessageIDs *int    `json:"messageIds"`
}

type uploadJob struct {
	ID               int        `json:"id"`
	Kind             string     `json:"kind"`
	Name             string     `json:"name"`
	Status           string     `json:"status"`
	BaseDir          string     `json:"baseDir"`
	TotalBytes       int64      `json:"totalBytes"`
	TotalArticles    int64      `json:"totalArticles"`
	PostedArticles   int64      `json:"postedArticles"`
	AcceptedArticles int64      `json:"acceptedArticles"`
	FailedTries      int64      `json:"failedTries"`
	Reposts          int64      `json:"reposts"`
	ErrorCode        *string    `json:"errorCode"`
	ErrorText        *string    `json:"errorText"`
	ErrorReason      *string    `json:"errorReason"`
	FailedTry        *failedTry `json:"failedTry"`
	NzbLength        *int64     `json:"nzbLength"`
	NzbBlake3        *string    `json:"nzbBlake3"`
	NzbIncomplete    bool       `json:"nzbIncomplete"`
	Servers          []int      `json:"servers"`
	Progress         *struct {
		Phase           string `json:"phase"`
		PostedArticles  int64  `json:"postedArticles"`
		SentArticles    int64  `json:"sentArticles"`
		CheckedArticles int64  `json:"checkedArticles"`
		Reposts         int64  `json:"reposts"`
		Hold            *struct {
			Code   string  `json:"code"`
			Egress *string `json:"egress"`
		} `json:"hold"`
	} `json:"progress"`
}

func (j uploadJob) holdCode() string {
	if j.Progress != nil && j.Progress.Hold != nil {
		return j.Progress.Hold.Code
	}
	return ""
}

func deref[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}

type renamed struct {
	From    string   `json:"from"`
	To      *string  `json:"to"`
	SetName string   `json:"setName"`
	Reasons []string `json:"reasons"`
}

// renameList is a plan's or a live job's renamed files.
type renameList struct {
	Count  int       `json:"count"`
	Listed []renamed `json:"listed"`
}

type postingPlan struct {
	FileCount      int        `json:"fileCount"`
	ArticleCount   int64      `json:"articleCount"`
	PayloadBytes   int64      `json:"payloadBytes"`
	RecoveryBytes  int64      `json:"recoveryBytes"`
	ArchiveName    string     `json:"archiveName"`
	EmptyFileCount int        `json:"emptyFileCount"`
	EmptyDirCount  int        `json:"emptyDirCount"`
	RenamedFiles   renameList `json:"renamedFiles"`
	LeftOutFiles   struct {
		Count  int `json:"count"`
		Listed []struct {
			Path   string `json:"path"`
			Reason string `json:"reason"`
		} `json:"listed"`
	} `json:"leftOutFiles"`
	Settings struct {
		Values struct {
			ArticleBytes int64    `json:"articleBytes"`
			LineLength   int      `json:"lineLength"`
			Groups       []string `json:"groups"`
		} `json:"values"`
	} `json:"settings"`
}

type downloadJob struct {
	ID        int     `json:"id"`
	Status    string  `json:"status"`
	Outcome   *string `json:"outcome"`
	Error     *string `json:"error"`
	OutputDir *string `json:"outputDir"`
}

// ---- calls ----

func (w *weaverClient) version(ctx context.Context) (string, error) {
	var out struct{ Version string }
	err := w.do(ctx, opVersion, nil, &out)
	return out.Version, err
}

func (w *weaverClient) setPosting(ctx context.Context, on bool) error {
	return w.do(ctx, opPostingEnabled, map[string]any{"on": on}, nil)
}

// serverSetup is one news server as the gate saves it.
type serverSetup struct {
	ID          int
	Host        string
	Port        int
	Connections int
	Active      bool
	Posting     bool
	ProxyIDs    []int
}

func (w *weaverClient) updateServer(ctx context.Context, s serverSetup, user, pass string) error {
	return w.do(ctx, opUpdateServer, map[string]any{"id": s.ID, "input": serverInput(s, user, pass)}, nil)
}

// serverInput is the ServerInput the gate saves for one server.
func serverInput(s serverSetup, user, pass string) map[string]any {
	input := map[string]any{
		"host":           s.Host,
		"port":           s.Port,
		"tls":            false,
		"username":       user,
		"password":       pass,
		"connections":    s.Connections,
		"active":         s.Active,
		"priority":       s.ID - 1,
		"postingAllowed": s.Posting,
	}
	if len(s.ProxyIDs) > 0 {
		input["postingRouting"] = map[string]any{"proxyIds": s.ProxyIDs, "allowDirect": false}
	} else {
		input["postingRouting"] = map[string]any{"proxyIds": []int{}, "allowDirect": true}
	}
	return input
}

func (w *weaverClient) saveProxy(ctx context.Context, id *int, input map[string]any) (int, error) {
	var out struct {
		SaveProxyProfile struct{ ID int } `json:"saveProxyProfile"`
	}
	vars := map[string]any{"input": input}
	if id != nil {
		vars["id"] = *id
	}
	err := w.do(ctx, opSaveProxy, vars, &out)
	return out.SaveProxyProfile.ID, err
}

func (w *weaverClient) plan(ctx context.Context, input map[string]any) (postingPlan, json.RawMessage, error) {
	var out struct {
		PostingPlan json.RawMessage `json:"postingPlan"`
	}
	if err := w.do(ctx, opPlan, map[string]any{"input": input}, &out); err != nil {
		return postingPlan{}, nil, err
	}
	var plan postingPlan
	err := json.Unmarshal(out.PostingPlan, &plan)
	return plan, out.PostingPlan, err
}

func (w *weaverClient) createJob(ctx context.Context, input map[string]any) (int, error) {
	var out struct {
		CreatePostingJob struct{ ID int } `json:"createPostingJob"`
	}
	err := w.do(ctx, opCreateJob, map[string]any{"input": input}, &out)
	return out.CreatePostingJob.ID, err
}

func (w *weaverClient) uploadJob(ctx context.Context, id int) (uploadJob, json.RawMessage, error) {
	var out struct {
		UploadJob json.RawMessage `json:"uploadJob"`
	}
	if err := w.do(ctx, opUploadJob, map[string]any{"id": id}, &out); err != nil {
		return uploadJob{}, nil, err
	}
	var job uploadJob
	if len(out.UploadJob) == 0 || string(out.UploadJob) == "null" {
		return job, out.UploadJob, fmt.Errorf("upload job %d not found", id)
	}
	err := json.Unmarshal(out.UploadJob, &job)
	return job, out.UploadJob, err
}

// liveRenames is a job's renamed files, nil once it settled.
func (w *weaverClient) liveRenames(ctx context.Context, id int) (*renameList, json.RawMessage, error) {
	var out struct {
		UploadJob json.RawMessage `json:"uploadJob"`
	}
	if err := w.do(ctx, opRenames, map[string]any{"id": id}, &out); err != nil {
		return nil, nil, err
	}
	if len(out.UploadJob) == 0 || string(out.UploadJob) == "null" {
		return nil, out.UploadJob, fmt.Errorf("upload job %d not found", id)
	}
	var job struct {
		RenamedFiles *renameList `json:"renamedFiles"`
	}
	if err := json.Unmarshal(out.UploadJob, &job); err != nil {
		return nil, out.UploadJob, err
	}
	return job.RenamedFiles, out.UploadJob, nil
}

// saveDefaults saves the posting defaults every job made without a profile
// takes.
func (w *weaverClient) saveDefaults(ctx context.Context, settings map[string]any) error {
	return w.do(ctx, opSaveDefaults, map[string]any{"settings": settings}, nil)
}

func (w *weaverClient) jobAction(ctx context.Context, op string, id int) error {
	return w.do(ctx, op, map[string]any{"id": id}, nil)
}

func (w *weaverClient) nzb(ctx context.Context, id int) ([]byte, error) {
	body, status, err := w.get(ctx, fmt.Sprintf("/api/uploads/%d/nzb", id))
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("NZB of upload %d: HTTP %d: %s", id, status, clip(body, 200))
	}
	return body, nil
}

func (w *weaverClient) submitNzb(ctx context.Context, name string, nzb []byte) (int, error) {
	var out struct {
		SubmitNzb struct {
			Accepted  bool    `json:"accepted"`
			JobID     *int    `json:"jobId"`
			ErrorCode *string `json:"errorCode"`
			Message   *string `json:"message"`
		} `json:"submitNzb"`
	}
	if err := w.do(ctx, opSubmitNzb, map[string]any{"input": submitInput(name, nzb)}, &out); err != nil {
		return 0, err
	}
	if !out.SubmitNzb.Accepted || out.SubmitNzb.JobID == nil {
		return 0, fmt.Errorf("submitNzb refused: %s %s", deref(out.SubmitNzb.ErrorCode), deref(out.SubmitNzb.Message))
	}
	return *out.SubmitNzb.JobID, nil
}

func (w *weaverClient) downloadJob(ctx context.Context, id int) (downloadJob, error) {
	var out struct {
		Job *downloadJob `json:"job"`
	}
	if err := w.do(ctx, opDownloadJob, map[string]any{"id": id}, &out); err != nil {
		return downloadJob{}, err
	}
	if out.Job == nil {
		return downloadJob{}, fmt.Errorf("download job %d not found", id)
	}
	return *out.Job, nil
}

// submitInput is the SubmitNzbInput the gate sends to download an NZB.
func submitInput(name string, nzb []byte) map[string]any {
	return map[string]any{"nzbBase64": base64Std(nzb), "filename": name + ".nzb", "category": "movies"}
}
