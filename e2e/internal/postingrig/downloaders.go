// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func base64Std(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

// The downloaders a round trip goes through.
const (
	dlWeaver  = "weaver"
	dlSABnzbd = "sabnzbd"
	dlNZBGet  = "nzbget"
)

var allDownloaders = []string{dlWeaver, dlSABnzbd, dlNZBGet}

// delivery is what one downloader made of a posted NZB.
type delivery struct {
	Downloader string
	// Settled is the downloader's own word for the end: Weaver's outcome
	// (COMPLETE, PARTIAL, FAILED), SABnzbd's status, NZBGet's status.
	Settled string
	// Dir is where the files landed, in the downloader's container.
	Dir string
	// Files is the SHA-256 of each file under Dir, by path.
	Files map[string]string
}

// ---- Weaver ----

func (r *caseRun) downloadWithWeaver(ctx context.Context, name string, nzb []byte) (delivery, error) {
	d := delivery{Downloader: dlWeaver}
	id, err := r.weaver.submitNzb(ctx, name, nzb)
	if err != nil {
		return d, err
	}
	var job downloadJob
	err = r.waitFor(ctx, fmt.Sprintf("Weaver download %d to settle", id), func() (bool, string, error) {
		job, err = r.weaver.downloadJob(ctx, id)
		if err != nil {
			return false, "", err
		}
		switch job.Status {
		case "COMPLETE", "FAILED":
			return true, job.Status, nil
		}
		return false, job.Status, nil
	})
	if err != nil {
		return d, err
	}
	d.Settled = deref(job.Outcome)
	if d.Settled == "" {
		d.Settled = job.Status
	}
	d.Dir = deref(job.OutputDir)
	if d.Dir == "" {
		return d, nil
	}
	d.Files, err = r.hashTree(ctx, "weaver", d.Dir)
	return d, err
}

// hashTree hashes every file under dir inside a service's container.
func (r *caseRun) hashTree(ctx context.Context, service, dir string) (map[string]string, error) {
	out, err := r.cfg.Hooks.Exec(ctx, service, nil, "sh", "-c", `find "$1" -type f -exec sha256sum {} +`, "sh", dir)
	if err != nil {
		return nil, fmt.Errorf("hash %s:%s: %w", service, dir, err)
	}
	return parseSHA256Listing(out), nil
}

// ---- SABnzbd ----

const sabAPIKey = "weaver-e2e-sab-api-key"

func (r *caseRun) downloadWithSABnzbd(ctx context.Context, name string, nzb []byte) (delivery, error) {
	d := delivery{Downloader: dlSABnzbd}
	base := strings.TrimRight(r.cfg.SABnzbdURL, "/")
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	part, err := form.CreateFormFile("name", name+".nzb")
	if err != nil {
		return d, err
	}
	if _, err := part.Write(nzb); err != nil {
		return d, err
	}
	if err := form.Close(); err != nil {
		return d, err
	}
	q := url.Values{"mode": {"addfile"}, "output": {"json"}, "apikey": {sabAPIKey}, "nzbname": {name}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api?"+q.Encode(), &body)
	if err != nil {
		return d, err
	}
	req.Header.Set("Content-Type", form.FormDataContentType())
	var added struct {
		Status bool     `json:"status"`
		IDs    []string `json:"nzo_ids"`
	}
	if err := httpJSON(req, &added); err != nil {
		return d, fmt.Errorf("SABnzbd addfile: %w", err)
	}
	if !added.Status || len(added.IDs) == 0 {
		return d, fmt.Errorf("SABnzbd did not take the NZB")
	}
	nzo := added.IDs[0]
	var slot struct {
		ID      string `json:"nzo_id"`
		Status  string `json:"status"`
		Storage string `json:"storage"`
		Fail    string `json:"fail_message"`
	}
	err = r.waitFor(ctx, "SABnzbd "+nzo+" in history", func() (bool, string, error) {
		hq := url.Values{"mode": {"history"}, "output": {"json"}, "apikey": {sabAPIKey}, "nzo_ids": {nzo}}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api?"+hq.Encode(), nil)
		if err != nil {
			return false, "", err
		}
		var history struct {
			History struct {
				Slots []json.RawMessage `json:"slots"`
			} `json:"history"`
		}
		if err := httpJSON(req, &history); err != nil {
			return false, err.Error(), nil
		}
		for _, raw := range history.History.Slots {
			_ = json.Unmarshal(raw, &slot)
			if slot.ID == nzo && sabSettled(slot.Status, slot.Storage) {
				return true, slot.Status, nil
			}
		}
		return false, slot.Status, nil
	})
	if err != nil {
		return d, err
	}
	d.Settled, d.Dir = slot.Status, slot.Storage
	if d.Dir == "" {
		return d, nil
	}
	d.Files, err = r.hashTree(ctx, "sabnzbd", d.Dir)
	return d, err
}

// sabSettled: SABnzbd is done with a job. It calls a job Completed a moment
// before it writes the job's history, and lists it without its folder until
// then.
func sabSettled(status, storage string) bool {
	return status == "Failed" || (status == "Completed" && storage != "")
}

// ---- NZBGet ----

func (r *caseRun) nzbgetCall(ctx context.Context, method string, params []any, out any) error {
	payload, err := json.Marshal(map[string]any{"method": method, "params": params})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(r.cfg.NZBGetURL, "/")+"/jsonrpc", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.SetBasicAuth("e2e", "e2e-pass")
	req.Header.Set("Content-Type", "application/json")
	var envelope struct {
		Result json.RawMessage `json:"result"`
		Error  any             `json:"error"`
	}
	if err := httpJSON(req, &envelope); err != nil {
		return err
	}
	if envelope.Error != nil {
		return fmt.Errorf("NZBGet %s: %v", method, envelope.Error)
	}
	return json.Unmarshal(envelope.Result, out)
}

func (r *caseRun) downloadWithNZBGet(ctx context.Context, name string, nzb []byte) (delivery, error) {
	d := delivery{Downloader: dlNZBGet}
	var id int
	params := []any{name + ".nzb", base64Std(nzb), "", 0, false, false, "", 0, "SCORE", []any{}}
	if err := r.nzbgetCall(ctx, "append", params, &id); err != nil {
		return d, err
	}
	if id <= 0 {
		return d, fmt.Errorf("NZBGet append answered %d", id)
	}
	var entry struct {
		NZBID   int    `json:"NZBID"`
		Status  string `json:"Status"`
		DestDir string `json:"DestDir"`
	}
	err := r.waitFor(ctx, fmt.Sprintf("NZBGet %d in history", id), func() (bool, string, error) {
		var history []json.RawMessage
		if err := r.nzbgetCall(ctx, "history", []any{false}, &history); err != nil {
			return false, err.Error(), nil
		}
		for _, raw := range history {
			_ = json.Unmarshal(raw, &entry)
			if entry.NZBID == id {
				return true, entry.Status, nil
			}
		}
		return false, "queued", nil
	})
	if err != nil {
		return d, err
	}
	d.Settled, d.Dir = entry.Status, entry.DestDir
	if d.Dir == "" {
		return d, nil
	}
	d.Files, err = r.hashTree(ctx, "nzbget", d.Dir)
	return d, err
}

func httpJSON(req *http.Request, out any) error {
	client := &http.Client{Timeout: 60 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, clip(body, 200))
	}
	return json.Unmarshal(body, out)
}

// download sends the NZB to one downloader.
func (r *caseRun) download(ctx context.Context, which, name string, nzb []byte) (delivery, error) {
	switch which {
	case dlWeaver:
		return r.downloadWithWeaver(ctx, name, nzb)
	case dlSABnzbd:
		return r.downloadWithSABnzbd(ctx, name, nzb)
	case dlNZBGet:
		return r.downloadWithNZBGet(ctx, name, nzb)
	}
	return delivery{}, fmt.Errorf("unknown downloader %q", which)
}

// settledWhole is whether a downloader called its download a success.
func settledWhole(d delivery) bool {
	switch d.Downloader {
	case dlWeaver:
		return d.Settled == "COMPLETE"
	case dlSABnzbd:
		return d.Settled == "Completed"
	case dlNZBGet:
		return strings.HasPrefix(d.Settled, "SUCCESS")
	}
	return false
}
