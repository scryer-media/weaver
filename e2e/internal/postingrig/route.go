// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// capture drives the capture service in server A's network namespace.
type capture struct{ base string }

type captureStarted struct {
	Iface string `json:"iface"`
	Path  string `json:"path"`
}

func newCapture(ctx context.Context, r *caseRun) (*capture, error) {
	addr, err := r.cfg.Hooks.HostAddr(ctx, "nntp", 8099)
	if err != nil {
		return nil, fmt.Errorf("capture control address: %w", err)
	}
	return &capture{base: "http://" + addr}, nil
}

func postJSON(ctx context.Context, endpoint string, body, out any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/json")
	if out == nil {
		out = &json.RawMessage{}
	}
	return httpJSON(req, out)
}

// start arms a capture on every interface and answers with them.
func (c *capture) start(ctx context.Context, name, filter string) ([]string, error) {
	var answer struct {
		Captures []captureStarted `json:"captures"`
	}
	if err := postJSON(ctx, c.base+"/start", map[string]string{"name": name, "filter": filter}, &answer); err != nil {
		return nil, fmt.Errorf("start capture: %w", err)
	}
	var ifaces []string
	for _, s := range answer.Captures {
		ifaces = append(ifaces, s.Iface)
	}
	if len(ifaces) == 0 {
		return nil, fmt.Errorf("start capture: no interface captured")
	}
	return ifaces, nil
}

func (c *capture) stop(ctx context.Context) (json.RawMessage, error) {
	var answer json.RawMessage
	if err := postJSON(ctx, c.base+"/stop", map[string]string{}, &answer); err != nil {
		return nil, fmt.Errorf("stop capture: %w", err)
	}
	return answer, nil
}

// count is the packets the named capture kept, over every interface.
func (c *capture) count(ctx context.Context, name string, ifaces []string) (int, error) {
	total := 0
	for _, iface := range ifaces {
		q := url.Values{"name": {name}, "iface": {iface}}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/count?"+q.Encode(), nil)
		if err != nil {
			return 0, err
		}
		var answer struct {
			Packets int `json:"packets"`
		}
		if err := httpJSON(req, &answer); err != nil {
			return 0, fmt.Errorf("count capture on %s: %w", iface, err)
		}
		total += answer.Packets
	}
	return total, nil
}

// proxyControl drives the proxy fixture's control port.
type proxyControl struct{ base string }

func newProxyControl(ctx context.Context, r *caseRun) (*proxyControl, error) {
	addr, err := r.cfg.Hooks.HostAddr(ctx, "proxy-fixture", 8090)
	if err != nil {
		return nil, fmt.Errorf("proxy fixture control address: %w", err)
	}
	return &proxyControl{base: "http://" + addr}, nil
}

// route sets the primary route up or down; down also cuts its open
// connections.
func (p *proxyControl) route(ctx context.Context, up bool) error {
	return postJSON(ctx, p.base+"/", map[string]any{"route": "primary", "up": up, "cut": !up}, nil)
}

func (p *proxyControl) events(ctx context.Context) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.base+"/events", nil)
	if err != nil {
		return nil, err
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return io.ReadAll(io.LimitReader(resp.Body, 8<<20))
}
