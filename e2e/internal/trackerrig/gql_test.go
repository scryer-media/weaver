// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Weaver's authentication refusal is an error naming the label, the status
// and the code, not a JSON decode failure.
func TestGQLRefusalNamesStatusAndCode(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"code":"AUTHENTICATION_REQUIRED","error":"authentication required"}`)
	}))
	defer srv.Close()
	var transcript strings.Builder
	w := &weaverAPI{base: srv.URL, log: &transcript}
	var out struct{}
	err := w.must(context.Background(), "settings: basePort", opBasePort, nil, &out)
	if err == nil || err.Error() != "settings: basePort: HTTP 401 AUTHENTICATION_REQUIRED: not a GraphQL answer" {
		t.Fatalf("err = %v", err)
	}
	if !strings.Contains(transcript.String(), "AUTHENTICATION_REQUIRED") {
		t.Fatalf("the refusal is not in the transcript: %s", transcript.String())
	}
}

// The key goes in the Authorization header only.
func TestGQLSendsTheKeyAsABearer(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		_, _ = io.WriteString(w, `{"data":{"settings":{"torrent":{"basePort":6881}}}}`)
	}))
	defer srv.Close()
	var transcript strings.Builder
	w := &weaverAPI{base: srv.URL, key: "wk_secret", log: &transcript}
	var out struct {
		Settings struct {
			Torrent struct {
				BasePort int `json:"basePort"`
			} `json:"torrent"`
		} `json:"settings"`
	}
	if err := w.must(context.Background(), "settings: basePort", opBasePort, nil, &out); err != nil {
		t.Fatal(err)
	}
	if got != "Bearer wk_secret" || out.Settings.Torrent.BasePort != 6881 {
		t.Fatalf("Authorization %q, basePort %d", got, out.Settings.Torrent.BasePort)
	}
	if strings.Contains(transcript.String(), "wk_secret") {
		t.Fatal("the key reached the transcript")
	}
}

func TestDecodeReply(t *testing.T) {
	for _, c := range []struct {
		name, body string
		status     int
		want       string
	}{
		{"data", `{"data":{"x":1}}`, 200, ""},
		{"errors only", `{"data":null,"errors":[{"message":"no"}]}`, 200, ""},
		{"neither", `{}`, 200, "q: HTTP 200 no code: not a GraphQL answer"},
		{"forbidden", `{"code":"BROWSER_VERIFICATION_REQUIRED","error":"x"}`, 403, "q: HTTP 403 BROWSER_VERIFICATION_REQUIRED: not a GraphQL answer"},
		{"5xx with data", `{"data":{"x":1}}`, 502, "q: HTTP 502 no code: not a GraphQL answer"},
		{"not json", `<html>`, 502, `q: HTTP 502, undecodable answer "<html>"`},
	} {
		reply := gqlReply{Body: []byte(c.body)}
		err := decodeReply("q", c.status, &reply)
		got := ""
		if err != nil {
			got = err.Error()
		}
		if got != c.want {
			t.Fatalf("%s: err %q, want %q", c.name, got, c.want)
		}
	}
}

// must refuses an answer that holds errors-free null data instead of
// decoding nothing.
func TestMustGuardsNilData(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"data":null,"errors":[]}`)
	}))
	defer srv.Close()
	w := &weaverAPI{base: srv.URL}
	var out struct{}
	err := w.must(context.Background(), "trackerRules", opRules, nil, &out)
	if err == nil || strings.Contains(err.Error(), "unexpected end of JSON input") {
		t.Fatalf("err = %v", err)
	}
	// With no out, an answer with GraphQL errors is the errors.
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"data":null,"errors":[{"message":"refused"}]}`)
	}))
	defer srv2.Close()
	w2 := &weaverAPI{base: srv2.URL}
	if err := w2.must(context.Background(), "x", opRules, nil, nil); err == nil || err.Error() != "x: refused" {
		t.Fatalf("err = %v", err)
	}
}

// The nil guard on its own: a reply without data is an error naming the
// label, and with no out nothing is decoded.
func TestDecodeDataGuardsNilData(t *testing.T) {
	var out struct{}
	if err := decodeData("trackerRules", gqlReply{}, &out); err == nil || err.Error() != "trackerRules: the answer holds no data" {
		t.Fatalf("err = %v", err)
	}
	if err := decodeData("x", gqlReply{}, nil); err != nil {
		t.Fatal(err)
	}
	var got struct{ X int }
	if err := decodeData("x", gqlReply{Data: []byte(`{"X":3}`)}, &got); err != nil || got.X != 3 {
		t.Fatalf("got %+v, err %v", got, err)
	}
}
