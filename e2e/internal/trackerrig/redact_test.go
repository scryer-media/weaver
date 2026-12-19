// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// samplePasskey is a passkey only these tests register.
const samplePasskey = "SampleRedactPasskey0000000000042"

// sampleClientKey is the client's tracker key= value in the samples.
const sampleClientKey = "C0FFEE42"

func assertNoSecret(t *testing.T, where, text string, secrets ...string) {
	t.Helper()
	for _, s := range secrets {
		for _, form := range []string{s, url.QueryEscape(s), strings.ToLower(s)} {
			if strings.Contains(text, form) {
				t.Fatalf("%s still holds %q: %s", where, form, text)
			}
		}
	}
}

func TestRedactURLForms(t *testing.T) {
	// Not registered: the URL form alone must hide the path secret.
	const unit3dKey = "u3dUnregisteredPasskey0000000077"
	const ocelotKey = "0123456789abcdef0123456789abcdef"
	cases := []struct {
		name, raw, wantPrefix string
		keep                  []string
		secrets               []string
	}{
		{"UNIT3D", "http://unit3d-proxy:6969/announce/" + unit3dKey + "?info_hash=%AA%BB&key=" + sampleClientKey + "&event=started&left=0",
			"http://unit3d-proxy:6969/announce/" + redactedMarker + "?", []string{"event=started", "left=0", "key=" + redactedMarker}, []string{unit3dKey, sampleClientKey}},
		{"Gazelle/Ocelot", "http://10.89.0.7:34000/" + ocelotKey + "/announce?peer_id=-qB5000-x&key=" + sampleClientKey + "&uploaded=5",
			"http://10.89.0.7:34000/" + redactedMarker + "/announce?", []string{"uploaded=5"}, []string{ocelotKey, sampleClientKey}},
		{"query passkey", "https://tracker.test:443/announce.php?passkey=" + unit3dKey + "&torrent_pass=" + ocelotKey + "&event=stopped",
			"https://tracker.test:443/" + redactedMarker + "?", []string{"event=stopped"}, []string{unit3dKey, ocelotKey}},
		{"announce line", "/announce/" + unit3dKey + "?event=completed&key=" + sampleClientKey,
			"/announce/" + redactedMarker + "?", []string{"event=completed"}, []string{unit3dKey, sampleClientKey}},
		{"Ocelot line", "/" + ocelotKey + "/announce?event=started",
			"/" + redactedMarker + "/announce?", []string{"event=started"}, []string{ocelotKey}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := redactURL(tc.raw)
			assertNoSecret(t, "redactURL", got, tc.secrets...)
			if !strings.HasPrefix(got, tc.wantPrefix) {
				t.Fatalf("redactURL = %q, want prefix %q", got, tc.wantPrefix)
			}
			for _, k := range tc.keep {
				if !strings.Contains(got, k) {
					t.Fatalf("redactURL = %q, want it to keep %q", got, k)
				}
			}
		})
	}
}

func TestRedactTextRegistered(t *testing.T) {
	registerSecret("sample", samplePasskey)
	text := "announce to http://h:1/announce/" + samplePasskey + " failed; escaped " + url.QueryEscape(samplePasskey) +
		` json {"uri":"/x?info_hash=1&key=` + sampleClientKey + `&event=started"} {"passkey": "` + "anyUnregisteredValue123" + `"}`
	got := redactText(text)
	assertNoSecret(t, "redactText", got, samplePasskey, sampleClientKey, "anyUnregisteredValue123")
	if !strings.Contains(got, "event=started") {
		t.Fatalf("redactText dropped a plain value: %s", got)
	}
	if keyText(samplePasskey) != "sample "+redactedMarker {
		t.Fatalf("keyText = %q", keyText(samplePasskey))
	}
	if got := keyText("someOtherKey0000"); strings.Contains(got, "someOther") {
		t.Fatalf("keyText leaks an unregistered key: %q", got)
	}
}

// TestEvidenceWritersRedact runs every evidence writer over a sample that
// holds the passkey and the client key, then greps everything written.
func TestEvidenceWritersRedact(t *testing.T) {
	registerSecret("sample", samplePasskey)
	dir := t.TempDir()
	src := t.TempDir()
	announce := "http://unit3d-proxy:6969/announce/" + samplePasskey
	line := "/announce/" + samplePasskey + "?info_hash=x&key=" + sampleClientKey + "&event=started"

	// writeJSON: tracker log lines, a table row and a nested result.
	lines := []announceLine{{Time: time.Unix(0, 0), Action: "announce", Key: samplePasskey, Event: "started", Raw: `{"uri":"` + line + `"}`}}
	if err := writeJSON(filepath.Join(dir, "announces.json"), redactAnnounces(lines)); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(dir, "table.json"), []tableAnnounce{{ID: 1, Passkey: samplePasskey}}); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(dir, "result.json"), map[string]any{"announce": announce, "keys": map[string]string{"client": samplePasskey}, "line": line}); err != nil {
		t.Fatal(err)
	}
	// writeRedacted: a container log.
	if err := writeRedacted(filepath.Join(dir, "container.log"), []byte("2026 tracker "+announce+" error\n"+line+"\n")); err != nil {
		t.Fatal(err)
	}
	// copyRedacted: a capture and a .torrent, which must stay bencoded.
	capture := filepath.Join(src, "sniff.jsonl")
	if err := os.WriteFile(capture, []byte(`{"kind":"http","request":"GET `+line+` HTTP/1.1"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := copyRedacted(capture, filepath.Join(dir, "capture", "sniff.jsonl")); err != nil {
		t.Fatal(err)
	}
	torrent := []byte("d8:announce" + strconv.Itoa(len(announce)) + ":" + announce + "4:infod4:name1:xee")
	if err := os.WriteFile(filepath.Join(src, "client.torrent"), torrent, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := copyRedacted(filepath.Join(src, "client.torrent"), filepath.Join(dir, "rig", "client.torrent")); err != nil {
		t.Fatal(err)
	}
	// The GraphQL transcript writer.
	var transcript bytes.Buffer
	if _, err := io.WriteString(redactingWriter{&transcript}, `{"answer":{"trackers":["`+announce+`"]}}`+"\n"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "graphql.jsonl"), transcript.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	// logf to stderr.
	stderr := os.Stderr
	rd, wr, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = wr
	logf("announcing to %s with %s", announce, line)
	os.Stderr = stderr
	wr.Close()
	logged, _ := io.ReadAll(rd)
	assertNoSecret(t, "logf", string(logged), samplePasskey, sampleClientKey)

	var seen int
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		seen++
		assertNoSecret(t, path, string(raw), samplePasskey, sampleClientKey)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if seen != 7 {
		t.Fatalf("checked %d files, want 7", seen)
	}
	got, _ := os.ReadFile(filepath.Join(dir, "rig", "client.torrent"))
	if len(got) != len(torrent) || !bytes.HasPrefix(got, []byte("d8:announce"+strconv.Itoa(len(announce))+":http://unit3d-proxy:6969/announce/")) {
		t.Fatalf("redacted .torrent is not the same bencoding: %q", got)
	}
	ann, _ := os.ReadFile(filepath.Join(dir, "announces.json"))
	if !strings.Contains(string(ann), `"role": "sample"`) {
		t.Fatalf("announces.json lost the key's role: %s", ann)
	}
}
