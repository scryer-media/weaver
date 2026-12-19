// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package trackerrig

import (
	"bytes"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// redactedMarker stands in for every passkey, path secret and secret query
// value the rig writes to a log, stdout or an evidence file. The rig's checks
// keep the real values in memory and in its own working files under the run
// dir (state.json, the .torrent files the clients load); nothing it writes for
// a reader carries them.
const redactedMarker = "<redacted>"

// secrets are the passkeys the rig minted or loaded from its state, with the
// role each belongs to.
var secrets = struct {
	sync.RWMutex
	role map[string]string
	// byLength lists every form (raw and escaped), longest first, so a key
	// that holds another is replaced whole.
	byLength []string
}{role: map[string]string{}}

// registerSecret records a passkey so every later write redacts it. Values
// shorter than 8 bytes are not secrets the rig mints and are ignored, so an
// empty or placeholder key cannot blank unrelated text.
func registerSecret(role, value string) {
	if len(value) < 8 {
		return
	}
	secrets.Lock()
	defer secrets.Unlock()
	if _, ok := secrets.role[value]; ok {
		return
	}
	secrets.role[value] = role
	forms := map[string]bool{value: true, url.PathEscape(value): true, url.QueryEscape(value): true}
	for _, f := range secrets.byLength {
		forms[f] = true
	}
	secrets.byLength = secrets.byLength[:0]
	for f := range forms {
		secrets.byLength = append(secrets.byLength, f)
	}
	sort.Slice(secrets.byLength, func(i, j int) bool {
		if len(secrets.byLength[i]) != len(secrets.byLength[j]) {
			return len(secrets.byLength[i]) > len(secrets.byLength[j])
		}
		return secrets.byLength[i] < secrets.byLength[j]
	})
}

// registerSecrets records every key of a role map.
func registerSecrets(keys map[string]string) {
	for role, key := range keys {
		registerSecret(role, key)
	}
}

// secretRole names the role a registered passkey belongs to.
func secretRole(value string) (string, bool) {
	secrets.RLock()
	defer secrets.RUnlock()
	role, ok := secrets.role[value]
	return role, ok
}

// keyText is how a passkey appears in a check's detail: its role when the rig
// registered it, else the marker and its length.
func keyText(key string) string {
	if key == "" {
		return "(none)"
	}
	if role, ok := secretRole(key); ok {
		return role + " " + redactedMarker
	}
	return redactedMarker + " (" + strconv.Itoa(len(key)) + " chars)"
}

// secretQueryNames are query parameters whose value is a credential: the
// account passkey forms trackers take, and the client's tracker key.
var secretQueryNames = map[string]bool{
	"passkey": true, "torrent_pass": true, "torrentpass": true, "authkey": true,
	"auth": true, "key": true, "pk": true, "secret": true, "token": true, "apikey": true,
}

// secretQuery finds a secret query value in free text: after ?, & or the
// & that JSON encoding writes for &.
var secretQuery = regexp.MustCompile(`(?i)((?:[?&]|\\u0026)(?:passkey|torrent_pass|torrentpass|authkey|auth|key|pk|secret|token|apikey)=)[^&\s"'\\<>]*`)

// secretField finds a passkey held in a JSON field ("passkey": "...").
var secretField = regexp.MustCompile(`("(?:passkey|torrent_pass|torrentpass|authkey)"\s*:\s*")[^"]*(")`)

// trackerWords are path segments that name an endpoint, never a secret.
var trackerWords = map[string]bool{
	"announce": true, "scrape": true, "health": true, "ping": true, "update": true, "report": true, "api": true,
}

// redactURL writes a tracker URL, or an announce request line (path and
// query only), as scheme, host and port with the marker in place of every
// path segment that is not an endpoint word and of every secret query value.
// Other query values (event, uploaded, left, ...) are kept.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme == "" && !strings.HasPrefix(raw, "/")) {
		return redactText(raw)
	}
	var b strings.Builder
	if u.Scheme != "" {
		b.WriteString(u.Scheme + "://" + u.Host)
	}
	segments := strings.Split(strings.Trim(u.EscapedPath(), "/"), "/")
	for _, s := range segments {
		if s == "" {
			continue
		}
		b.WriteByte('/')
		if trackerWords[strings.ToLower(s)] {
			b.WriteString(s)
		} else {
			b.WriteString(redactedMarker)
		}
	}
	if u.Path == "" || strings.HasSuffix(u.Path, "/") {
		b.WriteByte('/')
	}
	if u.RawQuery != "" {
		parts := strings.Split(u.RawQuery, "&")
		for i, p := range parts {
			name, _, ok := strings.Cut(p, "=")
			if ok && secretQueryNames[strings.ToLower(name)] {
				parts[i] = name + "=" + redactedMarker
			}
		}
		b.WriteString("?" + strings.Join(parts, "&"))
	}
	return b.String()
}

// redactText replaces every registered passkey, in any of its forms, and
// every secret query value with the marker.
func redactText(s string) string {
	secrets.RLock()
	forms := secrets.byLength
	secrets.RUnlock()
	for _, f := range forms {
		s = strings.ReplaceAll(s, f, redactedMarker)
	}
	s = secretField.ReplaceAllString(s, "${1}"+redactedMarker+"${2}")
	return secretQuery.ReplaceAllString(s, "${1}"+redactedMarker)
}

func redactBytes(b []byte) []byte {
	return []byte(redactText(string(b)))
}

// redactSameLength replaces every registered passkey with filler of its own
// length, for bencoded files whose length prefixes must stay true.
func redactSameLength(b []byte) []byte {
	secrets.RLock()
	forms := secrets.byLength
	secrets.RUnlock()
	for _, f := range forms {
		b = bytes.ReplaceAll(b, []byte(f), bytes.Repeat([]byte("X"), len(f)))
	}
	return b
}

// writeRedacted writes an evidence file with every secret redacted.
func writeRedacted(path string, raw []byte) error {
	return os.WriteFile(path, redactBytes(raw), 0o644)
}

// copyRedacted copies a log or capture into the evidence with every secret
// redacted. A .torrent keeps its bencoding: its passkeys become filler of the
// same length.
func copyRedacted(src, dst string) error {
	raw, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	if strings.HasSuffix(dst, ".torrent") {
		return os.WriteFile(dst, redactSameLength(raw), 0o644)
	}
	return writeRedacted(dst, raw)
}

// redactingWriter redacts each write; a transcript writes one line per call.
type redactingWriter struct{ w io.Writer }

func (r redactingWriter) Write(p []byte) (int, error) {
	if _, err := r.w.Write(redactBytes(p)); err != nil {
		return 0, err
	}
	return len(p), nil
}

// redactAnnounces is the written form of tracker log lines: the key becomes
// the role it belongs to and the marker, and the raw line is redacted.
func redactAnnounces(lines []announceLine) []announceLine {
	out := make([]announceLine, len(lines))
	for i, l := range lines {
		if l.Key != "" {
			l.Role, _ = secretRole(l.Key)
			l.Key = redactedMarker
		}
		l.Raw = redactText(l.Raw)
		out[i] = l
	}
	return out
}
