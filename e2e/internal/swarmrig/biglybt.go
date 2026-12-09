// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package swarmrig

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// BiglyBT runs headless with its telnet UI (uis/.../ui/telnet/UI.java): the
// image starts `com.biglybt.ui.Main --ui=telnet` with azureus.config.path
// pointing at a directory the run writes biglybt.config into before the
// container starts. The telnet console listens on Telnet_iPort and takes
// connections from Telnet_sAllowedHosts only (default "127.0.0.1,titan"),
// without a login unless the multi-user property is set, so the rig talks to
// it from inside its own container (`exec` and bash's /dev/tcp), never
// through the network.

// biglyConfig is the bencoded biglybt.config the container starts with
// (ConfigurationManager reads it with FileUtil.readResilientConfigFile).
// Booleans are stored as integers, as BiglyBT stores them.
func biglyConfig() map[string]any {
	return map[string]any{
		"TCP.Listen.Port":         int64(biglyPort),
		"UDP.Listen.Port":         int64(biglyPort),
		"UDP.NonData.Listen.Port": int64(biglyPort),
		"Telnet_iPort":            int64(telnetPort),
		"Telnet_sAllowedHosts":    "127.0.0.1",
		"Default save path":       "/downloads",
		"max active torrents":     int64(16),
		// Its DHT is BiglyBT's own (com.biglybt.plugin.dht), not the
		// BEP 5 mainline DHT, so it takes no part in the DHT check, and new
		// downloads do not take peers from it.
		"Peer Source Selection Default.DHT": int64(0),
		// The `xml` command's per-peer and per-file sections
		// (StatsWriterImpl).
		"Stats Export Peer Details": int64(1),
		"Stats Export File Details": int64(1),
		"update.start":              int64(0),
		"update.periodic":           int64(0),
		// Encryption allowed, not required (ConfigurationDefaults).
		"network.transport.encrypted.require": int64(0),
	}
}

// writeBiglyConfig writes the config into the directory mounted at the
// container's config path.
func writeBiglyConfig(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "biglybt.config"), Encode(biglyConfig()), 0o644)
}

type bigly struct {
	container string
	ip        string
	dir       string // run directory mounted at /downloads
}

// console sends commands to the telnet console from inside the container,
// then `quit`, and answers what it printed until it closed the connection.
func (b *bigly) console(ctx context.Context, commands ...string) (string, error) {
	script := fmt.Sprintf(`exec 3<>/dev/tcp/127.0.0.1/%d && cat >&3 && cat <&3`, telnetPort)
	in := strings.Join(append(commands, "quit"), "\n") + "\n"
	out, err := execIn(ctx, b.container, []byte(in), "bash", "-c", script)
	return string(out), err
}

// biglyHash is how the console names a torrent (TorrentUtils
// .nicePrintTorrentHash(torrent, true)): upper-case hex.
func biglyHash(hash string) string { return strings.ToUpper(hash) }

func (b *bigly) add(ctx context.Context, torrentInContainer, saveDir string) error {
	out, err := b.console(ctx, fmt.Sprintf("add -o %s %s", saveDir, torrentInContainer))
	if err != nil {
		return err
	}
	if !strings.Contains(out, "added") {
		return fmt.Errorf("biglybt add %s: %s", torrentInContainer, strings.TrimSpace(out))
	}
	return nil
}

func (b *bigly) command(ctx context.Context, verb, hash string) error {
	_, err := b.console(ctx, fmt.Sprintf("%s hash %s", verb, biglyHash(hash)))
	return err
}

// biglyDownload is one DOWNLOAD of the `xml` command.
type biglyDownload struct {
	Hash       string
	Status     string
	Completed  int64 // per mille
	Downloaded int64
	Uploaded   int64
	HashFails  int64
	Peers      []biglyPeer
}

type biglyPeer struct {
	IP         string
	Downloaded int64
	Uploaded   int64
}

func (b *bigly) downloads(ctx context.Context) ([]biglyDownload, error) {
	out, err := b.console(ctx, "xml")
	if err != nil {
		return nil, err
	}
	return parseBiglyXML(out), nil
}

func (b *bigly) download(ctx context.Context, hash string) (*biglyDownload, error) {
	list, err := b.downloads(ctx)
	if err != nil {
		return nil, err
	}
	for i := range list {
		if list[i].Hash == biglyHash(hash) {
			return &list[i], nil
		}
	}
	return nil, nil
}

var (
	biglyDownloadRe = regexp.MustCompile(`(?s)<DOWNLOAD>(.*?)</DOWNLOAD>`)
	biglyPeerRe     = regexp.MustCompile(`(?s)<PEER>(.*?)</PEER>`)
	biglyRawRe      = regexp.MustCompile(`(?s)<RAW>\s*(-?\d+)\s*</RAW>`)
)

// biglyTag is the text of the first <tag> in block, or its <RAW> value when
// it is a raw/cooked pair (StatsWriterImpl.writeRawCookedTag).
func biglyTag(block, tag string) string {
	start := strings.Index(block, "<"+tag+">")
	if start < 0 {
		return ""
	}
	rest := block[start+len(tag)+2:]
	end := strings.Index(rest, "</"+tag+">")
	if end < 0 {
		return ""
	}
	inner := rest[:end]
	if m := biglyRawRe.FindStringSubmatch(inner); m != nil {
		return m[1]
	}
	return strings.TrimSpace(inner)
}

func biglyInt(block, tag string) int64 {
	n, _ := strconv.ParseInt(biglyTag(block, tag), 10, 64)
	return n
}

// parseBiglyXML reads the `xml` command's DOWNLOAD blocks: hash, status,
// completion, byte counts, hash failures and, with Stats Export Peer Details
// on, each peer's address and bytes.
func parseBiglyXML(text string) []biglyDownload {
	var out []biglyDownload
	for _, m := range biglyDownloadRe.FindAllStringSubmatch(text, -1) {
		block := m[1]
		d := biglyDownload{
			Hash:      biglyTag(block, "HASH"),
			Status:    biglyTag(block, "DOWNLOAD_STATUS"),
			Completed: biglyInt(block, "COMPLETED"),
			HashFails: biglyInt(block, "HASH_FAILS"),
		}
		peersAt := strings.Index(block, "<PEERS>")
		head := block
		if peersAt >= 0 {
			head = block[:peersAt]
			for _, p := range biglyPeerRe.FindAllStringSubmatch(block[peersAt:], -1) {
				d.Peers = append(d.Peers, biglyPeer{IP: biglyTag(p[1], "IP"), Downloaded: biglyInt(p[1], "DOWNLOADED"), Uploaded: biglyInt(p[1], "UPLOADED")})
			}
		}
		d.Downloaded = biglyInt(head, "DOWNLOADED")
		d.Uploaded = biglyInt(head, "UPLOADED")
		out = append(out, d)
	}
	return out
}
