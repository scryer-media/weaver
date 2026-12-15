// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package postingrig

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

// nntpServer is one posting-capable e2e-nntp instance as the gate reaches
// it: its name in the gate ("a" or "b"), the host:port its plaintext
// listener is published on, and the login it shares with Weaver.
type nntpServer struct {
	Name string
	Addr string
	User string
	Pass string
}

// nntpConn is one line-oriented NNTP session.
type nntpConn struct {
	conn net.Conn
	r    *bufio.Reader
}

func dialNNTP(ctx context.Context, addr string) (*nntpConn, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	return &nntpConn{conn: conn, r: bufio.NewReaderSize(conn, 64*1024)}, nil
}

func (c *nntpConn) Close() error { return c.conn.Close() }

func (c *nntpConn) writeLine(line string) error {
	_, err := c.conn.Write([]byte(line + "\r\n"))
	return err
}

func (c *nntpConn) readLine() (string, error) {
	line, err := c.r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}

// readStatus reads one status line and splits its code.
func (c *nntpConn) readStatus() (int, string, error) {
	line, err := c.readLine()
	if err != nil {
		return 0, "", err
	}
	return parseStatus(line)
}

func parseStatus(line string) (int, string, error) {
	if len(line) < 3 {
		return 0, line, fmt.Errorf("short NNTP status line %q", line)
	}
	code, err := strconv.Atoi(line[:3])
	if err != nil {
		return 0, line, fmt.Errorf("NNTP status line %q has no code", line)
	}
	return code, strings.TrimSpace(line[3:]), nil
}

// readBlock reads a dot-terminated multi-line block and undoes dot-stuffing.
func (c *nntpConn) readBlock() ([]string, error) {
	var lines []string
	for {
		line, err := c.readLine()
		if err != nil {
			return lines, err
		}
		if line == "." {
			return lines, nil
		}
		lines = append(lines, strings.TrimPrefix(line, "."))
	}
}

// readRawBlock reads a dot-terminated block keeping each line's bytes as
// sent after un-stuffing, CRLF included, so a body is compared byte for byte.
func (c *nntpConn) readRawBlock() ([]byte, error) {
	var out []byte
	for {
		line, err := c.r.ReadBytes('\n')
		if err != nil {
			return out, err
		}
		trimmed := strings.TrimRight(string(line), "\r\n")
		if trimmed == "." {
			return out, nil
		}
		if len(line) > 0 && line[0] == '.' {
			line = line[1:]
		}
		out = append(out, line...)
	}
}

func (c *nntpConn) login(user, pass string) error {
	if err := c.writeLine("AUTHINFO USER " + user); err != nil {
		return err
	}
	code, text, err := c.readStatus()
	if err != nil {
		return err
	}
	if code == 281 {
		return nil
	}
	if code != 381 {
		return fmt.Errorf("AUTHINFO USER answered %d %s", code, text)
	}
	if err := c.writeLine("AUTHINFO PASS " + pass); err != nil {
		return err
	}
	code, text, err = c.readStatus()
	if err != nil {
		return err
	}
	if code != 281 {
		return fmt.Errorf("AUTHINFO PASS answered %d %s", code, text)
	}
	return nil
}

// controlReply is one answer on the control channel.
type controlReply struct {
	Code  int
	Text  string
	Lines []string
}

// dialControl opens a logged-in control channel. It declares MODE CONTROL
// before the greeting is read, so the server lets it in and fires no armed
// greeting, auth or command fault on it: the gate can always clear a fault
// and read back what the server stored.
func (s nntpServer) dialControl(ctx context.Context) (*nntpConn, error) {
	c, err := dialNNTP(ctx, s.Addr)
	if err != nil {
		return nil, fmt.Errorf("nntp-%s control dial: %w", s.Name, err)
	}
	if err := c.writeLine("MODE CONTROL"); err != nil {
		c.Close()
		return nil, err
	}
	// The greeting (or a refused one) comes first; the channel is open once
	// the server says so.
	for {
		line, err := c.readLine()
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("nntp-%s control greeting: %w", s.Name, err)
		}
		if strings.Contains(line, "Control channel") {
			break
		}
	}
	if err := c.login(s.User, s.Pass); err != nil {
		c.Close()
		return nil, fmt.Errorf("nntp-%s control login: %w", s.Name, err)
	}
	return c, nil
}

// control runs one test-control command on a control channel.
func (s nntpServer) control(ctx context.Context, command string) (controlReply, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	c, err := s.dialControl(ctx)
	if err != nil {
		return controlReply{}, err
	}
	defer c.Close()
	if err := c.writeLine(command); err != nil {
		return controlReply{}, err
	}
	code, text, err := c.readStatus()
	if err != nil {
		return controlReply{}, fmt.Errorf("nntp-%s %s: %w", s.Name, command, err)
	}
	reply := controlReply{Code: code, Text: text}
	if code == 290 && controlAnswersBlock(command, text) {
		reply.Lines, err = c.readBlock()
		if err != nil {
			return reply, fmt.Errorf("nntp-%s %s block: %w", s.Name, command, err)
		}
	}
	_ = c.writeLine("QUIT")
	return reply, nil
}

// controlAnswersBlock reports whether a 290 answer to the command is
// followed by a dot-terminated block.
func controlAnswersBlock(command, text string) bool {
	upper := strings.ToUpper(strings.TrimSpace(command))
	switch {
	case strings.HasPrefix(upper, "EVENTS"), upper == "FAULT LIST", upper == "LIMIT":
		return true
	}
	return strings.HasSuffix(text, "follow")
}

// mustControl runs a control command and wants a 290.
func (s nntpServer) mustControl(ctx context.Context, command string) (controlReply, error) {
	reply, err := s.control(ctx, command)
	if err != nil {
		return reply, err
	}
	if reply.Code != 290 {
		return reply, fmt.Errorf("nntp-%s %q answered %d %s", s.Name, command, reply.Code, reply.Text)
	}
	return reply, nil
}

// postingMetrics is METRICS POSTING.
type postingMetrics struct {
	PostCommands  int64            `json:"post_commands"`
	IHaveCommands int64            `json:"ihave_commands"`
	Sent340       int64            `json:"sent_340"`
	Sent335       int64            `json:"sent_335"`
	Accepted      int64            `json:"accepted"`
	Stored        int64            `json:"stored"`
	Refused       map[string]int64 `json:"refused"`
	FaultsFired   map[string]int64 `json:"faults_fired"`
	BytesReceived int64            `json:"bytes_received"`
	Duplicates    int64            `json:"duplicates"`
}

// connectionMetrics is METRICS CONNECTIONS.
type connectionMetrics struct {
	Attempted  int64 `json:"attempted"`
	Accepted   int64 `json:"accepted"`
	Rejected   int64 `json:"rejected"`
	Active     int64 `json:"active"`
	PeakActive int64 `json:"peak_active"`
}

func (s nntpServer) postingMetrics(ctx context.Context) (postingMetrics, string, error) {
	var m postingMetrics
	reply, err := s.mustControl(ctx, "METRICS POSTING")
	if err != nil {
		return m, "", err
	}
	return m, reply.Text, json.Unmarshal([]byte(reply.Text), &m)
}

func (s nntpServer) connectionMetrics(ctx context.Context) (connectionMetrics, error) {
	var m connectionMetrics
	reply, err := s.mustControl(ctx, "METRICS CONNECTIONS")
	if err != nil {
		return m, err
	}
	return m, json.Unmarshal([]byte(reply.Text), &m)
}

// events reads the whole posting event log (the server keeps 1024).
func (s nntpServer) events(ctx context.Context) ([]postingEvent, []string, error) {
	reply, err := s.mustControl(ctx, "EVENTS 1024")
	if err != nil {
		return nil, nil, err
	}
	out := make([]postingEvent, 0, len(reply.Lines))
	for _, line := range reply.Lines {
		event, err := parseEvent(line)
		if err != nil {
			return out, reply.Lines, fmt.Errorf("nntp-%s event %q: %w", s.Name, line, err)
		}
		event.Server = s.Name
		out = append(out, event)
	}
	return out, reply.Lines, nil
}

// reset puts the server back to its start settings: faults, limits,
// propagation holds and stalls cleared, posting and chaos as started, the
// counters and event log emptied.
func (s nntpServer) reset(ctx context.Context) error {
	for _, command := range []string{"RESET", "CHAOS off", "LIMIT OFF", "POSTING default", "METRICS RESET"} {
		if _, err := s.mustControl(ctx, command); err != nil {
			return err
		}
	}
	return nil
}

// probe asks a control only a posting-capable e2e-nntp answers.
func (s nntpServer) probe(ctx context.Context) error {
	reply, err := s.control(ctx, "METRICS POSTING")
	if err != nil {
		return err
	}
	if reply.Code != 290 || !strings.HasPrefix(reply.Text, "{") {
		return fmt.Errorf("nntp-%s answered METRICS POSTING with %d %s", s.Name, reply.Code, reply.Text)
	}
	reply, err = s.control(ctx, "POSTING")
	if err != nil {
		return err
	}
	if reply.Code != 290 {
		return fmt.Errorf("nntp-%s answered POSTING with %d %s", s.Name, reply.Code, reply.Text)
	}
	return nil
}

// article is one stored article as a reader sees it.
type article struct {
	MessageID string
	Header    []byte // header lines, CRLF each
	Body      []byte // body lines, CRLF each, dot-stuffing undone
}

// fetchArticles reads each Message-ID with ARTICLE on one session. A
// missing article is left out of the map.
func (s nntpServer) fetchArticles(ctx context.Context, ids []string) (map[string]article, error) {
	out := make(map[string]article, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	c, err := s.dialControl(ctx)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	for _, id := range ids {
		if err := c.writeLine("ARTICLE " + bracket(id)); err != nil {
			return out, err
		}
		code, text, err := c.readStatus()
		if err != nil {
			return out, err
		}
		if code == 430 {
			continue
		}
		if code != 220 {
			return out, fmt.Errorf("nntp-%s ARTICLE %s answered %d %s", s.Name, id, code, text)
		}
		raw, err := c.readRawBlock()
		if err != nil {
			return out, err
		}
		header, body := splitArticle(raw)
		out[unbracket(id)] = article{MessageID: unbracket(id), Header: header, Body: body}
	}
	_ = c.writeLine("QUIT")
	return out, nil
}

func splitArticle(raw []byte) (header, body []byte) {
	text := string(raw)
	if i := strings.Index(text, "\r\n\r\n"); i >= 0 {
		return []byte(text[:i+2]), []byte(text[i+4:])
	}
	if i := strings.Index(text, "\n\n"); i >= 0 {
		return []byte(text[:i+1]), []byte(text[i+2:])
	}
	return raw, nil
}

func bracket(id string) string {
	id = strings.TrimSpace(id)
	if strings.HasPrefix(id, "<") {
		return id
	}
	return "<" + id + ">"
}

func unbracket(id string) string {
	return strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(id), "<"), ">")
}

// headerNames lists the header field names of an article, in order.
func headerNames(header []byte) []string {
	var names []string
	for _, line := range strings.Split(string(header), "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" || line[0] == ' ' || line[0] == '\t' {
			continue
		}
		if name, _, ok := strings.Cut(line, ":"); ok {
			names = append(names, name)
		}
	}
	return names
}
