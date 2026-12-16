// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

func runSniff(args []string) error {
	fs := flag.NewFlagSet("sniff", flag.ContinueOnError)
	out := fs.String("out", "", "append JSON lines here as well as stdout")
	portsFlag := fs.String("ports", "", "comma-separated TCP ports to follow (empty = all)")
	httpFlag := fs.String("http-ports", "", "comma-separated tracker HTTP ports whose requests and answers are decoded")
	swarm := fs.Bool("swarm", false, "also report every flow opened or answered, KRPC message types, ut_pex added peers and ut_metadata messages (the public swarm gate)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ports, err := parsePorts(*portsFlag)
	if err != nil {
		return err
	}
	httpPorts, err := parsePorts(*httpFlag)
	if err != nil {
		return err
	}
	// The file is the evidence: it is written first, and a failed write ends
	// the sniffer (the smoke then finds no final stats line and fails).
	// stdout is a convenience copy.
	var file *os.File
	if *out != "" {
		f, err := os.OpenFile(*out, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		file = f
	}
	var mu sync.Mutex
	emit := func(ev sniffEvent) {
		line, err := json.Marshal(ev)
		if err != nil {
			fmt.Fprintf(os.Stderr, "sniff: encode event: %v\n", err)
			os.Exit(2)
		}
		line = append(line, '\n')
		mu.Lock()
		defer mu.Unlock()
		if file != nil {
			if _, err := file.Write(line); err != nil {
				fmt.Fprintf(os.Stderr, "sniff: write %s: %v\n", *out, err)
				os.Exit(2)
			}
		}
		_, _ = os.Stdout.Write(line)
	}
	// capture emits "start" itself, once the socket is open.
	s := newSniffer(ports, emit)
	s.swarm = *swarm
	for _, p := range httpPorts {
		s.httpPorts[p] = true
	}
	return capture(s)
}

func parsePorts(raw string) ([]uint16, error) {
	var ports []uint16
	for _, item := range strings.Split(raw, ",") {
		if item = strings.TrimSpace(item); item == "" {
			continue
		}
		n, err := strconv.ParseUint(item, 10, 16)
		if err != nil {
			return nil, fmt.Errorf("bad port %q", item)
		}
		ports = append(ports, uint16(n))
	}
	return ports, nil
}
