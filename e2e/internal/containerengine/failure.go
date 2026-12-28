// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package containerengine

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
)

// FailureCause is why an engine command failed.
type FailureCause int

const (
	// FailureOther is any cause that is not one of the others: the engine
	// answered and refused, or the command itself failed.
	FailureOther FailureCause = iota
	// FailureTransport is the client's connection to the engine API lost or
	// never made. The engine may or may not have done the work.
	FailureTransport
	// FailureDeadline is the command killed when its context's deadline
	// passed. The engine may still finish the work.
	FailureDeadline
)

func (c FailureCause) String() string {
	switch c {
	case FailureOther:
		return "other"
	case FailureTransport:
		return "engine API transport"
	case FailureDeadline:
		return "deadline"
	}
	return fmt.Sprintf("FailureCause(%d)", int(c))
}

// CommandError is a failed engine command with its cause. It reads as the
// error it wraps.
type CommandError struct {
	Cause FailureCause
	Err   error
}

func (e *CommandError) Error() string { return e.Err.Error() }
func (e *CommandError) Unwrap() error { return e.Err }

// ClassifyFailure gives a failed engine command its cause. ctx is the context
// the command ran under and output is what it printed, when err does not
// already carry it. This is the only place engine output is read for a cause;
// callers use CauseOf. A nil err stays nil.
func ClassifyFailure(ctx context.Context, err error, output string) error {
	if err == nil {
		return nil
	}
	cause := FailureOther
	switch {
	// A command killed at its deadline reports only the signal.
	case errors.Is(ctx.Err(), context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded):
		cause = FailureDeadline
	case isAPITransportMessage(err.Error()), isAPITransportMessage(output):
		cause = FailureTransport
	}
	return &CommandError{Cause: cause, Err: err}
}

// CauseOf is the cause ClassifyFailure gave err, through any wrapping. An
// error it never saw is FailureOther.
func CauseOf(err error) FailureCause {
	var failure *CommandError
	if errors.As(err, &failure) {
		return failure.Cause
	}
	return FailureOther
}

// isAPITransportMessage reports whether an engine command failed on the
// client's connection to the engine API rather than on anything a container
// did. The docker API client, which compose and the podman machine socket
// both go through, prefixes a transport failure with "error during connect",
// or says it cannot connect to the daemon when the socket refuses it; a
// dropped engine socket otherwise shows as an EOF, reset or broken pipe on
// the socket path.
func isAPITransportMessage(message string) bool {
	message = strings.ToLower(message)
	if strings.Contains(message, "error during connect") ||
		strings.Contains(message, "cannot connect to the docker daemon") {
		return true
	}
	if !strings.Contains(message, ".sock") {
		return false
	}
	for _, marker := range []string{": eof", "unexpected eof", "connection reset by peer", "broken pipe"} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}

// MaxTransientRetries bounds how often a call is repeated after a transient
// engine failure. A third failure in a row is not transient.
const MaxTransientRetries = 2

// RetryIdempotent runs an engine call and repeats it when the engine API
// dropped it, at most MaxTransientRetries times. The dropped call may have
// taken effect, so call must leave the same state however often it runs. No
// other cause is retried. call returns an error ClassifyFailure has seen.
func RetryIdempotent(what string, call func() error) error {
	for attempt := 1; ; attempt++ {
		err := call()
		if err == nil {
			return nil
		}
		switch CauseOf(err) {
		case FailureTransport:
			if attempt > MaxTransientRetries {
				return err
			}
			log.Printf("container engine API dropped %s; retrying (attempt %d/%d): %v", what, attempt, MaxTransientRetries, err)
		case FailureDeadline, FailureOther:
			return err
		}
	}
}
