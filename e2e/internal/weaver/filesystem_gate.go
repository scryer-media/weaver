// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/containerengine"
)

const filesystemGateLabel = "org.scryer-media.weaver.fs-fixture-run"
const filesystemGateState = "filesystem-resource"

// The gate's cargo download cache and build folder outlive each run, so a run
// rebuilds only what changed instead of every crate. Cargo locks both against
// a concurrent run, and the fixture empties the build folder past its bound.
const (
	filesystemCargoHomeVolume   = "weaver-e2e-fs-cargo-home"
	filesystemCargoTargetVolume = "weaver-e2e-fs-cargo-target"
)

type filesystemEngineRun func(context.Context, bool, ...string) (string, error)

func runFilesystemEngine(ctx context.Context, capture bool, args ...string) (string, error) {
	cmd := containerengine.CommandContext(ctx, args...)
	// A killed client can leave a plugin process holding its stderr.
	cmd.WaitDelay = 5 * time.Second
	stderr := &tailBuffer{limit: 64 * 1024}
	cmd.Stderr = io.MultiWriter(os.Stderr, stderr)
	if capture {
		out, err := cmd.Output()
		return strings.TrimSpace(string(out)), containerengine.ClassifyFailure(ctx, err, stderr.String())
	}
	cmd.Stdout = os.Stdout
	return "", containerengine.ClassifyFailure(ctx, cmd.Run(), stderr.String())
}

func cmdFilesystem() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	return runFilesystemGate(ctx, filepath.Dir(e2eDir()), localRunDir(), runFilesystemEngine)
}

// Both refusal profiles run inside one isolated Linux container. Its exit code
// covers the controls and every selected storage/delivery regression.
func runFilesystemGate(ctx context.Context, root, runDir string, run filesystemEngineRun) (result error) {
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return err
	}
	scratch, err := os.MkdirTemp(runDir, "weaver-fs-fixture-")
	if err != nil {
		return err
	}
	defer os.Remove(scratch)
	runID := filepath.Base(scratch)
	ownershipFile, err := os.OpenFile(filepath.Join(runDir, filesystemGateState), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("reserve filesystem ownership record (use a separate E2E_RUN_DIR for concurrent runs): %w", err)
	}
	_, writeErr := ownershipFile.WriteString(runID)
	if err := errors.Join(writeErr, ownershipFile.Close()); err != nil {
		return err
	}
	defer func() { result = errors.Join(result, cleanupFilesystemGate(runDir, run)) }()

	toolchain, err := os.ReadFile(filepath.Join(root, "rust-toolchain.toml"))
	if err != nil {
		return err
	}
	channel := parseRustToolchainChannel(string(toolchain))
	if channel == "" {
		return errors.New("filesystem gate requires the repository's pinned Rust toolchain")
	}
	image := "weaver-fs-fixture:" + runID
	if _, err := run(ctx, false, "buildx", "build", "--load", "--build-arg", "WEAVER_IMAGE=rust:"+channel+"-bookworm",
		"-t", image, filepath.Join(root, "e2e", "services", "filesystem")); err != nil {
		return fmt.Errorf("build filesystem fixture: %w", err)
	}
	if _, err := run(ctx, false, "create", "--name", runID, "--label", filesystemGateLabel+"="+runID,
		"--device", "/dev/fuse", "--cap-add", "SYS_ADMIN",
		"--security-opt", "apparmor=unconfined", "--security-opt", "label=disable",
		"--mount", "type=bind,source="+root+",target=/workspace,readonly",
		"--mount", "type=volume,source="+filesystemCargoHomeVolume+",target=/cache/cargo-home",
		"--mount", "type=volume,source="+filesystemCargoTargetVolume+",target=/cache/cargo-target",
		"--entrypoint", "python3", image, "/fs-fixture/regressions.py"); err != nil {
		return fmt.Errorf("create filesystem fixture: %w", err)
	}
	if _, err := run(ctx, false, "start", runID); err != nil {
		return fmt.Errorf("start filesystem fixture: %w", err)
	}
	if _, err := run(ctx, false, "logs", "--follow", runID); err != nil {
		return fmt.Errorf("stream filesystem regressions: %w", err)
	}
	state, err := run(ctx, true, "inspect", "--format", "{{.State.Running}} {{.State.ExitCode}}", runID)
	if err != nil {
		return fmt.Errorf("inspect filesystem result: %w", err)
	}
	if state != "false 0" {
		return fmt.Errorf("filesystem gate failed (running, exit code): %s", state)
	}
	return nil
}

func cleanupFilesystemGateAt(runDir string) error {
	return cleanupFilesystemGate(runDir, runFilesystemEngine)
}

// Use a fresh context for teardown after cancellation. Record ownership before
// creation so the parent can recover even if the child dies during create.
func cleanupFilesystemGate(runDir string, run filesystemEngineRun) error {
	statePath := filepath.Join(runDir, filesystemGateState)
	raw, err := os.ReadFile(statePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	runID := string(raw)
	if !strings.HasPrefix(runID, "weaver-fs-fixture-") || filepath.Base(runID) != runID || strings.ContainsAny(runID, " \t\r\n") {
		return fmt.Errorf("invalid filesystem fixture ownership record %q", runID)
	}
	if err := removeOwnedFilesystemContainers(runID, run); err != nil {
		return err
	}
	ctx, cancel := filesystemTeardownContext()
	defer cancel()
	image := "weaver-fs-fixture:" + runID
	imageID, err := run(ctx, true, "image", "ls", "-q", image)
	if err != nil {
		return err
	}
	if imageID != "" {
		if _, err := run(ctx, false, "image", "rm", image); err != nil {
			return fmt.Errorf("remove filesystem image: %w", err)
		}
	}
	if err := os.Remove(filepath.Join(runDir, runID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.Remove(statePath)
}

// Each round of teardown calls gets this long to answer.
func filesystemTeardownContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), time.Minute)
}

// removeOwnedFilesystemContainers removes this run's containers. An engine
// that dropped a call or was still at work when it was killed may have
// finished it since, so it is asked once more; what fails the teardown then is
// a container that is still there, not the call that went unanswered.
func removeOwnedFilesystemContainers(runID string, run filesystemEngineRun) error {
	err := removeListedFilesystemContainers(runID, run)
	if err == nil {
		return nil
	}
	switch cause := containerengine.CauseOf(err); cause {
	case containerengine.FailureOther:
		return err
	case containerengine.FailureTransport, containerengine.FailureDeadline:
		log.Printf("filesystem teardown went unanswered (%s); asking the engine once more: %v", cause, err)
	}
	err = removeListedFilesystemContainers(runID, run)
	if err == nil {
		return nil
	}
	ctx, cancel := filesystemTeardownContext()
	defer cancel()
	left, listErr := listOwnedFilesystemContainers(ctx, runID, run)
	if listErr != nil {
		return fmt.Errorf("cannot tell whether a filesystem fixture is left: %w", errors.Join(err, listErr))
	}
	if len(left) != 0 {
		return fmt.Errorf("filesystem fixture %s is still there: %w", strings.Join(left, ", "), err)
	}
	return nil
}

func removeListedFilesystemContainers(runID string, run filesystemEngineRun) error {
	ctx, cancel := filesystemTeardownContext()
	defer cancel()
	ids, err := listOwnedFilesystemContainers(ctx, runID, run)
	if err != nil {
		return err
	}
	for _, id := range ids {
		var owner string
		// Idempotent: it only reads.
		err := containerengine.RetryIdempotent("inspect of filesystem container "+id, func() (err error) {
			owner, err = run(ctx, true, "inspect", "--format", "{{ index .Config.Labels \""+filesystemGateLabel+"\" }}", id)
			return err
		})
		if err != nil {
			return err
		}
		if owner != runID {
			return fmt.Errorf("refusing to remove filesystem container %s without this run's ownership label", id)
		}
		// Idempotent: the id names one container for good, and a forced
		// removal accepts one that is already gone.
		err = containerengine.RetryIdempotent("removal of filesystem container "+id, func() error {
			_, err := run(ctx, false, "rm", "-f", id)
			return err
		})
		if err != nil {
			return fmt.Errorf("remove filesystem fixture %s: %w", id, err)
		}
	}
	return nil
}

func listOwnedFilesystemContainers(ctx context.Context, runID string, run filesystemEngineRun) ([]string, error) {
	var ids string
	// Idempotent: it only reads.
	err := containerengine.RetryIdempotent("listing of filesystem containers", func() (err error) {
		ids, err = run(ctx, true, "ps", "-aq", "--filter", "label="+filesystemGateLabel+"="+runID)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("list owned filesystem fixtures: %w", err)
	}
	return strings.Fields(ids), nil
}
