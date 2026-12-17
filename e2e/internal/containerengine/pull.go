// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package containerengine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

// Pinned reports whether an image reference names its digest, so a pull of
// it can fetch nothing but those bytes.
func Pinned(image string) bool {
	return strings.Contains(image, "@sha256:")
}

// Held reports whether the engine holds an image.
func Held(ctx context.Context, image string) (bool, error) {
	cmd := CommandContext(ctx, "image", "inspect", "--format", "{{.Id}}", image)
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return false, nil
		}
		return false, fmt.Errorf("image inspect %s: %w", image, err)
	}
	return true, nil
}

// PullPinned makes sure the engine holds a digest-pinned image, pulling it
// for the host platform when it does not. An image without a digest is
// never pulled: it is reported missing instead.
func PullPinned(ctx context.Context, image string) error {
	held, err := Held(ctx, image)
	if err != nil || held {
		return err
	}
	if !Pinned(image) {
		return fmt.Errorf("%s is not held and names no digest to pull", image)
	}
	args := []string{"image", "pull", "--platform", HostPlatform(), image}
	cmd := CommandContext(ctx, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s: %w: %s", Current().CommandLine(args...), err, strings.TrimSpace(stderr.String()))
	}
	return nil
}
