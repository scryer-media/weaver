// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package weaver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/scryer-media/weaver/e2e/internal/trackerrig"
)

// The torrent upload flow holds Weaver's torrent creation to the source and
// to the rig's UNIT3D: createTorrentJob and the facade's torrentcreator,
// then a made torrent uploaded to UNIT3D and seeded from its copy, the same
// with super-seeding, then what each key scope sees of the secrets. It
// runs on the tracker flows' compose layering and rig.

const torrentUploadFlow = "torrent-upload"

// torrentUploadReleaseFlow is the flow: SQLite only, in the default set.
// The tracker stage waits out one regular announce (300 s) and a restart;
// the run is expected near 40 minutes.
func torrentUploadReleaseFlow() weaverReleaseFlowSpec {
	spec := trackerReleaseFlow(torrentUploadFlow, "private-tracker-unit3d", false, 90*time.Minute)
	spec.Artifacts = []string{"status.json", "flow.log", "docker-compose.log", "upload"}
	return spec
}

// usesTrackerRig: the flow runs the tracker rig, so it gets the tracker
// override and the rig's run directory.
func usesTrackerRig(name string) bool { return isTrackerFlow(name) || name == torrentUploadFlow }

func runWeaverUploadReleaseFlow(ctx context.Context, spec weaverReleaseFlowSpec, datastore weaverDatastore, artifactsDir string) error {
	runDir := strings.TrimSpace(os.Getenv("E2E_RUN_DIR"))
	if runDir == "" {
		return errors.New("E2E_RUN_DIR is required for the torrent upload flow")
	}
	rigConfig := trackerrig.Config{
		Profile:          spec.Env[trackerProfileEnv],
		Dir:              e2eDir(),
		Project:          composeProject(),
		OwnsProject:      false,
		RunDir:           filepath.Join(absolutePath(runDir), "ptr"),
		NamespaceParents: composeNetworkNamespaceParents,
	}
	rig, err := trackerrig.New(ctx, rigConfig)
	if err != nil {
		return err
	}
	missing, err := rig.MissingImages()
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		return fmt.Errorf("the %s flow needs images the engine does not hold: %s; a built one comes from PTR_REBUILD=1 (the vendored clones in PTR_VENDOR_DIR), a pulled one must be pulled first",
			spec.Name, strings.Join(missing, ", "))
	}
	if err := startWeaverReleaseStack(spec, datastore); err != nil {
		return err
	}
	container, err := dockerComposeServiceContainerID("weaver")
	if err != nil {
		return fmt.Errorf("find the Weaver container: %w", err)
	}
	base := defaultWeaverURL()
	if err := timeWeaverReleaseStage("torrent-settings", weaverReleaseStageLifecycle, func() error {
		return enableTrackerFlowTorrents(base)
	}); err != nil {
		return err
	}
	// ADMIN drives the stages; CONTROL and READ are the scopes the refusals
	// and the privacy checks read Weaver as.
	admin, err := mintTrackerRigKey(base)
	if err != nil {
		return err
	}
	control, err := mintUploadKey(base, "CONTROL")
	if err != nil {
		return err
	}
	read, err := mintUploadKey(base, "READ")
	if err != nil {
		return err
	}
	rigConfig.Weaver = trackerrig.WeaverTarget{Base: base, APIKey: admin, Container: container}
	if rig, err = trackerrig.New(ctx, rigConfig); err != nil {
		return err
	}
	keys := trackerrig.UploadKeys{Control: control, Read: read}

	out := filepath.Join(artifactsDir, "upload")
	stages := []trackerStage{
		{"upload-create", func() error { return rig.UploadCreate(filepath.Join(out, "create"), keys) }},
		{"upload-tracker", func() error { return rig.UploadTracker(filepath.Join(out, "tracker"), keys) }},
		{"upload-super-seed", func() error { return rig.UploadSuperSeed(filepath.Join(out, "super-seed"), keys) }},
		{"upload-privacy", func() error { return rig.UploadPrivacy(filepath.Join(out, "privacy"), out, keys) }},
	}
	results, err := runTrackerStages(ctx, spec.Name, stages, func(name string, run func() error) error {
		return timeWeaverReleaseStage(name, weaverReleaseStageLifecycle, run)
	})
	if wErr := os.MkdirAll(out, 0o755); wErr != nil {
		err = errors.Join(err, wErr)
	} else if wErr := writeWeaverReleaseJSON(filepath.Join(out, "stages.json"), results); wErr != nil {
		err = errors.Join(err, fmt.Errorf("write stages.json: %w", wErr))
	}
	return err
}

// uploadKeyMutation creates a key of one scope for the upload stages.
func uploadKeyMutation(scope string) string {
	return fmt.Sprintf(`mutation { createApiKey(name: "torrent-upload-%s", scope: %s) { rawKey } }`, strings.ToLower(scope), scope)
}

// mintUploadKey creates a CONTROL or READ key through the harness's
// signed-in client. The key is returned only, never logged or written.
func mintUploadKey(base, scope string) (string, error) {
	payload, err := json.Marshal(map[string]any{"query": uploadKeyMutation(scope)})
	if err != nil {
		return "", err
	}
	resp, err := postGraphQL(base, payload)
	if err != nil {
		return "", fmt.Errorf("%s API key: %w", scope, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("%s API key: %w", scope, err)
	}
	key, err := parseTrackerRigKey(resp.StatusCode, raw)
	if err != nil {
		return "", fmt.Errorf("%s: %w", scope, err)
	}
	return key, nil
}
