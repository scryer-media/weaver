// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

fn parse_serve_args(args: &[&str]) -> ServeArgs {
    let cli =
        Cli::try_parse_from(std::iter::once("cargo xtask").chain(args.iter().copied())).unwrap();
    let Commands::Serve(args) = cli.command else {
        panic!("expected serve command");
    };
    args
}

#[test]
fn serve_build_profiles_are_explicit_and_mutually_exclusive() {
    assert_eq!(parse_serve_args(&["serve"]).cargo_profile(), None);
    assert_eq!(
        parse_serve_args(&["serve", "--release"]).cargo_profile(),
        Some("e2e")
    );
    assert_eq!(
        parse_serve_args(&["serve", "--production-build"]).cargo_profile(),
        Some("release")
    );
    assert!(
        Cli::try_parse_from(["cargo xtask", "serve", "--release", "--production-build"]).is_err()
    );
}

#[test]
fn local_agent_key_strips_only_trailing_line_endings() {
    assert_eq!(
        strip_trailing_line_endings("  key with spaces  \r\n".to_string()),
        "  key with spaces  "
    );
    assert_eq!(strip_trailing_line_endings("\r\n".to_string()), "");
}

#[test]
fn local_agent_key_generation_uses_weaver_key_shape() {
    let key = generate_local_agent_api_key().unwrap();
    assert!(key.starts_with("wvr_"));
    assert_eq!(key.len(), 36);
}

// Provisioning shells out to the `sqlite3` CLI, which not every host has.
fn sqlite3_cli_available() -> bool {
    Command::new("sqlite3")
        .arg("-version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

#[test]
fn local_agent_key_provisioning_is_admin_and_rotates_the_previous_dev_key() {
    if !sqlite3_cli_available() {
        eprintln!("skipping: the sqlite3 CLI is not installed on this host");
        return;
    }
    let state = tempfile::tempdir().unwrap();
    let db_path = state.path().join("weaver.db");
    let mut schema = Command::new("sqlite3");
    schema.arg(&db_path).arg(
        "CREATE TABLE api_keys (\
            id INTEGER PRIMARY KEY AUTOINCREMENT, \
            name TEXT NOT NULL, \
            key_hash BLOB NOT NULL UNIQUE, \
            scope TEXT NOT NULL, \
            created_at INTEGER NOT NULL, \
            last_used_at INTEGER\
        );",
    );
    run_checked(&mut schema).unwrap();

    provision_local_agent_api_key(&db_path, "wvr_local-agent-one").unwrap();
    provision_local_agent_api_key(&db_path, "wvr_local-agent-two").unwrap();

    let mut query = Command::new("sqlite3");
    query
        .arg("-noheader")
        .arg(&db_path)
        .arg("SELECT name || '|' || scope || '|' || length(key_hash) FROM api_keys;");
    assert_eq!(
        run_capture(&mut query).unwrap().trim(),
        "xtask-local-agent|admin|32"
    );
}

#[test]
fn graphql_baseline_bootstrap_applies_only_before_the_baseline_release() {
    let baseline = graphql_api_baseline_version();

    // No release has shipped api/graphql/schema.graphql yet.
    assert!(allow_missing_previous_graphql_schema(None));
    let before_baseline = Version::new(baseline.major, baseline.minor, baseline.patch - 1);
    assert!(allow_missing_previous_graphql_schema(Some(&format!(
        "weaver-v{before_baseline}"
    ))));

    // The baseline release and everything after it must ship the artifact;
    // a missing one is a regression, not a fresh baseline.
    assert!(!allow_missing_previous_graphql_schema(Some(&format!(
        "weaver-v{baseline}"
    ))));
    let after_baseline = Version::new(baseline.major, baseline.minor + 1, 0);
    assert!(!allow_missing_previous_graphql_schema(Some(&format!(
        "weaver-v{after_baseline}"
    ))));
}

#[test]
fn graphql_schema_breaks_require_a_minor_or_major_bump() {
    let patch = Version::parse("0.7.7").unwrap();
    assert!(!schema_breaks_allowed_for_bump(
        Some("weaver-v0.7.6"),
        &patch
    ));

    let minor = Version::parse("0.8.0").unwrap();
    assert!(schema_breaks_allowed_for_bump(
        Some("weaver-v0.7.6"),
        &minor
    ));

    let major = Version::parse("1.0.0").unwrap();
    assert!(schema_breaks_allowed_for_bump(
        Some("weaver-v0.7.6"),
        &major
    ));

    // Without a previous tag there is nothing to compare, so breaks are
    // never waved through on that path.
    assert!(!schema_breaks_allowed_for_bump(None, &major));
    assert!(!schema_breaks_allowed_for_bump(Some("not-a-tag"), &major));
}

fn sample_winget_artifacts() -> Vec<WingetArtifact> {
    vec![
        WingetArtifact {
            architecture: "x64",
            installer_url: format!(
                "https://github.com/scryer-media/weaver/releases/download/weaver-v0.6.6/{WINGET_WINDOWS_X64_ASSET}"
            ),
            installer_sha256: "A".repeat(64),
            product_code: "{694CA1CE-CB74-486A-BB1A-005D1D2051A2}".to_string(),
        },
        WingetArtifact {
            architecture: "arm64",
            installer_url: format!(
                "https://github.com/scryer-media/weaver/releases/download/weaver-v0.6.6/{WINGET_WINDOWS_ARM64_ASSET}"
            ),
            installer_sha256: "B".repeat(64),
            product_code: "{AD8E9924-5148-4052-9A91-E4B7B47C9CD7}".to_string(),
        },
    ]
}

#[test]
fn winget_installer_manifest_uses_weaver_msi_contract() {
    let version = Version::parse("0.6.6").unwrap();
    let manifest = winget_installer_manifest(&version, "2026-06-24", &sample_winget_artifacts());

    assert!(manifest.contains("PackageIdentifier: ScryerMedia.Weaver"));
    assert!(manifest.contains("PackageVersion: 0.6.6"));
    assert!(manifest.contains("InstallerType: msi"));
    assert!(manifest.contains("UpgradeBehavior: install"));
    assert!(manifest.contains("ProductCode: '{694CA1CE-CB74-486A-BB1A-005D1D2051A2}'"));
    assert!(manifest.contains("ProductCode: '{AD8E9924-5148-4052-9A91-E4B7B47C9CD7}'"));
    assert!(manifest.contains("Architecture: x64"));
    assert!(manifest.contains("Architecture: arm64"));
    assert!(manifest.contains(WINGET_WINDOWS_X64_ASSET));
    assert!(manifest.contains(WINGET_WINDOWS_ARM64_ASSET));
    assert!(manifest.contains("ReleaseDate: 2026-06-24"));
}

#[test]
fn winget_locale_manifest_matches_weaver_identity() {
    let version = Version::parse("0.6.6").unwrap();
    let manifest = winget_locale_manifest(&version);

    assert!(manifest.contains("PackageIdentifier: ScryerMedia.Weaver"));
    assert!(manifest.contains("Publisher: Scryer Media"));
    assert!(manifest.contains("PackageName: Weaver"));
    assert!(manifest.contains("License: GPL-3.0-or-later with UnRAR restriction"));
    assert!(manifest.contains("Moniker: weaver-usenet"));
    assert!(manifest.contains(
        "ReleaseNotesUrl: https://github.com/scryer-media/weaver/releases/tag/weaver-v0.6.6"
    ));
}

#[test]
fn winget_manifest_writer_uses_package_version_directory() {
    let output_dir = tempfile::tempdir().unwrap();
    let version = Version::parse("0.6.6").unwrap();

    let manifest_dir = write_winget_manifests(
        output_dir.path(),
        &version,
        "2026-06-24",
        &sample_winget_artifacts(),
    )
    .unwrap();

    assert_eq!(
        manifest_dir.strip_prefix(output_dir.path()).unwrap(),
        Path::new("ScryerMedia.Weaver").join("0.6.6")
    );
    assert!(
        manifest_dir
            .join("ScryerMedia.Weaver.installer.yaml")
            .is_file()
    );
    assert!(manifest_dir.join("ScryerMedia.Weaver.yaml").is_file());
    assert!(
        manifest_dir
            .join("ScryerMedia.Weaver.locale.en-US.yaml")
            .is_file()
    );
    for manifest in [
        "ScryerMedia.Weaver.yaml",
        "ScryerMedia.Weaver.installer.yaml",
        "ScryerMedia.Weaver.locale.en-US.yaml",
    ] {
        let content = fs::read_to_string(manifest_dir.join(manifest)).unwrap();
        assert!(content.contains("$schema=https://aka.ms/winget-manifest."));
        assert!(content.contains(".1.10.0.schema.json"));
    }
}

#[test]
fn winget_version_and_repository_validation_are_strict() {
    assert_eq!(
        normalize_winget_version("weaver-v0.6.6").unwrap(),
        Version::parse("0.6.6").unwrap()
    );
    assert_eq!(
        normalize_github_repository("/scryer-media/weaver/").unwrap(),
        "scryer-media/weaver"
    );
    assert!(normalize_github_repository("https://github.com/scryer-media/weaver").is_err());
    assert!(validate_winget_release_date("2026/06/24").is_err());
}

fn sample_release_dry_run_cache() -> ReleaseDryRunCache {
    ReleaseDryRunCache {
        success: true,
        created_at: "2026-05-02T00:00:00Z".to_string(),
        git_commit: "abc123".to_string(),
        validated_tree: Some("tree123".to_string()),
        branch: "main".to_string(),
        worktree_clean_at_start: true,
        release_args: "bump:patch".to_string(),
        latest_tag_seen: Some("weaver-v0.2.7".to_string()),
        next_version: "0.2.8".to_string(),
        tag_name: "weaver-v0.2.8".to_string(),
        validated_steps: vec![
            "release_prep_validation".to_string(),
            "rust_validation".to_string(),
        ],
        release_notes_path: Some("release-notes/weaver-v0.2.8.md".to_string()),
        release_notes_sha256: Some("sha256:release-notes".to_string()),
        failure_message: None,
    }
}

fn sample_release_dry_run_expectations<'a>() -> ReleaseDryRunExpectations<'a> {
    ReleaseDryRunExpectations {
        validated_tree: "tree123",
        release_args: "bump:patch",
        latest_tag_seen: Some("weaver-v0.2.7"),
        next_version: "0.2.8",
        tag_name: "weaver-v0.2.8",
        release_notes_path: "release-notes/weaver-v0.2.8.md",
        release_notes_sha256: "sha256:release-notes",
    }
}

#[test]
fn release_args_signature_uses_bump_mode_when_version_not_explicit() {
    assert_eq!(
        release_args_signature(None, VersionBump::Minor, GraphqlOverrides::default()),
        "bump:minor"
    );
}

#[test]
fn release_args_signature_uses_explicit_version_when_present() {
    let version = Version::parse("1.2.3").unwrap();
    assert_eq!(
        release_args_signature(
            Some(&version),
            VersionBump::Patch,
            GraphqlOverrides::default()
        ),
        "version:1.2.3"
    );
}

#[test]
fn dangerous_graphql_override_changes_release_cache_identity() {
    let mut cache = sample_release_dry_run_cache();
    cache.release_args = release_args_signature(
        None,
        VersionBump::Patch,
        GraphqlOverrides {
            dangerous: true,
            breaking: false,
        },
    );
    assert_eq!(
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations())
            .as_deref(),
        Some("release arguments changed since dry run")
    );
}

#[test]
fn release_cli_accepts_explicit_dangerous_graphql_override() {
    let cli =
        Cli::try_parse_from(["xtask", "release", "--patch", "--allow-graphql-dangerous"]).unwrap();
    let Commands::Release(args) = cli.command else {
        panic!("expected release command");
    };
    assert!(args.allow_graphql_dangerous);
    assert!(!args.allow_graphql_breaking);
}

#[test]
fn release_cli_accepts_explicit_breaking_graphql_override() {
    let cli = Cli::try_parse_from([
        "xtask",
        "release",
        "--patch",
        "--allow-graphql-breaking",
        "--allow-graphql-dangerous",
    ])
    .unwrap();
    let Commands::Release(args) = cli.command else {
        panic!("expected release command");
    };
    assert!(args.allow_graphql_breaking);
    assert!(args.allow_graphql_dangerous);
}

// Each override changes the dry-run signature on its own, so a dry run made
// without one is not reused by a release made with it.
#[test]
fn release_args_signature_names_each_graphql_override() {
    let signature = |dangerous, breaking| {
        release_args_signature(
            None,
            VersionBump::Patch,
            GraphqlOverrides {
                dangerous,
                breaking,
            },
        )
    };
    assert_eq!(signature(false, false), "bump:patch");
    assert_eq!(signature(true, false), "bump:patch:allow-graphql-dangerous");
    assert_eq!(signature(false, true), "bump:patch:allow-graphql-breaking");
    assert_eq!(
        signature(true, true),
        "bump:patch:allow-graphql-dangerous:allow-graphql-breaking"
    );
}

#[test]
fn release_dry_run_cache_round_trips_through_json() {
    let cache = sample_release_dry_run_cache();
    let json = serde_json::to_string(&cache).unwrap();
    let decoded: ReleaseDryRunCache = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded, cache);
}

#[test]
fn release_dry_run_cache_rejects_unsuccessful_prior_run() {
    let mut cache = sample_release_dry_run_cache();
    cache.success = false;
    let reason =
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations());
    assert_eq!(
        reason.as_deref(),
        Some("previous dry run did not complete successfully")
    );
}

#[test]
fn release_dry_run_cache_rejects_dirty_start() {
    let mut cache = sample_release_dry_run_cache();
    cache.worktree_clean_at_start = false;
    let reason =
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations());
    assert_eq!(
        reason.as_deref(),
        Some("dry run started from a dirty worktree")
    );
}

#[test]
fn release_dry_run_cache_rejects_prepared_tree_mismatch() {
    let mut cache = sample_release_dry_run_cache();
    cache.validated_tree = Some("tree456".to_string());
    let reason =
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations());
    assert_eq!(
        reason.as_deref(),
        Some("prepared tracked tree changed since dry run")
    );
}

#[test]
fn release_dry_run_cache_accepts_commit_mismatch_when_tree_matches() {
    let mut cache = sample_release_dry_run_cache();
    cache.git_commit = "def456".to_string();
    let reason =
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations());
    assert!(reason.is_none());
}

#[test]
fn release_dry_run_cache_rejects_args_mismatch() {
    let mut cache = sample_release_dry_run_cache();
    cache.release_args = "bump:minor".to_string();
    let reason =
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations());
    assert_eq!(
        reason.as_deref(),
        Some("release arguments changed since dry run")
    );
}

#[test]
fn release_dry_run_cache_rejects_latest_tag_mismatch() {
    let mut cache = sample_release_dry_run_cache();
    cache.latest_tag_seen = Some("weaver-v0.2.6".to_string());
    let reason =
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations());
    assert_eq!(
        reason.as_deref(),
        Some("latest release tag changed since dry run")
    );
}

#[test]
fn release_dry_run_cache_rejects_next_tag_mismatch() {
    let mut cache = sample_release_dry_run_cache();
    cache.tag_name = "weaver-v0.2.9".to_string();
    let reason =
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations());
    assert_eq!(
        reason.as_deref(),
        Some("computed release tag changed since dry run")
    );
}

#[test]
fn release_dry_run_cache_accepts_matching_inputs() {
    let cache = sample_release_dry_run_cache();
    let reason =
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations());
    assert!(reason.is_none());
}

#[test]
fn release_dry_run_cache_rejects_release_notes_path_mismatch() {
    let mut cache = sample_release_dry_run_cache();
    cache.release_notes_path = Some("release-notes/weaver-v0.2.7.md".to_string());
    assert_eq!(
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations())
            .as_deref(),
        Some("release notes path changed since dry run")
    );
}

#[test]
fn release_dry_run_cache_rejects_changed_release_notes() {
    let mut cache = sample_release_dry_run_cache();
    cache.release_notes_sha256 = Some("sha256:older-notes".to_string());
    assert_eq!(
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations())
            .as_deref(),
        Some("release notes changed since dry run")
    );
}

#[test]
fn release_dry_run_cache_without_release_notes_is_not_reused() {
    let mut cache = sample_release_dry_run_cache();
    cache.release_notes_path = None;
    cache.release_notes_sha256 = None;
    assert!(
        release_dry_run_cache_rejection_reason(&cache, &sample_release_dry_run_expectations())
            .is_some()
    );
}

#[test]
fn release_notes_only_dirty_tree_skips_the_operator_prompt() {
    let notes = "release-notes/weaver-v1.2.3.md";

    assert!(dirty_paths_are_release_notes_only(
        "?? release-notes/weaver-v1.2.3.md\n",
        notes
    ));
    assert!(dirty_paths_are_release_notes_only(
        " M release-notes/weaver-v1.2.3.md\n",
        notes
    ));
    assert!(!dirty_paths_are_release_notes_only(
        "?? release-notes/weaver-v1.2.3.md\n M xtask/src/main.rs\n",
        notes
    ));
    assert!(!dirty_paths_are_release_notes_only(
        "?? release-notes/weaver-v1.2.2.md\n",
        notes
    ));
    assert!(!dirty_paths_are_release_notes_only("", notes));
}

#[test]
fn porcelain_status_paths_follow_renames_and_unquote() {
    assert_eq!(
        porcelain_status_paths("R  release-notes/old.md -> release-notes/new.md\n"),
        vec!["release-notes/new.md".to_string()]
    );
    assert_eq!(
        porcelain_status_paths("?? \"release-notes/weaver v1.2.3.md\"\n"),
        vec!["release-notes/weaver v1.2.3.md".to_string()]
    );
}

#[test]
fn chart_version_follows_the_release_and_keeps_every_other_line() {
    let committed = fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../charts/weaver/Chart.yaml"),
    )
    .unwrap();
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("Chart.yaml");
    fs::write(&path, &committed).unwrap();
    write_chart_version(&path, &Version::parse("91.2.3").unwrap()).unwrap();
    let written = fs::read_to_string(&path).unwrap();

    let changed: Vec<&str> = committed
        .lines()
        .zip(written.lines())
        .filter(|(before, after)| before != after)
        .map(|(_, after)| after)
        .collect();
    assert_eq!(committed.lines().count(), written.lines().count());
    assert_eq!(
        changed,
        [
            "version: 91.2.3",
            "appVersion: \"91.2.3\"",
            "      image: ghcr.io/scryer-media/weaver:91.2.3",
        ]
    );
}

#[test]
fn chart_version_refuses_a_chart_missing_a_line_it_writes() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("Chart.yaml");
    let chart = "version: 1.0.0\nappVersion: \"1.0.0\"\n";
    fs::write(&path, chart).unwrap();
    let error = write_chart_version(&path, &Version::parse("1.2.3").unwrap()).unwrap_err();
    assert!(format!("{error:#}").contains("image: ghcr.io"));
    assert_eq!(fs::read_to_string(&path).unwrap(), chart);
}

#[test]
fn release_notes_validation_requires_the_release_heading() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("notes.md");
    let version = Version::parse("1.2.3").unwrap();

    fs::write(
        &path,
        "# Weaver 1.2.3 release notes\n\n## Highlights\n\n- Faster imports.\n",
    )
    .unwrap();
    validate_release_notes_document(&path, "weaver-v1.2.3", &version).unwrap();

    fs::write(&path, "# weaver-v1.2.3\n\n- Faster imports.\n").unwrap();
    validate_release_notes_document(&path, "weaver-v1.2.3", &version).unwrap();

    fs::write(&path, "# Weaver 1.2.2 release notes\n\n- Faster imports.\n").unwrap();
    let error = validate_release_notes_document(&path, "weaver-v1.2.3", &version).unwrap_err();
    assert!(format!("{error:#}").contains("must start with"));

    fs::write(&path, " \n").unwrap();
    let error = validate_release_notes_document(&path, "weaver-v1.2.3", &version).unwrap_err();
    assert!(format!("{error:#}").contains("empty"));
}

#[test]
fn release_notes_validation_rejects_placeholders_and_local_paths() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("notes.md");
    let version = Version::parse("1.2.3").unwrap();

    fs::write(&path, "# Weaver 1.2.3 release notes\n\n- TBD\n").unwrap();
    let error = validate_release_notes_document(&path, "weaver-v1.2.3", &version).unwrap_err();
    assert!(format!("{error:#}").contains("placeholder text"));

    let local_path = concat!("/", "Users/someone/weaver");
    fs::write(
        &path,
        format!("# Weaver 1.2.3 release notes\n\n- Built from {local_path}.\n"),
    )
    .unwrap();
    let error = validate_release_notes_document(&path, "weaver-v1.2.3", &version).unwrap_err();
    assert!(format!("{error:#}").contains("release hygiene"));
}

#[test]
fn missing_release_notes_fail_with_agent_authoring_instructions() {
    let temp = tempfile::tempdir().unwrap();
    let ctx = TaskContext {
        repo_root: temp.path().to_path_buf(),
    };
    let version = Version::parse("1.2.3").unwrap();

    let error = require_release_notes(&ctx, Some("weaver-v1.2.2"), "weaver-v1.2.3", &version, true)
        .unwrap_err();
    let message = format!("{error:#}");

    assert!(message.contains("release notes are missing"));
    assert!(message.contains("If you are an agent running this command"));
    assert!(message.contains("Write release-notes/weaver-v1.2.3.md yourself"));
    assert!(message.contains("# Weaver 1.2.3 release notes"));
    assert!(message.contains("tmp/xtask-release-notes/weaver-v1.2.3-context.md"));
    assert!(message.contains("Re-run the same `cargo xtask release --dry-run` command"));

    let context = fs::read_to_string(release_notes_context_path(&ctx, "weaver-v1.2.3")).unwrap();
    assert!(context.contains("# Release Notes Authoring Context"));
    assert!(context.contains("Write the notes to: release-notes/weaver-v1.2.3.md"));
}

#[test]
fn invalid_release_notes_fail_a_real_release_with_authoring_instructions() {
    let temp = tempfile::tempdir().unwrap();
    let ctx = TaskContext {
        repo_root: temp.path().to_path_buf(),
    };
    let version = Version::parse("1.2.3").unwrap();
    let notes_path = release_notes_path(&ctx, "weaver-v1.2.3");
    fs::create_dir_all(notes_path.parent().unwrap()).unwrap();
    fs::write(&notes_path, "# Wrong heading\n\n- Something changed.\n").unwrap();

    let error = require_release_notes(
        &ctx,
        Some("weaver-v1.2.2"),
        "weaver-v1.2.3",
        &version,
        false,
    )
    .unwrap_err();
    let message = format!("{error:#}");

    assert!(message.contains("release-notes/weaver-v1.2.3.md are not usable"));
    assert!(message.contains("must start with"));
    assert!(message.contains("If you are an agent running this command"));
    assert!(message.contains("then retry this release"));
}

#[test]
fn valid_release_notes_pass_without_writing_authoring_context() {
    let temp = tempfile::tempdir().unwrap();
    let ctx = TaskContext {
        repo_root: temp.path().to_path_buf(),
    };
    let version = Version::parse("1.2.3").unwrap();
    let notes_path = release_notes_path(&ctx, "weaver-v1.2.3");
    fs::create_dir_all(notes_path.parent().unwrap()).unwrap();
    fs::write(
        &notes_path,
        "# Weaver 1.2.3 release notes\n\n## Highlights\n\n- Imports are faster.\n",
    )
    .unwrap();

    let resolved =
        require_release_notes(&ctx, Some("weaver-v1.2.2"), "weaver-v1.2.3", &version, true)
            .unwrap();

    assert_eq!(resolved, notes_path);
    assert!(!release_notes_context_path(&ctx, "weaver-v1.2.3").exists());
}

#[test]
fn ci_rustflags_cover_supported_release_lanes() {
    for (target, lane, expected) in [
        (
            "aarch64-apple-darwin",
            ReleaseLane::Portable,
            "--cfg aes_armv8 --cfg chacha20_force_neon",
        ),
        (
            "aarch64-apple-darwin",
            ReleaseLane::AppleM1,
            "-C target-cpu=apple-m1 --cfg aes_armv8 --cfg chacha20_force_neon",
        ),
        (
            "aarch64-unknown-linux-musl",
            ReleaseLane::Portable,
            "--cfg aes_armv8 --cfg chacha20_force_neon",
        ),
        (
            "aarch64-unknown-linux-musl",
            ReleaseLane::CortexA76,
            "-C target-cpu=cortex-a76 --cfg aes_armv8 --cfg chacha20_force_neon",
        ),
        (
            "aarch64-pc-windows-msvc",
            ReleaseLane::Portable,
            "--cfg aes_armv8 -C target-feature=+crt-static -C linker=rust-lld",
        ),
        (
            "x86_64-apple-darwin",
            ReleaseLane::Haswell,
            "-C target-cpu=haswell",
        ),
        ("x86_64-unknown-linux-musl", ReleaseLane::Portable, ""),
        (
            "x86_64-unknown-linux-musl",
            ReleaseLane::Haswell,
            "-C target-cpu=haswell",
        ),
        (
            "x86_64-pc-windows-msvc",
            ReleaseLane::Portable,
            "-C target-feature=+crt-static -C linker=rust-lld",
        ),
    ] {
        assert_eq!(ci_rustflags_for_target(target, lane).unwrap(), expected);
    }
}

#[test]
fn ci_windows_release_flags_are_static_crt_and_portable_cpu() {
    for target in ["x86_64-pc-windows-msvc", "aarch64-pc-windows-msvc"] {
        let flags = ci_rustflags_for_target(target, ReleaseLane::Portable).unwrap();
        assert!(flags.contains("-C target-feature=+crt-static"));
        assert!(!flags.contains("target-cpu="));
    }
}

#[test]
fn ci_rustflags_reject_unsupported_lanes() {
    let error =
        ci_rustflags_for_target("aarch64-unknown-linux-musl", ReleaseLane::AppleM1).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unsupported lane apple-m1 for rustflags target aarch64-unknown-linux-musl")
    );

    let error = ci_rustflags_for_target("x86_64-apple-darwin", ReleaseLane::Portable).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unsupported lane portable for rustflags target x86_64-apple-darwin")
    );
}

#[test]
fn local_rustflags_enable_arm_crypto_backends() {
    assert_eq!(
        local_rustflags_for_host("aarch64", "macos"),
        "-C target-cpu=native --cfg aes_armv8 --cfg chacha20_force_neon"
    );
    assert_eq!(
        local_rustflags_for_host("aarch64", "linux"),
        "-C target-cpu=native --cfg aes_armv8 --cfg chacha20_force_neon"
    );
    assert_eq!(
        local_rustflags_for_host("aarch64", "windows"),
        "-C target-cpu=native --cfg aes_armv8"
    );
}

#[test]
fn local_rustflags_leave_x86_native_only() {
    assert_eq!(
        local_rustflags_for_host("x86_64", "linux"),
        "-C target-cpu=native"
    );
}

#[test]
fn verify_crypto_target_accepts_supported_release_targets() {
    for (target, lane) in [
        ("x86_64-apple-darwin", ReleaseLane::Haswell),
        ("aarch64-apple-darwin", ReleaseLane::Portable),
        ("aarch64-apple-darwin", ReleaseLane::AppleM1),
        ("x86_64-unknown-linux-musl", ReleaseLane::Portable),
        ("x86_64-unknown-linux-musl", ReleaseLane::Haswell),
        ("aarch64-unknown-linux-musl", ReleaseLane::Portable),
        ("aarch64-unknown-linux-musl", ReleaseLane::CortexA76),
        ("x86_64-pc-windows-msvc", ReleaseLane::Portable),
        ("aarch64-pc-windows-msvc", ReleaseLane::Portable),
    ] {
        verify_crypto_target(target, lane).unwrap();
    }
}

#[test]
fn verify_crypto_target_rejects_unsupported_targets() {
    let error =
        verify_crypto_target("x86_64-unknown-linux-gnu", ReleaseLane::Portable).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unsupported native crypto target: x86_64-unknown-linux-gnu")
    );
}

#[test]
fn verify_crypto_target_rejects_unsupported_lanes() {
    let error = verify_crypto_target("x86_64-pc-windows-msvc", ReleaseLane::Haswell).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unsupported lane haswell for native crypto target x86_64-pc-windows-msvc")
    );

    let error = verify_crypto_target("x86_64-apple-darwin", ReleaseLane::Portable).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unsupported lane portable for native crypto target x86_64-apple-darwin")
    );
}

#[test]
fn release_hygiene_flags_local_absolute_paths() {
    let violations = scan_release_hygiene_content(
        Path::new("server/crates/weaver-server-core/src/pipeline/tests/rar_extraction.rs"),
        concat!(
            "const DEFAULT: &str = \"",
            "/",
            "Users/example/dev/supporting-codebases/par2cmdline-turbo/par2",
            "\";"
        ),
    );

    assert_eq!(
        violations,
        vec![
            concat!(
                "server/crates/weaver-server-core/src/pipeline/tests/rar_extraction.rs:1: local absolute path reference: const DEFAULT: &str = \"",
                "/",
                "Users/example/dev/supporting-codebases/par2cmdline-turbo/par2",
                "\";"
            )
                .to_string()
        ]
    );
}

#[test]
fn release_hygiene_flags_sibling_e2e_paths() {
    let violations = scan_release_hygiene_content(
        Path::new("server/crates/weaver-server-core/src/pipeline/tests/rar_extraction.rs"),
        concat!(
            "let fixture = manifest_dir.join(\"..",
            "/../..",
            "/e2e/testdata\").join(name);"
        ),
    );

    assert_eq!(
        violations,
        vec![
            concat!(
                "server/crates/weaver-server-core/src/pipeline/tests/rar_extraction.rs:1: sibling e2e repo reference: let fixture = manifest_dir.join(\"..",
                "/../..",
                "/e2e/testdata\").join(name);"
            )
                .to_string()
        ]
    );
}

#[test]
fn release_hygiene_allows_repo_local_paths() {
    let violations = scan_release_hygiene_content(
        Path::new("server/crates/weaver-server-core/src/pipeline/tests/rar_extraction.rs"),
        "let fixture = manifest_dir.join(\"tests/fixtures\").join(name);",
    );

    assert!(violations.is_empty());
}

#[test]
fn setup_code_is_read_only_from_the_current_run() {
    let stale = "AAAA-AAAA";
    let current = "K7PM-2XQR";
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("backend.log");
    let bootstrap = format!("{SETUP_CODE_PREFIX}{stale}\n");
    fs::write(
        &log,
        format!("{bootstrap}2026-09-14T00:00:00Z INFO starting\n{SETUP_CODE_PREFIX}{current}\n"),
    )
    .unwrap();

    assert_eq!(
        read_setup_code(&log, bootstrap.len() as u64).unwrap(),
        Some(current.to_string())
    );
    assert_eq!(
        read_setup_code(&log, fs::metadata(&log).unwrap().len()).unwrap(),
        None
    );
}

#[test]
fn setup_code_line_must_carry_a_whole_code() {
    assert_eq!(
        parse_setup_code_line(&format!("{SETUP_CODE_PREFIX}K7PM-2XQR\r")),
        Some("K7PM-2XQR")
    );
    assert_eq!(
        parse_setup_code_line(&format!("#   {SETUP_CODE_PREFIX}K7PM-2XQR      #")),
        Some("K7PM-2XQR")
    );
    assert_eq!(
        parse_setup_code_line(&format!(
            r#"{{"fields":{{"message":"ACTION REQUIRED: {SETUP_CODE_PREFIX}K7PM-2XQR. Open"}}}}"#
        )),
        Some("K7PM-2XQR")
    );
    assert_eq!(
        parse_setup_code_line(&format!("{SETUP_CODE_PREFIX}K7PM")),
        None
    );
    assert_eq!(
        parse_setup_code_line(&format!("{SETUP_CODE_PREFIX}K7PM2XQR")),
        None
    );
    assert_eq!(
        parse_setup_code_line(&format!("{SETUP_CODE_PREFIX}K7PM-2XQRS")),
        None
    );
    assert_eq!(
        parse_setup_code_line(&format!("{SETUP_CODE_PREFIX}K7PM-2X-QR")),
        None
    );
    assert_eq!(parse_setup_code_line("INFO listening"), None);
}
