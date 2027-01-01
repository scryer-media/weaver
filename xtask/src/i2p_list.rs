// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The I2P starter list Weaver is built with: one signed release of the
//! dataset repository, kept in `api/i2p` with its bundle and release tag.
//! No build reads anything but those files, and none is published before
//! the bundle was verified.

use crate::TaskContext;
use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use std::fs;
use std::path::Path;

const DATASETS: &str = "scryer-media/i2p-datasets";
const PIN_DIR: &str = "api/i2p";
/// Each asset of a release and the file that keeps it.
const ASSETS: [(&str, &str); 2] = [
    ("i2p-starter-list.json", "starter-list.json"),
    (
        "i2p-starter-list.json.sigstore.json",
        "starter-list.json.sigstore.json",
    ),
];
const RELEASE: &str = "starter-list.release";
/// Well above either asset.
const MAX_ASSET_BYTES: u64 = 1024 * 1024;

#[derive(Args)]
pub(crate) struct I2pListArgs {
    #[command(subcommand)]
    command: I2pListCommand,
}

#[derive(Subcommand)]
enum I2pListCommand {
    /// Pin the latest signed release, once it verifies.
    Refresh,
    /// Verify the pinned list against its bundle. Needs no network.
    Verify,
}

pub(crate) fn run(ctx: &TaskContext, args: &I2pListArgs) -> Result<()> {
    match args.command {
        I2pListCommand::Refresh => refresh(ctx),
        I2pListCommand::Verify => verify(ctx),
    }
}

/// Whether `path` is one of the files a refresh writes.
pub(crate) fn is_pin(ctx: &TaskContext, path: &Path) -> bool {
    let dir = ctx.path(PIN_DIR);
    let kept = ASSETS.iter().map(|(_, file)| *file).chain([RELEASE]);
    kept.into_iter().any(|file| path == dir.join(file))
}

/// The check is the test of the crate that carries the list, so it is made
/// with the very signer rule a running Weaver checks a newer list with.
pub(crate) fn verify(ctx: &TaskContext) -> Result<()> {
    crate::step("Verifying the built-in I2P starter list");
    let mut test = ctx.command_in("cargo", &ctx.repo_root);
    test.args(["test", "--locked", "-p", "weaver-server-i2p-list"]);
    crate::run_checked(&mut test).context("the built-in I2P starter list does not verify")?;
    crate::ok("The built-in I2P starter list verifies");
    Ok(())
}

pub(crate) fn refresh(ctx: &TaskContext) -> Result<()> {
    crate::require_command("gh")?;
    crate::step("Refreshing the built-in I2P starter list");
    let pin = ctx.path(PIN_DIR);
    let held = fs::read_to_string(pin.join(RELEASE)).context("no pinned release")?;
    let held = release_number(held.trim_end())?;
    let mut view = ctx.command("gh");
    view.args(["release", "view", "--repo", DATASETS]);
    view.args(["--json", "tagName", "--jq", ".tagName"]);
    let latest = crate::run_capture(&mut view)?;
    let tag = latest.trim();
    let number = release_number(tag)?;
    if number < held {
        bail!("the latest list is {tag}, older than the pinned v{held}");
    }
    if number == held {
        crate::ok(format!("{tag} is already pinned"));
        return verify(ctx);
    }

    let download = tempfile::TempDir::new()?;
    let mut fetch = ctx.command("gh");
    fetch.args(["release", "download", tag, "--repo", DATASETS, "--dir"]);
    fetch.arg(download.path());
    for (asset, _) in ASSETS {
        fetch.args(["--pattern", asset]);
    }
    crate::run_checked(&mut fetch)?;
    let mut files = Vec::new();
    for (asset, file) in ASSETS {
        let from = download.path().join(asset);
        let size = fs::metadata(&from)
            .with_context(|| format!("{tag} has no {asset}"))?
            .len();
        if size > MAX_ASSET_BYTES {
            bail!("{asset} of {tag} is {size} bytes, over {MAX_ASSET_BYTES}");
        }
        files.push((pin.join(file), fs::read(from)?));
    }
    files.push((pin.join(RELEASE), format!("{tag}\n").into_bytes()));

    let mut before = Vec::new();
    for (path, _) in &files {
        before.push((path.clone(), fs::read(path)?));
    }
    write_all(&files)?;
    if let Err(error) = verify(ctx) {
        write_all(&before).context("could not put the previous list back")?;
        return Err(error.context(format!("{tag} is refused; the previous list is kept")));
    }
    crate::ok(format!("Pinned {tag}"));
    Ok(())
}

fn write_all(files: &[(std::path::PathBuf, Vec<u8>)]) -> Result<()> {
    for (path, bytes) in files {
        fs::write(path, bytes).with_context(|| format!("could not write {}", path.display()))?;
    }
    Ok(())
}

fn release_number(tag: &str) -> Result<u32> {
    let number = tag.strip_prefix('v').and_then(|digits| digits.parse().ok());
    match number {
        Some(number) if number > 0 && tag == format!("v{number}") => Ok(number),
        _ => bail!("{tag:?} is not a release tag of the I2P starter list"),
    }
}

#[cfg(test)]
mod tests {
    use super::release_number;

    #[test]
    fn a_list_release_is_v_and_a_plain_number() {
        assert_eq!(release_number("v2").unwrap(), 2);
        for tag in ["2", "v", "v0", "v02", "v+2", "v2.0", "latest", "v2\n"] {
            assert!(release_number(tag).is_err(), "{tag:?}");
        }
    }
}
