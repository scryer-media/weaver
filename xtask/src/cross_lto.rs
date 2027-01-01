// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Build environment for cross-language LTO on the shipped binaries.
//!
//! aws-lc's C is compiled by clang to LLVM bitcode, and rustc emits bitcode
//! too (`-C linker-plugin-lto`). lld then optimises Rust and aws-lc together,
//! so the hot digest and cipher entry points can be inlined into Rust. aws-lc's
//! assembly stays machine code. Every other C library (s2n-tls, jemalloc,
//! zstd, SQLite and the rest) stays machine code: inlining them across the
//! whole program grows the binary far more than it speeds it up.
//!
//! Only the `release` profile of these targets is covered:
//!
//! - musl Linux: ThinLTO, with the `clang-N` and `lld-N` packages of the
//!   distribution's LLVM. The release profile's `lto = "fat"` is set to `thin`
//!   for these builds by the environment this prints, so Rust and aws-lc agree.
//! - macOS: ThinLTO, matching the `thin` LTO those jobs build with, linked by
//!   `ld64.lld` from an LLVM release toolchain named with `--llvm-bin`.
//! - Windows on Arm: ThinLTO, linked by `lld-link` from an LLVM release
//!   toolchain named with `--llvm-bin`.
//!
//! Every other target and profile, Windows x86-64 included, gets no output and
//! builds as before, so local `cargo build` and `cargo nextest` need neither
//! clang nor lld.
//!
//! clang must use the same LLVM major version as rustc: lld reads both
//! compilers' bitcode, and LLVM only reads bitcode from its own or older
//! releases.
//!
//! The default output is shell to `eval` or `source` after the build has set
//! its own CFLAGS, RUSTFLAGS and AWS_LC_SYS_CFLAGS. Flag variables extend the
//! value the shell holds at that point. With
//! `--format github-env` the values are resolved against this process's
//! environment and printed as `NAME=value` lines for `$GITHUB_ENV`, which
//! PowerShell steps can use.

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Args)]
pub(crate) struct CrossLtoEnvArgs {
    /// Rust target triple being built.
    #[arg(long)]
    target: String,
    /// Cargo profile being built.
    #[arg(long)]
    profile: String,
    /// Directory holding the LLVM release toolchain's programs. Required for
    /// the macOS and Windows targets, unused on Linux.
    #[arg(long)]
    llvm_bin: Option<PathBuf>,
    /// Directory the macOS link wrapper is written to. Required for the macOS
    /// targets.
    #[arg(long)]
    wrapper_dir: Option<PathBuf>,
    /// Output format.
    #[arg(long, value_enum, default_value_t = OutputFormat::Sh)]
    format: OutputFormat,
}

#[derive(Clone, Copy, ValueEnum)]
enum OutputFormat {
    /// POSIX shell `export` lines.
    Sh,
    /// `NAME=value` lines for `$GITHUB_ENV`.
    GithubEnv,
}

/// How a target is linked with cross-language LTO.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Plan {
    /// musl Linux, ThinLTO. Holds the musl multiarch name.
    Linux(&'static str),
    /// macOS, ThinLTO with `ld64.lld`.
    Darwin,
    /// Windows MSVC, ThinLTO with rustc's own `rust-lld`.
    Windows,
}

/// The plan for a target and profile, or `None` when cross-language LTO is
/// not used for them.
pub(crate) fn plan(target: &str, profile: &str) -> Option<Plan> {
    if profile != "release" {
        return None;
    }
    match target {
        "aarch64-unknown-linux-musl" => Some(Plan::Linux("aarch64-linux-musl")),
        "x86_64-unknown-linux-musl" => Some(Plan::Linux("x86_64-linux-musl")),
        "aarch64-apple-darwin" | "x86_64-apple-darwin" => Some(Plan::Darwin),
        // x86-64 Windows keeps its fat Rust-only LTO and link.exe.
        "aarch64-pc-windows-msvc" => Some(Plan::Windows),
        _ => None,
    }
}

/// The matched LLVM tools the environment points at.
#[derive(Debug)]
pub(crate) struct CrossLtoInputs<'a> {
    pub target: &'a str,
    pub plan: Plan,
    pub llvm_major: u32,
    /// Linux: clang's resource directory.
    pub clang_resource_dir: &'a str,
    /// Linux: GCC's compiler support library for the target.
    pub libgcc: &'a str,
    /// macOS and Windows: the LLVM release toolchain's program directory.
    pub llvm_bin: &'a str,
    /// macOS: the SDK the C code and the link build against.
    pub sdk_root: &'a str,
    /// macOS: the link wrapper rustc runs as its linker.
    pub linker_wrapper: &'a str,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum EnvValue {
    /// Replace the variable.
    Set(String),
    /// Append to the variable, or set it when it is empty.
    Append(String),
    /// Set the variable to the first non-empty variable of `from` with
    /// `append` added, or to `append` alone when they are all empty.
    ExtendFirstSet { from: Vec<String>, append: String },
}

pub(crate) fn run(args: CrossLtoEnvArgs) -> Result<()> {
    let Some(plan) = plan(&args.target, &args.profile) else {
        return Ok(());
    };
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    let llvm_major = parse_rustc_llvm_major(&capture(&rustc, &["-vV"])?)?;

    let mut resource_dir = String::new();
    let mut libgcc = String::new();
    let mut llvm_bin = String::new();
    let mut sdk_root = String::new();
    let mut linker_wrapper = String::new();
    match plan {
        Plan::Linux(multiarch) => {
            let clang = format!("clang-{llvm_major}");
            check_clang_major(&clang, llvm_major)?;
            for tool in [
                format!("ld.lld-{llvm_major}"),
                format!("llvm-ar-{llvm_major}"),
                format!("llvm-ranlib-{llvm_major}"),
            ] {
                capture(&tool, &["--version"]).with_context(|| format!("{tool} is required"))?;
            }
            resource_dir = capture(&clang, &["-print-resource-dir"])?
                .trim()
                .to_string();
            let crt1 = format!("/usr/lib/{multiarch}/crt1.o");
            if !Path::new(&crt1).is_file() {
                bail!("{crt1} is missing; install the musl development files for {multiarch}");
            }
            // jemalloc's configure links test programs, and musl's printf needs
            // the compiler support library. The gnu triple points clang at
            // GCC's copy.
            let gnu = args.target.replace("-unknown-linux-musl", "-linux-gnu");
            libgcc = capture(
                &clang,
                &[&format!("--target={gnu}"), "-print-libgcc-file-name"],
            )?
            .trim()
            .to_string();
            if !Path::new(&libgcc).is_file() {
                bail!(
                    "libgcc for {gnu} not found (clang reported {libgcc}); install GCC for {gnu}"
                );
            }
        }
        Plan::Darwin | Plan::Windows => {
            let dir = args
                .llvm_bin
                .as_deref()
                .with_context(|| format!("--llvm-bin is required for {}", args.target))?;
            let tools = Tools::for_plan(plan);
            let clang = dir.join(tool_file(plan, tools.cc));
            check_clang_major(&clang.to_string_lossy(), llvm_major)?;
            for name in tools.others {
                let path = dir.join(tool_file(plan, name));
                if !path.is_file() {
                    bail!("{} is required", path.display());
                }
            }
            llvm_bin = dir.to_string_lossy().into_owned();
            if plan == Plan::Darwin {
                // The LLVM release clang does not ask xcrun for the SDK the way
                // Apple's clang does, so it is named for clang and rustc alike.
                sdk_root = match std::env::var("SDKROOT") {
                    Ok(root) if !root.is_empty() => root,
                    _ => capture("xcrun", &["--sdk", "macosx", "--show-sdk-path"])?
                        .trim()
                        .to_string(),
                };
                let wrapper_dir = args
                    .wrapper_dir
                    .as_deref()
                    .with_context(|| format!("--wrapper-dir is required for {}", args.target))?;
                linker_wrapper =
                    write_darwin_linker_wrapper(wrapper_dir, &clang.to_string_lossy())?
                        .to_string_lossy()
                        .into_owned();
            }
        }
    }

    let inputs = CrossLtoInputs {
        target: &args.target,
        plan,
        llvm_major,
        clang_resource_dir: &resource_dir,
        libgcc: &libgcc,
        llvm_bin: &llvm_bin,
        sdk_root: &sdk_root,
        linker_wrapper: &linker_wrapper,
    };
    for (name, value) in cross_lto_env(&inputs) {
        match args.format {
            OutputFormat::Sh => println!("{}", render(&name, &value)),
            OutputFormat::GithubEnv => {
                if let Some(value) = resolve(&name, &value, |key| std::env::var(key).ok()) {
                    println!("{name}={value}");
                }
            }
        }
    }
    Ok(())
}

/// Program names in an LLVM release toolchain, without the host's suffix.
struct Tools {
    cc: &'static str,
    others: &'static [&'static str],
}

impl Tools {
    fn for_plan(plan: Plan) -> Self {
        match plan {
            // The link uses rustc's own rust-lld, which is already matched.
            Plan::Windows => Tools {
                cc: "clang-cl",
                others: &["llvm-lib"],
            },
            _ => Tools {
                cc: "clang",
                others: &["ld64.lld", "llvm-ar", "llvm-ranlib"],
            },
        }
    }
}

/// Shell script rustc runs as its macOS linker. It links with ld64.lld:
/// Apple's ld reads bitcode through Xcode's own LLVM, which is older than
/// rustc's. rustc hands LTO options to the linker in GNU ld's `-plugin-opt=`
/// form, which ld64.lld rejects, so the wrapper passes the optimisation level
/// as `--lto-O<n>` and drops the CPU, which the bitcode already records on
/// every function.
pub(crate) fn darwin_linker_wrapper(clang: &str) -> String {
    format!(
        r#"#!/bin/sh
# Written by `cargo xtask cross-lto-env`.
clang={clang}
for arg in "$@"; do
  shift
  case "$arg" in
    -Wl,-plugin-opt=*)
      kept=
      old_ifs=$IFS
      IFS=,
      for opt in ${{arg#-Wl,}}; do
        case "$opt" in
          -plugin-opt=O[0-3]) kept="$kept,--lto-${{opt#-plugin-opt=}}" ;;
          -plugin-opt=mcpu=*) ;;
          *) kept="$kept,$opt" ;;
        esac
      done
      IFS=$old_ifs
      if [ -n "$kept" ]; then set -- "$@" "-Wl$kept"; fi
      ;;
    *) set -- "$@" "$arg" ;;
  esac
done
exec "$clang" -fuse-ld=lld "$@"
"#,
        clang = shell_quote(clang)
    )
}

fn write_darwin_linker_wrapper(dir: &Path, clang: &str) -> Result<PathBuf> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let path = dir.join("cross-lto-ld64-clang");
    std::fs::write(&path, darwin_linker_wrapper(clang))
        .with_context(|| format!("writing {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
            .with_context(|| format!("making {} executable", path.display()))?;
    }
    Ok(path)
}

fn check_clang_major(clang: &str, llvm_major: u32) -> Result<()> {
    let clang_major = parse_clang_major(&capture(clang, &["--version"])?)?;
    if clang_major != llvm_major {
        bail!("{clang} reports LLVM {clang_major}, but rustc uses LLVM {llvm_major}");
    }
    Ok(())
}

/// File name of an LLVM program on the plan's host.
fn tool_file(plan: Plan, name: &str) -> String {
    if plan == Plan::Windows {
        format!("{name}.exe")
    } else {
        name.to_string()
    }
}

/// The variables to export, in order.
pub(crate) fn cross_lto_env(inputs: &CrossLtoInputs<'_>) -> Vec<(String, EnvValue)> {
    match inputs.plan {
        Plan::Linux(multiarch) => linux_thin_env(inputs, multiarch),
        Plan::Darwin => darwin_thin_env(inputs),
        Plan::Windows => windows_thin_env(inputs),
    }
}

fn linux_thin_env(inputs: &CrossLtoInputs<'_>, multiarch: &str) -> Vec<(String, EnvValue)> {
    use EnvValue::{Append, Set};

    let target = inputs.target;
    let major = inputs.llvm_major;
    let target_env = target.replace('-', "_");
    let target_upper = target_env.to_uppercase();

    // clang has no musl sysroot of its own on Debian-family hosts and would
    // otherwise pick up glibc headers, so the musl and compiler headers are
    // named explicitly. ThinLTO, as the Rust side is built below: measured
    // against full LTO it downloads at the same speed, and its link needs
    // about three quarters of the memory and a fraction of the time.
    let headers = format!(
        "-nostdinc -isystem /usr/include/{multiarch} -isystem {}/include",
        inputs.clang_resource_dir
    );
    let aws_lc_extra = format!("-flto=thin {headers}");

    // Rust objects become bitcode and clang drives lld for the final link.
    let mut rustflags = vec![
        "-C linker-plugin-lto".to_string(),
        format!("-C linker=clang-{major}"),
        "-C link-arg=-fuse-ld=lld".to_string(),
        format!("-C link-arg=--target={target}"),
        // rustc passes `-no-pie` for static musl executables, which the clang
        // driver reports as unused when it links with lld.
        "-C link-arg=-Wno-unused-command-line-argument".to_string(),
    ];
    if target.starts_with("aarch64-") {
        // Code generation now happens inside lld, so the release build's
        // machine-outliner setting has to reach lld as well as rustc.
        rustflags.push("-C link-arg=-Wl,-mllvm,-enable-machine-outliner=never".to_string());
    }

    vec![
        (format!("CC_{target_env}"), Set(format!("clang-{major}"))),
        // lld needs an archive symbol index over aws-lc's bitcode members,
        // which only the LLVM archiver writes. jemalloc's configure reads the
        // plain names.
        (format!("AR_{target_env}"), Set(format!("llvm-ar-{major}"))),
        ("AR".to_string(), Set(format!("llvm-ar-{major}"))),
        ("RANLIB".to_string(), Set(format!("llvm-ranlib-{major}"))),
        other_c_cflags(&target_env, &headers),
        // jemalloc runs autoconf: its preprocessor checks read CPPFLAGS and
        // its link checks read LDFLAGS, both under the target's prefix. Those
        // checks link a static musl program with lld.
        (format!("{target_upper}_CPPFLAGS"), Set(headers)),
        (
            format!("{target_upper}_LDFLAGS"),
            Set(format!(
                "-fuse-ld=lld -static -nostdlib /usr/lib/{multiarch}/crt1.o \
                 -L/usr/lib/{multiarch} -lc {}",
                inputs.libgcc
            )),
        ),
        aws_lc_cflags(&target_env, aws_lc_extra),
        // Rust's bitcode has to be the same kind as aws-lc's, or lld links
        // the two as separate programs.
        (
            "CARGO_PROFILE_RELEASE_LTO".to_string(),
            Set("thin".to_string()),
        ),
        ("RUSTFLAGS".to_string(), Append(rustflags.join(" "))),
    ]
}

fn darwin_thin_env(inputs: &CrossLtoInputs<'_>) -> Vec<(String, EnvValue)> {
    use EnvValue::{Append, Set};

    let target_env = inputs.target.replace('-', "_");
    let target_upper = target_env.to_uppercase();
    let bin = inputs.llvm_bin;
    let clang = format!("{bin}/clang");
    let llvm_ar = format!("{bin}/llvm-ar");
    // ThinLTO matches the macOS jobs' `thin` Rust LTO, which keeps the link
    // within the hosted runners' memory and time.
    let mut aws_lc_extra = "-flto=thin".to_string();
    if inputs.target == "aarch64-apple-darwin" {
        // LLVM only inlines a function into a caller that has every target
        // feature it has. clang tunes Apple arm64 C for its newest core and
        // enables `ccidx`, neither of which rustc's apple-m1 functions carry,
        // so without this no C function is inlined into Rust.
        aws_lc_extra.push_str(" -mtune=apple-m1 -Xclang -target-feature -Xclang -ccidx");
    }

    vec![
        ("SDKROOT".to_string(), Set(inputs.sdk_root.to_string())),
        // The host and the target are the same triple here, so aws-lc in the
        // proc-macro and build-script crates (under sqlx's macros) is bitcode
        // as well. Cargo uses the target's linker setting for those host links
        // too, which RUSTFLAGS does not reach, so every link goes through the
        // wrapper and ld64.lld.
        (
            format!("CARGO_TARGET_{target_upper}_LINKER"),
            Set(inputs.linker_wrapper.to_string()),
        ),
        (format!("CC_{target_env}"), Set(clang)),
        // lld needs an archive symbol index over aws-lc's bitcode members,
        // which only the LLVM archiver writes; Apple's libtool cannot read
        // this bitcode. jemalloc's configure reads the plain names.
        (format!("AR_{target_env}"), Set(llvm_ar.clone())),
        ("AR".to_string(), Set(llvm_ar)),
        ("RANLIB".to_string(), Set(format!("{bin}/llvm-ranlib"))),
        other_c_cflags(&target_env, ""),
        // jemalloc's configure links its test programs with the C compiler,
        // which reaches ld64.lld the same way as the final link.
        (
            format!("{target_upper}_LDFLAGS"),
            Set("-fuse-ld=lld".to_string()),
        ),
        aws_lc_cflags(&target_env, aws_lc_extra),
        // Rust objects become bitcode for the target only.
        (
            "RUSTFLAGS".to_string(),
            Append("-C linker-plugin-lto".to_string()),
        ),
    ]
}

fn windows_thin_env(inputs: &CrossLtoInputs<'_>) -> Vec<(String, EnvValue)> {
    use EnvValue::{Append, Set};

    let target_env = inputs.target.replace('-', "_");
    let bin = inputs.llvm_bin;

    // The job already links with rustc's own rust-lld, which reads bitcode of
    // rustc's LLVM. rustc gives an MSVC-style linker no LTO level, and lld's
    // LTO back end defaults to -O2; the release profile is -O3.
    let rustflags = [
        "-C linker-plugin-lto".to_string(),
        "-C link-arg=/OPT:lldlto=3".to_string(),
    ];

    vec![
        (
            format!("CC_{target_env}"),
            Set(format!("{bin}\\clang-cl.exe")),
        ),
        // lld-link needs an archive symbol index over aws-lc's bitcode
        // members, which only the LLVM librarian writes.
        (
            format!("AR_{target_env}"),
            Set(format!("{bin}\\llvm-lib.exe")),
        ),
        other_c_cflags(&target_env, ""),
        aws_lc_cflags(&target_env, "-flto=thin".to_string()),
        ("RUSTFLAGS".to_string(), Append(rustflags.join(" "))),
    ]
}

/// Flags for every C library but aws-lc, which stay machine code. cc-rs turns
/// the inherited `-C linker-plugin-lto` into `-flto=thin` for all of them, and
/// jemalloc's configure is handed the same flags; CFLAGS_<target> comes last
/// on cc-rs's command line, so its `-fno-lto` wins.
fn other_c_cflags(target_env: &str, flags: &str) -> (String, EnvValue) {
    let value = if flags.is_empty() {
        "-fno-lto".to_string()
    } else {
        format!("{flags} -fno-lto")
    };
    (format!("CFLAGS_{target_env}"), EnvValue::Append(value))
}

/// The only C compiled to bitcode is aws-lc's. aws-lc-sys compiles with
/// AWS_LC_SYS_CFLAGS_<target>, or else AWS_LC_SYS_CFLAGS, in place of
/// CFLAGS_<target>, so the LTO flags go only there, on top of the flags aws-lc
/// would otherwise use, and after any `-fno-lto` they hold. The
/// target-suffixed name reaches only the target.
fn aws_lc_cflags(target_env: &str, extra: String) -> (String, EnvValue) {
    (
        format!("AWS_LC_SYS_CFLAGS_{target_env}"),
        EnvValue::ExtendFirstSet {
            from: vec![
                "AWS_LC_SYS_CFLAGS".to_string(),
                format!("CFLAGS_{target_env}"),
            ],
            append: extra,
        },
    )
}

/// One line of POSIX shell for a variable.
pub(crate) fn render(name: &str, value: &EnvValue) -> String {
    match value {
        EnvValue::Set(value) => format!("export {name}={}", shell_quote(value)),
        EnvValue::Append(value) => {
            format!(
                "export {name}=\"${{{name}:+${name} }}\"{}",
                shell_quote(value)
            )
        }
        EnvValue::ExtendFirstSet { from, append } => {
            let first = from
                .iter()
                .rev()
                .fold(String::new(), |rest, var| format!("${{{var}:-{rest}}}"));
            format!(
                "{name}=\"{first}\"; export {name}=\"${{{name}:+${name} }}\"{}",
                shell_quote(append)
            )
        }
    }
}

/// The value `name` ends up with, given the current environment, or `None`
/// when it is left alone. Matches what [`render`]'s shell does.
pub(crate) fn resolve(
    name: &str,
    value: &EnvValue,
    lookup: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    let non_empty = |key: &str| lookup(key).filter(|value| !value.is_empty());
    match value {
        EnvValue::Set(value) => Some(value.clone()),
        EnvValue::Append(value) => Some(match non_empty(name) {
            Some(current) => format!("{current} {value}"),
            None => value.clone(),
        }),
        EnvValue::ExtendFirstSet { from, append } => {
            Some(match from.iter().find_map(|key| non_empty(key)) {
                Some(base) => format!("{base} {append}"),
                None => append.clone(),
            })
        }
    }
}

/// LLVM major version from `rustc -vV`.
pub(crate) fn parse_rustc_llvm_major(version: &str) -> Result<u32> {
    let line = version
        .lines()
        .find_map(|line| line.strip_prefix("LLVM version:"))
        .context("rustc -vV did not report an LLVM version")?;
    leading_major(line.trim())
}

/// LLVM major version from `clang --version`.
pub(crate) fn parse_clang_major(version: &str) -> Result<u32> {
    let rest = version
        .split("clang version ")
        .nth(1)
        .context("clang --version did not report a version")?;
    leading_major(rest)
}

fn leading_major(text: &str) -> Result<u32> {
    let digits: String = text.chars().take_while(char::is_ascii_digit).collect();
    digits
        .parse()
        .with_context(|| format!("no major version in {text:?}"))
}

fn capture(program: &str, args: &[&str]) -> Result<String> {
    let output = Command::new(program)
        .args(args)
        .output()
        .with_context(|| format!("{program} is required"))?;
    if !output.status.success() {
        bail!("{program} {} failed", args.join(" "));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

pub(crate) fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', r"'\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_for(target: &str) -> Vec<(String, EnvValue)> {
        cross_lto_env(&CrossLtoInputs {
            target,
            plan: plan(target, "release").expect("covered target"),
            llvm_major: 23,
            clang_resource_dir: "/usr/lib/llvm-23/lib/clang/23",
            libgcc: "/usr/lib/gcc/fixture/libgcc.a",
            llvm_bin: "/fixture/llvm/bin",
            sdk_root: "/fixture/MacOSX.sdk",
            linker_wrapper: "/fixture/wrapper/cross-lto-ld64-clang",
        })
    }

    fn get<'a>(env: &'a [(String, EnvValue)], name: &str) -> &'a str {
        match env
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value)
        {
            Some(
                EnvValue::Set(v) | EnvValue::Append(v) | EnvValue::ExtendFirstSet { append: v, .. },
            ) => v,
            None => panic!("{name} not exported"),
        }
    }

    #[test]
    fn only_release_builds_of_the_shipped_targets_are_covered() {
        assert_eq!(
            plan("aarch64-unknown-linux-musl", "release"),
            Some(Plan::Linux("aarch64-linux-musl"))
        );
        assert_eq!(
            plan("x86_64-unknown-linux-musl", "release"),
            Some(Plan::Linux("x86_64-linux-musl"))
        );
        assert_eq!(plan("aarch64-apple-darwin", "release"), Some(Plan::Darwin));
        assert_eq!(plan("x86_64-apple-darwin", "release"), Some(Plan::Darwin));
        assert_eq!(
            plan("aarch64-pc-windows-msvc", "release"),
            Some(Plan::Windows)
        );
        assert_eq!(plan("x86_64-pc-windows-msvc", "release"), None);
        assert_eq!(plan("aarch64-unknown-linux-musl", "rc"), None);
        assert_eq!(plan("x86_64-unknown-linux-musl", "dev"), None);
        assert_eq!(plan("aarch64-apple-darwin", "ci-throwaway"), None);
        assert_eq!(plan("aarch64-pc-windows-msvc", "ci-throwaway"), None);
        assert_eq!(plan("x86_64-unknown-linux-gnu", "release"), None);
    }

    #[test]
    fn aarch64_points_c_and_the_link_at_matched_llvm_tools() {
        let env = env_for("aarch64-unknown-linux-musl");
        assert_eq!(get(&env, "CC_aarch64_unknown_linux_musl"), "clang-23");
        assert_eq!(get(&env, "AR_aarch64_unknown_linux_musl"), "llvm-ar-23");
        assert_eq!(get(&env, "RANLIB"), "llvm-ranlib-23");
        assert_eq!(
            get(&env, "CFLAGS_aarch64_unknown_linux_musl"),
            "-nostdinc -isystem /usr/include/aarch64-linux-musl \
             -isystem /usr/lib/llvm-23/lib/clang/23/include -fno-lto"
        );
        assert_eq!(
            get(&env, "AWS_LC_SYS_CFLAGS_aarch64_unknown_linux_musl"),
            "-flto=thin -nostdinc -isystem /usr/include/aarch64-linux-musl \
             -isystem /usr/lib/llvm-23/lib/clang/23/include"
        );
        assert_eq!(get(&env, "CARGO_PROFILE_RELEASE_LTO"), "thin");
        let rustflags = get(&env, "RUSTFLAGS");
        assert!(rustflags.starts_with("-C linker-plugin-lto -C linker=clang-23"));
        assert!(rustflags.contains("-C link-arg=-fuse-ld=lld"));
        assert!(rustflags.contains("-C link-arg=--target=aarch64-unknown-linux-musl"));
        assert!(rustflags.contains("-C link-arg=-Wl,-mllvm,-enable-machine-outliner=never"));
        let ldflags = get(&env, "AARCH64_UNKNOWN_LINUX_MUSL_LDFLAGS");
        assert!(ldflags.contains("/usr/lib/aarch64-linux-musl/crt1.o"));
        assert!(ldflags.ends_with("/usr/lib/gcc/fixture/libgcc.a"));
    }

    #[test]
    fn x86_64_has_no_aarch64_codegen_flags() {
        let env = env_for("x86_64-unknown-linux-musl");
        assert!(!get(&env, "RUSTFLAGS").contains("machine-outliner"));
        assert!(get(&env, "X86_64_UNKNOWN_LINUX_MUSL_CPPFLAGS").contains("x86_64-linux-musl"));
        assert!(get(&env, "CFLAGS_x86_64_unknown_linux_musl").contains("x86_64-linux-musl"));
    }

    #[test]
    fn macos_builds_thin_bitcode_and_links_with_ld64_lld() {
        for (target, cflags) in [
            (
                "aarch64-apple-darwin",
                "-flto=thin -mtune=apple-m1 -Xclang -target-feature -Xclang -ccidx",
            ),
            ("x86_64-apple-darwin", "-flto=thin"),
        ] {
            let env = env_for(target);
            let target_env = target.replace('-', "_");
            assert_eq!(get(&env, "SDKROOT"), "/fixture/MacOSX.sdk");
            assert_eq!(
                get(&env, &format!("CC_{target_env}")),
                "/fixture/llvm/bin/clang"
            );
            assert_eq!(
                get(&env, &format!("AR_{target_env}")),
                "/fixture/llvm/bin/llvm-ar"
            );
            assert_eq!(get(&env, "RANLIB"), "/fixture/llvm/bin/llvm-ranlib");
            assert_eq!(get(&env, &format!("CFLAGS_{target_env}")), "-fno-lto");
            assert_eq!(
                get(&env, &format!("AWS_LC_SYS_CFLAGS_{target_env}")),
                cflags
            );
            assert_eq!(
                get(&env, &format!("{}_LDFLAGS", target_env.to_uppercase())),
                "-fuse-ld=lld"
            );
            assert_eq!(
                get(
                    &env,
                    &format!("CARGO_TARGET_{}_LINKER", target_env.to_uppercase())
                ),
                "/fixture/wrapper/cross-lto-ld64-clang"
            );
            assert_eq!(get(&env, "RUSTFLAGS"), "-C linker-plugin-lto");
        }
    }

    // The wrapper is a shell script run by macOS builds; a Windows host
    // cannot run it.
    #[cfg(unix)]
    #[test]
    fn macos_wrapper_turns_plugin_options_into_ld64_lld_options() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        // A stand-in for clang that prints each argument it receives.
        let fake_clang = dir.path().join("fixture clang");
        std::fs::write(&fake_clang, "#!/bin/sh\nprintf '%s|' \"$@\"\n").unwrap();
        std::fs::set_permissions(&fake_clang, std::fs::Permissions::from_mode(0o755)).unwrap();
        let wrapper =
            write_darwin_linker_wrapper(dir.path(), &fake_clang.to_string_lossy()).unwrap();
        let output = Command::new(&wrapper)
            .args([
                "-arch",
                "arm64",
                "-Wl,-plugin-opt=O3,-plugin-opt=mcpu=apple-m1",
                "-Wl,-plugin-opt=mcpu=apple-m1",
                "-Wl,-dead_strip",
                "with space",
                "-fuse-ld=lld",
            ])
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            "-fuse-ld=lld|-arch|arm64|-Wl,--lto-O3|-Wl,-dead_strip|with space|-fuse-ld=lld|"
        );
    }

    #[test]
    fn windows_on_arm_builds_thin_bitcode_and_links_with_rust_lld() {
        let env = env_for("aarch64-pc-windows-msvc");
        assert_eq!(
            get(&env, "CC_aarch64_pc_windows_msvc"),
            "/fixture/llvm/bin\\clang-cl.exe"
        );
        assert_eq!(
            get(&env, "AR_aarch64_pc_windows_msvc"),
            "/fixture/llvm/bin\\llvm-lib.exe"
        );
        assert_eq!(get(&env, "CFLAGS_aarch64_pc_windows_msvc"), "-fno-lto");
        assert_eq!(
            get(&env, "AWS_LC_SYS_CFLAGS_aarch64_pc_windows_msvc"),
            "-flto=thin"
        );
        assert_eq!(
            get(&env, "RUSTFLAGS"),
            "-C linker-plugin-lto -C link-arg=/OPT:lldlto=3"
        );
        // jemalloc and the plain archiver names are not used on Windows.
        assert!(!env.iter().any(|(key, _)| key == "AR" || key == "RANLIB"));
    }

    #[test]
    fn flag_variables_extend_the_value_the_shell_holds() {
        for target in [
            "aarch64-unknown-linux-musl",
            "aarch64-apple-darwin",
            "aarch64-pc-windows-msvc",
        ] {
            let target_env = target.replace('-', "_");
            let env = env_for(target);
            let kinds: Vec<_> = env
                .iter()
                .filter(|(_, value)| !matches!(value, EnvValue::Set(_)))
                .map(|(key, value)| (key.clone(), matches!(value, EnvValue::Append(_))))
                .collect();
            assert_eq!(
                kinds,
                [
                    (format!("CFLAGS_{target_env}"), true),
                    (format!("AWS_LC_SYS_CFLAGS_{target_env}"), false),
                    ("RUSTFLAGS".to_string(), true),
                ]
            );
            assert_eq!(
                env.iter()
                    .find(|(key, _)| *key == format!("AWS_LC_SYS_CFLAGS_{target_env}"))
                    .map(|(_, value)| value),
                Some(&EnvValue::ExtendFirstSet {
                    from: vec![
                        "AWS_LC_SYS_CFLAGS".to_string(),
                        format!("CFLAGS_{target_env}")
                    ],
                    append: get(&env, &format!("AWS_LC_SYS_CFLAGS_{target_env}")).to_string(),
                })
            );
        }
    }

    #[test]
    fn only_aws_lc_is_compiled_to_bitcode() {
        for target in [
            "aarch64-unknown-linux-musl",
            "x86_64-unknown-linux-musl",
            "aarch64-apple-darwin",
            "x86_64-apple-darwin",
            "aarch64-pc-windows-msvc",
        ] {
            let target_env = target.replace('-', "_");
            let env = env_for(target);
            for (key, _) in &env {
                if key.starts_with("AWS_LC_SYS_") || key == "RUSTFLAGS" {
                    continue;
                }
                assert!(
                    !get(&env, key).contains("-flto"),
                    "{target}: {key} would compile other C to bitcode"
                );
            }
            // cc-rs puts CFLAGS_<target> last, so this overrides the
            // `-flto=thin` it derives from `-C linker-plugin-lto`.
            assert!(
                get(&env, &format!("CFLAGS_{target_env}")).ends_with(" -fno-lto")
                    || get(&env, &format!("CFLAGS_{target_env}")) == "-fno-lto",
                "{target}: other C is not kept out of LTO"
            );
            assert!(
                get(&env, &format!("AWS_LC_SYS_CFLAGS_{target_env}")).starts_with("-flto="),
                "{target}: aws-lc is not compiled to bitcode"
            );
        }
    }

    #[test]
    fn rendered_lines_append_in_a_posix_shell() {
        let script = [
            render("FIXTURE_SET", &EnvValue::Set("it's".into())),
            render("FIXTURE_APPEND", &EnvValue::Append("-b c".into())),
            render("FIXTURE_EMPTY", &EnvValue::Append("-b".into())),
            render(
                "FIXTURE_DERIVED",
                &EnvValue::ExtendFirstSet {
                    from: vec!["FIXTURE_MISSING".into(), "FIXTURE_BASE".into()],
                    append: "-z".into(),
                },
            ),
            render(
                "FIXTURE_FIRST",
                &EnvValue::ExtendFirstSet {
                    from: vec!["FIXTURE_APPEND".into(), "FIXTURE_BASE".into()],
                    append: "-z".into(),
                },
            ),
            render(
                "FIXTURE_NONE",
                &EnvValue::ExtendFirstSet {
                    from: vec!["FIXTURE_MISSING".into()],
                    append: "-z w".into(),
                },
            ),
            "printf '%s|' \"$FIXTURE_SET\" \"$FIXTURE_APPEND\" \"$FIXTURE_EMPTY\" \
             \"$FIXTURE_DERIVED\" \"$FIXTURE_FIRST\" \"$FIXTURE_NONE\" \"$FIXTURE_BASE\"; \
             sh -c 'printf \"%s|\" \"$FIXTURE_NONE\"'"
                .to_string(),
        ]
        .join("\n");
        let output = Command::new("sh")
            .arg("-c")
            .arg(&script)
            .env_clear()
            .env("FIXTURE_APPEND", "-a")
            .env("FIXTURE_BASE", "-y")
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            "it's|-a -b c|-b|-y -z|-a -b c -z|-z w|-y|-z w|"
        );
    }

    #[test]
    fn resolved_values_match_the_shell() {
        let lookup = |key: &str| match key {
            "FIXTURE_APPEND" => Some("-a".to_string()),
            "FIXTURE_BASE" => Some("-y".to_string()),
            "FIXTURE_BLANK" => Some(String::new()),
            _ => None,
        };
        let resolved = |name: &str, value: EnvValue| resolve(name, &value, lookup);
        assert_eq!(
            resolved("FIXTURE_SET", EnvValue::Set("it's".into())),
            Some("it's".into())
        );
        assert_eq!(
            resolved("FIXTURE_APPEND", EnvValue::Append("-b c".into())),
            Some("-a -b c".into())
        );
        assert_eq!(
            resolved("FIXTURE_EMPTY", EnvValue::Append("-b".into())),
            Some("-b".into())
        );
        assert_eq!(
            resolved("FIXTURE_BLANK", EnvValue::Append("-b".into())),
            Some("-b".into())
        );
        let derived = |from: &[&str]| EnvValue::ExtendFirstSet {
            from: from.iter().map(|key| key.to_string()).collect(),
            append: "-z".into(),
        };
        assert_eq!(
            resolved(
                "FIXTURE_DERIVED",
                derived(&["FIXTURE_MISSING", "FIXTURE_BLANK", "FIXTURE_BASE"])
            ),
            Some("-y -z".into())
        );
        assert_eq!(
            resolved(
                "FIXTURE_FIRST",
                derived(&["FIXTURE_APPEND", "FIXTURE_BASE"])
            ),
            Some("-a -z".into())
        );
        assert_eq!(
            resolved(
                "FIXTURE_NONE",
                derived(&["FIXTURE_MISSING", "FIXTURE_BLANK"])
            ),
            Some("-z".into())
        );
    }

    #[test]
    fn llvm_majors_parse_from_rustc_and_clang() {
        let rustc = "rustc 1.100.1 (20ddd0171 2026-11-25)\nbinary: rustc\n\
                     host: aarch64-unknown-linux-gnu\nrelease: 1.100.1\nLLVM version: 23.1.5\n";
        assert_eq!(parse_rustc_llvm_major(rustc).unwrap(), 23);
        assert!(parse_rustc_llvm_major("rustc 1.100.1\n").is_err());
        let clang = "Ubuntu clang version 23.1.7 (++20261120)\nTarget: aarch64-unknown-linux-gnu\n";
        assert_eq!(parse_clang_major(clang).unwrap(), 23);
        assert!(parse_clang_major("gcc (Ubuntu) 15.2.0").is_err());
    }
}
