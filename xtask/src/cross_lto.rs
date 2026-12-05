// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Build environment for cross-language LTO on the shipped Linux binaries.
//!
//! The C libraries Weaver links (aws-lc, s2n-tls, jemalloc, zstd, SQLite,
//! BLAKE3's NEON code) are compiled by clang to LLVM bitcode, and rustc emits
//! bitcode too (`-C linker-plugin-lto`). lld then optimises Rust and C as one
//! module, so hot Rust-to-C calls such as `s2n_recv` and the aws-lc digest and
//! cipher entry points can be inlined.
//!
//! This only applies to the `release` profile of the musl Linux targets. Every
//! other target and profile gets no output and builds as before, so local
//! `cargo build` and `cargo nextest` need neither clang nor lld.
//!
//! clang must use the same LLVM major version as rustc: lld reads both
//! compilers' bitcode, and LLVM only reads bitcode from its own or older
//! releases.
//!
//! The output is shell to `eval` or `source`. Flag variables extend whatever
//! value the shell holds at that point, so it can be produced before the
//! build sets its own CFLAGS, RUSTFLAGS and AWS_LC_SYS_CFLAGS.

use anyhow::{Context, Result, bail};
use clap::Args;
use std::path::Path;
use std::process::Command;

#[derive(Args)]
pub(crate) struct CrossLtoEnvArgs {
    /// Rust target triple being built.
    #[arg(long)]
    target: String,
    /// Cargo profile being built.
    #[arg(long)]
    profile: String,
}

/// The matched LLVM tools the environment points at.
#[derive(Debug)]
pub(crate) struct CrossLtoInputs<'a> {
    pub target: &'a str,
    pub llvm_major: u32,
    pub clang_resource_dir: &'a str,
    pub libgcc: &'a str,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum EnvValue {
    /// Replace the variable.
    Set(String),
    /// Append to the variable, or set it when it is empty.
    Append(String),
    /// When `from` is non-empty, set the variable to `from`'s value with
    /// `append` added; otherwise leave it alone.
    ExtendFromIfSet { from: String, append: String },
}

/// Musl multiarch name of a supported target, or `None` when cross-language
/// LTO is not used for that target and profile.
pub(crate) fn musl_multiarch(target: &str, profile: &str) -> Option<&'static str> {
    if profile != "release" {
        return None;
    }
    match target {
        "aarch64-unknown-linux-musl" => Some("aarch64-linux-musl"),
        "x86_64-unknown-linux-musl" => Some("x86_64-linux-musl"),
        _ => None,
    }
}

pub(crate) fn run(args: CrossLtoEnvArgs) -> Result<()> {
    let Some(multiarch) = musl_multiarch(&args.target, &args.profile) else {
        return Ok(());
    };
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    let llvm_major = parse_rustc_llvm_major(&capture(&rustc, &["-vV"])?)?;
    let clang = format!("clang-{llvm_major}");
    let clang_major = parse_clang_major(&capture(&clang, &["--version"])?)?;
    if clang_major != llvm_major {
        bail!("{clang} reports LLVM {clang_major}, but rustc uses LLVM {llvm_major}");
    }
    for tool in [
        format!("ld.lld-{llvm_major}"),
        format!("llvm-ar-{llvm_major}"),
        format!("llvm-ranlib-{llvm_major}"),
    ] {
        capture(&tool, &["--version"]).with_context(|| format!("{tool} is required"))?;
    }
    let resource_dir = capture(&clang, &["-print-resource-dir"])?;
    let crt1 = format!("/usr/lib/{multiarch}/crt1.o");
    if !Path::new(&crt1).is_file() {
        bail!("{crt1} is missing; install the musl development files for {multiarch}");
    }
    // jemalloc's configure links test programs, and musl's printf needs the
    // compiler support library. The gnu triple points clang at GCC's copy.
    let gnu = args.target.replace("-unknown-linux-musl", "-linux-gnu");
    let libgcc = capture(
        &clang,
        &[&format!("--target={gnu}"), "-print-libgcc-file-name"],
    )?;
    let libgcc = libgcc.trim();
    if !Path::new(libgcc).is_file() {
        bail!("libgcc for {gnu} not found (clang reported {libgcc}); install GCC for {gnu}");
    }

    let inputs = CrossLtoInputs {
        target: &args.target,
        llvm_major,
        clang_resource_dir: resource_dir.trim(),
        libgcc,
    };
    for (name, value) in cross_lto_env(&inputs) {
        println!("{}", render(&name, &value));
    }
    Ok(())
}

/// The variables to export, in order.
pub(crate) fn cross_lto_env(inputs: &CrossLtoInputs<'_>) -> Vec<(String, EnvValue)> {
    use EnvValue::{Append, ExtendFromIfSet, Set};

    let target = inputs.target;
    let major = inputs.llvm_major;
    let multiarch = musl_multiarch(target, "release").expect("supported target");
    let target_env = target.replace('-', "_");
    let target_upper = target_env.to_uppercase();

    // clang has no musl sysroot of its own on Debian-family hosts and would
    // otherwise pick up glibc headers, so the musl and compiler headers are
    // named explicitly. Full LTO matches the release profile's `lto = "fat"`.
    let headers = format!(
        "-nostdinc -isystem /usr/include/{multiarch} -isystem {}/include",
        inputs.clang_resource_dir
    );
    let lto_cflags = format!("-flto=full {headers}");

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
        // lld needs an archive symbol index over bitcode members, which only
        // the LLVM archiver writes. jemalloc's configure reads the plain names.
        (format!("AR_{target_env}"), Set(format!("llvm-ar-{major}"))),
        ("AR".to_string(), Set(format!("llvm-ar-{major}"))),
        ("RANLIB".to_string(), Set(format!("llvm-ranlib-{major}"))),
        (format!("CFLAGS_{target_env}"), Append(lto_cflags.clone())),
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
        // aws-lc-sys reads AWS_LC_SYS_CFLAGS in place of CFLAGS_<target>,
        // for host builds too, which still use the system compiler. The
        // target-suffixed name takes precedence and reaches only the target.
        (
            format!("AWS_LC_SYS_CFLAGS_{target_env}"),
            ExtendFromIfSet {
                from: "AWS_LC_SYS_CFLAGS".to_string(),
                append: lto_cflags,
            },
        ),
        ("RUSTFLAGS".to_string(), Append(rustflags.join(" "))),
    ]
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
        EnvValue::ExtendFromIfSet { from, append } => format!(
            "if [ -n \"${{{from}:-}}\" ]; then export {name}=\"${from} \"{}; fi",
            shell_quote(append)
        ),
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
            llvm_major: 23,
            clang_resource_dir: "/usr/lib/llvm-23/lib/clang/23",
            libgcc: "/usr/lib/gcc/fixture/libgcc.a",
        })
    }

    fn get<'a>(env: &'a [(String, EnvValue)], name: &str) -> &'a str {
        match env
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value)
        {
            Some(
                EnvValue::Set(v)
                | EnvValue::Append(v)
                | EnvValue::ExtendFromIfSet { append: v, .. },
            ) => v,
            None => panic!("{name} not exported"),
        }
    }

    #[test]
    fn only_release_musl_linux_targets_are_supported() {
        assert_eq!(
            musl_multiarch("aarch64-unknown-linux-musl", "release"),
            Some("aarch64-linux-musl")
        );
        assert_eq!(
            musl_multiarch("x86_64-unknown-linux-musl", "release"),
            Some("x86_64-linux-musl")
        );
        assert_eq!(musl_multiarch("aarch64-unknown-linux-musl", "rc"), None);
        assert_eq!(musl_multiarch("x86_64-unknown-linux-musl", "dev"), None);
        assert_eq!(musl_multiarch("x86_64-unknown-linux-gnu", "release"), None);
        assert_eq!(musl_multiarch("aarch64-apple-darwin", "release"), None);
        assert_eq!(musl_multiarch("x86_64-pc-windows-msvc", "release"), None);
    }

    #[test]
    fn aarch64_points_c_and_the_link_at_matched_llvm_tools() {
        let env = env_for("aarch64-unknown-linux-musl");
        assert_eq!(get(&env, "CC_aarch64_unknown_linux_musl"), "clang-23");
        assert_eq!(get(&env, "AR_aarch64_unknown_linux_musl"), "llvm-ar-23");
        assert_eq!(get(&env, "RANLIB"), "llvm-ranlib-23");
        assert_eq!(
            get(&env, "CFLAGS_aarch64_unknown_linux_musl"),
            "-flto=full -nostdinc -isystem /usr/include/aarch64-linux-musl \
             -isystem /usr/lib/llvm-23/lib/clang/23/include"
        );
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
    fn flag_variables_extend_the_value_the_shell_holds() {
        let env = env_for("aarch64-unknown-linux-musl");
        let kinds: Vec<_> = env
            .iter()
            .filter(|(_, value)| !matches!(value, EnvValue::Set(_)))
            .map(|(key, value)| (key.as_str(), matches!(value, EnvValue::Append(_))))
            .collect();
        assert_eq!(
            kinds,
            [
                ("CFLAGS_aarch64_unknown_linux_musl", true),
                ("AWS_LC_SYS_CFLAGS_aarch64_unknown_linux_musl", false),
                ("RUSTFLAGS", true),
            ]
        );
    }

    #[test]
    fn rendered_lines_append_in_a_posix_shell() {
        let script = [
            render("FIXTURE_SET", &EnvValue::Set("it's".into())),
            render("FIXTURE_APPEND", &EnvValue::Append("-b c".into())),
            render("FIXTURE_EMPTY", &EnvValue::Append("-b".into())),
            render(
                "FIXTURE_DERIVED",
                &EnvValue::ExtendFromIfSet {
                    from: "FIXTURE_BASE".into(),
                    append: "-z".into(),
                },
            ),
            render(
                "FIXTURE_UNSET",
                &EnvValue::ExtendFromIfSet {
                    from: "FIXTURE_MISSING".into(),
                    append: "-z".into(),
                },
            ),
            "printf '%s|' \"$FIXTURE_SET\" \"$FIXTURE_APPEND\" \"$FIXTURE_EMPTY\" \
             \"$FIXTURE_DERIVED\" \"$FIXTURE_BASE\" \"${FIXTURE_UNSET-unset}\""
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
            "it's|-a -b c|-b|-y -z|-y|unset|"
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
