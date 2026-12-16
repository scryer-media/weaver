// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Sets `rustls_tls` on the targets that build no s2n-tls and carry TLS on the
// rustls/aws-lc backend alone: Windows, and 32-bit Android, where s2n-tls
// does not compile. Cargo.toml names the same targets for the s2n
// dependencies; the two must agree.
fn main() {
    println!("cargo::rustc-check-cfg=cfg(rustls_tls)");
    let windows = std::env::var_os("CARGO_CFG_WINDOWS").is_some();
    let os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let width = std::env::var("CARGO_CFG_TARGET_POINTER_WIDTH").unwrap_or_default();
    if windows || (os == "android" && width == "32") {
        println!("cargo::rustc-cfg=rustls_tls");
    }
}
