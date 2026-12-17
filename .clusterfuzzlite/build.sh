#!/bin/bash -eu
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

cd "$SRC/weaver"

cargo +nightly fuzz build -O --debug-assertions

readonly target_dir="fuzz/target/x86_64-unknown-linux-gnu/release"
# cargo-fuzz builds every registered target. Package the protocol targets
# even when they do not have a separate dictionary or seed corpus.
for source in fuzz/fuzz_targets/i2p_*.rs; do
    target=$(basename "$source" .rs)
    cp "$target_dir/$target" "$OUT/$target"
done
for target in nzb_parser yenc_article yenc_decode_tiers yenc_encode_tiers yenc_roundtrip; do
    cp "$target_dir/$target" "$OUT/$target"
    cp "fuzz/dictionaries/$target.dict" "$OUT/$target.dict"
    cp "fuzz/options/$target.options" "$OUT/$target.options"
    (
        cd "fuzz/seeds/$target"
        python3 -m zipfile -c "$OUT/${target}_seed_corpus.zip" ./*
    )
done
