# Weaver fuzz targets

The standalone fuzz crate covers Weaver's untrusted NZB XML and yEnc article
boundaries without adding fuzzing dependencies to shipped binaries or ordinary
workspace builds.

Build both targets with the installed nightly toolchain:

```bash
cargo +nightly fuzz build -O --debug-assertions
```

Use a temporary writable corpus for local campaigns so the checked-in seed
inputs stay unchanged:

```bash
cp -R fuzz/seeds/nzb_parser /tmp/weaver-nzb-corpus
cargo +nightly fuzz run nzb_parser /tmp/weaver-nzb-corpus
```

Replace `nzb_parser` with `yenc_article` for the yEnc target. To reproduce a
crash, pass its path after the target name:

```bash
cargo +nightly fuzz run nzb_parser path/to/crash-input
```

A failing CI run says only which target failed. Its input and trace are kept
for 90 days as the `fuzz-failure-cflite-pr` artifact, encrypted with
[age](https://age-encryption.org) to the maintainers' key. A pull request from
a fork has no key, so its failing input is not kept; run the target locally.
To read a kept file:

```bash
age -d -i <key file> fuzz-failure-cflite-pr.tar.age | tar -xf -
```

For a campaign that should accumulate coverage across runs, copy the seeds to
a durable directory outside the checkout and keep reusing that directory.
Periodically reduce it before review:

```bash
cargo +nightly fuzz cmin -O --debug-assertions nzb_parser /path/to/nzb-corpus
```

The checked-in seeds are a small, reviewed semantic corpus distilled from
longer local campaigns; generated hash-named inputs should be minimized and
inspected before being added here.
