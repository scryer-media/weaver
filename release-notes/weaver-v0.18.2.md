# Weaver 0.18.2 release notes

Everything below is new since 0.18.1.

## Release provenance

- **New provenance file.** Releases carry
  `weaver-provenance.sigstore.json` in place of
  `weaver-provenance.intoto.jsonl`. It is a Sigstore bundle with SLSA
  provenance for every release asset, made by Weaver's own release
  workflow.
- **Checking an asset.** Verify a download against it with
  `gh attestation verify <file> --bundle weaver-provenance.sigstore.json --repo scryer-media/weaver`.
- **Container image.** The image's provenance is attached to it in the
  registry and checks the same way with
  `gh attestation verify oci://ghcr.io/scryer-media/weaver@<digest> --repo scryer-media/weaver`.
