# Reproducible Rust binary hash across runner CPUs (2026-11-28)

Branch `repro-build-hash`. Follow-up to review item 4 (`review-fixability-20261128.md`). No Rust source changes.

## Diagnosis (existing 50bdf2041 benchmark runs 46128676756 AMD EPYC 9V74 vs 46128687923 Xeon 8573C)
- Same base image digest (`rust:1-alpine@sha256:8d0e82ab…`), same build path `/src/rust` (docker), same rustc 1.100.1 (20ddd0171) in the CI logs, same cargo-chef recipe flow. The build logs differ only in timings.
- So toolchain version and build path are NOT the cause. The hash difference tracks the runner CPU model (Intel Xeon Platinum 8573C / 8370C), not the vendor. `rust:1-alpine` was a floating tag, so pinning is still worthwhile.

## Change
- `rust/rust-toolchain.toml`: channel 1.100.1, minimal profile + clippy, rustfmt.
- `rust/Dockerfile`: toolchain file copied before `cargo chef cook`; `ENV RUSTFLAGS=--remap-path-prefix=/src=/build,/usr/local/cargo=/cargo,/usr/local/rustup=/rustup` (PROFILE=1 appends frame pointers); `--locked` on cook and build; `rustc -vV` saved to `/rustc-vV.txt` and exported by the `binaries` target. No target-cpu anywhere.
- `history-restartgate.yml` release build: `--locked`, RUSTUP_TOOLCHAIN from the pin, remap flags, `rustc -vV` in `out/`.
- New `repro-build-hash.yml` (push trigger on this branch; fresh, no layer cache; 4 docker + 4 native jobs per run; records lscpu model, rustc -vV, sha256).

## Results (3 runs: 46159822896, 46159832973, 46159843321; head e0f2fa61/94a2c25e/6a401c08)
Docker (benchmark Dockerfile, fat LTO, cgu=1), cadence-server / cadence-history hash prefixes:

| Run-job | CPU | server | history |
|--|--|--|--|
| 822896-1 | Intel Xeon Platinum 8573C | 0b51ca3c5076 | 53da0a3538ce |
| 822896-2 | AMD EPYC 7763 | 78e094e88d74 | 075eb5375597 |
| 822896-3 | AMD EPYC 7763 | 78e094e88d74 | 075eb5375597 |
| 822896-4 | Intel Xeon 6975P-C | 78e094e88d74 | 075eb5375597 |
| 832973-1..4 | EPYC 7763, 9V74, 7763, 9V45 | 78e094e88d74 | 075eb5375597 |
| 843321-4 | EPYC 9V74 | 78e094e88d74 | 075eb5375597 |

Native `cargo build --release --locked` (fat LTO, cgu=1, remap): 12 builds (AMD 9V45/9V74/7763, Intel 6975P-C/6973P-C): all `8d4fb8ae3632` / `6dc045e22768` — identical. No native build landed on an 8573C.
rust-ci full on the branch (46159812074): success with the pin. (Last run's docker jobs 1-3 were not collected.)

## Verdict
Mostly reproducible, not fully. 8 of 9 docker builds and 12 of 12 native builds are identical across AMD and Intel (6973P/6975P). One docker build, on Xeon Platinum 8573C, still differs, matching the earlier Intel-run pattern. Pin and remap did not change that, so the remaining cause is a CPU-dependent step inside the container build on that model (suspect: a C dependency build script, e.g. jemalloc/aws-lc, probing CPU features; unconfirmed). Parity is unaffected: both arms of a benchmark run share one binary. Next step if wanted: keep both 8573C binaries as artifacts and diff them to find the differing object.
