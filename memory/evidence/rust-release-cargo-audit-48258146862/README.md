# Rust Cadence release candidate dependency audit

GitHub Actions ran cargo-audit **0.23.0** against the verified `rust/Cargo.lock` from release candidate `15702a33c31865107b42677e6598b825462061b8` on **2026-12-09 at 08:11:48 UTC**. It found **20 vulnerability advisories** across seven crates and **8 informational warnings** across seven crates (five unmaintained advisories and three unsound advisories). The vulnerability advisories include two high, three medium, and 15 without a reported CVSS score. Both scanner processes exited `1` for vulnerability findings. GitHub Actions concluded **success** after validating the completed reports and uploading them. [Run 48258146862](https://github.com/auenkr/cadence-rust/actions/runs/48258146862) · [Scanner status](status.txt)

The scan covered all **502 package entries** in the workspace lockfile, including optional, feature-dependent, and platform-specific dependencies present in the file. The lockfile contains 487 crates.io entries and 15 workspace or path entries. Cargo-audit matches RustSec crate advisories against the crates.io entries. This scan does not establish Rust call-path reachability or which dependencies and system packages are present in the packaged images. Registry yank checks were disabled so both formats used only the captured RustSec snapshot. [Raw JSON report](cargo-audit.json) · [Raw terminal report](cargo-audit.txt)

## Findings

The severity and upgrade ranges below come from cargo-audit. A dash means the advisory supplied no CVSS score. “Unaffected” is the scanner's version label when it has no patched range and reports a newer version outside the affected range.

| Finding | Locked crate | CVSS | Reported upgrade | Advisory |
| --- | --- | --- | --- | --- |
| Vulnerability | `ctutils 0.4.3` | — | `>=0.4.4` (patched) | [RUSTSEC-2026-0385](https://rustsec.org/advisories/RUSTSEC-2026-0385.html) |
| Vulnerability | `hickory-proto 0.24.4` | — | `>=0.26.1` (patched) | [RUSTSEC-2026-0119](https://rustsec.org/advisories/RUSTSEC-2026-0119.html) |
| Vulnerability | `hickory-proto 0.24.4` | — | `>=0.26.2` (patched) | [RUSTSEC-2026-0487](https://rustsec.org/advisories/RUSTSEC-2026-0487.html) |
| Vulnerability | `hickory-proto 0.24.4` | — | `>=0.26.2` (patched) | [RUSTSEC-2026-0489](https://rustsec.org/advisories/RUSTSEC-2026-0489.html) |
| Vulnerability | `hickory-proto 0.24.4` | — | `>=0.26.2` (patched) | [RUSTSEC-2026-0490](https://rustsec.org/advisories/RUSTSEC-2026-0490.html) |
| Vulnerability | `hickory-proto 0.24.4` | — | `>=0.26.2` (patched) | [RUSTSEC-2026-0491](https://rustsec.org/advisories/RUSTSEC-2026-0491.html) |
| Vulnerability | `hickory-proto 0.24.4` | 7.5 (high) | `>=0.26.0-beta.1` (unaffected) | [RUSTSEC-2026-0505](https://rustsec.org/advisories/RUSTSEC-2026-0505.html) |
| Vulnerability | `hickory-proto 0.24.4` | — | `>=0.26.0-beta.1` (unaffected) | [RUSTSEC-2026-0511](https://rustsec.org/advisories/RUSTSEC-2026-0511.html) |
| Vulnerability | `hickory-proto 0.24.4` | 5.3 (medium) | `>=0.26.0-beta.1` (unaffected) | [RUSTSEC-2026-0512](https://rustsec.org/advisories/RUSTSEC-2026-0512.html) |
| Vulnerability | `hickory-proto 0.24.4` | — | `>=0.26.0-beta.1` (unaffected) | [RUSTSEC-2026-0530](https://rustsec.org/advisories/RUSTSEC-2026-0530.html) |
| Vulnerability | `hickory-proto 0.24.4` | 5.9 (medium) | `>=0.26.0-beta.1` (unaffected) | [RUSTSEC-2026-0531](https://rustsec.org/advisories/RUSTSEC-2026-0531.html) |
| Vulnerability | `hickory-proto 0.24.4` | — | `>=0.26.0-beta.1` (unaffected) | [RUSTSEC-2026-0550](https://rustsec.org/advisories/RUSTSEC-2026-0550.html) |
| Vulnerability | `hickory-proto 0.24.4` | — | `>=0.26.0-beta.1` (unaffected) | [RUSTSEC-2026-0551](https://rustsec.org/advisories/RUSTSEC-2026-0551.html) |
| Vulnerability | `hickory-resolver 0.24.4` | 7.5 (high) | `>=0.26.2` (patched) | [RUSTSEC-2026-0514](https://rustsec.org/advisories/RUSTSEC-2026-0514.html) |
| Vulnerability | `libsqlite3-sys 0.30.1` | 6.8 (medium) | `>=0.39.0` (patched) | [RUSTSEC-2026-0459](https://rustsec.org/advisories/RUSTSEC-2026-0459.html) |
| Vulnerability | `rustls-webpki 0.103.15` | — | `>=0.103.16, <0.104.0-alpha.1 OR >=0.104.0-alpha.8` (patched) | [RUSTSEC-2026-0382](https://rustsec.org/advisories/RUSTSEC-2026-0382.html) |
| Vulnerability | `serde_json 1.0.154` | — | `>=1.0.157` (patched) | [RUSTSEC-2026-0649](https://rustsec.org/advisories/RUSTSEC-2026-0649.html) |
| Vulnerability | `serde_json 1.0.154` | — | `>=1.0.157` (patched) | [RUSTSEC-2026-0650](https://rustsec.org/advisories/RUSTSEC-2026-0650.html) |
| Vulnerability | `serde_json 1.0.154` | — | `>=1.0.156` (patched) | [RUSTSEC-2026-0659](https://rustsec.org/advisories/RUSTSEC-2026-0659.html) |
| Vulnerability | `url 2.5.8` | — | `>=2.5.9` (patched) | [RUSTSEC-2026-0592](https://rustsec.org/advisories/RUSTSEC-2026-0592.html) |
| Unmaintained | `chrono 0.4.45` | — | No fixed upgrade reported | [RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543.html) |
| Unmaintained | `chrono-tz 0.10.4` | — | No fixed upgrade reported | [RUSTSEC-2026-0555](https://rustsec.org/advisories/RUSTSEC-2026-0555.html) |
| Unmaintained | `paste 1.0.15` | — | No fixed upgrade reported | [RUSTSEC-2024-0436](https://rustsec.org/advisories/RUSTSEC-2024-0436.html) |
| Unmaintained | `rustls-pemfile 2.2.0` | — | No fixed upgrade reported | [RUSTSEC-2025-0134](https://rustsec.org/advisories/RUSTSEC-2025-0134.html) |
| Unmaintained | `unsafe-libyaml 0.2.11` | — | No fixed upgrade reported | [RUSTSEC-2024-0449](https://rustsec.org/advisories/RUSTSEC-2024-0449.html) |
| Unsound | `lru 0.12.5` | — | `>=0.16.3` (patched) | [RUSTSEC-2026-0002](https://rustsec.org/advisories/RUSTSEC-2026-0002.html) |
| Unsound | `lru 0.12.5` | — | `>=0.18.2` (patched) | [RUSTSEC-2026-0253](https://rustsec.org/advisories/RUSTSEC-2026-0253.html) |
| Unsound | `rustix 1.1.5` | — | `>=1.1.6` (patched) | [RUSTSEC-2026-0486](https://rustsec.org/advisories/RUSTSEC-2026-0486.html) |

## Provenance and verification

- The CI workflow head and workflow checkout were both `7adec6742070902fb79ce6f16e51e2b40af26bf3`. The runner used standard GitHub-hosted `ubuntu-latest` (Ubuntu 26.4 x86_64). It installed official cargo-audit `=0.23.0` from crates.io with `cargo install --locked`, Rust/Cargo `1.100.1`, and a fresh target directory. [Workflow source](https://github.com/auenkr/cadence-rust/blob/7adec6742070902fb79ce6f16e51e2b40af26bf3/.github/workflows/repro-build-hash.yml) · [Runner provenance](provenance.txt)
- CI checked the release Rust tree `b59f32d80e6e6b7df3c283c44cc16d254c47668a`, the lockfile Git blob `52eb744eccace4a3768f1c191705e3931637cc42`, and lockfile SHA-256 `e75535c984951fb350be55ba61bb8a93e7c29cfb71c93fa8c54fc6bc53ffbfb8`. The same lockfile blob is present at docs-only commit `e4d69813cc14702829d9b5c2a831f873d0aa340d`. [Release lockfile](https://github.com/auenkr/cadence-rust/blob/15702a33c31865107b42677e6598b825462061b8/rust/Cargo.lock)
- The official RustSec database snapshot was `35cac1c5054654c38bccc4e77818412dd03f1f3d`, committed at `2026-12-08T11:47:55Z` and fetched at `2026-12-09T08:11:48Z`. CI verified the clean Git checkout before and after the two scans. Cargo-audit's local database reader leaves the Git commit and update fields null in its JSON when using `--no-fetch`. The workflow ran the scanner from `rust/` with `audit --file Cargo.lock --db <snapshot> --no-fetch --no-yanked --color never --format terminal` and repeated it with `--format json`. [Database snapshot](https://github.com/RustSec/advisory-db/commit/35cac1c5054654c38bccc4e77818412dd03f1f3d) · [Runner provenance](provenance.txt)
- The downloaded ZIP matched GitHub's SHA-256 `c97d4cb5e3f52eaf433aa29271536ce566f5766a7e77a3e94f8a87e18399e70a` for artifact `16261728496` with three-day retention. All five raw files in the archive passed `sha256sum --check --strict SHA256SUMS`. The ZIP and its files are preserved here for verification after expiration. [GitHub artifact](https://github.com/auenkr/cadence-rust/actions/runs/48258146862/artifacts/16261728496) · [Verified ZIP](rust-release-cargo-audit.zip) · [Checksum manifest](SHA256SUMS)
