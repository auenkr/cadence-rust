# Compact shared ELF attribution

The experiment starts from `5609836e6d2b11c6fdf6a1c39e01b572160e96ee` and runs on the `t3/compact-binary-size-attribution` branch. The compact image installs one x86-64 ELF under three hardlinked launch names for four service roles. The raw target is 33.93 MiB, or at most 35,578,183 bytes. The archive is a separate, tool-free `tar.xz` containing those launch names.

The [initial hosted comparison](https://github.com/auenkr/cadence-rust/actions/runs/48481154863) is running at head `0ba8ca58aced7c4871c557cf0e02124791e68b38`. Its matrix contains the stripped control, a symbolized control for section and symbol attribution, an lld `--icf=safe` variant, and lld `--icf=safe` with three SQLite macros. Each linker variant runs the packaged MySQL Go SDK workflow. No local Cargo or Go validation was used.

The lld comparison measures the combined effect of switching linkers and enabling safe identical code folding. The SQLite macro variant is exploratory because removing shared-cache support, deprecations and default memory-status accounting changes SQLite capabilities. A MySQL workflow cannot validate those SQLite behaviors.
