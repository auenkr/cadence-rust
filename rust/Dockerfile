# Rust Cadence server image. The final stage is NOT based on the Go image: it is built on its
# own alpine base with the same file layout, user (cadence:1000), ENV, EXPOSE, ENTRYPOINT
# (/docker-entrypoint.sh), CMD (/start-cadence.sh) as upstream `go/Dockerfile` (cadence-auto-setup).
# From the Go image stage it copies ONLY the Go tool binaries (cadence CLI, cadence-sql-tool,
# cadence-cassandra-tool, dockerize) and the schema/config files; there is no Go server binary.
# cadence-server = rust/docker/cadence-server-dispatch.sh -> Rust cadence-server-real
# (frontend/matching), Rust cadence-history or Rust cadence-worker (SERVICES=worker).
# Build (context = repo root):
#   docker build -f go/Dockerfile --target cadence-auto-setup -t cadence-go:ci go
#   docker build -f rust/Dockerfile --build-arg GO_IMAGE=cadence-go:ci -t cadence-rust:ci .
ARG GO_IMAGE=cadence-go:ci
ARG ALPINE_IMAGE=alpine:3.24
ARG RUST_IMAGE=rust:1-alpine

FROM ${RUST_IMAGE} AS chef
# cmake/build-base/openssl-dev/cyrus-sasl-dev = alpine names of Debian cmake, build-essential, libssl-dev,
# libsasl2-dev (needed by rdkafka in the Rust Worker); rdkafka-sys configure also needs bash + zlib.
RUN apk add --no-cache musl-dev gcc g++ make build-base cmake perl git pkgconf openssl-dev openssl-libs-static linux-headers cyrus-sasl-dev bash zlib-dev zlib-static
RUN cargo install cargo-chef --locked --version 0.1.68
WORKDIR /src

# Dependency-only layer: the recipe only changes when Cargo.toml/Cargo.lock change, so the
# (expensive) third-party crate compile is reused from the layer cache across source edits.
FROM chef AS planner
COPY go/idls go/idls
COPY go/proto go/proto
COPY rust rust
WORKDIR /src/rust
RUN cargo chef prepare --recipe-path /recipe.json

FROM chef AS compile
COPY go/idls go/idls
COPY go/proto go/proto
WORKDIR /src/rust
# A/B with the old build: --build-arg RELEASE_LTO=off --build-arg RELEASE_CODEGEN_UNITS=16
# Gates use RELEASE_LTO=thin RELEASE_CODEGEN_UNITS=16; benchmarks keep the fat/1 defaults.
ARG RELEASE_LTO=fat
ARG RELEASE_CODEGEN_UNITS=1
# Release publishing adds the DynamoDB backends without changing benchmark and gate defaults.
ARG RUST_EXTRA_FEATURES=""
# Reproducible build: fixed path prefixes (never target-cpu=native), cargo --locked, rust/rust-toolchain.toml pins rustc.
ENV RUSTFLAGS="--remap-path-prefix=/src=/build --remap-path-prefix=/usr/local/cargo=/cargo --remap-path-prefix=/usr/local/rustup=/rustup"
# jemalloc's configure reads CPUID for the virtual-address width (LG_VADDR): 57 on 5-level-paging CPUs
# (e.g. Xeon Platinum 8573C), 48 elsewhere, which changed the binary per runner. Pin the autoconf cache value
# to 48 (x86_64 4-level paging; Linux only hands out addresses above 47 bits on explicit request).
ARG JE_LG_VADDR=48
ENV CARGO_BUILD_JOBS=2 OPENSSL_STATIC=1 OPENSSL_DIR=/usr CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_LTO=${RELEASE_LTO} CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${RELEASE_CODEGEN_UNITS}
COPY rust/rust-toolchain.toml /src/rust/rust-toolchain.toml
COPY rust/vendor /src/rust/vendor
COPY --from=planner /recipe.json /recipe.json
RUN if [ -n "$JE_LG_VADDR" ]; then export je_cv_lg_vaddr=$JE_LG_VADDR; fi; cargo chef cook --locked --release --recipe-path /recipe.json -p cadence-server -p cadence-history -p cadence-worker --features "jemalloc-default,cadence-history/jemalloc-default${RUST_EXTRA_FEATURES:+,$RUST_EXTRA_FEATURES}"
COPY rust /src/rust
ARG PROFILE=0
ARG HEAP_PROFILE=0
# PROFILE=1 (perf runs only): frame pointers + symbols (no line tables: the line-tables LTO build killed the runner), same opt level.
RUN if [ -n "$JE_LG_VADDR" ]; then export je_cv_lg_vaddr=$JE_LG_VADDR; fi; \
    if [ "$PROFILE" = 1 ]; then export CARGO_PROFILE_RELEASE_STRIP=none RUSTFLAGS="$RUSTFLAGS -C force-frame-pointers=yes"; fi; \
    HF=""; if [ "$HEAP_PROFILE" = 1 ]; then export CARGO_PROFILE_RELEASE_STRIP=none; HF=",cadence-history/heap-profile"; fi; \
    rustc -vV > /rustc-vV.txt && cargo build --locked --release -p cadence-server -p cadence-history -p cadence-worker --features "jemalloc-default,cadence-history/jemalloc-default${RUST_EXTRA_FEATURES:+,$RUST_EXTRA_FEATURES}$HF" \
    && (find target/release/build -path "*tikv-jemalloc-sys*" -name jemalloc_internal_defs.h -exec cat {} + > /jemalloc-defs.h 2>/dev/null; true)

FROM compile AS builder
# Post-link packaging shares the exact compiled code with the unstripped build.
# Keep symbols for perf and heap profiling, including opt-in Cargo features.
ARG DISTRIBUTION_STRIP=0
RUN set -eu; \
    set -- target/release/cadence-server target/release/cadence-history target/release/cadence-worker; \
    if [ "$DISTRIBUTION_STRIP" = 1 ] && [ "$PROFILE" != 1 ] && [ "$HEAP_PROFILE" != 1 ]; then \
        case "$RUST_EXTRA_FEATURES" in \
            *heap-profile*) ;; \
            *) strip --strip-all "$@" ;; \
        esac; \
    fi; \
    sha256sum "$@" > /cadence-server.sha256

# Exportable binaries (same paths as the builder stage): `buildx build --target binaries --output type=local,dest=DIR`
# with a gha layer cache, then `--build-context builder=DIR` for the final image (GO_IMAGE stays in the local daemon).
FROM scratch AS binaries
COPY --from=builder /src/rust/target/release/cadence-server /src/rust/target/release/cadence-server
COPY --from=builder /src/rust/target/release/cadence-history /src/rust/target/release/cadence-history
COPY --from=builder /src/rust/target/release/cadence-worker /src/rust/target/release/cadence-worker
COPY --from=builder /cadence-server.sha256 /cadence-server.sha256
COPY --from=builder /rustc-vV.txt /rustc-vV.txt
COPY --from=builder /jemalloc-defs.h /jemalloc-defs.h

# Opt-in size build. The three launch names share this executable and still
# run as separate processes. DynamoDB and MongoDB are excluded from this target.
FROM chef AS compact-builder
COPY go/idls go/idls
COPY go/proto go/proto
COPY rust rust
WORKDIR /src/rust
ARG COMPACT_LLD_RELR=0
ARG COMPACT_FEATURES=compact-roles
RUN if [ "$COMPACT_LLD_RELR" = 1 ]; then apk add --no-cache lld && ld.lld --version; fi
ENV CARGO_BUILD_JOBS=2 OPENSSL_STATIC=1 OPENSSL_DIR=/usr je_cv_lg_vaddr=48 \
    CARGO_PROFILE_RELEASE_OPT_LEVEL=z CARGO_PROFILE_RELEASE_LTO=fat \
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_STRIP=symbols CARGO_PROFILE_RELEASE_PANIC=unwind \
    RUSTFLAGS="--remap-path-prefix=/src=/build --remap-path-prefix=/usr/local/cargo=/cargo --remap-path-prefix=/usr/local/rustup=/rustup"
RUN export RUSTFLAGS="$RUSTFLAGS -C llvm-args=-enable-machine-outliner=always"; \
    if [ "$COMPACT_LLD_RELR" = 1 ]; then \
        export RUSTFLAGS="$RUSTFLAGS -C link-arg=-fuse-ld=lld -C link-arg=-Wl,--icf=safe,--pack-dyn-relocs=relr"; \
    fi; \
    case ",$COMPACT_FEATURES," in \
      *,sqlite-only,*) \
        set -e; \
        cargo tree --locked -p cadence-server --no-default-features --features "$COMPACT_FEATURES" \
            --edges normal --prefix none > /tmp/compact-tree.txt; \
        reject='rdkafka|rdkafka-sys|rskafka'; \
        case ",$COMPACT_FEATURES," in \
          *,cassandra,*) grep -E '^scylla v' /tmp/compact-tree.txt ;; \
          *) reject="$reject|scylla|scylla-cql|scylla-cql-core" ;; \
        esac; \
        case ",$COMPACT_FEATURES," in \
          *,remote-sql,*) grep -E '^(mysql|mysql_async|postgres) v' /tmp/compact-tree.txt ;; \
          *) reject="$reject|mysql|mysql_async|mysql_common|postgres|postgres-openssl|tokio-postgres" ;; \
        esac; \
        if grep -E "^($reject) v" /tmp/compact-tree.txt; then \
            echo 'Excluded backend client retained in SQLite deployment' >&2; exit 1; \
        fi; \
        grep -E '^(libsqlite3-sys|rusqlite|openssl|openssl-sys|native-tls) v' /tmp/compact-tree.txt; \
        echo "Excluded backend packages absent from normal dependency tree: $reject"; \
        ;; \
    esac; \
    cargo build --locked --release -p cadence-server --no-default-features --features "$COMPACT_FEATURES"

# Go image: source of the Go tool binaries and schema/config files only.
FROM ${GO_IMAGE} AS go

FROM ${ALPINE_IMAGE} AS go-tools
ARG STRIP_PACKAGED_TOOLS=0
COPY --from=go /usr/local/bin/dockerize /usr/local/bin/cadence /usr/local/bin/cadence-sql-tool /usr/local/bin/cadence-cassandra-tool /tools/
RUN if [ "$STRIP_PACKAGED_TOOLS" = 1 ]; then \
        apk add --no-cache binutils && strip --strip-all /tools/*; \
    fi

FROM ${ALPINE_IMAGE} AS runtime-base
RUN apk add --update --no-cache ca-certificates tzdata bash curl \
    && addgroup -g 1000 cadence && adduser -u 1000 -G cadence -s /bin/sh -D cadence
ENV CADENCE_HOME=/etc/cadence
RUN mkdir -p /etc/cadence
COPY --from=go-tools --chown=cadence:cadence /tools/ /usr/local/bin/
COPY --from=go --chown=cadence:cadence /etc/cadence/schema /etc/cadence/schema
COPY --from=go --chown=cadence:cadence /etc/cadence/dynamicconfig /etc/cadence/dynamicconfig
COPY --from=go --chown=cadence:cadence /etc/cadence/credentials /etc/cadence/credentials
COPY --from=go --chown=cadence:cadence /etc/cadence/config_template.yaml /etc/cadence/config_template.yaml
COPY --from=go --chown=cadence:cadence /docker-entrypoint.sh /docker-entrypoint.sh
COPY --from=go --chown=cadence:cadence /start-cadence.sh /start-cadence.sh
COPY --chown=cadence:cadence rust/docker/cadence-server-dispatch.sh /usr/local/bin/cadence-server
COPY --chown=cadence:cadence rust/docker/cadence-auto-setup.sh /usr/local/bin/cadence-auto-setup.sh
RUN mkdir -p /etc/cadence/config && chown cadence:cadence /etc/cadence/config \
    && chmod 0755 /usr/local/bin/cadence-server /usr/local/bin/cadence-auto-setup.sh
WORKDIR /etc/cadence
ENV SERVICES="history,matching,frontend,worker" \
    CADENCE_SCHEMA_HELPER=/usr/local/bin/cadence-auto-setup.sh \
    CADENCE_AUTO_SETUP=true \
    CADENCE_SETUP_OPTION_REPLICATION_FACTOR=1
EXPOSE 7933 7934 7935 7939
ENTRYPOINT ["/docker-entrypoint.sh"]
CMD /start-cadence.sh

FROM runtime-base AS compact
LABEL io.cadence.distribution=compact io.cadence.dynamodb=false io.cadence.mongodb=false
RUN --mount=from=compact-builder,source=/src/rust/target/release,target=/compact-build,ro \
    cd /usr/local/bin \
    && install -m 0755 -o cadence -g cadence /compact-build/cadence-server cadence-server-real \
    && ln cadence-server-real cadence-history \
    && ln cadence-server-real cadence-worker \
    && sha256sum cadence-server-real cadence-history cadence-worker > /etc/cadence/cadence-server.sha256
USER cadence

FROM runtime-base AS final
COPY --from=builder --chown=cadence:cadence /src/rust/target/release/cadence-server /usr/local/bin/cadence-server-real
COPY --from=builder --chown=cadence:cadence /src/rust/target/release/cadence-history /usr/local/bin/cadence-history
COPY --from=builder --chown=cadence:cadence /src/rust/target/release/cadence-worker /usr/local/bin/cadence-worker
COPY --from=builder /cadence-server.sha256 /etc/cadence/cadence-server.sha256
USER cadence
