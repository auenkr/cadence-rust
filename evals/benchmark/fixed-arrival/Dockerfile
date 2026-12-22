# Benchmark-only image: package selects Matching/Frontend launcher or standalone History and Worker.
ARG GO_IMAGE=cadence-go:ci
# BIN_STAGE=prebuilt reuses binaries restored from the CI cache (evals/benchmark/fixed-arrival/prebuilt in the context);
# the builder stage is then skipped entirely by BuildKit.
ARG BIN_STAGE=builder

FROM rust:1-alpine AS builder
# Vendored librdkafka runs its configure script with Bash and links zlib.
RUN apk add --no-cache bash musl-dev gcc g++ make cmake perl git pkgconf openssl-dev openssl-libs-static linux-headers cyrus-sasl-dev zlib-dev zlib-static
WORKDIR /src
COPY go/idls go/idls
COPY go/proto go/proto
COPY rust rust
WORKDIR /src/rust
# PROFILE=1 (perf runs only): line tables + frame pointers, same opt level.
ARG PROFILE=0
# A/B with the old build: --build-arg RELEASE_LTO=off --build-arg RELEASE_CODEGEN_UNITS=16
ARG RELEASE_LTO=fat
ARG RELEASE_CODEGEN_UNITS=1
ENV OPENSSL_STATIC=1 OPENSSL_DIR=/usr CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_LTO=${RELEASE_LTO} CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${RELEASE_CODEGEN_UNITS}
RUN if [ "$PROFILE" = 1 ]; then printf 'CARGO_PROFILE_RELEASE_DEBUG=line-tables-only\nCARGO_PROFILE_RELEASE_STRIP=none\nRUSTFLAGS="-C force-frame-pointers=yes"\n' > /profile.env; else : > /profile.env; fi
RUN rustc -Vv > /cadence-toolchain.txt
ARG RUST_PACKAGE=cadence-server
ARG JOBS=2
RUN set -a; . /profile.env; set +a; if [ "${RUST_PACKAGE}" = all ]; then \
      cargo build --locked --release -p cadence-server -p cadence-history -p cadence-worker --features cadence-server/jemalloc-default,cadence-history/jemalloc-default -j${JOBS} && \
      cp target/release/cadence-server /cadence-server && cp target/release/cadence-history /cadence-history && cp target/release/cadence-worker /cadence-worker; \
    else cargo build --release -p ${RUST_PACKAGE} --features ${RUST_PACKAGE}/jemalloc-default -j${JOBS} && cp target/release/${RUST_PACKAGE} /cadence-server; fi \
    && sha256sum /cadence-server > /cadence-server.sha256

FROM scratch AS prebuilt
COPY evals/benchmark/fixed-arrival/prebuilt/ /

FROM ${BIN_STAGE} AS bin

FROM ${GO_IMAGE} AS runtime
USER root
COPY --from=bin --chown=cadence:cadence /cadence-server /usr/local/bin/cadence-server
COPY --from=bin /cadence-toolchain.txt /etc/cadence/cadence-toolchain.txt
COPY --from=bin /cadence-server.sha256 /etc/cadence/cadence-server.sha256
COPY --chown=cadence:cadence rust/docker/cadence-auto-setup.sh /usr/local/bin/cadence-auto-setup.sh
ENV CADENCE_SCHEMA_HELPER=/usr/local/bin/cadence-auto-setup.sh
USER cadence

# All-Rust needs three launchers; reuse the exact same builder output.
FROM runtime AS history
COPY --from=bin --chown=cadence:cadence /cadence-history /usr/local/bin/cadence-server
USER root
RUN sha256sum /usr/local/bin/cadence-server > /etc/cadence/cadence-server.sha256
USER cadence
FROM runtime AS worker
COPY --from=bin --chown=cadence:cadence /cadence-worker /usr/local/bin/cadence-server
USER root
RUN sha256sum /usr/local/bin/cadence-server > /etc/cadence/cadence-server.sha256
USER cadence
FROM runtime AS final
