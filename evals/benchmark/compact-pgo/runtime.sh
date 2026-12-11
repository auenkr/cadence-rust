#!/usr/bin/env bash
set -euo pipefail

case "$1" in
  setup)
    # All builds use the SDK source exactly as checked out at the compact SHA.
    mkdir -p out
    (cd evals/e2e/frontend-gate && go build -p 2 -trimpath -o "$PWD/../../../out/cadence-benchmark" ./benchmark)
    (cd go && go build -p 2 -trimpath -o ../out/cadence-cli ./cmd/tools/cli)
    (cd out && sha256sum cadence-benchmark cadence-cli > drivers.sha256)
    go version > out/go-version.txt
    lscpu > out/cpu.txt
    git rev-parse HEAD HEAD:rust HEAD:go HEAD:evals/e2e/frontend-gate/benchmark > out/sources.txt
    printf '%s/%s/actions/runs/%s\n' "$GITHUB_SERVER_URL" "$GITHUB_REPOSITORY" "$GITHUB_RUN_ID" > out/run-url.txt
    findmnt -T "$RUNNER_TEMP" -o TARGET,SOURCE,FSTYPE,OPTIONS > out/sqlite-filesystem.txt
    device=$(findmnt -T "$RUNNER_TEMP" -n -o SOURCE)
    test -b "${device%%\[*}"
    docker pull "$TOOLS_IMAGE"
    docker tag "$TOOLS_IMAGE" cadence-go:ci
    docker build --target runtime-base --build-arg "GO_IMAGE=$TOOLS_IMAGE" \
      --build-arg "ALPINE_IMAGE=$ALPINE_IMAGE" --build-arg STRIP_PACKAGED_TOOLS=1 \
      -f rust/Dockerfile -t cadence-pgo-runtime:ci .
    ;;
  image)
    arm=$2
    dir=$3
    (cd "$dir" && sha256sum -c archive.sha256)
    mkdir -p "$dir/unpacked"
    tar -xJf "$dir/compact.tar.xz" -C "$dir/unpacked"
    (cd "$dir/unpacked" && sha256sum -c ../elf.sha256 &&
      test cadence-server-real -ef cadence-history && test cadence-server-real -ef cadence-worker)
    docker build -t "cadence-$arm:ci" -f - "$dir/unpacked" <<'DOCKER'
FROM cadence-pgo-runtime:ci
COPY --chown=1000:1000 . /usr/local/bin/
USER cadence
DOCKER
    docker image inspect --format '{{.Id}} {{.Size}}' "cadence-$arm:ci" > "out/$arm-image.txt"
    docker run --rm --entrypoint sh "cadence-$arm:ci" -ec '
      cd /usr/local/bin
      for role in cadence-server-real cadence-history cadence-worker; do
        printf "%s  %s\n" "$1" "$role" | sha256sum -c >&2
      done
      sha256sum /usr/local/bin/cadence-server-real /usr/local/bin/cadence-history /usr/local/bin/cadence-worker
    ' check "$(cut -d' ' -f1 "$dir/elf.sha256")" > "out/$arm-binary.sha256"
    for record in archive.sha256 elf.sha256 sizes.txt source.txt pgo-flags.txt; do
      cp "$dir/$record" "out/$arm-$record"
    done
    ;;
  *) exit 2 ;;
esac
