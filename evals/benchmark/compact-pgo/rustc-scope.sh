#!/bin/sh
# Keep Cargo's fingerprint inputs identical to the full PGO build.
# Filter the rustc arguments at invocation time to keep crate identities stable.
set -eu

rustc=$1
shift
crate=
previous=
for arg do
    if [ "$previous" = --crate-name ]; then
        crate=$arg
    fi
    previous=$arg
done

case "$crate" in
    cadence_history|cadence_persistence) scope=profile ;;
    *) scope=unprofiled ;;
esac

has_profile=false
for arg do
    shift
    case "$arg" in
        -Cprofile-use=/pgo/merged.profdata)
            has_profile=true
            ;;
        -Cllvm-args=-pgo-warn-missing-function|-Cllvm-args=-icp-max-prom=1|-Cllvm-args=-icp-total-percent-threshold=80)
            ;;
        *)
            set -- "$@" "$arg"
            continue
            ;;
    esac
    if [ "$scope" = profile ]; then
        set -- "$@" "$arg"
    fi
done

if [ "$has_profile" = true ]; then
    printf '%s %s\n' "$crate" "$scope" >> /tmp/compact-pgo-rustc-scope.txt
fi
exec "$rustc" "$@"
