#!/usr/bin/env python3
"""Static checks for the JavaScript compatibility probes.

The probes are plain Node scripts without a bundler or a type checker, so a
scoping mistake in a rarely executed branch only shows up in a full mixed
run. This runner parses every probe and reports undefined identifiers with
the repository's ESLint installation, and it runs the offline self-checks
that do not need a cluster.

Run from the repository root:

    python3 evals/e2e/matching/run-matching-probe-static-checks.py
"""

from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
EVALS = ROOT / "evals"
PROBES = [
    'evals/e2e/matching/matching-service-compat.cjs',
    'evals/e2e/matching/matching-mysql-gate.cjs',
    'evals/e2e/matching/matching-thrift-blob.cjs',
    'evals/e2e/matching/matching-mysql-gate-check.cjs',
]
SELF_CHECKS = [
    'evals/e2e/matching/matching-mysql-gate-check.cjs',
]


def eslint_binary():
    """Return the ESLint entry point installed with the compatibility probes."""
    candidate = EVALS / 'node_modules/.bin/eslint'
    return candidate if candidate.is_file() else None


def run(command, **kwargs):
    return subprocess.run(command, capture_output=True, text=True, **kwargs)


def main():
    failures = []
    for probe in PROBES:
        path = ROOT / probe
        syntax = run(['node', '--check', str(path)])
        if syntax.returncode:
            failures.append(f'{probe}: node --check failed\n{syntax.stderr}')
            continue
        print(f'{probe}: syntax ok')
    eslint = eslint_binary()
    if eslint is None:
        print('ESLint is not installed, the undefined identifier check is skipped')
    else:
        for probe in PROBES:
            result = run([
                str(eslint), '--no-ignore',
                '--config', str(EVALS / 'eslint.config.cjs'),
                str(ROOT / probe),
            ])
            if result.returncode:
                failures.append(f'{probe}: eslint reported problems\n{result.stdout}{result.stderr}')
            else:
                print(f'{probe}: no undefined identifiers')
    for check in SELF_CHECKS:
        result = run(['node', str(ROOT / check)], cwd=ROOT)
        if result.returncode:
            failures.append(f'{check}: failed\n{result.stdout}{result.stderr}')
        else:
            print(f'{check}: {result.stdout.strip()}')
    if failures:
        for failure in failures:
            print(failure, file=sys.stderr)
        raise SystemExit(1)
    print('Matching probe static checks passed')


if __name__ == '__main__':
    main()
