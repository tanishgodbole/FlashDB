#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"

if [[ $# -gt 1 ]]; then
    printf 'Usage: %s [build-directory]\n' "$0" >&2
    exit 2
fi

if [[ $# -eq 1 ]]; then
    BUILD_DIR="$1"
else
    BUILD_DIR="$(mktemp -d "${TMPDIR:-/tmp}/flashdb-phase2.XXXXXX")"
fi

command -v cmake >/dev/null || { echo 'cmake is required' >&2; exit 1; }
command -v g++ >/dev/null || { echo 'g++ is required' >&2; exit 1; }
command -v python3 >/dev/null || { echo 'python3 is required' >&2; exit 1; }

echo "Project: ${PROJECT_DIR}"
echo "Fresh build directory: ${BUILD_DIR}"
echo 'Configuring with GCC...'
cmake -S "${PROJECT_DIR}" -B "${BUILD_DIR}" \
    -DCMAKE_BUILD_TYPE=Debug \
    -DCMAKE_CXX_COMPILER=g++

echo 'Building all targets...'
cmake --build "${BUILD_DIR}" --parallel "$(nproc)"

registered="$(ctest --test-dir "${BUILD_DIR}" -N | sed -nE 's/^[[:space:]]*Test #[0-9]+: ([^ ]+).*$/\1/p')"
phase2_tests=(resp-parser hash-table skip-list command-dispatcher server-smoke commands-integration)
for test_name in "${phase2_tests[@]}"; do
    if ! grep -Fxq "${test_name}" <<<"${registered}"; then
        echo "Required Phase 2 test is not registered: ${test_name}" >&2
        ctest --test-dir "${BUILD_DIR}" -N >&2
        exit 1
    fi
done

echo 'Running the complete Phase 2 CTest suite...'
ctest --test-dir "${BUILD_DIR}" \
    -R '^(resp-parser|hash-table|skip-list|command-dispatcher|server-smoke|commands-integration)$' \
    --output-on-failure
echo "PASS: all six Phase 2 tests. Build retained at ${BUILD_DIR}"
