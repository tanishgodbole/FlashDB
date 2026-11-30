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
    BUILD_DIR="$(mktemp -d "${TMPDIR:-/tmp}/flashdb-phase4.XXXXXX")"
fi

command -v cmake >/dev/null || { echo 'cmake is required' >&2; exit 1; }
command -v g++ >/dev/null || { echo 'g++ is required' >&2; exit 1; }
command -v python3 >/dev/null || { echo 'python3 is required' >&2; exit 1; }

echo "Project: ${PROJECT_DIR}"
echo "Fresh build directory: ${BUILD_DIR}"
cmake -S "${PROJECT_DIR}" -B "${BUILD_DIR}" \
    -DCMAKE_BUILD_TYPE=Debug \
    -DCMAKE_CXX_COMPILER=g++ \
    -DFLASHDB_ENABLE_TSAN=ON
cmake --build "${BUILD_DIR}" --parallel "$(nproc)"
ctest --test-dir "${BUILD_DIR}" --output-on-failure
echo "PASS: full Phase 4 ThreadSanitizer acceptance suite. Build retained at ${BUILD_DIR}"
