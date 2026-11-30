#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
if [[ $# -gt 1 ]]; then
    printf 'Usage: %s [build-root]\n' "$0" >&2
    exit 2
fi
if [[ $# -eq 1 ]]; then
    BUILD_ROOT="$1"
else
    BUILD_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/flashdb-phase7.XXXXXX")"
fi

command -v cmake >/dev/null || { echo 'cmake is required' >&2; exit 1; }
command -v g++ >/dev/null || { echo 'g++ is required' >&2; exit 1; }
command -v python3 >/dev/null || { echo 'python3 is required' >&2; exit 1; }

run_suite() {
    local build_dir="$1"
    local sanitizer="$2"
    echo "Configuring ${sanitizer} acceptance build: ${build_dir}"
    cmake -S "${PROJECT_DIR}" -B "${build_dir}" \
        -DCMAKE_BUILD_TYPE=Debug \
        -DCMAKE_CXX_COMPILER=g++ \
        "${@:3}"
    cmake --build "${build_dir}" --clean-first --parallel "$(nproc)"
    "${build_dir}/flashdb-server" --help
    ctest --test-dir "${build_dir}" --output-on-failure
}

run_suite "${BUILD_ROOT}/tsan" "ThreadSanitizer" -DFLASHDB_ENABLE_TSAN=ON
run_suite "${BUILD_ROOT}/asan-ubsan" "AddressSanitizer + UndefinedBehaviorSanitizer" \
    -DFLASHDB_ENABLE_ASAN_UBSAN=ON
echo "PASS: full Phase 7 stress and sanitizer suites. Builds retained at ${BUILD_ROOT}"
