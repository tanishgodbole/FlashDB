#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
export COMPOSE_PROJECT_NAME="flashdb-smoke-${RANDOM}-${RANDOM}"
cd "${PROJECT_DIR}"

cleanup() {
    docker compose down --volumes --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker compose up --build --detach
wait_healthy() {
    local service="$1"
    local deadline=$((SECONDS + 90))
    while (( SECONDS < deadline )); do
        local container_id state
        container_id="$(docker compose ps --quiet "${service}")"
        if [[ -n "${container_id}" ]]; then
            state="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "${container_id}")"
        else
            state=""
        fi
        [[ "${state}" == "healthy" ]] && return 0
        if [[ "${state}" == "exited" ]]; then
            docker compose logs "${service}" >&2
            return 1
        fi
        sleep 1
    done
    docker compose logs "${service}" >&2
    echo "Timed out waiting for ${service} health" >&2
    return 1
}

for service in primary replica-a replica-b; do wait_healthy "${service}"; done
redis-cli -h 127.0.0.1 -p 6379 SET compose-smoke replicated-value
for port in 6380 6381; do
    deadline=$((SECONDS + 30))
    until [[ "$(redis-cli -h 127.0.0.1 -p "${port}" GET compose-smoke 2>/dev/null || true)" == "replicated-value" ]]; do
        (( SECONDS < deadline )) || { echo "replica ${port} did not catch up" >&2; exit 1; }
        sleep 0.2
    done
done
echo "PASS: container primary and two replicas are healthy and replication is verified"
