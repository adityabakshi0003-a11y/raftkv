#!/usr/bin/env bash
# Spawn a local 3-node raftkv cluster for development and manual testing.
#
# Usage:
#   scripts/dev-cluster.sh          start, wait for /healthz on every node,
#                                   print status, then block; Ctrl-C stops
#                                   the cluster
#   scripts/dev-cluster.sh --keep   same, then exit and leave the cluster
#                                   running in the background
#
# Flags used below mirror SPEC section 9 exactly: -addr, -id, -data-dir,
# the repeatable -peer id=addr flag (ALL peers on every node, self
# included) and -fsync=false for fast local iteration.
#
# Requires: Go 1.23+ (to build the server binary) and curl.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

SERVER_BIN="${REPO_ROOT}/bin/raftkv-server"
DATA_DIR="${REPO_ROOT}/data"
HOST="127.0.0.1"
BASE_PORT=7000
NODE_IDS=(1 2 3)
HEALTH_TIMEOUT_SECONDS=30
KEEP_RUNNING=0

for arg in "$@"; do
  case "${arg}" in
    --keep)
      KEEP_RUNNING=1
      ;;
    -h | --help)
      grep '^#' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      echo "unknown argument: ${arg}" >&2
      echo "usage: scripts/dev-cluster.sh [--keep]" >&2
      exit 1
      ;;
  esac
done

command -v curl >/dev/null 2>&1 || {
  echo 'error: curl is required by this script' >&2
  exit 1
}
command -v go >/dev/null 2>&1 || {
  echo 'error: go is required to build raftkv-server' >&2
  exit 1
}

# Port for a node id: nodes 1..3 listen on 7001..7003.
node_port() {
  local id="$1"
  echo "$((BASE_PORT + id))"
}

mkdir -p "${DATA_DIR}"

if [ ! -x "${SERVER_BIN}" ]; then
  echo "building ${SERVER_BIN}..."
  (cd "${REPO_ROOT}" && go build -o "${SERVER_BIN}" ./cmd/raftkv-server)
fi

# One peer list shared by every node, using the repeatable -peer flag.
PEER_ARGS=()
for id in "${NODE_IDS[@]}"; do
  PEER_ARGS+=(-peer "${id}=${HOST}:$(node_port "${id}")")
done

PIDS=()

cleanup() {
  if [ "${KEEP_RUNNING}" -eq 1 ]; then
    echo "cluster left running (pids: ${PIDS[*]}); stop it with:"
    echo "  kill ${PIDS[*]}"
    return
  fi
  if [ "${#PIDS[@]}" -gt 0 ]; then
    echo 'stopping cluster...'
    kill "${PIDS[@]}" 2>/dev/null || true
    for pid in "${PIDS[@]}"; do
      wait "${pid}" 2>/dev/null || true
    done
  fi
}
trap cleanup EXIT

for id in "${NODE_IDS[@]}"; do
  port="$(node_port "${id}")"
  mkdir -p "${DATA_DIR}/n${id}"
  echo "starting node ${id} on ${HOST}:${port} (data: ${DATA_DIR}/n${id})"
  "${SERVER_BIN}" \
    -addr "${HOST}:${port}" \
    -id "${id}" \
    -data-dir "${DATA_DIR}/n${id}" \
    "${PEER_ARGS[@]}" \
    -fsync=false \
    >"${DATA_DIR}/n${id}.log" 2>&1 &
  PIDS+=("$!")
done

wait_until_healthy() {
  local deadline="$((SECONDS + HEALTH_TIMEOUT_SECONDS))"
  local ready
  while [ "${SECONDS}" -lt "${deadline}" ]; do
    # Fail fast if a node process died on startup (bad flags, port clash).
    for pid in "${PIDS[@]}"; do
      if ! kill -0 "${pid}" 2>/dev/null; then
        echo "node process ${pid} exited unexpectedly; see ${DATA_DIR}/*.log" >&2
        return 1
      fi
    done
    ready=0
    for id in "${NODE_IDS[@]}"; do
      if curl -fsS --max-time 2 -o /dev/null \
        "http://${HOST}:$(node_port "${id}")/healthz" 2>/dev/null; then
        ready=$((ready + 1))
      fi
    done
    if [ "${ready}" -eq "${#NODE_IDS[@]}" ]; then
      return 0
    fi
    sleep 0.5
  done
  echo "cluster did not become healthy within ${HEALTH_TIMEOUT_SECONDS}s" >&2
  echo 'check the logs:' >&2
  for id in "${NODE_IDS[@]}"; do
    echo "  tail ${DATA_DIR}/n${id}.log" >&2
  done
  return 1
}

print_status() {
  for id in "${NODE_IDS[@]}"; do
    printf '\nnode %s (%s:%s)\n' "${id}" "${HOST}" "$(node_port "${id}")"
    if curl -fsS --max-time 2 "http://${HOST}:$(node_port "${id}")/status"; then
      printf '\n'
    else
      echo '  (unreachable)' >&2
    fi
  done
}

wait_until_healthy
print_status
printf '\nlogs: %s/n{1,2,3}.log\n' "${DATA_DIR}"

if [ "${KEEP_RUNNING}" -eq 1 ]; then
  # Exiting here is safe: the EXIT trap sees KEEP_RUNNING=1 and leaves the
  # three server processes alive in the background.
  exit 0
fi

printf '\npress Ctrl-C to stop the cluster (or re-run with --keep to leave it running)\n'
wait "${PIDS[@]}"
