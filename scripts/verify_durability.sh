#!/usr/bin/env bash
# Proves (rather than merely asserts) the durability claim in the README:
# once ferroledger acknowledges a transaction (HTTP 201), the balance
# update and the transaction-log insert have both survived an fsync to
# Postgres's WAL, atomically, in the same DB transaction — a hard crash
# immediately after acknowledgment will not lose or partially apply it.
#
# This script:
#   1. brings up Postgres via docker-compose
#   2. starts the real ferroledger server (which runs migrations on boot)
#   3. seeds several deposits, capturing their account/transaction ids
#   4. SIGKILLs the Postgres container -- a hard crash, not a graceful stop
#   5. restarts the SAME container (same data directory) and waits healthy
#   6. re-GETs every account/transaction created before the kill via the
#      still-running server, and asserts every one of them is present with
#      the expected balance
#
# Exit code 0 means the proof held. Any mismatch is a real durability bug,
# not a script bug, and the script exits non-zero.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

SERVER_PORT="${SERVER_PORT:-8090}"
BASE_URL="http://127.0.0.1:${SERVER_PORT}"
DATABASE_URL="postgres://ferroledger:ferroledger@127.0.0.1:5432/ferroledger"
POSTGRES_CONTAINER="ferroledger-postgres"
SERVER_PID=""

log() { echo "[verify_durability] $*"; }

cleanup() {
  local exit_code=$?
  if [[ -n "$SERVER_PID" ]]; then
    log "stopping server (pid $SERVER_PID)"
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  log "tearing down docker-compose stack"
  docker compose down --volumes >/dev/null 2>&1 || true
  exit "$exit_code"
}
trap cleanup EXIT

wait_for_postgres_healthy() {
  log "waiting for Postgres to report healthy..."
  for _ in $(seq 1 60); do
    status="$(docker inspect --format '{{.State.Health.Status}}' "$POSTGRES_CONTAINER" 2>/dev/null || echo "starting")"
    if [[ "$status" == "healthy" ]]; then
      log "Postgres is healthy"
      return 0
    fi
    sleep 1
  done
  log "ERROR: Postgres did not become healthy in time"
  exit 1
}

wait_for_server_healthy() {
  log "waiting for ferroledger server to report healthy..."
  for _ in $(seq 1 60); do
    if curl -sf "${BASE_URL}/health" >/dev/null 2>&1; then
      log "server is healthy"
      return 0
    fi
    sleep 1
  done
  log "ERROR: server did not become healthy in time"
  exit 1
}

log "step 1/6: bringing up Postgres via docker-compose"
docker compose up -d postgres
wait_for_postgres_healthy

# BUILD_PROFILE=release by default. Override to "debug" if your toolchain
# hits a release-only linker issue (seen on this machine: Xcode 27.0 paired
# with rustc 1.97.1 produces a malformed sqlx-macros proc-macro dylib in
# release mode -- "mis-aligned LINKEDIT string pool" -- reproducible
# regardless of parallelism, disk headroom, or opt-level; unrelated to this
# script or the ferroledger code itself). Durability is a correctness
# property, not a performance one, so a debug binary proves it just as well.
BUILD_PROFILE="${BUILD_PROFILE:-release}"
if [[ "$BUILD_PROFILE" == "release" ]]; then
  BIN_DIR="target/release"
  BUILD_FLAG="--release"
else
  BIN_DIR="target/debug"
  BUILD_FLAG=""
fi

log "step 2/6: building and starting the ferroledger server (migrations run automatically on startup)"
cargo build $BUILD_FLAG -p ferroledger-server >/dev/null
DATABASE_URL="$DATABASE_URL" PORT="$SERVER_PORT" "./${BIN_DIR}/ferroledger" &
SERVER_PID=$!
wait_for_server_healthy

log "step 3/6: seeding deposits before the crash"
declare -a ACCOUNT_IDS=()
declare -a TX_IDS=()
declare -a EXPECTED_BALANCES=()

for i in 1 2 3 4 5; do
  name="durability-test-${i}-$$"
  account_json="$(curl -sf -X POST "${BASE_URL}/accounts" -H 'content-type: application/json' -d "{\"name\": \"${name}\"}")"
  account_id="$(echo "$account_json" | jq -r '.id')"

  amount=$((i * 111))
  key="$(uuidgen)"
  tx_json="$(curl -sf -X POST "${BASE_URL}/transactions" -H 'content-type: application/json' \
    -d "{\"idempotency_key\": \"${key}\", \"kind\": \"deposit\", \"to_account_id\": ${account_id}, \"amount_cents\": ${amount}}")"
  tx_id="$(echo "$tx_json" | jq -r '.id')"

  ACCOUNT_IDS+=("$account_id")
  TX_IDS+=("$tx_id")
  EXPECTED_BALANCES+=("$amount")
  log "  seeded account ${account_id} (${name}), transaction ${tx_id}, balance ${amount} cents"
done

log "step 4/6: SIGKILLing the Postgres container (simulated hard crash, not graceful shutdown)"
docker kill -s SIGKILL "$POSTGRES_CONTAINER"
sleep 1

log "step 5/6: restarting the SAME Postgres container (same data directory) and waiting healthy"
docker start "$POSTGRES_CONTAINER"
wait_for_postgres_healthy

log "step 6/6: re-GETting every account and transaction created before the kill"
FAILURES=0
for idx in "${!ACCOUNT_IDS[@]}"; do
  account_id="${ACCOUNT_IDS[$idx]}"
  tx_id="${TX_IDS[$idx]}"
  expected_balance="${EXPECTED_BALANCES[$idx]}"

  # The server's connection pool reconnects transparently once Postgres is
  # back; give it a few tries in case the very first query races the pool's
  # own reconnect logic.
  account_json=""
  for _ in $(seq 1 10); do
    if account_json="$(curl -sf "${BASE_URL}/accounts/${account_id}")"; then
      break
    fi
    sleep 1
  done

  if [[ -z "$account_json" ]]; then
    log "  FAIL: account ${account_id} not reachable after restart"
    FAILURES=$((FAILURES + 1))
    continue
  fi

  actual_balance="$(echo "$account_json" | jq -r '.balance_cents')"
  if [[ "$actual_balance" != "$expected_balance" ]]; then
    log "  FAIL: account ${account_id} balance ${actual_balance} != expected ${expected_balance}"
    FAILURES=$((FAILURES + 1))
  else
    log "  OK: account ${account_id} balance ${actual_balance} cents matches"
  fi

  tx_history_json="$(curl -sf "${BASE_URL}/accounts/${account_id}/transactions")"
  found_tx_id="$(echo "$tx_history_json" | jq -r --arg tid "$tx_id" '.transactions[] | select((.id|tostring) == $tid) | .id')"
  if [[ -z "$found_tx_id" ]]; then
    log "  FAIL: transaction ${tx_id} for account ${account_id} not found in history after restart"
    FAILURES=$((FAILURES + 1))
  else
    log "  OK: transaction ${tx_id} present in account ${account_id}'s history after restart"
  fi
done

if [[ "$FAILURES" -eq 0 ]]; then
  log "durability proof PASSED: all ${#ACCOUNT_IDS[@]} accounts and transactions survived the hard kill intact"
  exit 0
else
  log "durability proof FAILED: ${FAILURES} mismatch(es) found"
  exit 1
fi
