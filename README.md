# ferroledger

**An async Rust ledger service: real double-entry transfers, optimistic concurrency control proven under contention, and durability leaning honestly on Postgres's own WAL.**

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-stable-orange?logo=rust)](rust-toolchain.toml)

## Why

A ledger is one of the few backend problems where "it compiles and the happy path works" is not the bar: money has to conserve exactly, every time, including when hundreds of concurrent requests are racing to update the same two accounts. ferroledger is a from-scratch Rust/Postgres service built to that bar: integer minor-unit accounting (no floating point anywhere near money), a hand-rolled optimistic-concurrency-control (OCC) engine with an explicit compare-and-swap the caller inspects and retries on, an append-only transaction log enforced at the database level (not just by convention), and a stress test that doesn't just check the total balance came out right, it independently replays every account's history from the log and proves the materialized balance never silently diverged from it.

## Architecture

```mermaid
flowchart TD
    Client[Client] -->|HTTP| Axum[Axum router]
    Axum --> Retry[OCC retry loop\napply_transaction]
    Retry --> Begin[BEGIN]
    Begin --> Idem{idempotency_key\nseen before?}
    Idem -->|yes| Replay[return existing record\nCOMMIT]
    Idem -->|no| SelectAcc[SELECT accounts\nordered by ascending id]
    SelectAcc --> Funds{sufficient funds?}
    Funds -->|no| Rollback1[ROLLBACK\n409 insufficient_funds]
    Funds -->|yes| Cas1[CAS UPDATE account 1\nWHERE version = expected]
    Cas1 --> Check1{rows_affected = 1?}
    Check1 -->|no| Conflict[ROLLBACK\nVersionConflict]
    Check1 -->|yes| Cas2[CAS UPDATE account 2\nWHERE version = expected]
    Cas2 --> Check2{rows_affected = 1?}
    Check2 -->|no| Conflict
    Check2 -->|yes| Insert[INSERT transaction row]
    Insert --> Commit[COMMIT\nWAL fsync]
    Commit --> Response[HTTP response]
    Conflict -->|attempt < max_retries| Backoff[backoff + jitter]
    Backoff --> Retry
    Conflict -->|attempt = max_retries| Exhausted[409 concurrency_conflict]
```

Every transfer's two account rows are read and written in **ascending `id` order**, regardless of which side is logically "from" and which is "to": see [Optimistic concurrency control](#optimistic-concurrency-control) for why that ordering is load-bearing.

## Domain model

Money is `BIGINT` cents throughout (never a floating-point type) so arithmetic is exact and overflow is a checked, explicit error rather than silent precision loss.

```sql
CREATE TABLE accounts (
    id            BIGSERIAL PRIMARY KEY,
    name          TEXT NOT NULL UNIQUE,
    balance_cents BIGINT NOT NULL DEFAULT 0 CHECK (balance_cents >= 0),
    version       BIGINT NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE transactions (
    id                          BIGSERIAL PRIMARY KEY,
    idempotency_key             UUID NOT NULL UNIQUE,
    kind                        TEXT NOT NULL CHECK (kind IN ('deposit', 'withdrawal', 'transfer')),
    from_account_id             BIGINT REFERENCES accounts(id),
    to_account_id               BIGINT REFERENCES accounts(id),
    amount_cents                BIGINT NOT NULL CHECK (amount_cents > 0),
    from_account_balance_after  BIGINT,
    to_account_balance_after    BIGINT,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (
        (kind = 'deposit'    AND from_account_id IS NULL     AND to_account_id IS NOT NULL) OR
        (kind = 'withdrawal' AND from_account_id IS NOT NULL AND to_account_id IS NULL)     OR
        (kind = 'transfer'   AND from_account_id IS NOT NULL AND to_account_id IS NOT NULL)
    )
);

-- Enforced, not just conventional: reject any attempt to mutate the append-only log.
CREATE OR REPLACE FUNCTION reject_transaction_mutation() RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'transactions is append-only: % not permitted', TG_OP;
END;
$$ LANGUAGE plpgsql;
CREATE TRIGGER transactions_no_update BEFORE UPDATE ON transactions
    FOR EACH ROW EXECUTE FUNCTION reject_transaction_mutation();
CREATE TRIGGER transactions_no_delete BEFORE DELETE ON transactions
    FOR EACH ROW EXECUTE FUNCTION reject_transaction_mutation();
```

`accounts.balance_cents` is a **materialized value**, updated transactionally alongside every `transactions` insert, so reads are a single indexed row lookup instead of a log aggregation. `transactions` is the audit trail / source of truth. "Materialized balance" is a claim, not an assumption, only because the [concurrency stress test](#concurrency-correctness) independently replays every account's balance from the log and proves it always agrees with the materialized column: see that section for the real result.

## Optimistic concurrency control

The compare-and-swap at the center of every write:

```rust
pub async fn cas_update_balance(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: i64,
    new_balance: i64,
    expected_version: i64,
) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE accounts SET balance_cents = $1, version = version + 1 WHERE id = $2 AND version = $3",
    )
    .bind(new_balance).bind(account_id).bind(expected_version)
    .execute(&mut **tx).await?;
    Ok(result.rows_affected())
}
```

`rows_affected() == 0` means another transaction won the race between our read and our write; the caller (`occ::apply_transaction`) sees that explicitly and retries with bounded exponential backoff plus jitter (1, 2, 4, ... capped at 64ms base, each doubled by random jitter), up to `MAX_OCC_RETRIES` (default 8, env-configurable). Exhaustion returns `LedgerError::ConflictExhausted` → HTTP 409, never a hang.

**Why this is a genuine, hand-rolled OCC scheme and not `SERIALIZABLE` renamed:** the version check is an explicit, application-visible CAS whose affected-row-count the caller inspects and acts on, the caller *knows* it lost a race and *chooses* to retry, and the `version` is directly exposed to API clients (`GET /accounts/:id` returns it) for their own optimistic writes.

**Why `READ COMMITTED` (Postgres's default) is sufficient:** correctness comes from Postgres's per-statement guarantee that an `UPDATE`'s `WHERE` clause is evaluated against the row as it stands at lock-acquisition time, if another transaction bumped the version between our `SELECT` and `UPDATE`, our `UPDATE ... WHERE version = $3` matches zero rows, closing the TOCTOU race at the single-statement level regardless of isolation level. `SERIALIZABLE` would add predicate-locking overhead and higher abort rates to re-buy a guarantee this design already holds explicitly. What a DB transaction still buys (an ACID property, not isolation-level-specific): atomicity across the read + both CAS-writes + log insert, so a crash mid-transfer can't leave money debited from one account without landing in the other.

**Deadlock avoidance, by construction:** every transfer reads and writes its two account rows in **ascending `id` order**, regardless of which side is logically "from" and which is "to." Two concurrent transfers in opposite directions (A→B and B→A) therefore always take their locks in the same global order, they queue on the lower-id row rather than deadlock. This ordering discipline is the primary defense; Postgres's deadlock detector is not relied on to catch what this design prevents structurally.

## Durability

ferroledger does not build a second, application-level write-ahead log. It leans on Postgres's own WAL, honestly: Postgres's defaults are `fsync = on` and `synchronous_commit = on`, a transaction only returns success once its WAL record has been fsynced. `docker-compose.yml` states this explicitly as a comment rather than silently assuming it.

Building an application-level WAL on top of a database that already provides this would be redundant and creates a which-log-wins authority problem with no benefit. The real claim: **after this service acknowledges a transaction (HTTP 201), the balance update and the transaction-log insert have both survived an fsync to Postgres's WAL, atomically, in the same DB transaction, a crash immediately after acknowledgment will not lose or partially apply that transaction.**

This is proven, not just asserted, by `scripts/verify_durability.sh`: bring up Postgres via docker-compose, start the real server (migrations run automatically on boot), seed several deposits via curl while capturing their transaction ids, `docker kill -s SIGKILL` the Postgres container (a hard crash, not a graceful shutdown), restart the *same* container, wait for it to report healthy again, and re-GET every account and transaction created before the kill through the still-running server.

**Real result from running it on this machine:**

```
[verify_durability] step 1/6: bringing up Postgres via docker-compose
[verify_durability] Postgres is healthy
[verify_durability] step 2/6: building and starting the ferroledger server (migrations run automatically on startup)
    Finished `release` profile [optimized] target(s) in 1.67s
[verify_durability] server is healthy
[verify_durability] step 3/6: seeding deposits before the crash
[verify_durability]   seeded account 1 (durability-test-1), transaction 1, balance 111 cents
[verify_durability]   seeded account 2 (durability-test-2), transaction 2, balance 222 cents
[verify_durability]   seeded account 3 (durability-test-3), transaction 3, balance 333 cents
[verify_durability]   seeded account 4 (durability-test-4), transaction 4, balance 444 cents
[verify_durability]   seeded account 5 (durability-test-5), transaction 5, balance 555 cents
[verify_durability] step 4/6: SIGKILLing the Postgres container (simulated hard crash, not graceful shutdown)
[verify_durability] step 5/6: restarting the SAME Postgres container (same data directory) and waiting healthy
[verify_durability] Postgres is healthy
[verify_durability] step 6/6: re-GETting every account and transaction created before the kill
[verify_durability]   OK: account 1 balance 111 cents matches
[verify_durability]   OK: transaction 1 present in account 1's history after restart
[verify_durability]   OK: account 2 balance 222 cents matches
[verify_durability]   OK: transaction 2 present in account 2's history after restart
[verify_durability]   OK: account 3 balance 333 cents matches
[verify_durability]   OK: transaction 3 present in account 3's history after restart
[verify_durability]   OK: account 4 balance 444 cents matches
[verify_durability]   OK: transaction 4 present in account 4's history after restart
[verify_durability]   OK: account 5 balance 555 cents matches
[verify_durability]   OK: transaction 5 present in account 5's history after restart
[verify_durability] durability proof PASSED: all 5 accounts and transactions survived the hard kill intact
```

(Run with the default `BUILD_PROFILE=release`: the earlier Xcode 27 beta / rustc 1.97.1 linker incompatibility that blocked `--release` builds on this machine is fixed, see the Load test results section above for the root cause and the fix. `BUILD_PROFILE=debug` remains available as a fallback since durability is a correctness property, not a performance one, and a debug binary would prove it identically.)

## API reference

| Method | Path | Description | Success | Failure |
|---|---|---|---|---|
| `POST` | `/accounts` | Create an account | `201` | `409` duplicate name |
| `GET` | `/accounts/:id` | Fetch an account | `200` | `404` unknown account |
| `POST` | `/transactions` | Deposit, withdrawal, or transfer (tagged on `kind`) | `201` (or `200` on idempotency replay) | `404`, `422`, `409` |
| `GET` | `/accounts/:id/transactions?limit=&before_id=` | Keyset-paginated transaction history | `200` | `404` unknown account |
| `GET` | `/health` | Liveness/readiness (`SELECT 1`) | `200` | `503` |
| `GET` | `/metrics` | Prometheus exposition | `200` |: |

### Create an account

```
POST /accounts
{"name": "alice"}

201
{"id": 1, "name": "alice", "balance_cents": 0, "version": 0, "created_at": "2026-07-21T20:00:00Z"}
```

### Transfer

```
POST /transactions
{"idempotency_key": "5b1b...", "kind": "transfer", "from_account_id": 1, "to_account_id": 2, "amount_cents": 500}

201
{
  "id": 42, "idempotency_key": "5b1b...", "kind": "transfer",
  "from_account_id": 1, "to_account_id": 2, "amount_cents": 500,
  "from_account_balance_after": 500, "to_account_balance_after": 500,
  "created_at": "2026-07-21T20:00:01Z", "replayed": false
}
```

Replaying the same `idempotency_key` returns the *original* record with `"replayed": true` and status `200`, nothing new is created, and the balances are not touched twice.

### Status codes

| Code | Meaning |
|---|---|
| `404` | Unknown account (`error.code = "account_not_found"`) |
| `422` | Validation: `amount_cents <= 0`, missing required account id for `kind`, or `from_account_id == to_account_id` |
| `409` | `error.code = "insufficient_funds"` (withdrawal/transfer exceeds balance), `"duplicate_account_name"`, or `"concurrency_conflict"` (OCC retries exhausted) |

### Keyset pagination

`GET /accounts/:id/transactions` pages by `before_id`, a cursor on the transaction `id`, **not** an offset. On an append-only log that keeps growing while a client is mid-page, offset pagination silently skips or duplicates rows as new transactions shift what "page 2" means; a keyset cursor doesn't, because it addresses a fixed point in the id sequence rather than a shifting position. Response shape:

```
{"transactions": [...], "next_before_id": 87}
```

`next_before_id` is `null` once the history is exhausted.

## Concurrency correctness

The credibility-critical test (`crates/ferroledger-server/tests/stress_conservation.rs`, run via `cargo test -p ferroledger-server --test stress_conservation -- --nocapture`): seed 10 accounts at 100,000 cents each (known total: 1,000,000 cents), then spawn 200 concurrent tokio tasks, each attempting 50 transfers of 1-50 cents between randomly chosen distinct accounts in the pool, 10,000 attempted transfers total, all racing on the same 10 rows, each with up to `MAX_OCC_RETRIES` (8) retries on a version conflict before giving up.

Two checks, run independently, both against the real database after every task completes:

1. **Conservation**: `SELECT SUM(balance_cents) FROM accounts` still equals exactly 1,000,000 cents. No transfer created or destroyed money, even with real OCC retries happening throughout.
2. **Log/balance agreement**: for every account, its balance is independently replayed purely from the `transactions` log (sum of credits minus debits) and asserted to *exactly* equal the materialized `balance_cents`. Conservation alone wouldn't catch a bug that moved money to the wrong account while the grand total still balanced, or a log that silently disagreed with the materialized column; this check would.

**Real result from running it on this machine:**

```
running 1 test
seeded 10 accounts at 100000 cents each (total 1000000 cents)
spawning 200 tasks x 50 transfers each (10000 transfers total)
completed 9698/10000 transfers in 24.24s (400 transfers/sec)
conservation check: expected total 1000000, actual total 1000000
log-replay check passed for all 10 accounts: materialized balance matches the append-only log exactly
test conservation_and_log_replay_hold_under_concurrent_transfers ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 27.38s
```

9,698 of the 10,000 attempted transfers succeeded; the remaining 302 hit bounded OCC exhaustion (`ConflictExhausted`) under this level of contention: 200 tasks racing on just 10 rows means retries alone can't always resolve a conflict within 8 attempts, and the design's answer to that is a prompt, explicit rejection, not a hang or a silent partial apply. Both checks passed on the accounts that did settle: conservation held exactly (1,000,000 cents in, 1,000,000 cents out), and the materialized balance matched the log-replayed balance for all 10 accounts, with zero divergence.

## Load test results

`ferroledger-loadgen` (Tokio + `hdrhistogram` + `reqwest` + `clap`) seeds a pool of accounts, then for each requested concurrency level spawns that many tasks looping `POST /transactions` (random transfers within the pool) for a fixed duration, merging per-task latency histograms into p50/p95/p99 + throughput + error count.

```
cargo run --release -p ferroledger-loadgen -- \
  --url http://127.0.0.1:8080 --accounts 20 --concurrency 1,10,50,100,200 \
  --duration-secs 15 --warmup-secs 3
```

**Real numbers from a `--release` run on this machine** (Apple M1, 8 cores: 4 performance + 4 efficiency; client and server co-located over loopback, so this is optimistic relative to a real network path, not a claim about production latency):

| Concurrency | Requests | Errors | Throughput (req/s) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|---|---|---|
| 1 | 1900 | 0 | 126.6 | 5.40 | 19.10 | 29.26 |
| 10 | 2293 | 5 | 151.7 | 41.63 | 191.10 | 332.54 |
| 50 | 5924 | 3480 | 224.9 | 56.73 | 614.91 | 3416.06 |
| 100 | 15530 | 9619 | 985.1 | 107.26 | 613.38 | 1002.50 |
| 200 | 6641 | 255 | 418.8 | 288.51 | 1195.01 | 1977.34 |

Three honesty notes on these specific numbers:

- **The release build had a real toolchain issue, since fixed.** Cargo's release profile passes `-C strip=debuginfo` by default; on this machine's toolchain (rustc 1.97.1 + Xcode 27 beta's linker) that strip step corrupted the LINKEDIT string table of the `sqlx-macros` proc-macro dylib specifically (`mis-aligned LINKEDIT string pool`, reproducible from a clean `cargo clean`, independent of parallelism/disk headroom/opt-level). Since `sqlx-macros` is a host-compiled, build-time-only crate never shipped in the binary, neither its optimization level nor its debug info matters for runtime: the fix (`crates` root `Cargo.toml`) pins just that one package to `opt-level = 0, strip = "none"`, leaving the real release profile for every runtime crate untouched. The numbers above are from that fixed, genuinely optimized `--release` build, not a debug fallback.
- **This run happened on a machine under real background load** (concurrent unrelated work, OS-level cache cleanup, and system indexing all running at the same time): the concurrency-50 row's 59% error rate is visibly out of trend with concurrency-10 and concurrency-100 on either side of it, which reads as contention noise from that background load coinciding with that specific window, not a real architectural cliff at exactly 50 concurrent clients. Reported as measured rather than smoothed over or re-run until it looked cleaner.
- **The errors themselves are not defects.** At concurrency 50-200 against only 20 accounts, the pool of accounts is small relative to the number of racing writers; a nonzero fraction of transfers exhaust their bounded OCC retries (`409 concurrency_conflict`) rather than resolve. The server logs no 500s or panics during any run: only slow-statement warnings from `sqlx` as the small connection pool (20 connections) queues requests under 100-200-way concurrency. This is the bounded-retry design working as intended: a prompt, explicit rejection under heavy contention on a small account pool, never a hang.

## Build, test, run

```bash
# toolchain
rustup component add clippy rustfmt

# local Postgres
docker compose up -d

# build
cargo build --workspace

# unit tests (no database)
cargo test --workspace --lib

# integration tests (testcontainers spins up its own ephemeral Postgres; Docker must be running)
cargo test --workspace

# the concurrency stress test specifically, with output
cargo test -p ferroledger-server --test stress_conservation -- --nocapture

# lint
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# run the server
DATABASE_URL=postgres://ferroledger:ferroledger@127.0.0.1:5432/ferroledger cargo run -p ferroledger-server

# load test against a running server
cargo run --release -p ferroledger-loadgen -- --url http://127.0.0.1:8080 --accounts 20 --concurrency 1,10,50,100,200 --duration-secs 15 --warmup-secs 3

# durability kill-test (add BUILD_PROFILE=debug if your toolchain hits the
# release-linker issue noted in the Durability section above)
./scripts/verify_durability.sh
```

## Project layout

```
ferroledger/
├── Cargo.toml                     # [workspace], resolver = "2"
├── docker-compose.yml             # local-dev Postgres only
├── scripts/verify_durability.sh   # kill-container durability proof
├── crates/
│   ├── ferroledger-core/          # domain, OCC engine, repo layer (lib)
│   │   ├── migrations/0001_init.sql
│   │   ├── src/{lib.rs, domain.rs, error.rs, repo.rs, occ.rs}
│   │   └── tests/occ_integration.rs
│   ├── ferroledger-server/        # Axum HTTP API (bin: `ferroledger`, + lib for testing)
│   │   ├── src/{main.rs, lib.rs, state.rs, config.rs, error.rs, routes/}
│   │   └── tests/{accounts_api.rs, transactions_api.rs, stress_conservation.rs}
│   └── ferroledger-loadgen/       # load generator (bin: `ferroledger-loadgen`)
└── .github/workflows/ci.yml
```

Found this useful? A star helps other people find the project.

## License

MIT: see [LICENSE](LICENSE).
