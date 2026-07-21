//! The credibility-critical concurrency test: seed a fixed pool of money,
//! hammer it with concurrent transfers, and prove two things independently
//! afterward:
//!
//! 1. Conservation — the sum of materialized `balance_cents` across all
//!    accounts is still exactly what it started as. No transfer creates or
//!    destroys money, even under real concurrent contention and OCC
//!    retries.
//! 2. Log/balance agreement — replaying each account's balance purely from
//!    the append-only `transactions` log (sum of credits minus debits)
//!    exactly matches its materialized `balance_cents`. This is the check
//!    that proves the materialized balance and the audit log never
//!    silently diverge; conservation alone would not catch a bug that
//!    moved money between the "right" total but the "wrong" account, or
//!    that the log disagreed with the materialized value while the total
//!    still happened to balance.

mod common;

use std::collections::HashMap;

use ferroledger_core::domain::{NewTransactionRequest, TransactionKind};
use ferroledger_core::occ;
use rand::seq::SliceRandom;
use rand::Rng;
use uuid::Uuid;

const ACCOUNT_COUNT: usize = 10;
const STARTING_BALANCE_CENTS: i64 = 100_000;
const TASK_COUNT: usize = 200;
const TRANSFERS_PER_TASK: usize = 50;

#[tokio::test]
async fn conservation_and_log_replay_hold_under_concurrent_transfers() {
    let (pool, _container) = common::spawn_test_pool().await;

    let mut account_ids = Vec::with_capacity(ACCOUNT_COUNT);
    for i in 0..ACCOUNT_COUNT {
        let account = ferroledger_core::repo::create_account(&pool, &format!("stress-{i}"))
            .await
            .expect("create account");
        sqlx::query("UPDATE accounts SET balance_cents = $1 WHERE id = $2")
            .bind(STARTING_BALANCE_CENTS)
            .bind(account.id)
            .execute(&pool)
            .await
            .expect("seed starting balance");
        account_ids.push(account.id);
    }
    let expected_total = STARTING_BALANCE_CENTS * ACCOUNT_COUNT as i64;

    println!(
        "seeded {ACCOUNT_COUNT} accounts at {STARTING_BALANCE_CENTS} cents each (total {expected_total} cents)"
    );
    println!(
        "spawning {TASK_COUNT} tasks x {TRANSFERS_PER_TASK} transfers each ({} transfers total)",
        TASK_COUNT * TRANSFERS_PER_TASK
    );

    let start = std::time::Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..TASK_COUNT {
        let pool = pool.clone();
        let account_ids = account_ids.clone();
        tasks.spawn(async move {
            let mut completed = 0usize;
            for _ in 0..TRANSFERS_PER_TASK {
                // Scoped so the (non-Send) `ThreadRng` never lives across
                // the `.await` below.
                let (from, to, amount) = {
                    let mut rng = rand::thread_rng();
                    let (from, to) = pick_distinct_pair(&account_ids, &mut rng);
                    let amount = rng.gen_range(1..=50);
                    (from, to, amount)
                };
                let request = NewTransactionRequest {
                    idempotency_key: Uuid::new_v4(),
                    kind: TransactionKind::Transfer,
                    from_account_id: Some(from),
                    to_account_id: Some(to),
                    amount_cents: amount,
                };
                // Bounded retries; a genuine, non-retryable failure here
                // (anything other than exhaustion) is a real bug, so we
                // let it panic the test rather than silently swallow it.
                match occ::apply_transaction(&pool, request, occ::DEFAULT_MAX_RETRIES).await {
                    Ok(_) => completed += 1,
                    Err(ferroledger_core::error::LedgerError::ConflictExhausted) => {
                        // Extremely high contention could in principle
                        // exhaust retries; still record it, don't panic,
                        // and let the final assertions be the actual
                        // arbiter of correctness.
                    }
                    Err(other) => panic!("unexpected transfer failure: {other:?}"),
                }
            }
            completed
        });
    }

    let mut total_completed = 0usize;
    while let Some(result) = tasks.join_next().await {
        total_completed += result.expect("stress task panicked");
    }
    let elapsed = start.elapsed();

    println!(
        "completed {total_completed}/{} transfers in {:.2}s ({:.0} transfers/sec)",
        TASK_COUNT * TRANSFERS_PER_TASK,
        elapsed.as_secs_f64(),
        total_completed as f64 / elapsed.as_secs_f64()
    );

    // --- Check 1: conservation --------------------------------------
    // Postgres's SUM() over a BIGINT column returns NUMERIC, not BIGINT --
    // cast explicitly so sqlx can decode it as i64.
    let actual_total: i64 =
        sqlx::query_scalar("SELECT SUM(balance_cents)::BIGINT FROM accounts WHERE id = ANY($1)")
            .bind(&account_ids)
            .fetch_one(&pool)
            .await
            .expect("sum balances");
    println!("conservation check: expected total {expected_total}, actual total {actual_total}");
    assert_eq!(
        actual_total, expected_total,
        "money was created or destroyed under concurrency"
    );

    // --- Check 2: materialized balance agrees with the log, per account
    let materialized: Vec<(i64, i64)> =
        sqlx::query_as("SELECT id, balance_cents FROM accounts WHERE id = ANY($1)")
            .bind(&account_ids)
            .fetch_all(&pool)
            .await
            .expect("fetch materialized balances");
    let materialized: HashMap<i64, i64> = materialized.into_iter().collect();

    for &account_id in &account_ids {
        let credited: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(amount_cents)::BIGINT, 0) FROM transactions WHERE to_account_id = $1",
        )
        .bind(account_id)
        .fetch_one(&pool)
        .await
        .expect("sum credits");
        let debited: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(amount_cents)::BIGINT, 0) FROM transactions WHERE from_account_id = $1",
        )
        .bind(account_id)
        .fetch_one(&pool)
        .await
        .expect("sum debits");
        let replayed_balance = STARTING_BALANCE_CENTS + credited - debited;
        let actual_balance = materialized[&account_id];

        assert_eq!(
            replayed_balance, actual_balance,
            "account {account_id}: log-replayed balance ({replayed_balance}) diverged from materialized balance ({actual_balance})"
        );
    }

    println!("log-replay check passed for all {ACCOUNT_COUNT} accounts: materialized balance matches the append-only log exactly");
}

fn pick_distinct_pair(account_ids: &[i64], rng: &mut impl Rng) -> (i64, i64) {
    loop {
        let a = *account_ids.choose(rng).expect("non-empty account pool");
        let b = *account_ids.choose(rng).expect("non-empty account pool");
        if a != b {
            return (a, b);
        }
    }
}
