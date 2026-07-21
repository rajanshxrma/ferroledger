//! Testcontainers-backed integration tests for the OCC engine. These spin
//! up a real, ephemeral Postgres per test run and exercise the CAS +
//! retry-loop machinery against it — no mocking of the database layer.

use std::sync::OnceLock;
use std::time::Duration;

use ferroledger_core::domain::{NewTransactionRequest, TransactionKind};
use ferroledger_core::error::LedgerError;
use ferroledger_core::{occ, repo};
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use metrics_util::MetricKind;
use sqlx::PgPool;
use testcontainers::runners::AsyncRunner;
use testcontainers::ContainerAsync;
use testcontainers_modules::postgres::Postgres as PostgresImage;
use uuid::Uuid;

static SNAPSHOTTER: OnceLock<Snapshotter> = OnceLock::new();

/// Installs a process-global debugging metrics recorder exactly once (safe
/// to call from every test — `OnceLock` deduplicates). Returns a handle
/// that can snapshot current counter values at any point.
fn snapshotter() -> &'static Snapshotter {
    SNAPSHOTTER.get_or_init(|| {
        let recorder = DebuggingRecorder::new();
        let snap = recorder.snapshotter();
        // Another test binary/process may already own the global recorder
        // slot in rare re-entrant scenarios; ignore failure since we only
        // need *a* working snapshotter, and OnceLock guarantees this
        // closure runs at most once within this test binary's process.
        let _ = recorder.install();
        snap
    })
}

fn counter_total(name: &str) -> u64 {
    snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(ck, _, _, _)| ck.kind() == MetricKind::Counter && ck.key().name() == name)
        .map(|(_, _, _, v)| match v {
            DebugValue::Counter(c) => c,
            _ => 0,
        })
        .sum()
}

async fn setup_pool() -> (PgPool, ContainerAsync<PostgresImage>) {
    let container = PostgresImage::default()
        .start()
        .await
        .expect("start postgres testcontainer");
    let host_port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("map postgres port");
    let url = format!("postgres://postgres:postgres@127.0.0.1:{host_port}/postgres");

    let pool = PgPool::connect(&url)
        .await
        .expect("connect to testcontainer postgres");
    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .expect("run migrations");

    (pool, container)
}

async fn seed_account(pool: &PgPool, name: &str, balance_cents: i64) -> i64 {
    let account = repo::create_account(pool, name)
        .await
        .expect("create account");
    if balance_cents > 0 {
        sqlx::query("UPDATE accounts SET balance_cents = $1 WHERE id = $2")
            .bind(balance_cents)
            .bind(account.id)
            .execute(pool)
            .await
            .expect("seed balance");
    }
    account.id
}

fn transfer_request(from: i64, to: i64, amount: i64) -> NewTransactionRequest {
    NewTransactionRequest {
        idempotency_key: Uuid::new_v4(),
        kind: TransactionKind::Transfer,
        from_account_id: Some(from),
        to_account_id: Some(to),
        amount_cents: amount,
    }
}

/// Deterministic proof that `cas_update_balance` genuinely closes the
/// TOCTOU race: two transactions both read version 0, the first commits
/// its CAS and advances the version, and the second's CAS against the
/// now-stale `expected_version = 0` must affect zero rows.
#[tokio::test]
async fn cas_update_rejects_stale_version() {
    let (pool, _container) = setup_pool().await;
    let account_id = seed_account(&pool, "cas-target", 1_000).await;

    let mut tx1 = pool.begin().await.unwrap();
    let rows1 = repo::cas_update_balance(&mut tx1, account_id, 900, 0)
        .await
        .unwrap();
    assert_eq!(
        rows1, 1,
        "first CAS against the true current version must succeed"
    );
    tx1.commit().await.unwrap();

    // Second transaction still believes the version is 0 (it read before
    // the first one committed) — its CAS must now affect zero rows.
    let mut tx2 = pool.begin().await.unwrap();
    let rows2 = repo::cas_update_balance(&mut tx2, account_id, 800, 0)
        .await
        .unwrap();
    assert_eq!(
        rows2, 0,
        "stale-version CAS must affect zero rows, not silently overwrite"
    );
    tx2.rollback().await.unwrap();

    let account = repo::get_account_by_id(&pool, account_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        account.balance_cents, 900,
        "only the winning CAS may have applied"
    );
    assert_eq!(account.version, 1);
}

/// Real concurrent contention on the same two accounts: 25 tasks all
/// transferring between the same pair. At least some of them must observe
/// a version conflict on their first attempt and retry — this is what
/// `occ_retry_total` proves happened, rather than merely compiling.
#[tokio::test]
async fn concurrent_transfers_on_same_accounts_trigger_real_retries() {
    let (pool, _container) = setup_pool().await;
    let alice = seed_account(&pool, "alice-contend", 100_000).await;
    let bob = seed_account(&pool, "bob-contend", 100_000).await;

    let before = counter_total("occ_retry_total");

    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..25 {
        let pool = pool.clone();
        let (from, to) = if i % 2 == 0 {
            (alice, bob)
        } else {
            (bob, alice)
        };
        tasks.spawn(async move {
            occ::apply_transaction(
                &pool,
                transfer_request(from, to, 10),
                occ::DEFAULT_MAX_RETRIES,
            )
            .await
        });
    }

    let mut ok_count = 0;
    while let Some(result) = tasks.join_next().await {
        let outcome = result.expect("task panicked");
        assert!(
            outcome.is_ok(),
            "every transfer should eventually succeed within max_retries: {outcome:?}"
        );
        ok_count += 1;
    }
    assert_eq!(ok_count, 25);

    let after = counter_total("occ_retry_total");
    assert!(
        after > before,
        "expected genuine version conflicts under contention (before={before}, after={after})"
    );

    // Conservation still holds: no money created or destroyed by the retries.
    // Postgres's SUM() over a BIGINT column returns NUMERIC, not BIGINT --
    // cast explicitly so sqlx can decode it as i64.
    let total: i64 =
        sqlx::query_scalar("SELECT SUM(balance_cents)::BIGINT FROM accounts WHERE id = ANY($1)")
            .bind(vec![alice, bob])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(total, 200_000);
}

/// Bounded exhaustion: with `max_retries = 0`, concurrent contenders on a
/// single account cannot all win — the losers must return
/// `ConflictExhausted` promptly rather than hang or retry indefinitely.
#[tokio::test]
async fn exhausted_retries_return_promptly_never_hang() {
    let (pool, _container) = setup_pool().await;
    let alice = seed_account(&pool, "alice-exhaust", 1_000_000).await;
    let bob = seed_account(&pool, "bob-exhaust", 0).await;

    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..40 {
        let pool = pool.clone();
        tasks.spawn(async move {
            occ::apply_transaction(&pool, transfer_request(alice, bob, 1), 0).await
        });
    }

    let run = async {
        let mut exhausted = 0;
        let mut succeeded = 0;
        while let Some(result) = tasks.join_next().await {
            match result.expect("task panicked") {
                Ok(_) => succeeded += 1,
                Err(LedgerError::ConflictExhausted) => exhausted += 1,
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }
        (succeeded, exhausted)
    };

    let (succeeded, exhausted) = tokio::time::timeout(Duration::from_secs(15), run)
        .await
        .expect("bounded exhaustion must resolve promptly, not hang");

    assert!(succeeded >= 1, "at least one transfer should win outright");
    assert!(
        exhausted >= 1,
        "with max_retries = 0 and 40-way contention on one account, at least one loser is expected"
    );
    assert_eq!(succeeded + exhausted, 40);
}
