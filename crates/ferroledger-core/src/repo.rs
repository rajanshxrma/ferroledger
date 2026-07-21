//! Data-access layer. Every function here either runs a single statement
//! against a pool, or takes an open `sqlx::Transaction` so the caller (in
//! practice, always `occ::try_apply_once`) controls transaction boundaries.

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use crate::domain::{Account, TransactionKind, TransactionRecord};
use crate::error::LedgerError;

impl TransactionKind {
    fn as_db_str(&self) -> &'static str {
        match self {
            TransactionKind::Deposit => "deposit",
            TransactionKind::Withdrawal => "withdrawal",
            TransactionKind::Transfer => "transfer",
        }
    }

    fn from_db_str(s: &str) -> Result<Self, LedgerError> {
        match s {
            "deposit" => Ok(TransactionKind::Deposit),
            "withdrawal" => Ok(TransactionKind::Withdrawal),
            "transfer" => Ok(TransactionKind::Transfer),
            other => Err(LedgerError::Validation(format!(
                "unknown transaction kind in database: {other}"
            ))),
        }
    }
}

fn row_to_account(row: &sqlx::postgres::PgRow) -> Result<Account, LedgerError> {
    Ok(Account {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        balance_cents: row.try_get("balance_cents")?,
        version: row.try_get("version")?,
        created_at: row.try_get::<DateTime<Utc>, _>("created_at")?,
    })
}

fn row_to_transaction(row: &sqlx::postgres::PgRow) -> Result<TransactionRecord, LedgerError> {
    let kind_str: String = row.try_get("kind")?;
    Ok(TransactionRecord {
        id: row.try_get("id")?,
        idempotency_key: row.try_get("idempotency_key")?,
        kind: TransactionKind::from_db_str(&kind_str)?,
        from_account_id: row.try_get("from_account_id")?,
        to_account_id: row.try_get("to_account_id")?,
        amount_cents: row.try_get("amount_cents")?,
        from_account_balance_after: row.try_get("from_account_balance_after")?,
        to_account_balance_after: row.try_get("to_account_balance_after")?,
        created_at: row.try_get::<DateTime<Utc>, _>("created_at")?,
        replayed: false,
    })
}

pub async fn create_account(pool: &PgPool, name: &str) -> Result<Account, LedgerError> {
    let result = sqlx::query(
        "INSERT INTO accounts (name) VALUES ($1) RETURNING id, name, balance_cents, version, created_at",
    )
    .bind(name)
    .fetch_one(pool)
    .await;

    match result {
        Ok(row) => row_to_account(&row),
        Err(sqlx::Error::Database(db_err)) if db_err.is_unique_violation() => {
            Err(LedgerError::DuplicateAccountName(name.to_string()))
        }
        Err(e) => Err(LedgerError::Database(e)),
    }
}

pub async fn get_account_by_id(
    pool: &PgPool,
    account_id: i64,
) -> Result<Option<Account>, LedgerError> {
    let row = sqlx::query(
        "SELECT id, name, balance_cents, version, created_at FROM accounts WHERE id = $1",
    )
    .bind(account_id)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(row_to_account).transpose()
}

/// Fetch an account's balance/version inside an open transaction, for the
/// OCC read step. Plain `SELECT` (no `FOR UPDATE`) — correctness comes from
/// the CAS `UPDATE` below, not from pessimistic locking here.
pub async fn get_account_for_update(
    tx: &mut Transaction<'_, Postgres>,
    account_id: i64,
) -> Result<Option<(i64, i64)>, LedgerError> {
    let row = sqlx::query("SELECT balance_cents, version FROM accounts WHERE id = $1")
        .bind(account_id)
        .fetch_optional(&mut **tx)
        .await?;
    match row {
        Some(row) => {
            let balance: i64 = row.try_get("balance_cents")?;
            let version: i64 = row.try_get("version")?;
            Ok(Some((balance, version)))
        }
        None => Ok(None),
    }
}

/// Compare-and-swap balance update. Returns the number of affected rows:
/// 1 means the swap succeeded, 0 means `expected_version` was stale (another
/// transaction won the race) and the caller should treat this as a
/// retryable `VersionConflict`.
pub async fn cas_update_balance(
    tx: &mut Transaction<'_, Postgres>,
    account_id: i64,
    new_balance: i64,
    expected_version: i64,
) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE accounts SET balance_cents = $1, version = version + 1 WHERE id = $2 AND version = $3",
    )
    .bind(new_balance)
    .bind(account_id)
    .bind(expected_version)
    .execute(&mut **tx)
    .await?;
    Ok(result.rows_affected())
}

#[allow(clippy::too_many_arguments)]
pub async fn insert_transaction(
    tx: &mut Transaction<'_, Postgres>,
    idempotency_key: Uuid,
    kind: TransactionKind,
    from_account_id: Option<i64>,
    to_account_id: Option<i64>,
    amount_cents: i64,
    from_account_balance_after: Option<i64>,
    to_account_balance_after: Option<i64>,
) -> Result<TransactionRecord, LedgerError> {
    let row = sqlx::query(
        "INSERT INTO transactions
            (idempotency_key, kind, from_account_id, to_account_id, amount_cents,
             from_account_balance_after, to_account_balance_after)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         RETURNING id, idempotency_key, kind, from_account_id, to_account_id, amount_cents,
                   from_account_balance_after, to_account_balance_after, created_at",
    )
    .bind(idempotency_key)
    .bind(kind.as_db_str())
    .bind(from_account_id)
    .bind(to_account_id)
    .bind(amount_cents)
    .bind(from_account_balance_after)
    .bind(to_account_balance_after)
    .fetch_one(&mut **tx)
    .await?;
    row_to_transaction(&row)
}

/// Look up a transaction by idempotency key inside an open transaction —
/// used at the top of `try_apply_once` to detect replays before doing any
/// balance work.
pub async fn find_transaction_by_idempotency_key(
    tx: &mut Transaction<'_, Postgres>,
    idempotency_key: Uuid,
) -> Result<Option<TransactionRecord>, LedgerError> {
    let row = sqlx::query(
        "SELECT id, idempotency_key, kind, from_account_id, to_account_id, amount_cents,
                from_account_balance_after, to_account_balance_after, created_at
         FROM transactions WHERE idempotency_key = $1",
    )
    .bind(idempotency_key)
    .fetch_optional(&mut **tx)
    .await?;
    match row {
        Some(row) => {
            let mut record = row_to_transaction(&row)?;
            record.replayed = true;
            Ok(Some(record))
        }
        None => Ok(None),
    }
}

/// Keyset-paginated transaction history for an account (either side of the
/// ledger). Cursor is the transaction `id`; ordered descending so the first
/// page is the most recent activity. Offset pagination is deliberately not
/// used here — see the README's API reference for why that matters on an
/// append-only log that keeps growing while a client pages through it.
pub async fn list_transactions_for_account(
    pool: &PgPool,
    account_id: i64,
    limit: i64,
    before_id: Option<i64>,
) -> Result<Vec<TransactionRecord>, LedgerError> {
    let rows =
        match before_id {
            Some(before) => sqlx::query(
                "SELECT id, idempotency_key, kind, from_account_id, to_account_id, amount_cents,
                        from_account_balance_after, to_account_balance_after, created_at
                 FROM transactions
                 WHERE (from_account_id = $1 OR to_account_id = $1) AND id < $2
                 ORDER BY id DESC
                 LIMIT $3",
            )
            .bind(account_id)
            .bind(before)
            .bind(limit)
            .fetch_all(pool)
            .await?,
            None => sqlx::query(
                "SELECT id, idempotency_key, kind, from_account_id, to_account_id, amount_cents,
                        from_account_balance_after, to_account_balance_after, created_at
                 FROM transactions
                 WHERE from_account_id = $1 OR to_account_id = $1
                 ORDER BY id DESC
                 LIMIT $2",
            )
            .bind(account_id)
            .bind(limit)
            .fetch_all(pool)
            .await?,
        };
    rows.iter().map(row_to_transaction).collect()
}
