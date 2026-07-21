//! Optimistic concurrency control: the retry loop and the single-attempt
//! transaction body it wraps.
//!
//! See the README's "Optimistic concurrency control" section for the full
//! reasoning. Short version: correctness is closed by
//! `cas_update_balance`'s `WHERE version = $3` clause, evaluated by
//! Postgres against the row as it stands at lock-acquisition time. If a
//! concurrent transaction bumped the version between our read and our
//! write, the CAS affects zero rows, we notice, and we retry — the caller
//! (this module) explicitly inspects `rows_affected` and chooses to retry,
//! rather than relying on `SERIALIZABLE`'s implicit abort-and-retry
//! machinery to buy the same guarantee.

use rand::Rng;
use sqlx::PgPool;
use uuid::Uuid;

use crate::domain::{
    apply_credit, apply_debit, NewTransactionRequest, TransactionKind, TransactionRecord,
};
use crate::error::LedgerError;
use crate::repo;

pub const DEFAULT_MAX_RETRIES: u32 = 8;

/// Exponential backoff with full jitter, capped at 64ms base (before
/// jitter): 1, 2, 4, 8, 16, 32, 64, 64, 64... ms, each doubled by a random
/// jitter component in `[0, base]`.
pub fn backoff_delay(attempt: u32) -> std::time::Duration {
    let base_ms = 1u64 << attempt.min(6);
    let jitter_ms = rand::thread_rng().gen_range(0..=base_ms);
    std::time::Duration::from_millis(base_ms + jitter_ms)
}

/// Apply a transaction request with bounded OCC retries. Each attempt runs
/// in its own database transaction (`try_apply_once`); a `VersionConflict`
/// triggers a backoff sleep and another attempt, up to `max_retries`.
/// Exhaustion returns `LedgerError::ConflictExhausted` — never a hang.
pub async fn apply_transaction(
    pool: &PgPool,
    request: NewTransactionRequest,
    max_retries: u32,
) -> Result<TransactionRecord, LedgerError> {
    request.validate()?;

    for attempt in 0..=max_retries {
        match try_apply_once(pool, &request).await {
            Ok(record) => return Ok(record),
            Err(LedgerError::VersionConflict) if attempt < max_retries => {
                metrics::counter!("occ_retry_total").increment(1);
                tokio::time::sleep(backoff_delay(attempt)).await;
            }
            Err(LedgerError::VersionConflict) => return Err(LedgerError::ConflictExhausted),
            Err(other) => return Err(other),
        }
    }
    unreachable!("loop always returns on final iteration")
}

/// One attempt, one database transaction. On a version conflict this
/// rolls back (via `Transaction::drop`) and returns `VersionConflict` for
/// the retry loop above to handle.
pub async fn try_apply_once(
    pool: &PgPool,
    request: &NewTransactionRequest,
) -> Result<TransactionRecord, LedgerError> {
    let mut tx = pool.begin().await?;

    // Idempotent replay: a prior committed attempt with this key means we
    // must not re-apply — return the existing record verbatim.
    if let Some(existing) =
        repo::find_transaction_by_idempotency_key(&mut tx, request.idempotency_key).await?
    {
        tx.commit().await?;
        return Ok(existing);
    }

    // Collect the distinct account ids this transaction touches, in
    // ascending order. This ordering is deadlock avoidance by
    // construction: two concurrent transfers in opposite directions
    // (A->B and B->A) will always take their locks in the same global
    // order (lower id first), so they queue rather than deadlock. We do
    // not rely on Postgres's deadlock detector as the primary defense —
    // this ordering discipline is.
    let mut account_ids: Vec<i64> = match request.kind {
        TransactionKind::Deposit => vec![request.to_account_id.expect("validated")],
        TransactionKind::Withdrawal => vec![request.from_account_id.expect("validated")],
        TransactionKind::Transfer => {
            let mut ids = vec![
                request.from_account_id.expect("validated"),
                request.to_account_id.expect("validated"),
            ];
            ids.sort_unstable();
            ids
        }
    };
    account_ids.dedup();

    let mut current: std::collections::HashMap<i64, (i64, i64)> = std::collections::HashMap::new();
    for id in &account_ids {
        match repo::get_account_for_update(&mut tx, *id).await? {
            Some(balance_version) => {
                current.insert(*id, balance_version);
            }
            None => return Err(LedgerError::AccountNotFound(*id)),
        }
    }

    let from_id = request.from_account_id;
    let to_id = request.to_account_id;

    let mut new_from_balance: Option<i64> = None;
    let mut new_to_balance: Option<i64> = None;

    if let Some(from_id) = from_id {
        let (balance, _version) = current[&from_id];
        new_from_balance = Some(apply_debit(balance, request.amount_cents, from_id)?);
    }
    if let Some(to_id) = to_id {
        let (balance, _version) = current[&to_id];
        new_to_balance = Some(apply_credit(balance, request.amount_cents)?);
    }

    // Apply the CAS updates in ascending account-id order (matching the
    // lock-ordering discipline above), regardless of which side is
    // logically "from" and which is "to".
    for id in &account_ids {
        let (old_balance, old_version) = current[id];
        let new_balance = if Some(*id) == from_id {
            new_from_balance.unwrap()
        } else {
            new_to_balance.unwrap()
        };
        let _ = old_balance;
        let rows_affected =
            repo::cas_update_balance(&mut tx, *id, new_balance, old_version).await?;
        if rows_affected == 0 {
            // Another transaction won the race on this account between our
            // read and our write. Roll back (implicit on drop) and let the
            // caller retry with fresh reads.
            return Err(LedgerError::VersionConflict);
        }
    }

    let record = repo::insert_transaction(
        &mut tx,
        request.idempotency_key,
        request.kind,
        from_id,
        to_id,
        request.amount_cents,
        new_from_balance,
        new_to_balance,
    )
    .await?;

    tx.commit().await?;
    Ok(record)
}

pub fn new_idempotency_key() -> Uuid {
    Uuid::new_v4()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_delay_is_bounded_and_grows() {
        for attempt in 0..10 {
            let d = backoff_delay(attempt);
            let base_ms = 1u64 << attempt.min(6);
            // delay is in [base, 2*base]
            assert!(
                d.as_millis() as u64 >= base_ms,
                "attempt {attempt}: {d:?} below base {base_ms}"
            );
            assert!(
                d.as_millis() as u64 <= base_ms * 2,
                "attempt {attempt}: {d:?} above cap {}",
                base_ms * 2
            );
        }
    }

    #[test]
    fn backoff_delay_caps_at_attempt_six() {
        let d6 = backoff_delay(6);
        let d20 = backoff_delay(20);
        // both should be drawn from the same [64, 128]ms range regardless
        // of how far past the cap the attempt counter goes.
        assert!(d6.as_millis() <= 128);
        assert!(d20.as_millis() <= 128);
    }

    #[test]
    fn backoff_delay_never_zero() {
        for attempt in 0..8 {
            assert!(backoff_delay(attempt).as_millis() >= 1);
        }
    }
}
