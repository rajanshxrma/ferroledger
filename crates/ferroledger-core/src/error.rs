use thiserror::Error;

/// All failure modes the ledger domain can produce.
///
/// Two of these — `VersionConflict` and `ConflictExhausted` — are about
/// optimistic concurrency control. `VersionConflict` is retryable and should
/// never escape `occ::apply_transaction` (it is caught internally and turned
/// into either another attempt or `ConflictExhausted`). It is public because
/// `try_apply_once` needs to signal it across the crate boundary between
/// `repo` and `occ`.
#[derive(Debug, Error)]
pub enum LedgerError {
    #[error("account not found: {0}")]
    AccountNotFound(i64),

    #[error("account name already exists: {0}")]
    DuplicateAccountName(String),

    #[error("insufficient funds in account {account_id}: balance {balance_cents}, requested {requested_cents}")]
    InsufficientFunds {
        account_id: i64,
        balance_cents: i64,
        requested_cents: i64,
    },

    #[error("validation error: {0}")]
    Validation(String),

    #[error("optimistic concurrency version conflict")]
    VersionConflict,

    #[error("concurrency conflict: retries exhausted")]
    ConflictExhausted,

    #[error("idempotency key already used for a different request")]
    IdempotencyKeyReused,

    #[error("arithmetic overflow")]
    ArithmeticOverflow,

    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
}

impl LedgerError {
    /// Machine-readable error code, surfaced to API clients as `error.code`.
    pub fn error_code(&self) -> &'static str {
        match self {
            LedgerError::AccountNotFound(_) => "account_not_found",
            LedgerError::DuplicateAccountName(_) => "duplicate_account_name",
            LedgerError::InsufficientFunds { .. } => "insufficient_funds",
            LedgerError::Validation(_) => "validation_error",
            LedgerError::VersionConflict => "concurrency_conflict",
            LedgerError::ConflictExhausted => "concurrency_conflict",
            LedgerError::IdempotencyKeyReused => "idempotency_key_conflict",
            LedgerError::ArithmeticOverflow => "validation_error",
            LedgerError::Database(_) => "internal_error",
        }
    }

    /// HTTP status this error maps to. Kept here (plain u16, no axum
    /// dependency) so the mapping itself is unit-testable in
    /// `ferroledger-core` without pulling in the web framework.
    pub fn status_code(&self) -> u16 {
        match self {
            LedgerError::AccountNotFound(_) => 404,
            LedgerError::DuplicateAccountName(_) => 409,
            LedgerError::InsufficientFunds { .. } => 409,
            LedgerError::Validation(_) => 422,
            LedgerError::ArithmeticOverflow => 422,
            LedgerError::VersionConflict => 409,
            LedgerError::ConflictExhausted => 409,
            LedgerError::IdempotencyKeyReused => 409,
            LedgerError::Database(_) => 500,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_not_found_maps_to_404() {
        assert_eq!(LedgerError::AccountNotFound(1).status_code(), 404);
        assert_eq!(
            LedgerError::AccountNotFound(1).error_code(),
            "account_not_found"
        );
    }

    #[test]
    fn duplicate_account_name_maps_to_409() {
        assert_eq!(
            LedgerError::DuplicateAccountName("alice".into()).status_code(),
            409
        );
    }

    #[test]
    fn insufficient_funds_maps_to_409_with_correct_code() {
        let err = LedgerError::InsufficientFunds {
            account_id: 1,
            balance_cents: 10,
            requested_cents: 20,
        };
        assert_eq!(err.status_code(), 409);
        assert_eq!(err.error_code(), "insufficient_funds");
    }

    #[test]
    fn validation_maps_to_422() {
        assert_eq!(LedgerError::Validation("bad".into()).status_code(), 422);
        assert_eq!(LedgerError::ArithmeticOverflow.status_code(), 422);
    }

    #[test]
    fn conflict_exhausted_maps_to_409_concurrency_conflict() {
        assert_eq!(LedgerError::ConflictExhausted.status_code(), 409);
        assert_eq!(
            LedgerError::ConflictExhausted.error_code(),
            "concurrency_conflict"
        );
        assert_eq!(
            LedgerError::VersionConflict.error_code(),
            "concurrency_conflict"
        );
    }

    #[test]
    fn idempotency_key_reused_maps_to_409() {
        assert_eq!(LedgerError::IdempotencyKeyReused.status_code(), 409);
    }
}
