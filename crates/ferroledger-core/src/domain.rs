use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::LedgerError;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Account {
    pub id: i64,
    pub name: String,
    pub balance_cents: i64,
    pub version: i64,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransactionKind {
    Deposit,
    Withdrawal,
    Transfer,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TransactionRecord {
    pub id: i64,
    pub idempotency_key: Uuid,
    pub kind: TransactionKind,
    pub from_account_id: Option<i64>,
    pub to_account_id: Option<i64>,
    pub amount_cents: i64,
    pub from_account_balance_after: Option<i64>,
    pub to_account_balance_after: Option<i64>,
    pub created_at: DateTime<Utc>,
    /// True when this record is the result of an idempotency-key replay
    /// (the transaction already existed and nothing new was created).
    #[serde(default)]
    pub replayed: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NewTransactionRequest {
    pub idempotency_key: Uuid,
    pub kind: TransactionKind,
    #[serde(default)]
    pub from_account_id: Option<i64>,
    #[serde(default)]
    pub to_account_id: Option<i64>,
    pub amount_cents: i64,
}

impl NewTransactionRequest {
    /// Structural validation only (no DB access): amount sign, the
    /// from/to shape required by `kind`, and the from != to rule for
    /// transfers. Existence and sufficient-funds checks happen later,
    /// against the database, inside `occ::try_apply_once`.
    pub fn validate(&self) -> Result<(), LedgerError> {
        if self.amount_cents <= 0 {
            return Err(LedgerError::Validation(
                "amount_cents must be positive".into(),
            ));
        }
        match self.kind {
            TransactionKind::Deposit => {
                if self.from_account_id.is_some() {
                    return Err(LedgerError::Validation(
                        "deposit must not specify from_account_id".into(),
                    ));
                }
                if self.to_account_id.is_none() {
                    return Err(LedgerError::Validation(
                        "deposit requires to_account_id".into(),
                    ));
                }
            }
            TransactionKind::Withdrawal => {
                if self.to_account_id.is_some() {
                    return Err(LedgerError::Validation(
                        "withdrawal must not specify to_account_id".into(),
                    ));
                }
                if self.from_account_id.is_none() {
                    return Err(LedgerError::Validation(
                        "withdrawal requires from_account_id".into(),
                    ));
                }
            }
            TransactionKind::Transfer => match (self.from_account_id, self.to_account_id) {
                (Some(from), Some(to)) if from == to => {
                    return Err(LedgerError::Validation(
                        "transfer requires from_account_id and to_account_id to differ".into(),
                    ));
                }
                (Some(_), Some(_)) => {}
                _ => {
                    return Err(LedgerError::Validation(
                        "transfer requires both from_account_id and to_account_id".into(),
                    ));
                }
            },
        }
        Ok(())
    }
}

/// Pure debit arithmetic: checked subtraction plus the sufficient-funds
/// rule, no DB involved. Shared by the OCC engine and unit tests so the
/// money-conservation logic has one implementation to trust.
pub fn apply_debit(
    balance_cents: i64,
    amount_cents: i64,
    account_id: i64,
) -> Result<i64, LedgerError> {
    if amount_cents > balance_cents {
        return Err(LedgerError::InsufficientFunds {
            account_id,
            balance_cents,
            requested_cents: amount_cents,
        });
    }
    balance_cents
        .checked_sub(amount_cents)
        .ok_or(LedgerError::ArithmeticOverflow)
}

/// Pure credit arithmetic: checked addition, no DB involved.
pub fn apply_credit(balance_cents: i64, amount_cents: i64) -> Result<i64, LedgerError> {
    balance_cents
        .checked_add(amount_cents)
        .ok_or(LedgerError::ArithmeticOverflow)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn deposit_req(to: i64, amount: i64) -> NewTransactionRequest {
        NewTransactionRequest {
            idempotency_key: Uuid::new_v4(),
            kind: TransactionKind::Deposit,
            from_account_id: None,
            to_account_id: Some(to),
            amount_cents: amount,
        }
    }

    fn withdrawal_req(from: i64, amount: i64) -> NewTransactionRequest {
        NewTransactionRequest {
            idempotency_key: Uuid::new_v4(),
            kind: TransactionKind::Withdrawal,
            from_account_id: Some(from),
            to_account_id: None,
            amount_cents: amount,
        }
    }

    fn transfer_req(from: i64, to: i64, amount: i64) -> NewTransactionRequest {
        NewTransactionRequest {
            idempotency_key: Uuid::new_v4(),
            kind: TransactionKind::Transfer,
            from_account_id: Some(from),
            to_account_id: Some(to),
            amount_cents: amount,
        }
    }

    // --- apply_debit / apply_credit -----------------------------------

    #[test]
    fn debit_succeeds_when_funds_sufficient() {
        assert_eq!(apply_debit(1000, 400, 1).unwrap(), 600);
    }

    #[test]
    fn debit_allows_draining_to_exactly_zero() {
        assert_eq!(apply_debit(500, 500, 1).unwrap(), 0);
    }

    #[test]
    fn debit_rejects_insufficient_funds() {
        let err = apply_debit(100, 200, 42).unwrap_err();
        match err {
            LedgerError::InsufficientFunds {
                account_id,
                balance_cents,
                requested_cents,
            } => {
                assert_eq!(account_id, 42);
                assert_eq!(balance_cents, 100);
                assert_eq!(requested_cents, 200);
            }
            other => panic!("expected InsufficientFunds, got {other:?}"),
        }
    }

    #[test]
    fn credit_succeeds() {
        assert_eq!(apply_credit(1000, 500).unwrap(), 1500);
    }

    #[test]
    fn credit_detects_overflow() {
        let err = apply_credit(i64::MAX, 1).unwrap_err();
        assert!(matches!(err, LedgerError::ArithmeticOverflow));
    }

    #[test]
    fn debit_detects_overflow_on_negative_balance_edge() {
        // balance_cents is DB-constrained >= 0, but the arithmetic itself
        // must not panic even on a pathological i64::MIN input.
        let err = apply_debit(i64::MIN, 1, 1);
        assert!(err.is_err());
    }

    // --- NewTransactionRequest::validate -------------------------------

    #[test]
    fn deposit_requires_to_account_only() {
        assert!(deposit_req(1, 100).validate().is_ok());
    }

    #[test]
    fn deposit_rejects_from_account() {
        let mut req = deposit_req(1, 100);
        req.from_account_id = Some(2);
        assert!(req.validate().is_err());
    }

    #[test]
    fn deposit_rejects_missing_to_account() {
        let mut req = deposit_req(1, 100);
        req.to_account_id = None;
        assert!(req.validate().is_err());
    }

    #[test]
    fn withdrawal_requires_from_account_only() {
        assert!(withdrawal_req(1, 100).validate().is_ok());
    }

    #[test]
    fn withdrawal_rejects_to_account() {
        let mut req = withdrawal_req(1, 100);
        req.to_account_id = Some(2);
        assert!(req.validate().is_err());
    }

    #[test]
    fn transfer_requires_both_accounts() {
        assert!(transfer_req(1, 2, 100).validate().is_ok());
    }

    #[test]
    fn transfer_rejects_missing_accounts() {
        let mut req = transfer_req(1, 2, 100);
        req.to_account_id = None;
        assert!(req.validate().is_err());
    }

    #[test]
    fn transfer_rejects_from_equal_to() {
        let req = transfer_req(1, 1, 100);
        assert!(req.validate().is_err());
    }

    #[test]
    fn zero_amount_rejected() {
        assert!(deposit_req(1, 0).validate().is_err());
    }

    #[test]
    fn negative_amount_rejected() {
        assert!(deposit_req(1, -5).validate().is_err());
    }
}
