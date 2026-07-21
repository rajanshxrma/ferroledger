//! ferroledger-core: domain types, the optimistic-concurrency-control
//! engine, and the Postgres repository layer. No HTTP concerns live here —
//! see `ferroledger-server` for the Axum API built on top of this crate.

pub mod domain;
pub mod error;
pub mod occ;
pub mod repo;

pub use domain::{
    apply_credit, apply_debit, Account, NewTransactionRequest, TransactionKind, TransactionRecord,
};
pub use error::LedgerError;
pub use occ::{apply_transaction, backoff_delay, try_apply_once, DEFAULT_MAX_RETRIES};
