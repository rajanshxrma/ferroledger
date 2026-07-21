//! ferroledger-core: domain types, the optimistic-concurrency-control
//! engine, and the Postgres repository layer. No HTTP concerns live here —
//! see `ferroledger-server` for the Axum API built on top of this crate.

pub mod domain;
pub mod error;

pub use domain::{
    apply_credit, apply_debit, Account, NewTransactionRequest, TransactionKind, TransactionRecord,
};
pub use error::LedgerError;
