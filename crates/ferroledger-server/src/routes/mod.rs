pub mod accounts;
pub mod health;
pub mod metrics;
pub mod transactions;

use axum::routing::{get, post};
use axum::Router;

use crate::state::AppState;

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/accounts", post(accounts::create_account))
        .route("/accounts/:id", get(accounts::get_account))
        .route(
            "/accounts/:id/transactions",
            get(accounts::list_account_transactions),
        )
        .route("/transactions", post(transactions::create_transaction))
        .route("/health", get(health::health))
        .route("/metrics", get(metrics::metrics))
        .with_state(state)
}
