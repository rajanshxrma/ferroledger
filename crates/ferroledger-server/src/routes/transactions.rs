use axum::extract::State;
use axum::http::StatusCode;
use axum::Json;
use ferroledger_core::{occ, NewTransactionRequest, TransactionRecord};

use crate::error::ApiError;
use crate::state::AppState;

/// Create (or, on idempotency-key replay, re-return) a transaction. Status
/// is 201 for a genuinely new transaction and 200 for a replay — the body
/// carries `"replayed": true` in the latter case so clients can tell the
/// difference without relying on the status code alone.
pub async fn create_transaction(
    State(state): State<AppState>,
    Json(req): Json<NewTransactionRequest>,
) -> Result<(StatusCode, Json<TransactionRecord>), ApiError> {
    let record = occ::apply_transaction(&state.pool, req, state.max_occ_retries).await?;
    let status = if record.replayed {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok((status, Json(record)))
}
