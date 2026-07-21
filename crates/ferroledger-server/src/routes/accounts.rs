use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use ferroledger_core::error::LedgerError;
use ferroledger_core::{repo, Account, TransactionRecord};
use serde::{Deserialize, Serialize};

use crate::error::ApiError;
use crate::state::AppState;

const DEFAULT_PAGE_LIMIT: i64 = 50;
const MAX_PAGE_LIMIT: i64 = 500;

#[derive(Debug, Deserialize)]
pub struct CreateAccountRequest {
    pub name: String,
}

pub async fn create_account(
    State(state): State<AppState>,
    Json(req): Json<CreateAccountRequest>,
) -> Result<(StatusCode, Json<Account>), ApiError> {
    let account = repo::create_account(&state.pool, &req.name).await?;
    Ok((StatusCode::CREATED, Json(account)))
}

pub async fn get_account(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<Account>, ApiError> {
    let account = repo::get_account_by_id(&state.pool, id)
        .await?
        .ok_or(LedgerError::AccountNotFound(id))?;
    Ok(Json(account))
}

#[derive(Debug, Deserialize)]
pub struct ListTransactionsQuery {
    pub limit: Option<i64>,
    pub before_id: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct ListTransactionsResponse {
    pub transactions: Vec<TransactionRecord>,
    pub next_before_id: Option<i64>,
}

/// Keyset-paginated transaction history. `before_id` is a cursor on the
/// transaction `id`, not a page offset — see the README for why offset
/// pagination is unsafe against a log that keeps growing concurrently.
pub async fn list_account_transactions(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Query(query): Query<ListTransactionsQuery>,
) -> Result<Json<ListTransactionsResponse>, ApiError> {
    repo::get_account_by_id(&state.pool, id)
        .await?
        .ok_or(LedgerError::AccountNotFound(id))?;

    let limit = query
        .limit
        .unwrap_or(DEFAULT_PAGE_LIMIT)
        .clamp(1, MAX_PAGE_LIMIT);
    let transactions =
        repo::list_transactions_for_account(&state.pool, id, limit, query.before_id).await?;

    let next_before_id = if transactions.len() as i64 == limit {
        transactions.last().map(|t| t.id)
    } else {
        None
    };

    Ok(Json(ListTransactionsResponse {
        transactions,
        next_before_id,
    }))
}
