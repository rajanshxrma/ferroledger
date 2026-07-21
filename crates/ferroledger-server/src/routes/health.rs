use axum::extract::State;
use axum::http::StatusCode;

use crate::state::AppState;

/// Liveness/readiness probe: a real round-trip to Postgres (`SELECT 1`),
/// not just "the process is running."
pub async fn health(State(state): State<AppState>) -> StatusCode {
    match sqlx::query("SELECT 1").execute(&state.pool).await {
        Ok(_) => StatusCode::OK,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}
