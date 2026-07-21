use axum::extract::State;

use crate::state::AppState;

/// Prometheus exposition format, rendered from the process-global recorder
/// installed at startup (see `main.rs`).
pub async fn metrics(State(state): State<AppState>) -> String {
    state.prometheus_handle.render()
}
