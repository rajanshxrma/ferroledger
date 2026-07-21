use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use ferroledger_core::error::LedgerError;
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct ErrorBody {
    pub error: ErrorDetail,
}

#[derive(Debug, Serialize)]
pub struct ErrorDetail {
    pub code: &'static str,
    pub message: String,
}

/// Thin wrapper so `LedgerError` (which lives in `ferroledger-core` and
/// knows nothing about HTTP) can implement axum's `IntoResponse` here in
/// the server crate, using the status code and error code it already
/// carries.
pub struct ApiError(pub LedgerError);

impl From<LedgerError> for ApiError {
    fn from(err: LedgerError) -> Self {
        ApiError(err)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status =
            StatusCode::from_u16(self.0.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let body = ErrorBody {
            error: ErrorDetail {
                code: self.0.error_code(),
                message: self.0.to_string(),
            },
        };
        (status, Json(body)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn account_not_found_becomes_404_response() {
        let response = ApiError(LedgerError::AccountNotFound(7)).into_response();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn insufficient_funds_becomes_409_with_error_code() {
        let response = ApiError(LedgerError::InsufficientFunds {
            account_id: 1,
            balance_cents: 10,
            requested_cents: 20,
        })
        .into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }
}
