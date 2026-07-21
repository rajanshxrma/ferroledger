//! Shared HTTP-level test scaffolding: spin up a real, ephemeral Postgres
//! per test (via testcontainers), run migrations, build the real Axum
//! router, and drive it in-process with `tower::ServiceExt::oneshot` — no
//! real TCP listener needed, but every request goes through the genuine
//! router, extractors, and handlers exactly as production traffic would.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use ferroledger_server::{build_router, AppState};
use metrics_exporter_prometheus::PrometheusBuilder;
use serde_json::Value;
use sqlx::PgPool;
use testcontainers::runners::AsyncRunner;
use testcontainers::ContainerAsync;
use testcontainers_modules::postgres::Postgres as PostgresImage;
use tower::ServiceExt;

pub const TEST_MAX_OCC_RETRIES: u32 = 8;

/// Boots a fresh Postgres container and migrates it. Returns the pool and
/// the container handle (which must stay alive for the container to keep
/// running — dropping it tears the container down).
#[allow(dead_code)]
pub async fn spawn_test_pool() -> (PgPool, ContainerAsync<PostgresImage>) {
    let container = PostgresImage::default()
        .start()
        .await
        .expect("start postgres testcontainer");
    let host_port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("map postgres port");
    let url = format!("postgres://postgres:postgres@127.0.0.1:{host_port}/postgres");

    let pool = PgPool::connect(&url)
        .await
        .expect("connect to testcontainer postgres");
    sqlx::migrate!("../ferroledger-core/migrations")
        .run(&pool)
        .await
        .expect("run migrations");

    (pool, container)
}

/// Boots a fresh Postgres container, migrates it, and returns a ready
/// router alongside the pool (for direct assertions) and the container
/// handle (must stay alive for the container to keep running — dropping it
/// tears the container down).
#[allow(dead_code)]
pub async fn spawn_test_app() -> (Router, PgPool, ContainerAsync<PostgresImage>) {
    let (pool, container) = spawn_test_pool().await;

    // A local (not globally installed) recorder is enough for these tests:
    // we only need a valid PrometheusHandle to satisfy AppState, and using
    // build_recorder() instead of install_recorder() avoids a "recorder
    // already installed" panic when many tests in this binary each build
    // their own AppState.
    let prometheus_handle = PrometheusBuilder::new().build_recorder().handle();

    let state = AppState::new(pool.clone(), TEST_MAX_OCC_RETRIES, prometheus_handle);
    let app = build_router(state);
    (app, pool, container)
}

#[allow(dead_code)]
pub async fn post_json(app: &Router, uri: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    send(app, request).await
}

#[allow(dead_code)]
pub async fn get_json(app: &Router, uri: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .unwrap();
    send(app, request).await
}

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("request to in-process router failed");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read response body");
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("response body was not valid JSON")
    };
    (status, json)
}
