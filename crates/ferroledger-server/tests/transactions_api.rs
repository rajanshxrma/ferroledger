mod common;

use axum::http::StatusCode;
use serde_json::json;
use uuid::Uuid;

use common::{get_json, post_json, spawn_test_app};

async fn create_account(app: &axum::Router, name: &str) -> i64 {
    let (status, body) = post_json(app, "/accounts", json!({ "name": name })).await;
    assert_eq!(status, StatusCode::CREATED);
    body["id"].as_i64().unwrap()
}

#[tokio::test]
async fn deposit_credits_account_and_returns_201() {
    let (app, _pool, _container) = spawn_test_app().await;
    let alice = create_account(&app, "alice").await;

    let (status, body) = post_json(
        &app,
        "/transactions",
        json!({
            "idempotency_key": Uuid::new_v4(),
            "kind": "deposit",
            "to_account_id": alice,
            "amount_cents": 500,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body["to_account_balance_after"], 500);
    assert_eq!(body["replayed"], false);

    let (_, account) = get_json(&app, &format!("/accounts/{alice}")).await;
    assert_eq!(account["balance_cents"], 500);
    assert_eq!(account["version"], 1);
}

#[tokio::test]
async fn withdrawal_debits_account_when_funds_sufficient() {
    let (app, _pool, _container) = spawn_test_app().await;
    let alice = create_account(&app, "alice").await;
    post_json(
        &app,
        "/transactions",
        json!({ "idempotency_key": Uuid::new_v4(), "kind": "deposit", "to_account_id": alice, "amount_cents": 1000 }),
    )
    .await;

    let (status, body) = post_json(
        &app,
        "/transactions",
        json!({ "idempotency_key": Uuid::new_v4(), "kind": "withdrawal", "from_account_id": alice, "amount_cents": 400 }),
    )
    .await;

    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body["from_account_balance_after"], 600);
}

#[tokio::test]
async fn withdrawal_beyond_balance_returns_409_insufficient_funds() {
    let (app, _pool, _container) = spawn_test_app().await;
    let alice = create_account(&app, "alice").await;

    let (status, body) = post_json(
        &app,
        "/transactions",
        json!({ "idempotency_key": Uuid::new_v4(), "kind": "withdrawal", "from_account_id": alice, "amount_cents": 1 }),
    )
    .await;

    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "insufficient_funds");
}

#[tokio::test]
async fn transfer_moves_funds_between_accounts_and_returns_both_balances() {
    let (app, _pool, _container) = spawn_test_app().await;
    let alice = create_account(&app, "alice").await;
    let bob = create_account(&app, "bob").await;
    post_json(
        &app,
        "/transactions",
        json!({ "idempotency_key": Uuid::new_v4(), "kind": "deposit", "to_account_id": alice, "amount_cents": 1000 }),
    )
    .await;

    let (status, body) = post_json(
        &app,
        "/transactions",
        json!({
            "idempotency_key": Uuid::new_v4(),
            "kind": "transfer",
            "from_account_id": alice,
            "to_account_id": bob,
            "amount_cents": 300,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body["from_account_balance_after"], 700);
    assert_eq!(body["to_account_balance_after"], 300);
}

#[tokio::test]
async fn transfer_from_equal_to_returns_422() {
    let (app, _pool, _container) = spawn_test_app().await;
    let alice = create_account(&app, "alice").await;

    let (status, body) = post_json(
        &app,
        "/transactions",
        json!({
            "idempotency_key": Uuid::new_v4(),
            "kind": "transfer",
            "from_account_id": alice,
            "to_account_id": alice,
            "amount_cents": 10,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], "validation_error");
}

#[tokio::test]
async fn zero_amount_returns_422() {
    let (app, _pool, _container) = spawn_test_app().await;
    let alice = create_account(&app, "alice").await;

    let (status, _) = post_json(
        &app,
        "/transactions",
        json!({ "idempotency_key": Uuid::new_v4(), "kind": "deposit", "to_account_id": alice, "amount_cents": 0 }),
    )
    .await;

    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn unknown_account_returns_404() {
    let (app, _pool, _container) = spawn_test_app().await;

    let (status, body) = post_json(
        &app,
        "/transactions",
        json!({ "idempotency_key": Uuid::new_v4(), "kind": "deposit", "to_account_id": 999999, "amount_cents": 10 }),
    )
    .await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "account_not_found");
}

#[tokio::test]
async fn idempotency_key_replay_returns_200_and_does_not_double_apply() {
    let (app, _pool, _container) = spawn_test_app().await;
    let alice = create_account(&app, "alice").await;
    let key = Uuid::new_v4();
    let request = json!({ "idempotency_key": key, "kind": "deposit", "to_account_id": alice, "amount_cents": 250 });

    let (status1, body1) = post_json(&app, "/transactions", request.clone()).await;
    assert_eq!(status1, StatusCode::CREATED);
    assert_eq!(body1["replayed"], false);

    let (status2, body2) = post_json(&app, "/transactions", request).await;
    assert_eq!(status2, StatusCode::OK);
    assert_eq!(body2["replayed"], true);
    assert_eq!(
        body2["id"], body1["id"],
        "replay must return the original transaction, not a new one"
    );

    let (_, account) = get_json(&app, &format!("/accounts/{alice}")).await;
    assert_eq!(
        account["balance_cents"], 250,
        "replay must not apply the deposit twice"
    );
}
