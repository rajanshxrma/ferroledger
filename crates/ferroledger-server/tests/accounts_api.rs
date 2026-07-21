mod common;

use axum::http::StatusCode;
use serde_json::json;
use uuid::Uuid;

use common::{get_json, post_json, spawn_test_app};

#[tokio::test]
async fn create_account_returns_201_with_zero_balance() {
    let (app, _pool, _container) = spawn_test_app().await;

    let (status, body) = post_json(&app, "/accounts", json!({ "name": "alice" })).await;

    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body["name"], "alice");
    assert_eq!(body["balance_cents"], 0);
    assert_eq!(body["version"], 0);
    assert!(body["id"].is_number());
    assert!(body["created_at"].is_string());
}

#[tokio::test]
async fn create_account_duplicate_name_returns_409() {
    let (app, _pool, _container) = spawn_test_app().await;

    let (status1, _) = post_json(&app, "/accounts", json!({ "name": "bob" })).await;
    assert_eq!(status1, StatusCode::CREATED);

    let (status2, body2) = post_json(&app, "/accounts", json!({ "name": "bob" })).await;
    assert_eq!(status2, StatusCode::CONFLICT);
    assert_eq!(body2["error"]["code"], "duplicate_account_name");
}

#[tokio::test]
async fn get_account_returns_200_for_known_account() {
    let (app, _pool, _container) = spawn_test_app().await;

    let (_, created) = post_json(&app, "/accounts", json!({ "name": "carol" })).await;
    let id = created["id"].as_i64().unwrap();

    let (status, body) = get_json(&app, &format!("/accounts/{id}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["id"], id);
    assert_eq!(body["name"], "carol");
}

#[tokio::test]
async fn get_unknown_account_returns_404() {
    let (app, _pool, _container) = spawn_test_app().await;

    let (status, body) = get_json(&app, "/accounts/999999").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "account_not_found");
}

#[tokio::test]
async fn list_transactions_for_unknown_account_returns_404() {
    let (app, _pool, _container) = spawn_test_app().await;

    let (status, _) = get_json(&app, "/accounts/999999/transactions").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn list_transactions_starts_empty() {
    let (app, _pool, _container) = spawn_test_app().await;

    let (_, created) = post_json(&app, "/accounts", json!({ "name": "dave" })).await;
    let id = created["id"].as_i64().unwrap();

    let (status, body) = get_json(&app, &format!("/accounts/{id}/transactions")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["transactions"].as_array().unwrap().len(), 0);
    assert!(body["next_before_id"].is_null());
}

#[tokio::test]
async fn keyset_pagination_pages_through_history_without_skips_or_duplicates() {
    let (app, _pool, _container) = spawn_test_app().await;

    let (_, created) = post_json(&app, "/accounts", json!({ "name": "eve" })).await;
    let id = created["id"].as_i64().unwrap();

    // Ten deposits, each its own transaction row.
    for _ in 0..10 {
        let (status, _) = post_json(
            &app,
            "/transactions",
            json!({
                "idempotency_key": Uuid::new_v4(),
                "kind": "deposit",
                "to_account_id": id,
                "amount_cents": 100,
            }),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
    }

    // Page through with a small limit and confirm we see exactly the ten
    // transactions, each exactly once, via the before_id cursor.
    let mut seen_ids = Vec::new();
    let mut before_id: Option<i64> = None;
    loop {
        let uri = match before_id {
            Some(b) => format!("/accounts/{id}/transactions?limit=3&before_id={b}"),
            None => format!("/accounts/{id}/transactions?limit=3"),
        };
        let (status, body) = get_json(&app, &uri).await;
        assert_eq!(status, StatusCode::OK);
        let page = body["transactions"].as_array().unwrap();
        for tx in page {
            seen_ids.push(tx["id"].as_i64().unwrap());
        }
        before_id = body["next_before_id"].as_i64();
        if before_id.is_none() {
            break;
        }
    }

    assert_eq!(
        seen_ids.len(),
        10,
        "expected all ten transactions across pages, no skips or duplicates"
    );
    let mut unique = seen_ids.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        10,
        "no transaction should appear twice across pages"
    );
}
