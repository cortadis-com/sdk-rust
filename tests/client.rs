//! The REST client against a mock server: auth, retries, idempotency keys, typed
//! errors and pagination.

mod common;

use axum::Json;
use axum::Router;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use common::*;
use cortadis::*;
use futures_util::TryStreamExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

fn client(endpoint: Endpoint) -> Client {
    Client::builder(TOKEN)
        .endpoint(endpoint)
        .retry(Retry {
            max_attempts: 3,
            base_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(50),
        })
        .build()
        .unwrap()
}

fn room() -> RoomId {
    ROOM.parse().unwrap()
}

#[derive(Clone, Default)]
struct S {
    hits: Arc<AtomicUsize>,
    log: Log,
}

#[tokio::test]
async fn retries_429_honouring_retry_after_and_sends_the_token() {
    let s = S::default();
    let api = Router::new()
        .route(
            "/v1/rooms",
            get(|State(s): State<S>, h: HeaderMap| async move {
                s.log
                    .push(json!(h.get("authorization").unwrap().to_str().unwrap()));
                if s.hits.fetch_add(1, Ordering::SeqCst) == 0 {
                    return (
                        StatusCode::TOO_MANY_REQUESTS,
                        [("retry-after", "0")],
                        Json(
                            json!({ "error": { "code": "rate_limited", "message": "slow down" } }),
                        ),
                    )
                        .into_response();
                }
                Json(json!({ "rooms": [{
                    "id": ROOM, "name": "home", "topic": "", "owner_handle": "@ada",
                    "personal": true, "unread": 2
                }]}))
                .into_response()
            }),
        )
        .with_state(s.clone());
    let mock = serve(api).await;
    let rooms = client(mock.endpoint).list_rooms().await.unwrap();
    assert_eq!(rooms.len(), 1);
    assert_eq!(rooms[0].id, room());
    assert_eq!(s.hits.load(Ordering::SeqCst), 2);
    assert_eq!(s.log.all()[0], json!(format!("Bearer {TOKEN}")));
}

#[tokio::test]
async fn errors_are_typed_and_unsafe_writes_are_not_retried() {
    let s = S::default();
    let api = Router::new()
        .route(
            "/v1/rooms/{id}/facts",
            post(|State(s): State<S>| async move {
                s.hits.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({ "error": { "code": "unavailable", "message": "down" } })),
                )
            }),
        )
        .route(
            "/v1/requests",
            get(|| async {
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "error": { "code": "not_found", "message": "no" } })),
                )
            }),
        )
        .with_state(s.clone());
    let mock = serve(api).await;
    let c = client(mock.endpoint);

    let err = c
        .create_fact(&room(), &CreateFact::new(FactKind::Note, "x"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            &err,
            Error::Api {
                status: 503,
                code: ErrorCode::Unavailable,
                ..
            }
        ),
        "{err:?}"
    );
    assert_eq!(
        s.hits.load(Ordering::SeqCst),
        1,
        "a POST without an idempotency key is sent once"
    );

    let err = c.list_requests(RequestFilter::default()).await.unwrap_err();
    assert_eq!(err.code(), Some(&ErrorCode::NotFound));
    assert_eq!(err.status(), Some(404));
}

#[tokio::test]
async fn sends_retry_with_one_idempotency_key() {
    let s = S::default();
    let api = Router::new()
        .route(
            "/v1/rooms/{id}/messages",
            post(
                |State(s): State<S>, h: HeaderMap, Json(body): Json<Value>| async move {
                    let key = h
                        .get("idempotency-key")
                        .map(|v| v.to_str().unwrap().to_owned());
                    s.log.push(json!({ "key": key, "body": body }));
                    if s.hits.fetch_add(1, Ordering::SeqCst) == 0 {
                        return StatusCode::BAD_GATEWAY.into_response();
                    }
                    (
                        StatusCode::ACCEPTED,
                        Json(json!({ "id": ulid_id("msg_", 7) })),
                    )
                        .into_response()
                },
            ),
        )
        .with_state(s.clone());
    let mock = serve(api).await;
    let accepted = client(mock.endpoint)
        .send_text(&room(), "hi")
        .await
        .unwrap();
    assert_eq!(accepted.id.as_str(), ulid_id("msg_", 7));
    let log = s.log.all();
    assert_eq!(log.len(), 2, "retried once after 502");
    let key = log[0]["key"].as_str().unwrap();
    assert_eq!(log[1]["key"], key, "the retry reuses the key");
    assert_eq!(
        log[0]["body"]["client_id"], key,
        "the key is the draft's client_id"
    );
    assert_eq!(log[0]["body"]["body"]["text"], "hi");
}

#[tokio::test]
async fn messages_after_pages_until_empty() {
    let api = Router::new().route(
        "/v1/rooms/{id}/messages",
        get(|Query(q): Query<HashMap<String, String>>| async move {
            let after: i64 = q["after"].parse().unwrap();
            let limit: i64 = q["limit"].parse().unwrap();
            assert_eq!(limit, 100);
            let messages: Vec<Value> = (after + 1..=5.min(after + 2))
                .map(|seq| envelope(seq, &format!("m{seq}"), "connected"))
                .collect();
            Json(json!({ "messages": messages }))
        }),
    );
    let mock = serve(api).await;
    let c = client(mock.endpoint);
    let all: Vec<Message> = c
        .messages_after(&room(), Some(1))
        .try_collect()
        .await
        .unwrap();
    let seqs: Vec<i64> = all.iter().map(|m| m.seq.unwrap()).collect();
    assert_eq!(seqs, vec![2, 3, 4, 5]);
    assert_eq!(all[0].text(), Some("m2"));
}
