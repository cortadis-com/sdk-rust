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

/// Records method, path, query and body; answers streaming and owner routes.
async fn record(
    State(s): State<S>,
    method: axum::http::Method,
    uri: axum::http::Uri,
    body: Option<Json<Value>>,
) -> axum::response::Response {
    let body = body.map(|Json(b)| b).unwrap_or(Value::Null);
    let path = uri.path().to_owned();
    s.log.push(json!({
        "route": format!("{method} {path}"),
        "query": uri.query().unwrap_or_default(),
        "body": body,
    }));
    let app = json!({
        "id": ulid_id("app_", 1), "name": "CI",
        "owner": { "type": "org", "id": ulid_id("org_", 1) }, "created_by": PERSON,
        "confidential": true, "redirect_uris": ["https://ci.test/cb"],
        "allowed_scopes": ["send", format!("room:{ROOM}")],
        "created_at": "2026-12-01T09:00:00Z", "updated_at": "2026-12-01T09:00:00Z"
    });
    if path.ends_with("/messages") {
        return (
            StatusCode::ACCEPTED,
            Json(json!({ "id": ulid_id("msg_", 7) })),
        )
            .into_response();
    }
    if path.starts_with("/v1/messages/") {
        // The first append is lost on the way (a 503 after it may have landed).
        if body.get("append").is_some() && s.hits.fetch_add(1, Ordering::SeqCst) == 0 {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": { "code": "unavailable", "message": "try again" } })),
            )
                .into_response();
        }
        let streaming = body.get("done") != Some(&json!(true));
        return (
            StatusCode::ACCEPTED,
            Json(json!({ "id": ulid_id("msg_", 7), "streaming": streaming })),
        )
            .into_response();
    }
    if path.ends_with("/rotate") {
        return (
            StatusCode::CREATED,
            Json(json!({ "id": ulid_id("tok_", 2), "token": "cta_new", "replaces": ulid_id("tok_", 1),
                "replaces_expires_at": "2026-12-01T10:00:00Z" })),
        )
            .into_response();
    }
    if path.ends_with("/secret") {
        return Json(json!({ "app": app, "client_secret": "cds_x" })).into_response();
    }
    if path == "/v1/keys" {
        return Json(json!({ "keys": [] })).into_response();
    }
    if path.ends_with("/apps") {
        return Json(json!({ "apps": [] })).into_response();
    }
    StatusCode::NO_CONTENT.into_response()
}

fn recorder(s: S) -> Router {
    Router::new().fallback(record).with_state(s)
}

#[tokio::test]
async fn a_rest_stream_posts_streaming_then_patches_and_resends_a_lost_append_whole() {
    let s = S::default();
    let mock = serve(recorder(s.clone())).await;
    let c = client(mock.endpoint.clone());
    let answers: MessageId = ulid_id("msg_", 1).parse().unwrap();
    let stream = c.stream(room(), Some(answers.clone()), Some("t_1".into()));
    stream.append("Hello").await.unwrap();
    stream.append(", world").await.unwrap(); // lost, then sent whole
    stream.append("!").await.unwrap();
    let id = stream.finish().await.unwrap();
    assert_eq!(id, Some(ulid_id("msg_", 7).parse().unwrap()));
    assert_eq!(
        stream.finish().await.unwrap(),
        id,
        "finishing twice is a no-op"
    );
    assert!(matches!(stream.append("more").await, Err(Error::Usage(_))));
    // Nothing written: nothing posted.
    assert_eq!(c.stream(room(), None, None).finish().await.unwrap(), None);

    let calls = s.log.all();
    let msg = ulid_id("msg_", 7);
    assert_eq!(calls[0]["route"], format!("POST /v1/rooms/{ROOM}/messages"));
    assert_eq!(calls[0]["query"], "streaming=true");
    assert_eq!(calls[0]["body"]["body"]["text"], "Hello");
    assert_eq!(calls[0]["body"]["correlation_id"], json!(answers));
    assert_eq!(calls[0]["body"]["thread_id"], "t_1");
    let patches: Vec<(Value, Value)> = calls[1..]
        .iter()
        .map(|c| (c["route"].clone(), c["body"].clone()))
        .collect();
    let route = json!(format!("PATCH /v1/messages/{msg}"));
    assert_eq!(
        patches,
        vec![
            (route.clone(), json!({ "append": ", world" })),
            (route.clone(), json!({ "text": "Hello, world" })),
            (route.clone(), json!({ "append": "!" })),
            (route, json!({ "done": true })),
        ]
    );
}

#[tokio::test]
async fn the_owner_client_reaches_keys_apps_agents_and_rotates_tokens() {
    let s = S::default();
    let mock = serve(recorder(s.clone())).await;
    let owner = OwnerClient::from(client(mock.endpoint.clone()));
    let agent: AgentId = ulid_id("ag_", 1).parse().unwrap();
    let old: TokenId = ulid_id("tok_", 1).parse().unwrap();
    let app: AppId = ulid_id("app_", 1).parse().unwrap();
    let key: ApiKeyId = ulid_id("key_", 1).parse().unwrap();

    let grace = RotateToken {
        grace_seconds: Some(3600),
        expires_in_days: None,
    };
    let rotated = owner.rotate_token(&agent, &old, &grace).await.unwrap();
    assert_eq!(
        (rotated.token.as_str(), &rotated.replaces),
        ("cta_new", &old)
    );
    assert!(rotated.replaces_expires_at.is_some());
    assert!(owner.list_keys().await.unwrap().is_empty());
    owner.revoke_key(&key).await.unwrap();
    let created = owner.rotate_app_secret(&app).await.unwrap();
    assert_eq!(created.client_secret.as_deref(), Some("cds_x"));
    assert!(matches!(created.app.owner, Owner::Org(_)));
    assert!(owner.agent_apps(&agent).await.unwrap().is_empty());
    owner.disconnect_app(&agent, &app).await.unwrap();
    owner.revoke_token(&agent, &old).await.unwrap();

    let routes: Vec<(Value, Value)> = s
        .log
        .all()
        .iter()
        .map(|c| (c["route"].clone(), c["body"].clone()))
        .collect();
    assert_eq!(
        routes,
        vec![
            (
                json!(format!("POST /v1/agents/{agent}/tokens/{old}/rotate")),
                json!({ "grace_seconds": 3600 })
            ),
            (json!("GET /v1/keys"), Value::Null),
            (json!(format!("DELETE /v1/keys/{key}")), Value::Null),
            (json!(format!("POST /v1/apps/{app}/secret")), Value::Null),
            (json!(format!("GET /v1/agents/{agent}/apps")), Value::Null),
            (
                json!(format!("DELETE /v1/agents/{agent}/apps/{app}")),
                Value::Null
            ),
            (
                json!(format!("DELETE /v1/agents/{agent}/tokens/{old}")),
                Value::Null
            ),
        ]
    );
}
