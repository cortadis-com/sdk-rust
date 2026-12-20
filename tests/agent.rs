//! The agent runtime against a mock server: it answers only new messages from others,
//! replies in place, shows typing, acks, handles requests once, surfaces handler
//! errors as typed errors and shuts down cleanly.

mod common;

use axum::Json;
use axum::Router;
use axum::extract::{Path, State};
use axum::routing::{get, post};
use common::*;
use cortadis::*;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::oneshot;

fn rooms_api() -> Router {
    Router::new().route(
        "/v1/rooms",
        get(|| async {
            Json(json!({ "rooms": [{
                "id": ROOM, "name": "home", "topic": "", "owner_handle": "@ada",
                "personal": true, "unread": 0
            }]}))
        }),
    )
}

#[tokio::test]
async fn echoes_new_messages_once_and_acks() {
    let mut mock = serve(rooms_api()).await;
    let (stop, stopped) = oneshot::channel::<()>();
    let agent = Agent::builder(TOKEN)
        .endpoint(mock.endpoint.clone())
        .on_message(|cx: Context, msg: Message| async move {
            assert_eq!(cx.trust(), &msg.trust);
            cx.reply(format!("echo: {}", msg.text().unwrap_or_default()))
                .await?;
            Ok::<_, Error>(())
        })
        .build()
        .unwrap();
    let run = tokio::spawn(agent.run_until(async {
        let _ = stopped.await;
    }));

    let mut conn = mock.next_conn().await;
    conn.expect("subscribe").await;
    // History before `subscribed` is not answered.
    conn.send(json!({ "op": "event", "message": envelope(1, "old", "connected") }));
    conn.send(json!({ "op": "subscribed", "room": ROOM, "seq": 1 }));
    conn.send(json!({ "op": "event", "message": envelope(2, "hello", "untrusted") }));

    let typing = conn.expect("typing").await;
    assert_eq!(typing["room"], ROOM);
    let send = conn.expect("send").await;
    assert_eq!(send["body"]["text"], "echo: hello");
    assert_eq!(send["correlation_id"], ulid_id("msg_", 2));
    let cid = send["client_id"].clone();
    conn.send(json!({ "op": "sent", "client_id": cid, "id": ulid_id("msg_", 3) }));
    let ack = conn.expect("ack").await;
    assert_eq!(ack, json!({ "op": "ack", "room": ROOM, "seq": 2 }));

    // Its own reply comes back as an event: not answered.
    let mut own = envelope(3, "echo: hello", "connected");
    own["from"] = json!(ulid_id("ag_", 1));
    own["client_id"] = cid;
    conn.send(json!({ "op": "event", "message": own }));
    // A later message from the same agent, without a client_id we know: also skipped.
    let mut own2 = envelope(4, "me again", "connected");
    own2["from"] = json!(ulid_id("ag_", 1));
    conn.send(json!({ "op": "event", "message": own2 }));
    conn.send(json!({ "op": "event", "message": envelope(5, "again", "connected") }));
    let send = conn.expect("send").await;
    assert_eq!(
        send["body"]["text"], "echo: again",
        "nothing in between was answered"
    );
    conn.send(json!({ "op": "sent", "client_id": send["client_id"], "id": ulid_id("msg_", 6) }));
    conn.expect("ack").await;

    stop.send(()).unwrap();
    within(run).await.unwrap().unwrap();
}

#[tokio::test]
async fn handler_errors_stop_run_with_a_typed_error() {
    let mut mock = serve(rooms_api()).await;
    let agent = Agent::builder(TOKEN)
        .endpoint(mock.endpoint.clone())
        .typing(false)
        .on_message(|_cx: Context, _msg: Message| async move { Err::<(), _>("boom") })
        .build()
        .unwrap();
    let run = tokio::spawn(agent.run_until(std::future::pending()));
    let mut conn = mock.next_conn().await;
    conn.expect("subscribe").await;
    conn.send(json!({ "op": "subscribed", "room": ROOM, "seq": 0 }));
    conn.send(json!({ "op": "event", "message": envelope(1, "hi", "connected") }));
    let err = within(run).await.unwrap().unwrap_err();
    match err {
        Error::Handler { kind, source } => {
            assert_eq!(kind, HandlerKind::Message);
            assert_eq!(source.to_string(), "boom");
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn requests_are_handled_once() {
    let log = Log::default();
    let req_id = ulid_id("req_", 1);
    let request = json!({
        "id": req_id, "room": ROOM, "requester": PERSON, "requester_handle": "@ada",
        "assignee": ulid_id("ag_", 1), "assignee_handle": "@ada/bot", "title": "review PR 12",
        "blocking": false, "status": "open", "created_at": "2026-12-01T09:00:00Z",
        "updated_at": "2026-12-01T09:00:00Z", "overdue": false, "trust": "connected"
    });
    let listed = request.clone();
    let api = Router::new()
        .route(
            "/v1/requests",
            get(move |State(log): State<Log>, q: axum::extract::RawQuery| {
                let listed = listed.clone();
                async move {
                    log.push(json!({ "list": q.0 }));
                    Json(json!({ "requests": [listed] }))
                }
            }),
        )
        .route(
            "/v1/requests/{id}",
            post(
                move |State(log): State<Log>, Path(id): Path<String>, Json(body): Json<Value>| {
                    let mut done = request.clone();
                    async move {
                        log.push(json!({ "update": id, "body": body }));
                        done["status"] = json!("done");
                        Json(done)
                    }
                },
            ),
        )
        .route(
            "/v1/rooms/{id}/typing",
            post(|| async { axum::http::StatusCode::NO_CONTENT }),
        )
        .with_state(log.clone());
    let mut mock = serve(api).await;
    let (stop, stopped) = oneshot::channel::<()>();
    let agent = Agent::builder(TOKEN)
        .endpoint(mock.endpoint.clone())
        .poll_every(Duration::from_millis(50))
        .on_request(|cx: Context, req: Request| async move {
            assert!(req.trust.is_connected());
            let updated = cx
                .update_request(RequestStatus::Done, Some(format!("did {}", req.title)))
                .await?;
            assert_eq!(updated.status, RequestStatus::Done);
            Ok::<_, Error>(())
        })
        .build()
        .unwrap();
    let run = tokio::spawn(agent.run_until(async {
        let _ = stopped.await;
    }));
    let _conn = mock.next_conn().await;
    // Several polls go by; the request is handled once.
    within(async {
        while log.all().iter().filter(|e| e.get("list").is_some()).count() < 4 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    stop.send(()).unwrap();
    within(run).await.unwrap().unwrap();
    let updates: Vec<Value> = log
        .all()
        .into_iter()
        .filter(|e| e.get("update").is_some())
        .collect();
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0]["update"], req_id);
    assert_eq!(
        updates[0]["body"],
        json!({ "status": "done", "note": "did review PR 12" })
    );
    let list = log.all()[0]["list"].as_str().unwrap().to_owned();
    assert!(
        list.contains("direction=incoming") && list.contains("status=open"),
        "{list}"
    );
}

#[tokio::test]
async fn on_letter_needs_an_agent_id() {
    let err = Agent::builder(TOKEN)
        .on_letter(|_cx: Context, _l: Letter| async { Ok::<_, Error>(()) })
        .build()
        .err()
        .unwrap();
    assert!(matches!(err, Error::Usage(_)));
}
