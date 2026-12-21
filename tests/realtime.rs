//! The realtime client against a mock socket: auth, typed frames, send/sent matching,
//! reconnect, and resume from the last seq without replaying.

mod common;

use axum::Router;
use common::*;
use cortadis::realtime::{Realtime, RealtimeEvent, ServerFrame};
use cortadis::*;
use serde_json::json;

async fn next_frame(rt: &mut Realtime) -> ServerFrame {
    loop {
        match within(rt.next()).await.expect("closed") {
            RealtimeEvent::Frame(f) => return f,
            _ => continue,
        }
    }
}

#[tokio::test]
async fn a_bad_token_is_rejected() {
    let mock = serve(Router::new()).await;
    let err = Realtime::connect(&mock.endpoint, "cta_wrong")
        .await
        .err()
        .unwrap();
    assert!(
        matches!(err, Error::Rejected { status: 401, .. }),
        "{err:?}"
    );
}

#[tokio::test]
async fn subscribe_send_and_resume_after_a_drop() {
    let mut mock = serve(Router::new()).await;
    let mut rt = Realtime::connect(&mock.endpoint, TOKEN).await.unwrap();
    let h = rt.handle();
    let mut conn = mock.next_conn().await;
    let room: RoomId = ROOM.parse().unwrap();

    h.subscribe(room.clone(), None).unwrap();
    let sub = conn.expect("subscribe").await;
    assert_eq!(sub, json!({ "op": "subscribe", "room": ROOM }));
    conn.send(json!({ "op": "event", "message": envelope(1, "one", "connected") }));
    conn.send(json!({ "op": "event", "message": envelope(2, "two", "untrusted") }));
    conn.send(json!({ "op": "subscribed", "room": ROOM, "seq": 2 }));
    let ServerFrame::Event { message } = next_frame(&mut rt).await else {
        panic!()
    };
    assert_eq!(message.text(), Some("one"));
    let ServerFrame::Event { message } = next_frame(&mut rt).await else {
        panic!()
    };
    assert_eq!(message.trust, Trust::Untrusted);
    assert!(matches!(
        next_frame(&mut rt).await,
        ServerFrame::Subscribed { seq: 2, .. }
    ));

    // send: answered by `sent` with the same client_id.
    let sender = {
        let h = h.clone();
        let room = room.clone();
        tokio::spawn(async move { h.send_text(room, "hello").await })
    };
    let send = conn.expect("send").await;
    assert_eq!(send["room"], ROOM);
    assert_eq!(send["type"], "text");
    let cid = send["client_id"].as_str().unwrap().to_owned();
    conn.send(json!({ "op": "sent", "client_id": cid, "id": ulid_id("msg_", 9) }));
    let id = within(sender).await.unwrap().unwrap();
    assert_eq!(id.as_str(), ulid_id("msg_", 9));

    // An error frame for a send fails that send with a typed error.
    let sender = {
        let h = h.clone();
        let room = room.clone();
        tokio::spawn(async move { h.send_text(room, "nope").await })
    };
    let send = conn.expect("send").await;
    conn.send(json!({
        "op": "error", "code": "forbidden", "message": "read-only", "op_ref": "send",
        "client_id": send["client_id"]
    }));
    let err = within(sender).await.unwrap().unwrap_err();
    assert_eq!(err.code(), Some(&ErrorCode::Forbidden));

    // The network drops; the client reconnects and resumes after seq 2.
    conn.drop_connection();
    let mut saw_reconnecting = false;
    loop {
        match within(rt.next()).await.unwrap() {
            RealtimeEvent::Reconnecting { attempt, .. } => {
                assert_eq!(attempt, 1);
                saw_reconnecting = true;
            }
            RealtimeEvent::Reconnected => break,
            // The sent and error frames from before the drop.
            _ => {}
        }
    }
    assert!(saw_reconnecting);
    let mut conn = mock.next_conn().await;
    let sub = conn.expect("subscribe").await;
    assert_eq!(sub, json!({ "op": "subscribe", "room": ROOM, "after": 2 }));
    // A replay of seq 2 is dropped; 3 comes through.
    conn.send(json!({ "op": "event", "message": envelope(2, "two", "untrusted") }));
    conn.send(json!({ "op": "event", "message": envelope(3, "three", "connected") }));
    let ServerFrame::Event { message } = next_frame(&mut rt).await else {
        panic!()
    };
    assert_eq!(message.seq, Some(3));

    // Unknown ops pass through as Unknown.
    conn.send(json!({ "op": "presence", "online": 3 }));
    assert!(matches!(next_frame(&mut rt).await, ServerFrame::Unknown(_)));

    h.close();
    while within(rt.next()).await.is_some() {}
    assert!(rt.close_reason().is_none());
}

#[tokio::test]
async fn sends_made_offline_go_out_after_reconnect() {
    let mut mock = serve(Router::new()).await;
    let mut rt = Realtime::connect(&mock.endpoint, TOKEN).await.unwrap();
    let h = rt.handle();
    let conn = mock.next_conn().await;
    conn.drop_connection();
    // Wait until the client knows it's offline.
    loop {
        if let RealtimeEvent::Reconnecting { .. } = within(rt.next()).await.unwrap() {
            break;
        }
    }
    let room: RoomId = ROOM.parse().unwrap();
    let sender = tokio::spawn(async move { h.send_text(room, "queued").await });
    let mut conn = mock.next_conn().await;
    let send = conn.expect("send").await;
    assert_eq!(send["body"]["text"], "queued");
    conn.send(json!({ "op": "sent", "client_id": send["client_id"], "id": ulid_id("msg_", 4) }));
    // Keep reading so the driver isn't blocked on a full event queue.
    tokio::spawn(async move { while rt.next().await.is_some() {} });
    assert_eq!(
        within(sender).await.unwrap().unwrap().as_str(),
        ulid_id("msg_", 4)
    );
}

#[tokio::test]
async fn updates_wait_for_updated_and_fail_while_down() {
    let mut mock = serve(Router::new()).await;
    let mut rt = Realtime::connect(&mock.endpoint, TOKEN).await.unwrap();
    let h = rt.handle();
    let mut conn = mock.next_conn().await;
    assert!(h.is_connected());
    let id: MessageId = ulid_id("msg_", 1).parse().unwrap();

    let patch = UpdateMessage {
        text: None,
        append: Some(" more".into()),
        done: true,
    };
    let updating = tokio::spawn({
        let h = h.clone();
        let id = id.clone();
        async move { h.update(id, patch).await }
    });
    // Keep the driver's events flowing while it waits.
    let reader = tokio::spawn(async move { while rt.next().await.is_some() {} });
    let frame = conn.expect("update").await;
    assert_eq!(frame["append"], " more");
    assert_eq!(frame["done"], true);
    conn.send(
        json!({ "op": "updated", "client_id": frame["client_id"], "id": id, "streaming": false }),
    );
    let updated = within(updating).await.unwrap().unwrap();
    assert_eq!((updated.id, updated.streaming), (id.clone(), false));

    // An update in flight when the socket drops fails, and so does one while it's down.
    let pending = tokio::spawn({
        let h = h.clone();
        let id = id.clone();
        async move { h.update(id, UpdateMessage::default()).await }
    });
    conn.expect("update").await;
    conn.drop_connection();
    assert!(matches!(
        within(pending).await.unwrap(),
        Err(Error::NotConnected)
    ));
    let mut connection = h.connection();
    within(connection.wait_for(|up| !*up)).await.unwrap();
    assert!(matches!(
        h.update(id, UpdateMessage::default()).await,
        Err(Error::NotConnected)
    ));
    h.close();
    within(reader).await.unwrap();
}
