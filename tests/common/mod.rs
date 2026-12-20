//! A mock Cortadis: REST routes the test scripts, and a socket at `/v1/socket` whose
//! connections the test drives frame by frame.
#![allow(dead_code)]

use axum::Router;
use axum::extract::State;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use cortadis::Endpoint;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

pub const TOKEN: &str = "cta_test";
pub const ROOM: &str = "room_01JF3Z8Q4C0000000000000000";
pub const PERSON: &str = "usr_01JF3Z8Q4C0000000000000000";

/// One socket connection, seen from the server.
pub struct Conn {
    pub from_client: mpsc::UnboundedReceiver<Value>,
    /// `None` closes the connection.
    pub to_client: mpsc::UnboundedSender<Option<Value>>,
}

impl Conn {
    pub fn send(&self, v: Value) {
        self.to_client.send(Some(v)).unwrap();
    }

    pub fn drop_connection(&self) {
        let _ = self.to_client.send(None);
    }

    /// The next frame with this `op`, skipping others (typing, acks, ...).
    pub async fn expect(&mut self, op: &str) -> Value {
        let mut seen = Vec::new();
        let found = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let f = self.from_client.recv().await.expect("socket closed");
                if f["op"] == op {
                    return f;
                }
                seen.push(f);
            }
        })
        .await;
        found.unwrap_or_else(|_| panic!("no {op} frame; saw {seen:?}"))
    }
}

#[derive(Clone)]
struct Sock {
    conns: mpsc::UnboundedSender<Conn>,
}

pub struct Mock {
    pub endpoint: Endpoint,
    pub conns: mpsc::UnboundedReceiver<Conn>,
}

/// Serve `api` plus the socket. Returns the endpoint and the stream of connections.
pub async fn serve(api: Router) -> Mock {
    let (tx, conns) = mpsc::unbounded_channel();
    let socket = Router::new()
        .route("/v1/socket", get(upgrade))
        .with_state(Sock { conns: tx });
    let app = api.merge(socket);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Mock {
        endpoint: Endpoint::Custom {
            api: format!("http://{addr}"),
            socket: format!("ws://{addr}/v1/socket"),
        },
        conns,
    }
}

impl Mock {
    pub async fn next_conn(&mut self) -> Conn {
        within(self.conns.recv()).await.expect("no connection")
    }
}

async fn upgrade(State(s): State<Sock>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok());
    if auth != Some(&format!("Bearer {TOKEN}")) {
        return (StatusCode::UNAUTHORIZED, "bad token").into_response();
    }
    ws.on_upgrade(move |socket| bridge(socket, s.conns))
        .into_response()
}

async fn bridge(mut socket: WebSocket, conns: mpsc::UnboundedSender<Conn>) {
    let (in_tx, from_client) = mpsc::unbounded_channel();
    let (to_client, mut out_rx) = mpsc::unbounded_channel::<Option<Value>>();
    let _ = conns.send(Conn {
        from_client,
        to_client,
    });
    loop {
        tokio::select! {
            out = out_rx.recv() => match out {
                Some(Some(v)) => {
                    if socket.send(WsMessage::Text(v.to_string().into())).await.is_err() { return; }
                }
                // Drop without a close frame, like a dead network.
                _ => return,
            },
            msg = socket.recv() => match msg {
                Some(Ok(WsMessage::Text(t))) => {
                    let _ = in_tx.send(serde_json::from_str::<Value>(t.as_str()).unwrap());
                }
                Some(Ok(_)) => {}
                _ => return,
            },
        }
    }
}

/// Fail a test that waits more than 10 seconds.
pub async fn within<F: std::future::Future>(f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(10), f)
        .await
        .expect("timed out")
}

pub fn ulid_id(prefix: &str, n: u32) -> String {
    format!("{prefix}01JF3Z8Q4C{n:016}")
}

/// A text envelope from a person.
pub fn envelope(seq: i64, text: &str, trust: &str) -> Value {
    json!({
        "v": 1,
        "id": ulid_id("msg_", seq as u32),
        "room": ROOM,
        "from": PERSON,
        "from_handle": "@ada",
        "type": "text",
        "body": { "text": text },
        "trust": trust,
        "seq": seq,
        "at": "2026-12-01T09:00:00Z",
        "summary": text,
    })
}

/// A log of what the mock REST routes received.
#[derive(Clone, Default)]
pub struct Log(pub Arc<Mutex<Vec<Value>>>);

impl Log {
    pub fn push(&self, v: Value) {
        self.0.lock().unwrap().push(v);
    }
    pub fn all(&self) -> Vec<Value> {
        self.0.lock().unwrap().clone()
    }
}
