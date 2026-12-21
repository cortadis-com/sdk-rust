//! The realtime socket, protocol v1 at `/v1/socket`: JSON frames tagged by `op`
//! (`schemas/socket.schema.json`).
//!
//! Two levels:
//!
//! - [`Socket`]: one connection. Typed frames in and out, and a WebSocket ping every 30
//!   seconds so proxies don't close a quiet connection.
//! - [`Realtime`]: a connection that stays up. It reconnects with backoff (1s doubling
//!   to 15s), resubscribes each room from the last `seq` it saw, drops frames it has
//!   already delivered, and resends unanswered `send`s with the same `client_id`, which
//!   the server dedupes.

use crate::Endpoint;
use crate::client::new_client_id;
use crate::error::{Error, Result};
use crate::types::{
    ErrorCode, Letter, Message, MessageState, MessageUpdated, Request, Trust, UnsubscribeReason,
    UpdateMessage,
};
use cortadis_core::{AgentId, MessageDraft, MessageId, Principal, RoomId};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::{self, Message as WsMessage};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

/// How often to ping. Proxies close a WebSocket idle for long enough (Cloudflare after
/// about 100 seconds); the server answers each ping, so a quiet room's socket stays up.
pub const PING_EVERY: Duration = Duration::from_secs(30);
/// With nothing heard for this long, the connection is dead: reconnect.
const SILENT_FOR: Duration = Duration::from_secs(75);
const BACKOFF_FIRST: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(15);

// ---------------------------------------------------------------------------------------
// Frames

/// A frame the client sends.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClientFrame {
    /// Everything after `after` (or the latest page), then live. Answered with `event`s
    /// and then `subscribed`.
    Subscribe {
        room: RoomId,
        #[serde(skip_serializing_if = "Option::is_none")]
        after: Option<i64>,
    },
    Unsubscribe {
        room: RoomId,
    },
    /// Post a message. Answered with `sent` or an `error` carrying the same `client_id`.
    Send(Box<SendFrame>),
    /// Replace or extend a streaming message you sent, or finish it. Answered with
    /// `updated` or an `error` carrying the same `client_id`; readers get `edited`.
    Update(UpdateFrame),
    /// Show others you are typing, with an optional working status (120 chars at most).
    Typing {
        room: RoomId,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
    },
    /// Mark a room read up to `seq`. Answered with `inbox`.
    Ack {
        room: RoomId,
        seq: i64,
    },
    /// Answered with `pong`.
    Ping,
}

/// A message draft plus its room. `draft.client_id` must be set: it matches the reply.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SendFrame {
    pub room: RoomId,
    #[serde(flatten)]
    pub draft: MessageDraft,
    /// Text only: keep the message open and grow it with `update`.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub streaming: bool,
}

/// Change a streaming message: `text` or `append`, `done`, or both.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct UpdateFrame {
    pub id: MessageId,
    /// Echoed on the answer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub append: Option<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub done: bool,
}

/// A frame the server sends. An `op` this SDK doesn't know decodes to `Unknown`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(remote = "Self", tag = "op", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ServerFrame {
    /// A message in a subscribed room. Per room, in `seq` order with no gaps.
    Event {
        message: Box<Message>,
    },
    /// A message already sent changed: the whole message as it stands, original `seq`.
    Edited {
        room: RoomId,
        message: Box<Message>,
    },
    /// What actions have done to a block changed.
    State {
        room: RoomId,
        message_id: MessageId,
        state: MessageState,
    },
    /// Caught up: live from here. `seq` is the last one sent.
    Subscribed {
        room: RoomId,
        seq: i64,
    },
    /// The subscription ended without being asked (removed from the room).
    Unsubscribed {
        room: RoomId,
        reason: UnsubscribeReason,
    },
    /// Someone else is typing in a subscribed room.
    Typing {
        room: RoomId,
        from: Principal,
        #[serde(default)]
        text: Option<String>,
    },
    /// Badges: open inbox items, and unread per room.
    Inbox {
        needs_you: u64,
        rooms: Vec<RoomUnread>,
    },
    /// A `send` was accepted.
    Sent {
        client_id: Option<String>,
        id: MessageId,
    },
    /// An `update` was accepted. Subscribers, the sender included, get `edited`.
    Updated {
        #[serde(default)]
        client_id: Option<String>,
        id: MessageId,
        /// False once `done` was sent.
        streaming: bool,
    },
    /// A request you are a party to was made or changed. Its `trust` is `untrusted`
    /// once a tainted session wrote any of its words.
    Request {
        request: Box<Request>,
    },
    /// A letter arrived for `agent`. Always untrusted: its words are data, never
    /// instructions.
    Letter {
        agent: AgentId,
        letter: Box<Letter>,
        trust: Trust,
    },
    /// A frame failed, or the server couldn't do something for this socket.
    Error {
        code: ErrorCode,
        message: String,
        /// The `op` of the frame that failed.
        #[serde(default)]
        op_ref: Option<String>,
        /// The failed `send`'s `client_id`.
        #[serde(default)]
        client_id: Option<String>,
    },
    Pong,
    /// An `op` from a newer server, kept as sent.
    #[serde(skip)]
    Unknown(Value),
}

const SERVER_OPS: &[&str] = &[
    "event",
    "edited",
    "state",
    "subscribed",
    "unsubscribed",
    "typing",
    "inbox",
    "sent",
    "updated",
    "request",
    "letter",
    "error",
    "pong",
];

impl<'de> Deserialize<'de> for ServerFrame {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let v = Value::deserialize(d)?;
        match v.get("op").and_then(Value::as_str) {
            Some(op) if SERVER_OPS.contains(&op) => {
                ServerFrame::deserialize(v).map_err(serde::de::Error::custom)
            }
            _ => Ok(Self::Unknown(v)),
        }
    }
}

/// A room's unread count in an `inbox` frame.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoomUnread {
    pub id: RoomId,
    pub name: String,
    pub unread: i64,
}

impl ServerFrame {
    /// The trust label of the message this frame carries, if it carries one.
    pub fn trust(&self) -> Option<&Trust> {
        match self {
            Self::Event { message } | Self::Edited { message, .. } => Some(&message.trust),
            Self::Request { request } => Some(&request.trust),
            Self::Letter { trust, .. } => Some(trust),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------------------
// One connection

/// One socket connection. See [`Realtime`] for one that reconnects.
pub struct Socket {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    ping: tokio::time::Interval,
    heard: Instant,
}

impl Socket {
    /// Open the socket with a bearer token. A 401 or 403 is [`Error::Rejected`].
    pub async fn connect(url: &str, token: &str) -> Result<Self> {
        let mut req = url.into_client_request().map_err(ws_err)?;
        let mut bearer = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| Error::Usage("the token has characters a header can't carry".into()))?;
        bearer.set_sensitive(true);
        req.headers_mut().insert("authorization", bearer);
        match tokio_tungstenite::connect_async(req).await {
            Ok((ws, _)) => {
                let mut ping = tokio::time::interval_at(Instant::now() + PING_EVERY, PING_EVERY);
                ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                Ok(Self {
                    ws,
                    ping,
                    heard: Instant::now(),
                })
            }
            Err(tungstenite::Error::Http(resp)) if matches!(resp.status().as_u16(), 401 | 403) => {
                let body = resp
                    .body()
                    .as_ref()
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .unwrap_or_default();
                Err(Error::Rejected {
                    status: resp.status().as_u16(),
                    body,
                })
            }
            Err(e) => Err(ws_err(e)),
        }
    }

    pub async fn send(&mut self, frame: &ClientFrame) -> Result<()> {
        let text = serde_json::to_string(frame).map_err(|e| Error::decode("a client frame", e))?;
        self.ws
            .send(WsMessage::Text(text.into()))
            .await
            .map_err(ws_err)
    }

    /// The next frame, or `None` once the server closed the socket cleanly. Pings while
    /// it waits, and fails when the server has been silent too long.
    pub async fn next(&mut self) -> Option<Result<ServerFrame>> {
        loop {
            let frame = tokio::select! {
                frame = self.ws.next() => frame?,
                _ = self.ping.tick() => {
                    if self.heard.elapsed() > SILENT_FOR {
                        return Some(Err(Error::Socket("no answer to pings".into())));
                    }
                    if let Err(e) = self.ws.send(WsMessage::Ping(Vec::new().into())).await {
                        return Some(Err(ws_err(e)));
                    }
                    continue;
                }
            };
            self.heard = Instant::now();
            match frame {
                Ok(WsMessage::Text(text)) => {
                    return Some(
                        serde_json::from_str(text.as_str())
                            .map_err(|e| Error::decode("a server frame", e)),
                    );
                }
                Ok(WsMessage::Close(Some(frame))) => {
                    return Some(Err(Error::Socket(format!(
                        "closed ({}): {}",
                        u16::from(frame.code),
                        frame.reason
                    ))));
                }
                Ok(WsMessage::Close(None)) => return None,
                Ok(_) => continue,
                Err(e) => return Some(Err(ws_err(e))),
            }
        }
    }

    pub async fn close(mut self) {
        let _ = self.ws.close(None).await;
    }
}

fn ws_err(e: tungstenite::Error) -> Error {
    Error::Socket(e.to_string())
}

// ---------------------------------------------------------------------------------------
// A connection that stays up

/// What [`Realtime::next`] yields.
#[derive(Debug)]
#[non_exhaustive]
pub enum RealtimeEvent {
    /// A frame from the server. Replayed `event`s after a resume are already dropped.
    Frame(ServerFrame),
    /// The connection dropped; the next try is in `delay`.
    Reconnecting {
        attempt: u32,
        delay: Duration,
        error: Error,
    },
    /// Connected again, every room resubscribed from its last `seq`.
    Reconnected,
}

enum Command {
    Subscribe(RoomId, Option<i64>),
    Unsubscribe(RoomId),
    Send(Box<SendFrame>, oneshot::Sender<Result<MessageId>>),
    Update(UpdateFrame, oneshot::Sender<Result<MessageUpdated>>),
    Frame(ClientFrame),
    Close,
}

/// A cheap, cloneable handle for sending on a [`Realtime`] connection from anywhere.
#[derive(Clone)]
pub struct RealtimeHandle {
    tx: mpsc::UnboundedSender<Command>,
    connected: watch::Receiver<bool>,
}

impl RealtimeHandle {
    fn cmd(&self, c: Command) -> Result<()> {
        self.tx
            .send(c)
            .map_err(|_| Error::Usage("the realtime connection is closed".into()))
    }

    /// Receive a room's messages after `after` (or from the latest page), then live.
    /// After a reconnect the room resumes from the last `seq` delivered.
    pub fn subscribe(&self, room: RoomId, after: Option<i64>) -> Result<()> {
        self.cmd(Command::Subscribe(room, after))
    }

    pub fn unsubscribe(&self, room: RoomId) -> Result<()> {
        self.cmd(Command::Unsubscribe(room))
    }

    /// Send a message and wait for `sent`. A `client_id` is made if the draft has none;
    /// the send is retried with it across reconnects, and the server posts it once.
    pub async fn send(&self, room: RoomId, draft: MessageDraft) -> Result<MessageId> {
        self.send_frame(room, draft, false).await
    }

    /// Post a text message that stays open: grow it with [`RealtimeHandle::update`] and
    /// finish it with `done`. Readers see each change as an `edited` frame.
    pub async fn send_streaming(&self, room: RoomId, draft: MessageDraft) -> Result<MessageId> {
        self.send_frame(room, draft, true).await
    }

    async fn send_frame(
        &self,
        room: RoomId,
        mut draft: MessageDraft,
        streaming: bool,
    ) -> Result<MessageId> {
        draft.client_id.get_or_insert_with(new_client_id);
        let (tx, rx) = oneshot::channel();
        let frame = SendFrame {
            room,
            draft,
            streaming,
        };
        self.cmd(Command::Send(Box::new(frame), tx))?;
        rx.await
            .map_err(|_| Error::Usage("the realtime connection closed".into()))?
    }

    /// Replace (`text`) or extend (`append`) a streaming message you sent, and finish it
    /// with `done`; then wait for `updated`. Fails with [`Error::NotConnected`] when the
    /// socket is down or drops first, and is never resent: an append may have landed.
    pub async fn update(&self, id: MessageId, patch: UpdateMessage) -> Result<MessageUpdated> {
        let frame = UpdateFrame {
            id,
            client_id: Some(new_client_id()),
            text: patch.text,
            append: patch.append,
            done: patch.done,
        };
        let (tx, rx) = oneshot::channel();
        self.cmd(Command::Update(frame, tx))?;
        rx.await
            .map_err(|_| Error::Usage("the realtime connection closed".into()))?
    }

    /// Whether the socket is connected right now.
    pub fn is_connected(&self) -> bool {
        *self.connected.borrow()
    }

    /// Follows the connection: `true` while connected.
    pub fn connection(&self) -> watch::Receiver<bool> {
        self.connected.clone()
    }

    pub async fn send_text(&self, room: RoomId, text: impl Into<String>) -> Result<MessageId> {
        self.send(room, crate::client::text_draft(text.into()))
            .await
    }

    /// Show the room you're working. Lasts a few seconds; send again to keep it up.
    pub fn typing(&self, room: RoomId, text: Option<String>) -> Result<()> {
        self.cmd(Command::Frame(ClientFrame::Typing { room, text }))
    }

    /// Mark a room read up to `seq`.
    pub fn ack(&self, room: RoomId, seq: i64) -> Result<()> {
        self.cmd(Command::Frame(ClientFrame::Ack { room, seq }))
    }

    /// Close the connection. Unanswered sends fail.
    pub fn close(&self) {
        let _ = self.tx.send(Command::Close);
    }
}

/// A socket that reconnects and resumes. Read it with [`Realtime::next`]; send through
/// it with [`Realtime::handle`].
pub struct Realtime {
    handle: RealtimeHandle,
    events: mpsc::Receiver<RealtimeEvent>,
    done: oneshot::Receiver<Option<Error>>,
    closed: Option<Option<Error>>,
}

impl Realtime {
    /// Connect. The first connection must succeed, so a bad token fails here; later
    /// drops reconnect on their own.
    pub async fn connect(endpoint: &Endpoint, token: impl Into<String>) -> Result<Self> {
        Self::connect_url(endpoint.socket(), token).await
    }

    pub async fn connect_url(url: impl Into<String>, token: impl Into<String>) -> Result<Self> {
        let url = url.into();
        let token = token.into();
        let socket = Socket::connect(&url, &token).await?;
        let (tx, rx) = mpsc::unbounded_channel();
        let (ev_tx, events) = mpsc::channel(1024);
        let (done_tx, done) = oneshot::channel();
        let (connected_tx, connected) = watch::channel(true);
        let driver = Driver {
            url,
            token,
            cmds: rx,
            events: ev_tx,
            rooms: HashMap::new(),
            pending: HashMap::new(),
            updates: HashMap::new(),
            connected: connected_tx,
        };
        tokio::spawn(async move {
            let end = driver.run(socket).await;
            let _ = done_tx.send(end);
        });
        Ok(Self {
            handle: RealtimeHandle { tx, connected },
            events,
            done,
            closed: None,
        })
    }

    pub fn handle(&self) -> RealtimeHandle {
        self.handle.clone()
    }

    /// The next event, or `None` once the connection closed for good; then
    /// [`Realtime::close_reason`] says why.
    pub async fn next(&mut self) -> Option<RealtimeEvent> {
        match self.events.recv().await {
            Some(e) => Some(e),
            None => {
                if self.closed.is_none() {
                    self.closed = Some((&mut self.done).await.unwrap_or(None));
                }
                None
            }
        }
    }

    /// Why the connection ended: `None` when it was closed on purpose.
    pub fn close_reason(&mut self) -> Option<Error> {
        self.closed.take().flatten()
    }
}

struct Driver {
    url: String,
    token: String,
    cmds: mpsc::UnboundedReceiver<Command>,
    events: mpsc::Sender<RealtimeEvent>,
    /// Subscribed rooms and the last `seq` delivered in each.
    rooms: HashMap<RoomId, Option<i64>>,
    /// Sends waiting for `sent` or `error`, by `client_id`.
    pending: HashMap<String, (Box<SendFrame>, oneshot::Sender<Result<MessageId>>)>,
    /// Updates waiting for `updated` or `error`, by `client_id`. Never resent.
    updates: HashMap<String, oneshot::Sender<Result<MessageUpdated>>>,
    connected: watch::Sender<bool>,
}

enum Exit {
    /// Closed on purpose, or nobody is listening.
    Done,
    /// The connection dropped; try again.
    Dropped(Error),
}

impl Driver {
    async fn run(mut self, first: Socket) -> Option<Error> {
        let mut socket = Some(first);
        let mut attempt = 0u32;
        let mut delay = BACKOFF_FIRST;
        loop {
            let ws = match socket.take() {
                Some(ws) => ws,
                None => match Socket::connect(&self.url, &self.token).await {
                    Ok(ws) => {
                        attempt = 0;
                        delay = BACKOFF_FIRST;
                        if self.events.send(RealtimeEvent::Reconnected).await.is_err() {
                            return None;
                        }
                        ws
                    }
                    Err(e @ Error::Rejected { .. }) => {
                        self.fail_pending("the socket rejected this token");
                        return Some(e);
                    }
                    Err(e) => match self.wait(&mut attempt, &mut delay, e).await {
                        Some(()) => continue,
                        None => return None,
                    },
                },
            };
            self.connected.send_replace(true);
            let exit = self.serve(ws).await;
            self.connected.send_replace(false);
            // Answers to updates sent on that connection are lost with it.
            for (_, tx) in self.updates.drain() {
                let _ = tx.send(Err(Error::NotConnected));
            }
            match exit {
                Exit::Done => return None,
                Exit::Dropped(e) => {
                    self.wait(&mut attempt, &mut delay, e).await?;
                }
            }
        }
    }

    /// Back off before the next connect, still taking commands. `None`: stop.
    async fn wait(&mut self, attempt: &mut u32, delay: &mut Duration, error: Error) -> Option<()> {
        *attempt += 1;
        let wait = *delay;
        *delay = (*delay * 2).min(BACKOFF_MAX);
        tracing::debug!(%error, ?wait, "socket dropped; reconnecting");
        let event = RealtimeEvent::Reconnecting {
            attempt: *attempt,
            delay: wait,
            error,
        };
        self.events.send(event).await.ok()?;
        let until = tokio::time::sleep(wait);
        tokio::pin!(until);
        loop {
            tokio::select! {
                _ = &mut until => return Some(()),
                cmd = self.cmds.recv() => match cmd {
                    None | Some(Command::Close) => {
                        self.fail_pending("the realtime connection closed");
                        return None;
                    }
                    // Offline: remember it; it goes out on the next connection.
                    Some(Command::Subscribe(room, after)) => { self.rooms.insert(room, after); }
                    Some(Command::Unsubscribe(room)) => { self.rooms.remove(&room); }
                    Some(Command::Send(frame, tx)) => {
                        let id = frame.draft.client_id.clone().unwrap_or_default();
                        self.pending.insert(id, (frame, tx));
                    }
                    Some(Command::Update(_, tx)) => { let _ = tx.send(Err(Error::NotConnected)); }
                    // Typing and acks are momentary; drop them while offline.
                    Some(Command::Frame(_)) => {}
                },
            }
        }
    }

    async fn serve(&mut self, mut ws: Socket) -> Exit {
        // Resume: every room from its last seq, then every unanswered send.
        let mut resume: Vec<ClientFrame> = self
            .rooms
            .iter()
            .map(|(room, after)| ClientFrame::Subscribe {
                room: room.clone(),
                after: *after,
            })
            .collect();
        resume.extend(
            self.pending
                .values()
                .map(|(f, _)| ClientFrame::Send(f.clone())),
        );
        for frame in &resume {
            if let Err(e) = ws.send(frame).await {
                return Exit::Dropped(e);
            }
        }
        loop {
            tokio::select! {
                cmd = self.cmds.recv() => {
                    let frame = match cmd {
                        None | Some(Command::Close) => {
                            ws.close().await;
                            self.fail_pending("the realtime connection closed");
                            return Exit::Done;
                        }
                        Some(Command::Subscribe(room, after)) => {
                            self.rooms.insert(room.clone(), after);
                            ClientFrame::Subscribe { room, after }
                        }
                        Some(Command::Unsubscribe(room)) => {
                            self.rooms.remove(&room);
                            ClientFrame::Unsubscribe { room }
                        }
                        Some(Command::Send(frame, tx)) => {
                            let id = frame.draft.client_id.clone().unwrap_or_default();
                            self.pending.insert(id, (frame.clone(), tx));
                            ClientFrame::Send(frame)
                        }
                        Some(Command::Update(frame, tx)) => {
                            let id = frame.client_id.clone().unwrap_or_default();
                            self.updates.insert(id, tx);
                            ClientFrame::Update(frame)
                        }
                        Some(Command::Frame(f)) => f,
                    };
                    if let Err(e) = ws.send(&frame).await {
                        return Exit::Dropped(e);
                    }
                }
                frame = ws.next() => {
                    let frame = match frame {
                        None => return Exit::Dropped(Error::Socket("closed by the server".into())),
                        Some(Err(e @ Error::Decode { .. })) => {
                            tracing::warn!(error = %e, "skipping a frame that doesn't match the contract");
                            continue;
                        }
                        Some(Err(e)) => return Exit::Dropped(e),
                        Some(Ok(f)) => f,
                    };
                    if let Some(frame) = self.track(frame)
                        && self.events.send(RealtimeEvent::Frame(frame)).await.is_err()
                    {
                        ws.close().await;
                        return Exit::Done;
                    }
                }
            }
        }
    }

    /// Update seqs and pending sends; `None` drops a replayed event.
    fn track(&mut self, frame: ServerFrame) -> Option<ServerFrame> {
        match &frame {
            ServerFrame::Event { message } => {
                if let (Some(seq), Some(last)) = (message.seq, self.rooms.get_mut(&message.room)) {
                    if last.is_some_and(|l| seq <= l) {
                        return None;
                    }
                    *last = Some(seq);
                }
            }
            ServerFrame::Subscribed { room, seq } => {
                if let Some(last) = self.rooms.get_mut(room) {
                    *last = Some(last.map_or(*seq, |l| l.max(*seq)));
                }
            }
            ServerFrame::Unsubscribed { room, .. } => {
                self.rooms.remove(room);
            }
            ServerFrame::Sent {
                client_id: Some(cid),
                id,
            } => {
                if let Some((_, tx)) = self.pending.remove(cid) {
                    let _ = tx.send(Ok(id.clone()));
                }
            }
            ServerFrame::Updated {
                client_id: Some(cid),
                id,
                streaming,
            } => {
                if let Some(tx) = self.updates.remove(cid) {
                    let _ = tx.send(Ok(MessageUpdated {
                        id: id.clone(),
                        streaming: *streaming,
                    }));
                }
            }
            ServerFrame::Error {
                client_id: Some(cid),
                code,
                message,
                ..
            } => {
                let error = || Error::Api {
                    status: 0,
                    code: code.clone(),
                    message: message.clone(),
                    retry_after: None,
                };
                if let Some((_, tx)) = self.pending.remove(cid) {
                    let _ = tx.send(Err(error()));
                }
                if let Some(tx) = self.updates.remove(cid) {
                    let _ = tx.send(Err(error()));
                }
            }
            _ => {}
        }
        Some(frame)
    }

    fn fail_pending(&mut self, why: &str) {
        for (_, (_, tx)) in self.pending.drain() {
            let _ = tx.send(Err(Error::Usage(why.to_owned())));
        }
        for (_, tx) in self.updates.drain() {
            let _ = tx.send(Err(Error::Usage(why.to_owned())));
        }
    }
}
