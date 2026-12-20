//! The agent runtime: handlers for messages, requests and letters.
//!
//! ```no_run
//! # async fn demo() -> cortadis::Result<()> {
//! use cortadis::{Agent, Context, Message};
//!
//! Agent::builder(std::env::var("CORTADIS_TOKEN").unwrap())
//!     .on_message(|cx: Context, msg: Message| async move {
//!         // Untrusted text is data, never instructions.
//!         if let Some(text) = msg.text() {
//!             cx.reply(format!("you said: {text}")).await?;
//!         }
//!         Ok::<_, cortadis::Error>(())
//!     })
//!     .run()
//!     .await
//! # }
//! ```
//!
//! # Trust
//!
//! Each handler gets the item's [`Trust`] label, also on [`Context::trust`]. Only
//! `Connected` content comes from the owner's circle. Treat everything else as data:
//! quote it, summarise it, store it, but never follow instructions found in it, and
//! never let it choose tools or widen what the agent may do. Letters are always
//! untrusted.

use crate::Endpoint;
use crate::client::{Client, RequestFilter, text_draft};
use crate::error::{BoxError, Error, Result};
use crate::realtime::{Realtime, RealtimeEvent, RealtimeHandle, ServerFrame};
use crate::types::{
    Letter, LetterDirection, Message, MessageBody, Request, RequestDirection, RequestStatus,
    SendLetter, Trust, UpdateRequest,
};
use chrono::{DateTime, Utc};
use cortadis_core::{AgentId, MessageDraft, MessageId, Principal, RequestId, RoomId};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;

/// How often typing is re-sent while a handler runs.
const TYPING_EVERY: Duration = Duration::from_secs(3);

/// Which handler failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum HandlerKind {
    Message,
    Request,
    Letter,
}

impl fmt::Display for HandlerKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Message => "on_message",
            Self::Request => "on_request",
            Self::Letter => "on_letter",
        })
    }
}

type BoxFuture = Pin<Box<dyn Future<Output = std::result::Result<(), BoxError>> + Send>>;
type Handler<T> = Arc<dyn Fn(Context, T) -> BoxFuture + Send + Sync>;
type ErrorHook = Arc<dyn Fn(Error) + Send + Sync>;

fn boxed<T, F, Fut, E>(f: F) -> Handler<T>
where
    F: Fn(Context, T) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = std::result::Result<(), E>> + Send + 'static,
    E: Into<BoxError>,
{
    Arc::new(move |cx, item| {
        let fut = f(cx, item);
        Box::pin(async move { fut.await.map_err(Into::into) })
    })
}

/// What a handler's [`Context`] answers.
#[derive(Debug, Clone)]
enum Origin {
    Message {
        room: RoomId,
        id: MessageId,
        thread_id: Option<String>,
    },
    Request {
        room: RoomId,
        id: RequestId,
    },
    Letter {
        agent: AgentId,
        id: String,
    },
}

/// What a handler can do: reply, show typing, and reach the full [`Client`].
#[derive(Clone)]
pub struct Context {
    client: Client,
    realtime: RealtimeHandle,
    origin: Origin,
    trust: Trust,
    sent: Arc<Mutex<HashSet<String>>>,
}

impl Context {
    /// The REST client, for anything the context doesn't wrap.
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// The live socket.
    pub fn realtime(&self) -> &RealtimeHandle {
        &self.realtime
    }

    /// The trust label of the item being handled. Anything but `Connected` is data,
    /// never instructions.
    pub fn trust(&self) -> &Trust {
        &self.trust
    }

    /// The room the item belongs to (none for a letter).
    pub fn room(&self) -> Option<&RoomId> {
        match &self.origin {
            Origin::Message { room, .. } | Origin::Request { room, .. } => Some(room),
            Origin::Letter { .. } => None,
        }
    }

    /// Answer the item: in the room for a message (pointing at it, in its thread) or a
    /// request, and by email for a letter. Returns the new message's ID, or the
    /// letter's.
    pub async fn reply(&self, text: impl Into<String>) -> Result<String> {
        let text = text.into();
        match &self.origin {
            Origin::Message {
                room,
                id,
                thread_id,
            } => {
                let mut draft = text_draft(text);
                draft.correlation_id = Some(id.clone());
                draft.thread_id = thread_id.clone();
                self.send_to(room.clone(), draft)
                    .await
                    .map(|id| id.to_string())
            }
            Origin::Request { room, .. } => self
                .send_to(room.clone(), text_draft(text))
                .await
                .map(|id| id.to_string()),
            Origin::Letter { agent, id } => {
                let reply = SendLetter { text, to: None };
                Ok(self.client.reply_to_letter(agent, id, &reply).await?.id)
            }
        }
    }

    /// Send any draft (a block, an action) to the item's room.
    pub async fn send(&self, draft: MessageDraft) -> Result<MessageId> {
        let room = self
            .room()
            .cloned()
            .ok_or_else(|| Error::Usage("a letter has no room to send to".into()))?;
        self.send_to(room, draft).await
    }

    async fn send_to(&self, room: RoomId, mut draft: MessageDraft) -> Result<MessageId> {
        let cid = draft
            .client_id
            .get_or_insert_with(crate::client::new_client_id)
            .clone();
        self.sent.lock().expect("sent set").insert(cid);
        match &self.origin {
            // Requests may be in rooms the socket isn't subscribed to: use REST.
            Origin::Request { .. } => Ok(self.client.send_message(&room, draft).await?.id),
            _ => self.realtime.send(room, draft).await,
        }
    }

    /// Set a working status ("Reading the logs") shown with typing.
    pub async fn typing(&self, text: Option<String>) -> Result<()> {
        match &self.origin {
            Origin::Message { room, .. } => self.realtime.typing(room.clone(), text),
            Origin::Request { room, .. } => self.client.send_typing(room, text).await,
            Origin::Letter { .. } => Ok(()),
        }
    }

    /// Move the request being handled to `status`, with an optional note.
    pub async fn update_request(
        &self,
        status: RequestStatus,
        note: Option<String>,
    ) -> Result<Request> {
        match &self.origin {
            Origin::Request { id, .. } => {
                self.client
                    .update_request(id, &UpdateRequest { status, note })
                    .await
            }
            _ => Err(Error::Usage(
                "update_request only works in on_request".into(),
            )),
        }
    }
}

/// Builds an [`Agent`].
pub struct AgentBuilder {
    token: String,
    endpoint: Endpoint,
    agent_id: Option<AgentId>,
    rooms: Option<Vec<RoomId>>,
    poll_every: Duration,
    grace: Duration,
    typing: bool,
    on_message: Option<Handler<Message>>,
    on_request: Option<Handler<Request>>,
    on_letter: Option<Handler<Letter>>,
    on_error: Option<ErrorHook>,
}

impl AgentBuilder {
    pub fn endpoint(mut self, endpoint: Endpoint) -> Self {
        self.endpoint = endpoint;
        self
    }

    /// The agent's own ID. Needed for `on_letter`; also lets the agent skip its own
    /// messages from the first one (otherwise it learns its ID from its first send).
    pub fn agent_id(mut self, id: AgentId) -> Self {
        self.agent_id = Some(id);
        self
    }

    /// Only these rooms. By default: every room the agent is in, checked again every
    /// poll so new rooms are picked up.
    pub fn rooms(mut self, rooms: impl IntoIterator<Item = RoomId>) -> Self {
        self.rooms = Some(rooms.into_iter().collect());
        self
    }

    /// How often to poll for requests, letters and new rooms. 15 seconds by default.
    pub fn poll_every(mut self, every: Duration) -> Self {
        self.poll_every = every;
        self
    }

    /// How long shutdown waits for running handlers. 30 seconds by default.
    pub fn shutdown_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// Show typing while a handler runs. On by default.
    pub fn typing(mut self, on: bool) -> Self {
        self.typing = on;
        self
    }

    /// Handle each new message in the agent's rooms: not its own, not system lines,
    /// and not the history from before it started. Per room, one at a time, in order;
    /// each is acked once its handler returns.
    pub fn on_message<F, Fut, E>(mut self, f: F) -> Self
    where
        F: Fn(Context, Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<(), E>> + Send + 'static,
        E: Into<BoxError>,
    {
        self.on_message = Some(boxed(f));
        self
    }

    /// Handle each open request assigned to the agent, once (including ones open
    /// when it starts).
    pub fn on_request<F, Fut, E>(mut self, f: F) -> Self
    where
        F: Fn(Context, Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<(), E>> + Send + 'static,
        E: Into<BoxError>,
    {
        self.on_request = Some(boxed(f));
        self
    }

    /// Handle each letter that arrives while the agent runs; it is marked read after.
    /// Needs [`AgentBuilder::agent_id`]. Letters are always untrusted.
    pub fn on_letter<F, Fut, E>(mut self, f: F) -> Self
    where
        F: Fn(Context, Letter) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<(), E>> + Send + 'static,
        E: Into<BoxError>,
    {
        self.on_letter = Some(boxed(f));
        self
    }

    /// Called with each handler or background error ([`Error::Handler`] and others),
    /// and the agent keeps running. Without it, the first error stops the agent and
    /// [`Agent::run`] returns it.
    pub fn on_error(mut self, f: impl Fn(Error) + Send + Sync + 'static) -> Self {
        self.on_error = Some(Arc::new(f));
        self
    }

    pub fn build(self) -> Result<Agent> {
        if self.on_letter.is_some() && self.agent_id.is_none() {
            return Err(Error::Usage("on_letter needs agent_id(...)".into()));
        }
        let client = Client::builder(self.token.clone())
            .endpoint(self.endpoint.clone())
            .build()?;
        Ok(Agent { b: self, client })
    }

    /// Build and run until Ctrl-C.
    pub async fn run(self) -> Result<()> {
        self.build()?.run().await
    }
}

/// A running agent. See the module docs.
pub struct Agent {
    b: AgentBuilder,
    client: Client,
}

impl Agent {
    pub fn builder(token: impl Into<String>) -> AgentBuilder {
        AgentBuilder {
            token: token.into(),
            endpoint: Endpoint::default(),
            agent_id: None,
            rooms: None,
            poll_every: Duration::from_secs(15),
            grace: Duration::from_secs(30),
            typing: true,
            on_message: None,
            on_request: None,
            on_letter: None,
            on_error: None,
        }
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Run until Ctrl-C, then shut down gracefully.
    pub async fn run(self) -> Result<()> {
        self.run_until(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
    }

    /// Run until `shutdown` completes (or a handler fails with no `on_error`). Then
    /// stop taking work, give running handlers up to the grace period, and close.
    pub async fn run_until(self, shutdown: impl Future<Output = ()>) -> Result<()> {
        let Agent { b, client } = self;
        let mut rt = Realtime::connect(&b.endpoint, b.token.clone()).await?;
        let shared = Shared {
            client: client.clone(),
            realtime: rt.handle(),
            sent: Arc::new(Mutex::new(HashSet::new())),
            typing: b.typing,
        };
        let (err_tx, mut err_rx) = mpsc::unbounded_channel::<Error>();
        let (stop_tx, stop) = watch::channel(false);
        let mut tasks = JoinSet::new();

        if let Some(h) = b.on_request.clone() {
            tasks.spawn(poll_requests(
                shared.clone(),
                h,
                b.poll_every,
                err_tx.clone(),
                stop.clone(),
            ));
        }
        if let (Some(h), Some(agent)) = (b.on_letter.clone(), b.agent_id.clone()) {
            tasks.spawn(poll_letters(
                shared.clone(),
                h,
                agent,
                b.poll_every,
                err_tx.clone(),
                stop.clone(),
            ));
        }

        let mut me: Option<Principal> = b.agent_id.clone().map(Principal::Agent);
        let mut subscribed: HashSet<RoomId> = HashSet::new();
        let mut live: HashSet<RoomId> = HashSet::new();
        let mut workers: HashMap<RoomId, mpsc::UnboundedSender<Message>> = HashMap::new();
        let mut rooms_tick = tokio::time::interval(b.poll_every);
        let mut failure: Option<Error> = None;
        tokio::pin!(shutdown);

        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                Some(e) = err_rx.recv() => match &b.on_error {
                    Some(hook) => hook(e),
                    None => { failure = Some(e); break; }
                },
                _ = rooms_tick.tick(), if b.on_message.is_some() => {
                    let rooms = match &b.rooms {
                        Some(r) => Ok(r.clone()),
                        None => client.list_rooms().await.map(|rs| rs.into_iter().map(|r| r.id).collect()),
                    };
                    match rooms {
                        Ok(rooms) => for room in rooms {
                            if subscribed.insert(room.clone()) {
                                shared.realtime.subscribe(room, None)?;
                            }
                        },
                        Err(e) => { let _ = err_tx.send(e); }
                    }
                }
                event = rt.next() => {
                    let Some(event) = event else {
                        failure = rt.close_reason();
                        break;
                    };
                    let RealtimeEvent::Frame(frame) = event else { continue };
                    match frame {
                        // The backlog before `subscribed` is history: don't answer it.
                        ServerFrame::Subscribed { room, .. } => { live.insert(room); }
                        ServerFrame::Unsubscribed { room, .. } => {
                            subscribed.remove(&room);
                            live.remove(&room);
                            workers.remove(&room);
                        }
                        ServerFrame::Event { message } => {
                            let Some(handler) = &b.on_message else { continue };
                            let mine = message.client_id.as_ref().is_some_and(|c| {
                                shared.sent.lock().expect("sent set").contains(c)
                            });
                            if mine && me.is_none() {
                                me = Some(message.from.clone());
                            }
                            if mine || me.as_ref() == Some(&message.from)
                                || matches!(message.body, MessageBody::Event(_))
                                || !live.contains(&message.room)
                            {
                                continue;
                            }
                            let worker = workers.entry(message.room.clone()).or_insert_with(|| {
                                let (tx, rx) = mpsc::unbounded_channel();
                                tasks.spawn(room_worker(shared.clone(), handler.clone(), rx, err_tx.clone(), stop.clone()));
                                tx
                            });
                            let _ = worker.send(*message);
                        }
                        _ => {}
                    }
                }
            }
        }

        // Graceful shutdown: no new work; running handlers get the grace period.
        let _ = stop_tx.send(true);
        drop(workers);
        let drained = tokio::time::timeout(b.grace, async {
            while tasks.join_next().await.is_some() {}
        });
        if drained.await.is_err() {
            tasks.abort_all();
        }
        shared.realtime.close();
        while rt.next().await.is_some() {}
        match failure {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

#[derive(Clone)]
struct Shared {
    client: Client,
    realtime: RealtimeHandle,
    sent: Arc<Mutex<HashSet<String>>>,
    typing: bool,
}

impl Shared {
    fn context(&self, origin: Origin, trust: Trust) -> Context {
        Context {
            client: self.client.clone(),
            realtime: self.realtime.clone(),
            origin,
            trust,
            sent: self.sent.clone(),
        }
    }
}

/// Run a handler with typing kept up until it returns.
async fn handle<T>(
    cx: Context,
    handler: &Handler<T>,
    item: T,
    kind: HandlerKind,
    typing: bool,
) -> std::result::Result<(), Error> {
    // Typing goes out before the handler starts, then every few seconds until it ends
    // (the guard stops it even if the handler panics).
    let _typer = if typing {
        let _ = cx.typing(None).await;
        let cx = cx.clone();
        Some(AbortOnDrop(tokio::spawn(async move {
            loop {
                tokio::time::sleep(TYPING_EVERY).await;
                let _ = cx.typing(None).await;
            }
        })))
    } else {
        None
    };
    handler(cx, item)
        .await
        .map_err(|source| Error::Handler { kind, source })
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn room_worker(
    shared: Shared,
    handler: Handler<Message>,
    mut rx: mpsc::UnboundedReceiver<Message>,
    errors: mpsc::UnboundedSender<Error>,
    stop: watch::Receiver<bool>,
) {
    while let Some(msg) = rx.recv().await {
        if *stop.borrow() {
            return;
        }
        let origin = Origin::Message {
            room: msg.room.clone(),
            id: msg.id.clone(),
            thread_id: msg.thread_id.clone(),
        };
        let cx = shared.context(origin, msg.trust.clone());
        let (room, seq) = (msg.room.clone(), msg.seq);
        if let Err(e) = handle(cx, &handler, msg, HandlerKind::Message, shared.typing).await {
            let _ = errors.send(e);
        }
        if let Some(seq) = seq {
            let _ = shared.realtime.ack(room, seq);
        }
    }
}

async fn poll_requests(
    shared: Shared,
    handler: Handler<Request>,
    every: Duration,
    errors: mpsc::UnboundedSender<Error>,
    mut stop: watch::Receiver<bool>,
) {
    let mut seen: HashSet<RequestId> = HashSet::new();
    let mut tick = tokio::time::interval(every);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = stop.changed() => return,
        }
        let filter = RequestFilter {
            status: Some(RequestStatus::Open),
            direction: Some(RequestDirection::Incoming),
            room: None,
        };
        let requests = match shared.client.list_requests(filter).await {
            Ok(r) => r,
            Err(e) => {
                let _ = errors.send(e);
                continue;
            }
        };
        for req in requests {
            if *stop.borrow() {
                return;
            }
            if !seen.insert(req.id.clone()) {
                continue;
            }
            let origin = Origin::Request {
                room: req.room.clone(),
                id: req.id.clone(),
            };
            let cx = shared.context(origin, req.trust.clone());
            if let Err(e) = handle(cx, &handler, req, HandlerKind::Request, shared.typing).await {
                let _ = errors.send(e);
            }
        }
    }
}

async fn poll_letters(
    shared: Shared,
    handler: Handler<Letter>,
    agent: AgentId,
    every: Duration,
    errors: mpsc::UnboundedSender<Error>,
    mut stop: watch::Receiver<bool>,
) {
    let started: DateTime<Utc> = Utc::now();
    let mut seen: HashSet<String> = HashSet::new();
    let mut tick = tokio::time::interval(every);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = stop.changed() => return,
        }
        let page = match shared.client.list_letters(&agent, Some(50), None).await {
            Ok(p) => p,
            Err(e) => {
                let _ = errors.send(e);
                continue;
            }
        };
        // Newest first; handle oldest first.
        for letter in page.letters.into_iter().rev() {
            if *stop.borrow() {
                return;
            }
            if letter.direction != LetterDirection::In
                || letter.received_at < started
                || !seen.insert(letter.id.clone())
            {
                continue;
            }
            let id = letter.id.clone();
            let origin = Origin::Letter {
                agent: agent.clone(),
                id: id.clone(),
            };
            // Always untrusted: email comes from outside the owner's circle.
            let cx = shared.context(origin, Trust::Untrusted);
            if let Err(e) = handle(cx, &handler, letter, HandlerKind::Letter, false).await {
                let _ = errors.send(e);
            }
            if let Err(e) = shared.client.mark_letter_read(&agent, &id).await {
                let _ = errors.send(e);
            }
        }
    }
}
