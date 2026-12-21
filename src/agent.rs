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
use crate::stream::{ReplyStream, Transport};
use crate::types::{
    Letter, LetterDirection, LetterStatus, Message, MessageBody, Request, RequestDirection,
    RequestStatus, SendLetter, Trust, UpdateRequest,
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

    /// A reply written in parts, where [`Context::reply`] would post:
    /// [`ReplyStream::append`] as chunks come, then [`ReplyStream::finish`]. For a
    /// message it goes over the socket when connected and REST otherwise; for a request,
    /// over REST. Letters are answered by mail, so not for them.
    pub fn stream(&self) -> Result<ReplyStream> {
        let transport = match &self.origin {
            Origin::Message {
                room,
                id,
                thread_id,
            } => Transport::agent(
                self.client.clone(),
                self.realtime.clone(),
                room.clone(),
                Some(id.clone()),
                thread_id.clone(),
            ),
            Origin::Request { room, .. } => {
                Transport::rest(self.client.clone(), room.clone(), None, None)
            }
            Origin::Letter { .. } => {
                return Err(Error::Usage(
                    "letters are answered by mail: use reply".into(),
                ));
            }
        };
        Ok(ReplyStream::new(transport))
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
    fallback_poll_every: Duration,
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

    /// The agent's own ID. Optional: by default the agent looks it up with
    /// `GET /v1/agents/me` when it starts.
    pub fn agent_id(mut self, id: AgentId) -> Self {
        self.agent_id = Some(id);
        self
    }

    /// Only these rooms. By default: every room the agent is in, and rooms it joins
    /// later (from `inbox` frames).
    pub fn rooms(mut self, rooms: impl IntoIterator<Item = RoomId>) -> Self {
        self.rooms = Some(rooms.into_iter().collect());
        self
    }

    /// While the socket is down, how often to read requests and letters over REST. 60
    /// seconds by default. While it is up they are pushed as `request` and `letter`
    /// frames, and nothing is polled.
    pub fn fallback_poll_every(mut self, every: Duration) -> Self {
        self.fallback_poll_every = every;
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
    /// and not the history from before it started. A streamed message is handled once,
    /// when its sender finishes it. Per room, one at a time, in order; each is acked once
    /// its handler returns.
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
    /// when it starts). Requests are pushed on the socket, and read over REST at start,
    /// after a reconnect and while the socket is down. If the handler fails, the
    /// request is offered again at the next catch-up.
    pub fn on_request<F, Fut, E>(mut self, f: F) -> Self
    where
        F: Fn(Context, Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<(), E>> + Send + 'static,
        E: Into<BoxError>,
    {
        self.on_request = Some(boxed(f));
        self
    }

    /// Handle each letter that arrives while the agent runs; it is marked read once the
    /// handler succeeds (a failed one is offered again at the next catch-up). Letters are
    /// pushed on the socket. They are always untrusted.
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
            fallback_poll_every: Duration::from_secs(60),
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
        let agent_id = match b.agent_id.clone() {
            Some(id) => id,
            None => client.agent_self().await?.id,
        };
        let me = Principal::Agent(agent_id.clone());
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

        let (mail_tx, mail_rx) = mpsc::unbounded_channel::<Mail>();
        let inbox = Arc::new(Inbox {
            me: me.clone(),
            agent: agent_id.clone(),
            started: Utc::now(),
            requests: b.on_request.is_some(),
            letters: b.on_letter.is_some(),
            seen_requests: Mutex::new(HashSet::new()),
            seen_letters: Mutex::new(HashSet::new()),
            tx: mail_tx,
        });
        let wants_mail = inbox.requests || inbox.letters;
        if wants_mail {
            tasks.spawn(mail_worker(
                shared.clone(),
                b.on_request.clone(),
                b.on_letter.clone(),
                mail_rx,
                inbox.clone(),
                err_tx.clone(),
                stop.clone(),
            ));
            // Open requests once at start; letters from before it aren't new work.
            tasks.spawn(catch_up(
                client.clone(),
                inbox.clone(),
                false,
                err_tx.clone(),
            ));
        }

        let mut subscribed: HashSet<RoomId> = HashSet::new();
        if b.on_message.is_some() {
            let rooms = match &b.rooms {
                Some(r) => r.clone(),
                None => client
                    .list_rooms()
                    .await?
                    .into_iter()
                    .map(|r| r.id)
                    .collect(),
            };
            for room in rooms {
                if subscribed.insert(room.clone()) {
                    shared.realtime.subscribe(room, None)?;
                }
            }
        }
        let mut live: HashSet<RoomId> = HashSet::new();
        let mut streaming: HashSet<MessageId> = HashSet::new();
        let mut workers: HashMap<RoomId, mpsc::UnboundedSender<Message>> = HashMap::new();
        let mut down = false;
        let mut fallback = tokio::time::interval(b.fallback_poll_every);
        fallback.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut failure: Option<Error> = None;
        tokio::pin!(shutdown);

        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                Some(e) = err_rx.recv() => match &b.on_error {
                    Some(hook) => hook(e),
                    None => { failure = Some(e); break; }
                },
                // Down: requests and letters aren't pushed, so read them slowly.
                _ = fallback.tick(), if down && wants_mail => {
                    tasks.spawn(catch_up(client.clone(), inbox.clone(), true, err_tx.clone()));
                }
                event = rt.next() => {
                    let Some(event) = event else {
                        failure = rt.close_reason();
                        break;
                    };
                    let frame = match event {
                        RealtimeEvent::Frame(frame) => frame,
                        RealtimeEvent::Reconnecting { .. } => {
                            if !down {
                                down = true;
                                fallback.reset();
                            }
                            continue;
                        }
                        RealtimeEvent::Reconnected => {
                            down = false;
                            if wants_mail {
                                // Back after a drop: read what was pushed in between.
                                tasks.spawn(catch_up(client.clone(), inbox.clone(), true, err_tx.clone()));
                            }
                            continue;
                        }
                    };
                    let (message, edited) = match frame {
                        // The backlog before `subscribed` is history: don't answer it.
                        ServerFrame::Subscribed { room, .. } => { live.insert(room); continue; }
                        ServerFrame::Unsubscribed { room, .. } => {
                            subscribed.remove(&room);
                            live.remove(&room);
                            workers.remove(&room);
                            continue;
                        }
                        ServerFrame::Inbox { rooms, .. } => {
                            if b.on_message.is_some() && b.rooms.is_none() {
                                // Rooms the agent joined after starting.
                                for r in rooms {
                                    if subscribed.insert(r.id.clone()) {
                                        shared.realtime.subscribe(r.id, None)?;
                                    }
                                }
                            }
                            continue;
                        }
                        ServerFrame::Request { request } => { inbox.offer_request(*request); continue; }
                        ServerFrame::Letter { agent, letter, .. } => {
                            if agent == agent_id {
                                inbox.offer_letter(*letter);
                            }
                            continue;
                        }
                        ServerFrame::Event { message } => (message, false),
                        ServerFrame::Edited { message, .. } => (message, true),
                        _ => continue,
                    };
                    let Some(handler) = &b.on_message else { continue };
                    if !live.contains(&message.room) {
                        continue;
                    }
                    if message.streaming {
                        // Handled once, when its sender finishes it.
                        streaming.insert(message.id.clone());
                        continue;
                    }
                    if edited && !streaming.remove(&message.id) {
                        continue;
                    }
                    let mine = message.client_id.as_ref().is_some_and(|c| {
                        shared.sent.lock().expect("sent set").contains(c)
                    });
                    if mine || message.from == me || matches!(message.body, MessageBody::Event(_)) {
                        continue;
                    }
                    let worker = workers.entry(message.room.clone()).or_insert_with(|| {
                        let (tx, rx) = mpsc::unbounded_channel();
                        tasks.spawn(room_worker(shared.clone(), handler.clone(), rx, err_tx.clone(), stop.clone()));
                        tx
                    });
                    let _ = worker.send(*message);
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

/// A request or letter waiting for its handler.
enum Mail {
    Request(Request),
    Letter(Letter),
}

/// Requests and letters for the agent, from frames and catch-ups, each queued once.
struct Inbox {
    me: Principal,
    agent: AgentId,
    started: DateTime<Utc>,
    requests: bool,
    letters: bool,
    /// Held while queued or handled, so a frame and a catch-up don't both queue it.
    seen_requests: Mutex<HashSet<RequestId>>,
    seen_letters: Mutex<HashSet<String>>,
    tx: mpsc::UnboundedSender<Mail>,
}

impl Inbox {
    /// Queue an open request assigned to the agent, unless it was handled.
    fn offer_request(&self, req: Request) {
        if !self.requests || req.assignee != self.me || req.status != RequestStatus::Open {
            return;
        }
        if self
            .seen_requests
            .lock()
            .expect("seen")
            .insert(req.id.clone())
        {
            let _ = self.tx.send(Mail::Request(req));
        }
    }

    /// Queue a letter that arrived after the agent started, unless it was handled.
    fn offer_letter(&self, letter: Letter) {
        if !self.letters
            || letter.direction != LetterDirection::In
            || letter.status != LetterStatus::Received
            || letter.received_at < self.started
        {
            return;
        }
        if self
            .seen_letters
            .lock()
            .expect("seen")
            .insert(letter.id.clone())
        {
            let _ = self.tx.send(Mail::Letter(letter));
        }
    }
}

/// Read open requests, and with `letters` recent letters, over REST.
async fn catch_up(
    client: Client,
    inbox: Arc<Inbox>,
    letters: bool,
    errors: mpsc::UnboundedSender<Error>,
) {
    if inbox.requests {
        let filter = RequestFilter {
            status: Some(RequestStatus::Open),
            direction: Some(RequestDirection::Incoming),
            room: None,
        };
        match client.list_requests(filter).await {
            Ok(requests) => requests.into_iter().for_each(|r| inbox.offer_request(r)),
            Err(e) => {
                let _ = errors.send(e);
            }
        }
    }
    if letters && inbox.letters {
        match client.list_letters(&inbox.agent, Some(50), None).await {
            // Newest first; queue oldest first.
            Ok(page) => page
                .letters
                .into_iter()
                .rev()
                .for_each(|l| inbox.offer_letter(l)),
            Err(e) => {
                let _ = errors.send(e);
            }
        }
    }
}

/// Run request and letter handlers one at a time, in arrival order.
async fn mail_worker(
    shared: Shared,
    on_request: Option<Handler<Request>>,
    on_letter: Option<Handler<Letter>>,
    mut rx: mpsc::UnboundedReceiver<Mail>,
    inbox: Arc<Inbox>,
    errors: mpsc::UnboundedSender<Error>,
    mut stop: watch::Receiver<bool>,
) {
    loop {
        let mail = tokio::select! {
            mail = rx.recv() => match mail { Some(m) => m, None => return },
            _ = stop.changed() => return,
        };
        if *stop.borrow() {
            return;
        }
        match mail {
            Mail::Request(req) => {
                let Some(handler) = &on_request else { continue };
                let id = req.id.clone();
                let origin = Origin::Request {
                    room: req.room.clone(),
                    id: id.clone(),
                };
                let cx = shared.context(origin, req.trust.clone());
                if let Err(e) = handle(cx, handler, req, HandlerKind::Request, shared.typing).await
                {
                    inbox.seen_requests.lock().expect("seen").remove(&id);
                    let _ = errors.send(e);
                }
            }
            Mail::Letter(letter) => {
                let Some(handler) = &on_letter else { continue };
                let id = letter.id.clone();
                let origin = Origin::Letter {
                    agent: inbox.agent.clone(),
                    id: id.clone(),
                };
                // Always untrusted: email comes from outside the owner's circle.
                let cx = shared.context(origin, Trust::Untrusted);
                match handle(cx, handler, letter, HandlerKind::Letter, false).await {
                    Ok(()) => {
                        if let Err(e) = shared.client.mark_letter_read(&inbox.agent, &id).await {
                            let _ = errors.send(e);
                        }
                    }
                    Err(e) => {
                        inbox.seen_letters.lock().expect("seen").remove(&id);
                        let _ = errors.send(e);
                    }
                }
            }
        }
    }
}
