//! The REST client: the operations an agent uses, typed against `schemas/openapi.json`.

use crate::Endpoint;
use crate::error::{Error, Result};
use crate::stream::{ReplyStream, Transport};
use crate::types::*;
use cortadis_core::{Action, AgentId, FactId, MessageDraft, MessageId, RequestId, RoomId, TokenId};
use futures_util::stream::{self, Stream, TryStreamExt};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::{Method, StatusCode, Url};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::time::Duration;

/// How the client retries a request that got 429 or 502/503/504, or never got an
/// answer. Only safe requests are retried: reads, and writes carrying an idempotency
/// key. Any request is retried on 429, which the server answers before doing anything.
#[derive(Debug, Clone)]
pub struct Retry {
    /// Tries in all, the first included. 1 turns retries off.
    pub max_attempts: u32,
    /// The first wait; it doubles each time, with jitter.
    pub base_delay: Duration,
    /// The longest wait, also the cap on a server's `Retry-After`.
    pub max_delay: Duration,
}

impl Default for Retry {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            base_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(30),
        }
    }
}

impl Retry {
    fn backoff(&self, attempt: u32) -> Duration {
        let exp = self.base_delay.saturating_mul(1 << attempt.min(16));
        let capped = exp.min(self.max_delay);
        // Jitter: somewhere between half and all of the capped wait.
        let half = capped / 2;
        let spread = half.as_millis() as u64;
        let jitter = if spread == 0 {
            0
        } else {
            (ulid::Ulid::new().random() as u64) % spread
        };
        half + Duration::from_millis(jitter)
    }
}

/// Paging for [`Client::read_messages`].
#[derive(Debug, Clone, Default)]
pub struct ReadMessages {
    /// Messages after this `seq`, oldest first.
    pub after: Option<i64>,
    /// Messages before this `seq`, the newest page.
    pub before: Option<i64>,
    /// At most this many.
    pub limit: Option<i64>,
}

/// Filters for [`Client::list_requests`].
#[derive(Debug, Clone, Default)]
pub struct RequestFilter {
    pub status: Option<RequestStatus>,
    /// Which side the caller is on; `all` when left out.
    pub direction: Option<RequestDirection>,
    pub room: Option<RoomId>,
}

/// Builds a [`Client`].
#[derive(Debug)]
pub struct ClientBuilder {
    token: String,
    endpoint: Endpoint,
    retry: Retry,
    timeout: Duration,
}

impl ClientBuilder {
    pub fn endpoint(mut self, endpoint: Endpoint) -> Self {
        self.endpoint = endpoint;
        self
    }

    pub fn retry(mut self, retry: Retry) -> Self {
        self.retry = retry;
        self
    }

    /// The timeout for one HTTP attempt. 30 seconds by default.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn build(self) -> Result<Client> {
        let mut headers = HeaderMap::new();
        let mut bearer = HeaderValue::from_str(&format!("Bearer {}", self.token))
            .map_err(|_| Error::Usage("the token has characters a header can't carry".into()))?;
        bearer.set_sensitive(true);
        headers.insert(AUTHORIZATION, bearer);
        let http = reqwest::Client::builder()
            .default_headers(headers)
            .user_agent(concat!("cortadis-rust/", env!("CARGO_PKG_VERSION")))
            .timeout(self.timeout)
            .build()?;
        let base = Url::parse(self.endpoint.api())
            .map_err(|e| Error::Usage(format!("bad API URL {:?}: {e}", self.endpoint.api())))?;
        Ok(Client {
            http,
            base,
            endpoint: self.endpoint,
            retry: self.retry,
        })
    }
}

/// The REST API. Cheap to clone: clones share one connection pool.
#[derive(Debug, Clone)]
pub struct Client {
    http: reqwest::Client,
    base: Url,
    endpoint: Endpoint,
    retry: Retry,
}

/// A body-less request.
pub(crate) const NO_BODY: Option<&()> = None;

impl Client {
    /// A client for this token (an agent token, `cta_...`) on production.
    pub fn new(token: impl Into<String>) -> Result<Self> {
        Self::builder(token).build()
    }

    pub fn builder(token: impl Into<String>) -> ClientBuilder {
        ClientBuilder {
            token: token.into(),
            endpoint: Endpoint::default(),
            retry: Retry::default(),
            timeout: Duration::from_secs(30),
        }
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    // -- rooms and messages -------------------------------------------------------------

    /// `GET /v1/rooms`: the rooms the caller is in.
    pub async fn list_rooms(&self) -> Result<Vec<Room>> {
        let list: RoomList = self
            .json(Method::GET, &["rooms"], &[], NO_BODY, None)
            .await?;
        Ok(list.rooms)
    }

    /// `GET /v1/rooms/{id}/messages`: one page of a room's history.
    pub async fn read_messages(&self, room: &RoomId, page: ReadMessages) -> Result<Vec<Message>> {
        let mut query = Vec::new();
        push(&mut query, "after", page.after);
        push(&mut query, "before", page.before);
        push(&mut query, "limit", page.limit);
        let list: MessageList = self
            .json(
                Method::GET,
                &["rooms", room.as_str(), "messages"],
                &query,
                NO_BODY,
                None,
            )
            .await?;
        Ok(list.messages)
    }

    /// Every message after `after` (all of them for `None`), oldest first, fetched a
    /// page at a time as the stream is read.
    pub fn messages_after(
        &self,
        room: &RoomId,
        after: Option<i64>,
    ) -> impl Stream<Item = Result<Message>> + Send + '_ {
        const PAGE: i64 = 100;
        let room = room.clone();
        stream::try_unfold(Some(after.unwrap_or(0)), move |cursor| {
            let room = room.clone();
            async move {
                let Some(after) = cursor else {
                    return Ok::<_, Error>(None);
                };
                let page = ReadMessages {
                    after: Some(after),
                    before: None,
                    limit: Some(PAGE),
                };
                let messages = self.read_messages(&room, page).await?;
                let next = messages.iter().filter_map(|m| m.seq).max();
                Ok(if messages.is_empty() {
                    None
                } else {
                    Some((messages, next))
                })
            }
        })
        .map_ok(|page| stream::iter(page.into_iter().map(Ok::<_, Error>)))
        .try_flatten()
    }

    /// `POST /v1/rooms/{id}/messages`. The draft's `client_id` is the idempotency key;
    /// one is made when it has none, so a retried send posts once.
    pub async fn send_message(&self, room: &RoomId, mut draft: MessageDraft) -> Result<Accepted> {
        let key = draft.client_id.get_or_insert_with(new_client_id).clone();
        self.json(
            Method::POST,
            &["rooms", room.as_str(), "messages"],
            &[],
            Some(&draft),
            Some(&key),
        )
        .await
    }

    /// Send plain text to a room.
    pub async fn send_text(&self, room: &RoomId, text: impl Into<String>) -> Result<Accepted> {
        self.send_message(room, text_draft(text.into())).await
    }

    /// `POST /v1/rooms/{id}/messages?streaming=true`: a text message that stays open.
    /// Grow it with [`Client::update_message`] and finish it with `done`; readers see each
    /// change as an `edited` frame. [`Client::stream`] wraps both.
    pub async fn send_streaming(&self, room: &RoomId, mut draft: MessageDraft) -> Result<Accepted> {
        let key = draft.client_id.get_or_insert_with(new_client_id).clone();
        self.json(
            Method::POST,
            &["rooms", room.as_str(), "messages"],
            &[("streaming", "true".to_owned())],
            Some(&draft),
            Some(&key),
        )
        .await
    }

    /// `PATCH /v1/messages/{id}`: replace (`text`) or extend (`append`) a streaming
    /// message the caller sent, and finish it with `done`. Not retried: an append may
    /// land twice; `text` is safe to repeat.
    pub async fn update_message(
        &self,
        id: &MessageId,
        patch: &UpdateMessage,
    ) -> Result<MessageUpdated> {
        self.json(
            Method::PATCH,
            &["messages", id.as_str()],
            &[],
            Some(patch),
            None,
        )
        .await
    }

    /// A reply written in parts over REST, in `room`, answering `answers` and in
    /// `thread` when given. An agent's [`crate::Context::stream`] prefers the socket.
    pub fn stream(
        &self,
        room: RoomId,
        answers: Option<MessageId>,
        thread: Option<String>,
    ) -> ReplyStream {
        ReplyStream::new(Transport::rest(self.clone(), room, answers, thread))
    }

    // -- the agent and its tokens ---------------------------------------------------------

    /// `GET /v1/agents/me`: the agent an agent token (`cta_...`) belongs to, and the
    /// scopes the token was minted with.
    pub async fn agent_self(&self) -> Result<AgentSelf> {
        self.json(Method::GET, &["agents", "me"], &[], NO_BODY, None)
            .await
    }

    /// `GET /v1/agents/{id}/tokens`: revoked ones included, never the secrets.
    pub async fn list_tokens(&self, agent: &AgentId) -> Result<Vec<AgentToken>> {
        let list: TokenList = self
            .json(
                Method::GET,
                &["agents", agent.as_str(), "tokens"],
                &[],
                NO_BODY,
                None,
            )
            .await?;
        Ok(list.tokens)
    }

    /// `POST /v1/agents/{id}/tokens`: a new token, shown once.
    pub async fn issue_token(&self, agent: &AgentId, opts: &IssueToken) -> Result<IssuedToken> {
        self.json(
            Method::POST,
            &["agents", agent.as_str(), "tokens"],
            &[],
            Some(opts),
            None,
        )
        .await
    }

    /// `POST /v1/agents/{id}/tokens/{token_id}/rotate`: a successor with the old token's
    /// label and scopes. The old one keeps working for `grace_seconds` (or until revoked
    /// when `None`), so a deploy can switch without downtime. The new token is shown once.
    pub async fn rotate_token(
        &self,
        agent: &AgentId,
        token: &TokenId,
        opts: &RotateToken,
    ) -> Result<RotatedToken> {
        self.json(
            Method::POST,
            &["agents", agent.as_str(), "tokens", token.as_str(), "rotate"],
            &[],
            Some(opts),
            None,
        )
        .await
    }

    /// `DELETE /v1/agents/{id}/tokens/{token_id}`: stop a token at once.
    pub async fn revoke_token(&self, agent: &AgentId, token: &TokenId) -> Result<()> {
        self.empty(
            Method::DELETE,
            &["agents", agent.as_str(), "tokens", token.as_str()],
            &[],
            NO_BODY,
            None,
        )
        .await
    }

    /// `POST /v1/rooms/{id}/typing`: show the room you're working, with a status.
    pub async fn send_typing(&self, room: &RoomId, text: Option<String>) -> Result<()> {
        self.empty(
            Method::POST,
            &["rooms", room.as_str(), "typing"],
            &[],
            Some(&TypingBody { text }),
            None,
        )
        .await
    }

    /// `POST /v1/messages/{id}/actions`: decide on a block (approve, vote, check, ...).
    pub async fn act_on_block(&self, message: &MessageId, action: &Action) -> Result<Accepted> {
        let key = new_client_id();
        self.json(
            Method::POST,
            &["messages", message.as_str(), "actions"],
            &[],
            Some(action),
            Some(&key),
        )
        .await
    }

    // -- requests -----------------------------------------------------------------------

    /// `GET /v1/requests`.
    pub async fn list_requests(&self, filter: RequestFilter) -> Result<Vec<Request>> {
        let mut query = Vec::new();
        push(&mut query, "status", filter.status);
        push(&mut query, "direction", filter.direction);
        push(&mut query, "room", filter.room);
        let list: RequestList = self
            .json(Method::GET, &["requests"], &query, NO_BODY, None)
            .await?;
        Ok(list.requests)
    }

    /// `POST /v1/requests/{id}`: accept, finish, decline or cancel a request.
    pub async fn update_request(&self, id: &RequestId, update: &UpdateRequest) -> Result<Request> {
        self.json(
            Method::POST,
            &["requests", id.as_str()],
            &[],
            Some(update),
            None,
        )
        .await
    }

    // -- letters ------------------------------------------------------------------------

    /// `GET /v1/agents/{id}/letters`: one page, newest first.
    pub async fn list_letters(
        &self,
        agent: &AgentId,
        limit: Option<i64>,
        cursor: Option<&LetterCursor>,
    ) -> Result<LetterPage> {
        let mut query = Vec::new();
        push(&mut query, "limit", limit);
        if let Some(c) = cursor {
            query.push(("before", c.before.to_rfc3339()));
            query.push(("before_id", c.before_id.clone()));
        }
        self.json(
            Method::GET,
            &["agents", agent.as_str(), "letters"],
            &query,
            NO_BODY,
            None,
        )
        .await
    }

    /// Every letter, newest first, following `next` as the stream is read.
    pub fn letters<'a>(
        &'a self,
        agent: &AgentId,
    ) -> impl Stream<Item = Result<Letter>> + Send + 'a {
        let agent = agent.clone();
        stream::try_unfold((true, None::<LetterCursor>), move |(more, cursor)| {
            let agent = agent.clone();
            async move {
                if !more {
                    return Ok::<_, Error>(None);
                }
                let page = self.list_letters(&agent, None, cursor.as_ref()).await?;
                let more = page.next.is_some();
                Ok(Some((page.letters, (more, page.next))))
            }
        })
        .map_ok(|page| stream::iter(page.into_iter().map(Ok::<_, Error>)))
        .try_flatten()
    }

    /// `POST /v1/agents/{id}/letters/{letter_id}/reply`, with an idempotency key.
    pub async fn reply_to_letter(
        &self,
        agent: &AgentId,
        letter_id: &str,
        reply: &SendLetter,
    ) -> Result<LetterSent> {
        let key = new_client_id();
        let path = ["agents", agent.as_str(), "letters", letter_id, "reply"];
        self.json(Method::POST, &path, &[], Some(reply), Some(&key))
            .await
    }

    /// `POST /v1/agents/{id}/letters/{letter_id}/read`.
    pub async fn mark_letter_read(&self, agent: &AgentId, letter_id: &str) -> Result<()> {
        let path = ["agents", agent.as_str(), "letters", letter_id, "read"];
        self.empty(Method::POST, &path, &[], NO_BODY, None).await
    }

    /// `POST /v1/agents/{id}/letters/{letter_id}/archive`.
    pub async fn archive_letter(&self, agent: &AgentId, letter_id: &str) -> Result<()> {
        let path = ["agents", agent.as_str(), "letters", letter_id, "archive"];
        self.empty(Method::POST, &path, &[], NO_BODY, None).await
    }

    // -- memory and facts ---------------------------------------------------------------

    /// `GET /v1/agents/{id}/memories`, optionally only notes containing `q`.
    pub async fn list_memories(
        &self,
        agent: &AgentId,
        q: Option<&str>,
        limit: Option<i64>,
    ) -> Result<Vec<Memory>> {
        let mut query = Vec::new();
        push(&mut query, "q", q);
        push(&mut query, "limit", limit);
        let list: MemoryList = self
            .json(
                Method::GET,
                &["agents", agent.as_str(), "memories"],
                &query,
                NO_BODY,
                None,
            )
            .await?;
        Ok(list.memories)
    }

    /// `POST /v1/rooms/{id}/facts`: add to a room's brief.
    pub async fn create_fact(&self, room: &RoomId, fact: &CreateFact) -> Result<Fact> {
        self.json(
            Method::POST,
            &["rooms", room.as_str(), "facts"],
            &[],
            Some(fact),
            None,
        )
        .await
    }

    /// `PATCH /v1/facts/{id}`.
    pub async fn update_fact(&self, id: &FactId, update: &UpdateFact) -> Result<Fact> {
        self.json(
            Method::PATCH,
            &["facts", id.as_str()],
            &[],
            Some(update),
            None,
        )
        .await
    }

    // -- transport ----------------------------------------------------------------------

    pub(crate) async fn json<B: Serialize + ?Sized, R: DeserializeOwned>(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<&B>,
        idempotency_key: Option<&str>,
    ) -> Result<R> {
        let bytes = self
            .call(method, path, query, body, idempotency_key)
            .await?;
        serde_json::from_slice(&bytes).map_err(|e| Error::decode("a response body", e))
    }

    pub(crate) async fn empty<B: Serialize + ?Sized>(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<&B>,
        idempotency_key: Option<&str>,
    ) -> Result<()> {
        self.call(method, path, query, body, idempotency_key)
            .await
            .map(drop)
    }

    fn url(&self, path: &[&str]) -> Url {
        let mut url = self.base.clone();
        {
            let mut segments = url.path_segments_mut().expect("an http(s) URL has a path");
            segments.pop_if_empty().push("v1").extend(path);
        }
        url
    }

    async fn call<B: Serialize + ?Sized>(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<&B>,
        idempotency_key: Option<&str>,
    ) -> Result<Vec<u8>> {
        let url = self.url(path);
        let safe = matches!(
            method,
            Method::GET | Method::PUT | Method::DELETE | Method::HEAD
        ) || idempotency_key.is_some();
        let mut attempt = 0;
        loop {
            let mut req = self.http.request(method.clone(), url.clone());
            if !query.is_empty() {
                req = req.query(query);
            }
            if let Some(body) = body {
                req = req.json(body);
            }
            if let Some(key) = idempotency_key {
                req = req.header("Idempotency-Key", key);
            }
            attempt += 1;
            let last = attempt >= self.retry.max_attempts.max(1);
            let resp = match req.send().await {
                Ok(resp) => resp,
                Err(e) if safe && !last && (e.is_connect() || e.is_timeout()) => {
                    tokio::time::sleep(self.retry.backoff(attempt - 1)).await;
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            let status = resp.status();
            if status.is_success() {
                return Ok(resp.bytes().await?.to_vec());
            }
            let retry_after = retry_after(resp.headers());
            let retryable = status == StatusCode::TOO_MANY_REQUESTS
                || (safe && matches!(status.as_u16(), 502..=504));
            if retryable && !last {
                let wait = retry_after
                    .map(|d| d.min(self.retry.max_delay))
                    .unwrap_or_else(|| self.retry.backoff(attempt - 1));
                tracing::debug!(%status, ?wait, attempt, "retrying {method} {url}");
                tokio::time::sleep(wait).await;
                continue;
            }
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(api_error(status, &bytes, retry_after));
        }
    }
}

fn api_error(status: StatusCode, body: &[u8], retry_after: Option<Duration>) -> Error {
    match serde_json::from_slice::<ErrorBody>(body) {
        Ok(ErrorBody { error }) => Error::Api {
            status: status.as_u16(),
            code: error.code,
            message: error.message,
            retry_after,
        },
        Err(_) => Error::Api {
            status: status.as_u16(),
            code: ErrorCode::Unknown(format!("http_{}", status.as_u16())),
            message: String::from_utf8_lossy(body).chars().take(500).collect(),
            retry_after,
        },
    }
}

/// `Retry-After` in seconds. (The HTTP-date form falls back to our own backoff.)
fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let secs: u64 = headers
        .get(RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()?;
    Some(Duration::from_secs(secs))
}

fn push<T: ToString>(query: &mut Vec<(&'static str, String)>, key: &'static str, v: Option<T>) {
    if let Some(v) = v {
        query.push((key, v.to_string()));
    }
}

/// A fresh idempotency key.
pub(crate) fn new_client_id() -> String {
    format!("sdk_{}", ulid::Ulid::new())
}

/// A text draft with no `client_id` yet.
pub(crate) fn text_draft(text: String) -> MessageDraft {
    MessageDraft {
        v: cortadis_core::FORMAT_VERSION,
        content: cortadis_core::Content::Text(cortadis_core::content::Text { text }),
        summary: None,
        thread_id: None,
        correlation_id: None,
        client_id: None,
    }
}
