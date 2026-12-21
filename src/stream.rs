//! Streamed replies: a text message written in parts.
//!
//! Get a [`ReplyStream`] from [`crate::Context::stream`] (the socket when connected, REST
//! otherwise) or [`crate::Client::stream`] (REST), [`ReplyStream::append`] as chunks
//! come, then [`ReplyStream::finish`]. Readers see each change as an `edited` frame.

use crate::client::{Client, new_client_id, text_draft};
use crate::error::{Error, Result};
use crate::realtime::RealtimeHandle;
use crate::types::{ErrorCode, UpdateMessage};
use cortadis_core::{MessageDraft, MessageId, RoomId};
use tokio::sync::Mutex;

/// Streams over REST: `POST .../messages?streaming=true`, then `PATCH /v1/messages/{id}`.
#[derive(Clone)]
pub(crate) struct RestStream {
    client: Client,
    room: RoomId,
    answers: Option<MessageId>,
    thread: Option<String>,
}

impl RestStream {
    fn draft(&self, text: &str, client_id: &str) -> MessageDraft {
        let mut draft = text_draft(text.to_owned());
        draft.correlation_id = self.answers.clone();
        draft.thread_id = self.thread.clone();
        draft.client_id = Some(client_id.to_owned());
        draft
    }

    async fn start(&self, text: &str, streaming: bool, client_id: &str) -> Result<MessageId> {
        let draft = self.draft(text, client_id);
        let accepted = if streaming {
            self.client.send_streaming(&self.room, draft).await?
        } else {
            self.client.send_message(&self.room, draft).await?
        };
        Ok(accepted.id)
    }

    async fn update(&self, id: &MessageId, patch: &UpdateMessage) -> Result<()> {
        self.client.update_message(id, patch).await.map(drop)
    }
}

/// How a [`ReplyStream`] reaches the server.
pub(crate) enum Transport {
    Rest(RestStream),
    /// The socket while it is connected, REST otherwise or when it drops.
    Agent {
        rest: RestStream,
        realtime: RealtimeHandle,
    },
}

impl Transport {
    pub(crate) fn rest(
        client: Client,
        room: RoomId,
        answers: Option<MessageId>,
        thread: Option<String>,
    ) -> Self {
        Self::Rest(RestStream {
            client,
            room,
            answers,
            thread,
        })
    }

    pub(crate) fn agent(
        client: Client,
        realtime: RealtimeHandle,
        room: RoomId,
        answers: Option<MessageId>,
        thread: Option<String>,
    ) -> Self {
        let Self::Rest(rest) = Self::rest(client, room, answers, thread) else {
            unreachable!()
        };
        Self::Agent { rest, realtime }
    }

    async fn start(&self, text: &str, streaming: bool, client_id: &str) -> Result<MessageId> {
        match self {
            Self::Rest(rest) => rest.start(text, streaming, client_id).await,
            Self::Agent { rest, realtime } => {
                if !realtime.is_connected() {
                    return rest.start(text, streaming, client_id).await;
                }
                let draft = rest.draft(text, client_id);
                let room = rest.room.clone();
                let sent = if streaming {
                    realtime.send_streaming(room, draft).await
                } else {
                    realtime.send(room, draft).await
                };
                match sent {
                    // The same idempotency key over REST never posts twice.
                    Err(Error::NotConnected) => rest.start(text, streaming, client_id).await,
                    other => other,
                }
            }
        }
    }

    async fn update(&self, id: &MessageId, patch: &UpdateMessage) -> Result<()> {
        match self {
            Self::Rest(rest) => rest.update(id, patch).await,
            Self::Agent { rest, realtime } => {
                if !realtime.is_connected() {
                    return rest.update(id, patch).await;
                }
                match realtime.update(id.clone(), patch.clone()).await {
                    // Replacing the text or finishing is safe to repeat; a lost append is
                    // not, and ReplyStream resends the whole text instead.
                    Err(Error::NotConnected) if patch.append.is_none() => {
                        rest.update(id, patch).await
                    }
                    other => other.map(drop),
                }
            }
        }
    }
}

#[derive(Default)]
struct State {
    text: String,
    /// How much of `text` the server has.
    sent: usize,
    /// The server's text may differ: send it whole.
    resync: bool,
    finished: bool,
    id: Option<MessageId>,
}

/// A text reply written in parts: [`ReplyStream::append`] as chunks come, then
/// [`ReplyStream::finish`].
///
/// Nothing is posted until there is non-blank text. An append lost on the way is not
/// repeated as an append (it may have landed): the whole text is sent instead, which is
/// safe to repeat. Calls are serialized, so writes go out in order.
pub struct ReplyStream {
    transport: Transport,
    client_id: String,
    state: Mutex<State>,
}

impl ReplyStream {
    pub(crate) fn new(transport: Transport) -> Self {
        Self {
            transport,
            client_id: new_client_id(),
            state: Mutex::new(State::default()),
        }
    }

    /// The message's ID once its first text was posted.
    pub async fn id(&self) -> Option<MessageId> {
        self.state.lock().await.id.clone()
    }

    /// Everything written so far.
    pub async fn text(&self) -> String {
        self.state.lock().await.text.clone()
    }

    /// Add `chunk` to the end.
    pub async fn append(&self, chunk: &str) -> Result<()> {
        let mut st = self.state.lock().await;
        if st.finished {
            return Err(Error::Usage("the stream is finished".into()));
        }
        st.text.push_str(chunk);
        self.write(&mut st, false).await
    }

    /// Replace the whole text.
    pub async fn set(&self, text: impl Into<String>) -> Result<()> {
        let mut st = self.state.lock().await;
        if st.finished {
            return Err(Error::Usage("the stream is finished".into()));
        }
        st.text = text.into();
        st.resync = true;
        self.write(&mut st, false).await
    }

    /// End the message and return its ID, or `None` when no text was ever written
    /// (nothing was posted). Finishing twice is a no-op.
    pub async fn finish(&self) -> Result<Option<MessageId>> {
        let mut st = self.state.lock().await;
        if !st.finished {
            self.write(&mut st, true).await?;
        }
        Ok(st.id.clone())
    }

    async fn write(&self, st: &mut State, done: bool) -> Result<()> {
        let text = st.text.clone();
        let Some(id) = st.id.clone() else {
            // The server refuses blank text, so the message starts with the first real chunk.
            if text.trim().is_empty() {
                st.finished |= done;
                return Ok(());
            }
            let id = self.transport.start(&text, !done, &self.client_id).await?;
            st.id = Some(id);
            st.sent = text.len();
            st.resync = false;
            st.finished = done;
            return Ok(());
        };
        let tail = text.get(st.sent.min(text.len())..).unwrap_or_default();
        if !st.resync && tail.is_empty() && !done {
            return Ok(());
        }
        let patch = if st.resync {
            UpdateMessage {
                text: Some(text.clone()),
                append: None,
                done,
            }
        } else {
            UpdateMessage {
                text: None,
                append: (!tail.is_empty()).then(|| tail.to_owned()),
                done,
            }
        };
        let mut result = self.transport.update(&id, &patch).await;
        if let Err(e) = &result
            && retryable(e)
        {
            // Lost on the way (a dropped socket, a 5xx): send the whole text once more.
            // The agent's transport takes REST while the socket is down.
            let whole = UpdateMessage {
                text: Some(text.clone()),
                append: None,
                done,
            };
            result = self.transport.update(&id, &whole).await;
        }
        if let Err(e) = result {
            st.resync = true;
            return Err(e);
        }
        st.sent = text.len();
        st.resync = false;
        st.finished = done;
        Ok(())
    }
}

/// Whether `e` may have been lost on the way rather than refused.
fn retryable(e: &Error) -> bool {
    match e {
        Error::NotConnected | Error::Http(_) => true,
        Error::Api { status, code, .. } => {
            (*status == 0 && *code == ErrorCode::Unavailable) || *status == 429 || *status >= 500
        }
        _ => false,
    }
}
