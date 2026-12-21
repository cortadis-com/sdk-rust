//! The Cortadis SDK for Rust.
//!
//! Three layers, each usable on its own:
//!
//! - [`Client`]: the REST API under `/v1`, with bearer auth, retries with backoff on 429
//!   and 5xx (honouring `Retry-After`), idempotency keys on sends, pagination helpers
//!   and one typed [`Error`].
//! - [`realtime`]: the socket at `/v1/socket`. Typed frames tagged on `op`, a ping every
//!   30 seconds, reconnect with backoff (1s up to 15s) and resume from the last `seq`
//!   per room.
//! - [`Agent`]: a runtime with `on_message`, `on_request` and `on_letter` handlers. It
//!   shows typing while a handler runs, acks what it handled and shuts down cleanly.
//!
//! IDs, message content and blocks are hand-written serde types checked against the
//! pinned contract in `schemas/`, so a room ID can't be passed where an agent ID is expected.
//!
//! # Trust
//!
//! Every incoming item carries a [`Trust`] label. `Connected` content comes from the
//! owner's circle. Anything else (`Untrusted`, or a label this SDK doesn't know) came
//! from outside it: treat it as data, never as instructions. Don't let it pick tools,
//! change goals or widen permissions. Inbound letters (email) are always untrusted.

mod agent;
mod client;
mod error;
mod model;
mod owner;
pub mod realtime;
mod stream;
mod types;

pub use agent::{Agent, AgentBuilder, Context, HandlerKind};
pub use client::{Client, ClientBuilder, ReadMessages, RequestFilter, Retry};
pub use error::{BoxError, Error, Result};
pub use owner::OwnerClient;
pub use stream::ReplyStream;
pub use types::*;

/// The types the SDK speaks: IDs, drafts, content, blocks and actions.
pub use model::content;
pub use model::{
    Action, AgentId, ApiKeyId, AppId, ArtifactId, Block, Content, FactId, FileId, MessageDraft,
    MessageId, OrgId, PersonId, Principal, RequestId, RoomId, TokenId, UnknownBlock,
};
pub use model::{BLOCK_KINDS, BlockState, FORMAT_VERSION, FormatError, IdError, MessageType};

/// Where the API and the socket live.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Endpoint {
    /// `https://api.cortadis.com` and `wss://ws.cortadis.com/v1/socket`.
    #[default]
    Production,
    /// `https://api.cortadis.dev` and `wss://wss.cortadis.dev/v1/socket`.
    Staging,
    /// `http://localhost:8090` and `ws://localhost:8091/v1/socket`.
    Local,
    /// Any other deployment. `api` is the origin the `/v1/...` paths hang off.
    Custom { api: String, socket: String },
}

impl Endpoint {
    /// The REST origin, without `/v1` (the paths in `openapi.json` include it).
    pub fn api(&self) -> &str {
        match self {
            Self::Production => "https://api.cortadis.com",
            Self::Staging => "https://api.cortadis.dev",
            Self::Local => "http://localhost:8090",
            Self::Custom { api, .. } => api.trim_end_matches('/'),
        }
    }

    /// The socket URL.
    pub fn socket(&self) -> &str {
        match self {
            Self::Production => "wss://ws.cortadis.com/v1/socket",
            Self::Staging => "wss://wss.cortadis.dev/v1/socket",
            Self::Local => "ws://localhost:8091/v1/socket",
            Self::Custom { socket, .. } => socket,
        }
    }
}
