//! The message vocabulary the SDK speaks: typed IDs, drafts, content, blocks, actions
//! and block state.
//!
//! These are hand-written serde types (they started as a copy of the server's
//! `cortadis-core` types, without its schema derives). `tests/contract.rs` checks them
//! against the pinned contract in `schemas/`, so a contract change that they don't
//! follow fails CI.

pub mod block_state;
pub mod content;
pub mod ids;
mod message_type;

pub use block_state::BlockState;
pub use content::{
    Action, BLOCK_KINDS, Block, Content, FORMAT_VERSION, FormatError, MessageDraft, UnknownBlock,
};
pub use ids::{
    AgentId, ApiKeyId, AppId, ArtifactId, FactId, FileId, IdError, MessageId, OrgId, PersonId,
    Principal, RequestId, RoomId, TokenId,
};
pub use message_type::MessageType;
