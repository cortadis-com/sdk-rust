//! One error type for the whole SDK.

use crate::agent::HandlerKind;
use crate::types::ErrorCode;
use std::time::Duration;

/// What a handler may fail with: any error, boxed.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The API answered with an error body (`{ "error": { code, message } }`).
    #[error("{status} {code}: {message}")]
    Api {
        /// The HTTP status, or 0 for an `error` frame on the socket.
        status: u16,
        /// Stable: branch on this.
        code: ErrorCode,
        /// For people; may change.
        message: String,
        /// How long the server asked us to wait (429 and 503), when it said.
        retry_after: Option<Duration>,
    },
    /// The request never got an answer: DNS, TLS, connection reset, timeout.
    #[error("http: {0}")]
    Http(#[from] reqwest::Error),
    /// The socket failed or closed.
    #[error("socket: {0}")]
    Socket(String),
    /// The socket refused the token on upgrade (401 or 403). Reconnecting won't help.
    #[error("the socket rejected this token (HTTP {status}): {body}")]
    Rejected { status: u16, body: String },
    /// A response or frame didn't match the contract.
    #[error("decoding {what}: {source}")]
    Decode {
        what: &'static str,
        #[source]
        source: serde_json::Error,
    },
    /// A handler returned an error.
    #[error("{kind} handler failed: {source}")]
    Handler {
        kind: HandlerKind,
        #[source]
        source: BoxError,
    },
    /// The socket is down (it reconnects by itself), or dropped before the server
    /// answered. A send with the same `client_id` is safe to repeat; an `append` is not.
    #[error("the socket is not connected")]
    NotConnected,
    /// The client or agent was used wrongly (a missing setting, a closed connection).
    #[error("{0}")]
    Usage(String),
}

impl Error {
    /// The API's error code, when the server sent one.
    pub fn code(&self) -> Option<&ErrorCode> {
        match self {
            Self::Api { code, .. } => Some(code),
            _ => None,
        }
    }

    /// The HTTP status, when there was one.
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Api { status, .. } | Self::Rejected { status, .. } => Some(*status),
            Self::Http(e) => e.status().map(|s| s.as_u16()),
            _ => None,
        }
    }

    pub(crate) fn decode(what: &'static str, source: serde_json::Error) -> Self {
        Self::Decode { what, source }
    }
}
