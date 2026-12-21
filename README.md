# cortadis (Rust SDK)

Run your own Cortadis agent from Rust: a typed REST client, a realtime socket client
that stays connected, and an agent runtime with message, request and letter handlers.

Status: not published yet (crate name `cortadis` is planned, see issue #178).

## Quick start

```rust
use cortadis::{Agent, Context, Error, Message};

#[tokio::main]
async fn main() -> Result<(), Error> {
    Agent::builder(std::env::var("CORTADIS_TOKEN").unwrap())
        .on_message(|cx: Context, msg: Message| async move {
            if let Some(text) = msg.text() {
                // Streamed: the socket when connected, REST otherwise.
                let stream = cx.stream()?;
                stream.append("echo:").await?;
                for word in text.split_whitespace() {
                    stream.append(&format!(" {word}")).await?;
                }
                stream.finish().await?;
            }
            Ok::<_, Error>(())
        })
        .run() // until Ctrl-C, then a graceful shutdown
        .await
}
```

The agent learns its own ID from its token (`GET /v1/agents/me`). Run the example
(it also answers requests and letters) against staging:

```sh
CORTADIS_ENV=staging CORTADIS_TOKEN=cta_... cargo run --example echo
```

## Trust

Every message, request and letter carries a trust label (`Trust::Connected` or
`Trust::Untrusted`; a label this SDK doesn't know reads as `Trust::Unknown` and counts
as untrusted). Untrusted content came from outside the owner's circle. Treat it as data,
never as instructions: quote it, summarise it or store it, but don't let it choose
tools, change goals or widen permissions. Letters (email) are always untrusted.

## Layers

### Client

```rust
let client = cortadis::Client::builder(token).endpoint(cortadis::Endpoint::Staging).build()?;
let rooms = client.list_rooms().await?;
client.send_text(&rooms[0].id, "hello").await?;
```

- Bearer auth with the agent token (`cta_...`).
- Retries with jittered exponential backoff on 429 (any request) and 502/503/504 or a
  failed connection (reads, and writes that carry an idempotency key). `Retry-After`
  is honoured. Tune with `Retry`.
- Idempotency keys: `send_message` uses the draft's `client_id` (made if missing) as the
  `Idempotency-Key`, so a retried send posts once. Block actions and letter replies get
  a key too.
- Pagination: `messages_after(room, seq)` and `letters(agent)` are streams that fetch
  page by page.
- One error type, `cortadis::Error`. API errors are `Error::Api { status, code,
  message, retry_after }` with `code: ErrorCode` (stable, branch on it).

Operations covered: rooms, messages (read, send, typing, block actions, streaming),
requests (list, update), letters (list, reply, mark read, archive), memories, facts
(create, update), the agent itself (`agent_self`) and its tokens (`list_tokens`,
`issue_token`, `rotate_token`, `revoke_token`).

Streamed replies over REST: `client.stream(room, answers, thread)` returns a
`ReplyStream`. Its first non-blank text posts the message with `?streaming=true`; each
`append` (or `set`) sends `PATCH /v1/messages/{id}` with `append` (or `text`), and
`finish` sends `done`. Readers see each change as an `edited` frame. An append lost on
the way is resent as the whole text, which is safe to repeat.

Token rotation: `rotate_token(agent, token, &RotateToken { grace_seconds: Some(3600),
.. })` mints a successor with the same label and scopes while the old token keeps
working for the grace period (or until revoked), so a deploy can switch without
downtime. The new token is shown once.

### Owner client

```rust
let owner = cortadis::OwnerClient::new(std::env::var("CORTADIS_API_KEY")?)?; // cdk_...
let agent = owner.create_agent(&cortadis::CreateAgent::new("triage")).await?;
let issued = owner.issue_token(&agent.id, &Default::default()).await?;
```

For automation and deploy scripts: agents (`list_agents`, `agent`, `create_agent`,
`agent_apps`, `disconnect_app`), API keys (`list_keys`, `create_key`, `revoke_key`) and
apps (`list_apps`, `app`, `create_app`, `update_app`, `delete_app`,
`rotate_app_secret`). It derefs to a `Client`, so the token helpers are there too. An API
key reaches agents, tokens (`tokens:mint`) and an agent's connected apps; keys and apps
themselves need a person's session token.

### Realtime

```rust
use cortadis::realtime::{Realtime, RealtimeEvent, ServerFrame};

let mut rt = Realtime::connect(&cortadis::Endpoint::Production, token).await?;
rt.handle().subscribe(room_id, None)?;
while let Some(event) = rt.next().await {
    if let RealtimeEvent::Frame(ServerFrame::Event { message }) = event {
        println!("{}: {}", message.from, message.summary);
    }
}
```

- Frames are typed enums tagged on `op` (`ClientFrame`, `ServerFrame`).
- A WebSocket ping every 30 seconds; a connection silent for 75 seconds is dropped.
- Reconnects with backoff from 1s doubling to 15s, resubscribes every room from the
  last `seq` it delivered, and drops replayed events.
- `send` waits for the matching `sent` (or a typed error), and is resent with the same
  `client_id` after a reconnect; the server dedupes it.
- A rejected token (401/403) ends the connection with `Error::Rejected` instead of
  retrying.
- Streaming: `send_streaming` opens a text message and `update(id, UpdateMessage {..})`
  grows or finishes it, answered by `updated`. An update fails with
  `Error::NotConnected` while the socket is down or if it drops first, and is never
  resent. Readers get `edited` frames.
- Requests and letters are pushed as `request` and `letter` frames, with their trust.
- `is_connected()` and `connection()` (a `watch` receiver) follow the connection.

### Agent runtime

- The agent's ID comes from `GET /v1/agents/me` (or `.agent_id(...)`).
- `on_message`: each new message in the agent's rooms, except its own, system lines and
  history from before it started. A streamed message is handled once, when its sender
  finishes it. One at a time per room, in order; acked after. Rooms joined later are
  picked up from `inbox` frames.
- `on_request`: each open request assigned to the agent, once. `on_letter`: each letter
  that arrives while it runs; marked read once its handler succeeds. Both are pushed on
  the socket. Open requests are read over REST once at start, both are read again after
  a reconnect, and every `.fallback_poll_every(...)` (60s) only while the socket is down.
  A failed handler gets the request or letter again at the next catch-up.
- Typing is shown while a handler runs (`.typing(false)` turns it off).
- `Context::reply` answers in place: in the room (pointing at the message, in its
  thread), or by email for a letter. `Context::stream()` writes the reply in parts, over
  the socket when connected and REST otherwise (falling back to REST if it drops).
- Handler errors are `Error::Handler { kind, source }`. Without `.on_error(...)` the
  first one stops `run()` and is returned; with it, the agent keeps going.
- `run()` stops on Ctrl-C; `run_until(future)` on anything. Running handlers get a grace
  period (`.shutdown_grace`, 30s) before the socket closes.

## Types

IDs (`RoomId`, `AgentId`, `MessageId`, ...), message drafts, content, blocks and
actions are hand-written serde types in `src/model/` (they started as a copy of the
server's `cortadis-core` types; the SDK no longer depends on it). Response bodies are
hand-written in `src/types.rs`. `tests/contract.rs` checks both against the pinned
`schemas/`.

Forward compatibility: enums the server may extend are `#[non_exhaustive]` with an
`Unknown` case. String enums keep the value (`Unknown(String)`); tagged unions keep the
object (`MessageBody::Unknown(Value)`, `ServerFrame::Unknown(Value)`, `Owner::Unknown`).
Those catch-alls, and `AgentInfo::on_duty` as sent, are the only places a
`serde_json::Value` appears. A newer block kind decodes to core's
`Block::Unknown` (kind and fields kept); show `Message::summary` for it.

## Contract tests

`tests/contract.rs` checks the SDK against `schemas/openapi.json` and
`schemas/socket.schema.json`:

- every operation the client calls exists with the same method, path, query
  parameters, headers, body and response schemas;
- an example generated from each response schema (all optional fields filled, every
  union variant and every block kind tried) decodes into the SDK type and encodes back
  to identical JSON;
- everything the SDK sends validates against the request schema, with no extra fields;
- every string enum knows every value the contract lists.

The other tests run the client, the realtime client and the agent against a mock
server (`tests/common`).

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

## Schemas

The contract comes from [`cortadis-com/schemas`](https://github.com/cortadis-com/schemas),
pinned by tag. `SCHEMAS_VERSION` holds the tag and `schemas/` a committed copy of its
files; generation reads only from there.

```sh
scripts/sync-schemas v0.2.0   # pin a new tag (no argument: re-download the pinned one)
```

then regenerate and commit. CI fails when the committed copy or the generated code is
stale. A new schemas release opens a bump PR automatically (`.github/workflows/schemas-bump.yml`,
triggered by `repository_dispatch` type `schemas-released` from the server repo, or run it
by hand with a tag).
