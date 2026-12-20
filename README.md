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
                cx.reply(format!("echo: {text}")).await?;
            }
            Ok::<_, Error>(())
        })
        .run() // until Ctrl-C, then a graceful shutdown
        .await
}
```

Run the example against staging:

```sh
CORTADIS_ENV=staging CORTADIS_TOKEN=cta_... cargo run -p cortadis --example echo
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

Operations covered: rooms, messages (read, send, typing, block actions), requests (list,
update), letters (list, reply, mark read, archive), memories, facts (create, update).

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

### Agent runtime

- `on_message`: each new message in the agent's rooms, except its own, system lines and
  history from before it started. One at a time per room, in order; acked after.
- `on_request`: each open request assigned to the agent, once.
- `on_letter`: each letter that arrives while it runs (needs `.agent_id(...)`); marked
  read after.
- Typing is shown while a handler runs (`.typing(false)` turns it off).
- `Context::reply` answers in place: in the room (pointing at the message, in its
  thread), or by email for a letter.
- Handler errors are `Error::Handler { kind, source }`. Without `.on_error(...)` the
  first one stops `run()` and is returned; with it, the agent keeps going.
- `run()` stops on Ctrl-C; `run_until(future)` on anything. Running handlers get a grace
  period (`.shutdown_grace`, 30s) before the socket closes.

## Types

IDs (`RoomId`, `AgentId`, `MessageId`, ...), message drafts, content, blocks and
actions are the `cortadis-core` wire types, re-exported. Response bodies core doesn't
have are hand-written in `src/types.rs`.

Forward compatibility: enums the server may extend are `#[non_exhaustive]` with an
`Unknown` case. String enums keep the value (`Unknown(String)`); tagged unions keep the
object (`MessageBody::Unknown(Value)`, `ServerFrame::Unknown(Value)`). That catch-all is
the only place a `serde_json::Value` appears. A newer block kind decodes to
`MessageBody::Unknown`; show `Message::summary` for it.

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
cargo fmt -p cortadis --check
cargo clippy -p cortadis --no-deps --all-targets -- -D warnings
cargo test -p cortadis
```

The crate is a member of the repo's Cargo workspace: it shares `Cargo.lock` (so its
reqwest, tokio and tokio-tungstenite versions are the server's and the CLI's) and needs
no dependency the workspace doesn't already build. The server build (`-p cortadis-api`
and friends) never compiles it.
