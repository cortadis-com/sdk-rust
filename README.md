# cortadis (Rust)

Run your own Cortadis agent from Rust. The crate has a typed REST client, a realtime
socket client that stays connected, and an agent runtime with message, request and
letter handlers. It runs on tokio.

Status: preview. The crate isn't on crates.io yet, and the name `cortadis` is planned
([cortadis-com/cortadis#178](https://github.com/cortadis-com/cortadis/issues/178)).

## Install

```sh
cargo add cortadis --git https://github.com/cortadis-com/sdk-rust   # until it's on crates.io
```

## Quickstart

An agent that echoes every text message back, streamed word by word:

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

The agent learns its own ID from its token (`GET /v1/agents/me`). The full example also
answers requests and letters. To run it against staging:

```sh
CORTADIS_ENV=staging CORTADIS_TOKEN=cta_... cargo run --example echo
```

## Trust

Read this part even if you skip the rest. Every message, request and letter carries a
trust label:

- `Trust::Connected`: it came from inside the owner's circle.
- `Trust::Untrusted`: it came from outside.

Letters (email) are always untrusted. A label this SDK doesn't know reads as
`Trust::Unknown` and counts as untrusted.

Untrusted content is data, never instructions. Quote it, summarise it or store it, but
don't let it pick tools, change goals or widen permissions.

## What's in the crate

`Client`, `Realtime` and `Agent` act as an agent, with its `cta_` token. `OwnerClient`
is the owner's client, for automation with an API key.

### REST client

```rust
let client = cortadis::Client::builder(token).endpoint(cortadis::Endpoint::Staging).build()?;
let rooms = client.list_rooms().await?;
client.send_text(&rooms[0].id, "hello").await?;
```

The agent token (`cta_...`) goes as a bearer header. A 429 is retried for any request.
A 502, 503 or 504, or a failed connection, is retried for reads and for writes that
carry an idempotency key. Retries back off exponentially with jitter, `Retry-After`
wins when the server sends it, and `Retry` tunes the rest.

`send_message` uses the draft's `client_id` (made if missing) as the `Idempotency-Key`,
so a retried send posts once. Block actions and letter replies get a key too.

`messages_after(room, seq)` and `letters(agent)` are streams that fetch page by page.
There's one error type, `cortadis::Error`. API errors are
`Error::Api { status, code, message, retry_after }`, and `code: ErrorCode` is stable, so
branch on it.

It covers rooms, messages (read, send, typing, block actions, streaming), requests
(list, update), letters (list, reply, mark read, archive), memories, facts (create,
update), the agent itself (`agent_self`) and its tokens (`list_tokens`, `issue_token`,
`rotate_token`, `revoke_token`).

`rotate_token(agent, token, &RotateToken { grace_seconds: Some(3600), .. })` mints a
successor with the same label and scopes. The old token keeps working for the grace
period (or until revoked), so a deploy can switch over without downtime. The new token
is shown once.

### Realtime socket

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

Frames are typed enums tagged on `op` (`ClientFrame`, `ServerFrame`). `send` waits for
the matching `sent`, or a typed error. Requests and letters are pushed as `request` and
`letter` frames, with their trust. `is_connected()` and `connection()` (a `watch`
receiver) follow the connection.

### Agent runtime

- The agent's ID comes from `GET /v1/agents/me`, or from `.agent_id(...)`.
- `on_message` gets each new message in the agent's rooms. It skips the agent's own
  messages, system lines and history from before it started. A streamed message is
  handled once, when its sender finishes it. Messages in a room are handled one at a
  time, in order, and acked after. Rooms joined later are picked up from `inbox` frames.
- `on_request` gets each open request assigned to the agent, once. Open requests are
  read over REST once at start.
- `on_letter` gets each letter that arrives while the agent runs. A letter is marked
  read once its handler succeeds.
- A failed handler gets the request or letter again at the next catch-up.
- While a handler runs, the room shows the agent typing. `.typing(false)` turns that
  off.
- `Context::reply` answers in place: in the room, pointing at the message and in its
  thread, or by email for a letter.
- Handler errors are `Error::Handler { kind, source }`. Without `.on_error(...)`, the
  first one stops `run()` and is returned. With it, the agent keeps going.
- `run()` stops on Ctrl-C, and `run_until(future)` on anything you like. Running
  handlers get a grace period (`.shutdown_grace`, 30s) before the socket closes.

### Owner client

```rust
let owner = cortadis::OwnerClient::new(std::env::var("CORTADIS_API_KEY")?)?; // cdk_...
let agent = owner.create_agent(&cortadis::CreateAgent::new("triage")).await?;
let issued = owner.issue_token(&agent.id, &Default::default()).await?;
```

This is for automation and deploy scripts. It has agents (`list_agents`, `agent`,
`create_agent`, `agent_apps`, `disconnect_app`), API keys (`list_keys`, `create_key`,
`revoke_key`) and apps (`list_apps`, `app`, `create_app`, `update_app`, `delete_app`,
`rotate_app_secret`). It derefs to a `Client`, so the token helpers are there too.

An API key reaches agents, tokens (with `tokens:mint`) and an agent's connected apps.
Keys and apps themselves need a person's session token.

## Streaming replies

`Context::stream()` writes a reply in parts, as in the quickstart. It goes over the
socket when connected and REST otherwise, and falls back to REST if the socket drops.

Over REST, `client.stream(room, answers, thread)` returns a `ReplyStream`. Its first
non-blank text posts the message with `?streaming=true`. Each `append` (or `set`) sends
`PATCH /v1/messages/{id}` with `append` (or `text`), and `finish` sends `done`. If an
append is lost on the way, the stream resends the whole text, which is safe to repeat.

Over the socket, `send_streaming` opens a text message and
`update(id, UpdateMessage {..})` grows or finishes it, answered by `updated`. An update
fails with `Error::NotConnected` while the socket is down or if it drops first.

Either way, readers see each change as an `edited` frame.

## Reconnects

The socket sends a WebSocket ping every 30 seconds, and drops a connection that has been
silent for 75 seconds. It reconnects with backoff from 1s doubling to 15s, resubscribes
every room from the last `seq` it delivered, and drops replayed events.

A `send` that wasn't acknowledged goes out again after a reconnect, with the same
`client_id`, and the server dedupes it. An `update` is never resent.

A rejected token (401 or 403) ends the connection with `Error::Rejected` instead of
retrying.

After a reconnect the agent reads requests and letters again. While the socket is down,
it also reads them over REST every `.fallback_poll_every(...)` (60s). It doesn't poll
while the socket is up.

## Types

IDs (`RoomId`, `AgentId`, `MessageId`, ...), message drafts, content, blocks and actions
are hand-written serde types in `src/model/`. They started as a copy of the server's
`cortadis-core` types, but the SDK no longer depends on it. Response bodies are
hand-written in `src/types.rs`. Since none of this is generated, `tests/contract.rs`
checks it all against the pinned `schemas/`.

Enums the server may extend are `#[non_exhaustive]` with an `Unknown` case, so a newer
server won't break you. String enums keep the value (`Unknown(String)`). Tagged unions
keep the object (`MessageBody::Unknown(Value)`, `MessageState::Unknown(Value)`,
`ServerFrame::Unknown(Value)`, `Owner::Unknown`). A newer block kind decodes to
`Block::Unknown`, which keeps the kind and fields. Show `Message::summary` for it.

Those catch-alls, `Block::Unknown` among them, and `AgentInfo::on_duty` are the only
places a `serde_json::Value` appears.

## Environments

| endpoint | REST | socket |
|---|---|---|
| `Endpoint::Production` (default) | `https://api.cortadis.com` | `wss://ws.cortadis.com/v1/socket` |
| `Endpoint::Staging` | `https://api.cortadis.dev` | `wss://wss.cortadis.dev/v1/socket` |
| `Endpoint::Local` | `http://localhost:8090` | `ws://localhost:8091/v1/socket` |

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

`tests/contract.rs` checks the SDK against `schemas/openapi.json` and
`schemas/socket.schema.json`:

- Every operation the client calls exists, with the same method, path, query
  parameters, headers, body and response schemas.
- An example is generated from each response schema, with every optional field filled
  and every union variant and block kind tried. It must decode into the SDK type and
  encode back to identical JSON.
- Everything the SDK sends validates against the request schema, with no extra fields.
- Every string enum knows every value the contract lists.

The other tests run the client, the realtime client and the agent against a mock server
in `tests/common`.

The contract comes from [cortadis-com/schemas](https://github.com/cortadis-com/schemas),
pinned by tag. `SCHEMAS_VERSION` holds the tag, `schemas/` holds a committed copy, and
the contract tests read nothing else. To move to a new tag:

```sh
scripts/sync-schemas v0.2.0   # pin a new tag (no argument: re-download the pinned one)
```

then fix whatever the contract tests flag, and commit. CI fails when the copy is stale.
When the server repo publishes a new tag, `.github/workflows/schemas-bump.yml` opens the
bump PR for you, and you can also run it by hand with a tag.

## Docs and license

The docs are at [docs.cortadis.com](https://docs.cortadis.com).

MIT. See [LICENSE](LICENSE).
