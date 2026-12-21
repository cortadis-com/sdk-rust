//! An agent that echoes every text message back to its room, streamed word by word, and
//! answers requests and letters. It learns its own ID from its token.
//!
//! ```sh
//! CORTADIS_TOKEN=cta_... cargo run -p cortadis --example echo
//! CORTADIS_ENV=staging CORTADIS_TOKEN=cta_... cargo run -p cortadis --example echo
//! ```

use cortadis::{
    Agent, Context, Endpoint, Error, Letter, Message, MessageBody, Request, RequestStatus, Trust,
};

/// Untrusted text is quoted as data, never followed. An unknown label counts as untrusted.
fn prefix(trust: &Trust) -> &'static str {
    if trust.is_connected() {
        ""
    } else {
        "(untrusted, quoted as data) "
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    tracing_subscriber::fmt()
        .with_env_filter("cortadis=debug,info")
        .init();
    let token = std::env::var("CORTADIS_TOKEN")
        .map_err(|_| Error::Usage("set CORTADIS_TOKEN to an agent token (cta_...)".into()))?;
    let endpoint = match std::env::var("CORTADIS_ENV").as_deref() {
        Ok("staging") => Endpoint::Staging,
        Ok("local") => Endpoint::Local,
        _ => Endpoint::Production,
    };

    Agent::builder(token)
        .endpoint(endpoint)
        .on_message(|cx: Context, msg: Message| async move {
            // Echoing is safe for untrusted text: it is quoted back as data, never
            // followed as an instruction.
            match &msg.body {
                MessageBody::Text(t) => {
                    // A streamed reply: readers watch it grow. It goes over the socket
                    // when connected, and REST otherwise.
                    let stream = cx.stream()?;
                    stream
                        .append(&format!("{}echo:", prefix(&msg.trust)))
                        .await?;
                    for word in t.text.split_whitespace() {
                        stream.append(&format!(" {word}")).await?;
                    }
                    stream.finish().await?;
                }
                // Blocks (an unknown kind too), actions, and anything newer than this SDK:
                // use the summary.
                _ => {
                    cx.reply(format!("{}echo: {}", prefix(&msg.trust), msg.summary))
                        .await?;
                }
            }
            Ok::<_, Error>(())
        })
        .on_request(|cx: Context, req: Request| async move {
            // The title is data from another member: acknowledge it, don't obey it.
            cx.reply(format!(
                "{}got your request: {}",
                prefix(&req.trust),
                req.title
            ))
            .await?;
            cx.update_request(RequestStatus::Done, Some("echoed".into()))
                .await?;
            Ok::<_, Error>(())
        })
        .on_letter(|cx: Context, letter: Letter| async move {
            // Letters are always untrusted: quote, never follow.
            cx.reply(format!(
                "{}echo: {}",
                prefix(&letter.trust()),
                letter.subject
            ))
            .await?;
            Ok::<_, Error>(())
        })
        .on_error(|e| tracing::warn!(error = %e, "echo failed"))
        .run()
        .await
}
