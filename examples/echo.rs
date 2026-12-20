//! An agent that echoes every text message back to its room.
//!
//! ```sh
//! CORTADIS_TOKEN=cta_... cargo run -p cortadis --example echo
//! CORTADIS_ENV=staging CORTADIS_TOKEN=cta_... cargo run -p cortadis --example echo
//! ```

use cortadis::{Agent, Context, Endpoint, Error, Message, MessageBody};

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
                    cx.reply(format!("echo: {}", t.text)).await?;
                }
                // Blocks, actions, and anything newer than this SDK: use the summary.
                _ => {
                    cx.reply(format!("echo: {}", msg.summary)).await?;
                }
            }
            Ok::<_, Error>(())
        })
        .on_error(|e| tracing::warn!(error = %e, "echo failed"))
        .run()
        .await
}
