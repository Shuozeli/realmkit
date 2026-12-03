//! demo-grid server: `DEMO_STORAGE_URL=sqlite:/absolute/path/demo.sqlite3`,
//! optional `DEMO_BIND` (default 127.0.0.1:7100); clients connect to
//! `ws://<bind>/ws`.

use anyhow::Context;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .init();
    let storage_url = std::env::var("DEMO_STORAGE_URL")
        .context("set DEMO_STORAGE_URL to sqlite:/absolute/path/demo.sqlite3")?;
    let bind = std::env::var("DEMO_BIND").unwrap_or_else(|_| "127.0.0.1:7100".into());
    let listener = tokio::net::TcpListener::bind(&bind).await?;
    tracing::info!("demo-grid listening on ws://{bind}/ws");
    demo_game::serve(listener, &storage_url).await
}
